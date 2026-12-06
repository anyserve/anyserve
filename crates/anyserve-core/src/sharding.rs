//! Deterministic virtual-shard routing and bounded-load rebalancing.
//!
//! The routing key for the first sharded deployment is the authenticated
//! namespace.  The module is intentionally independent of PostgreSQL and the
//! runtime so that routing and rebalance invariants can be tested without a
//! live cluster.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt;

use xxhash_rust::xxh3::{Xxh3, xxh3_64};

pub const MAX_SHARD_COUNT: u32 = 1024;
const LEASE_PREFIX_LEN: usize = 5;

/// Returns the stable virtual shard for an authenticated namespace.
pub fn shard_of(namespace: &str, shard_count: u32) -> u32 {
    assert!(shard_count > 0 && shard_count <= MAX_SHARD_COUNT);
    (xxh3_64(namespace.as_bytes()) % u64::from(shard_count)) as u32
}

/// Returns a shard-prefixed lease identifier for new attempts.
pub fn encode_lease_id(shard_id: u32, raw_id: &str) -> String {
    format!("s{shard_id:04x}-{raw_id}")
}

/// Parses the optional shard prefix used by new lease identifiers.
///
/// Old deployments used an unprefixed UUID.  Such values are represented by
/// `None` so the authenticated namespace remains the only routing authority.
pub fn parse_lease_shard_prefix(lease_id: &str) -> Option<u32> {
    let bytes = lease_id.as_bytes();
    if bytes.len() <= LEASE_PREFIX_LEN + 1 || bytes.first().copied() != Some(b's') {
        return None;
    }
    let separator = bytes.get(LEASE_PREFIX_LEN).copied();
    if separator != Some(b'-') {
        return None;
    }
    if !bytes[1..LEASE_PREFIX_LEN]
        .iter()
        .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        return None;
    }
    let prefix = std::str::from_utf8(&bytes[1..LEASE_PREFIX_LEN]).ok()?;
    u32::from_str_radix(prefix, 16).ok()
}

/// A live shard owner observed from the authoritative lease table.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShardLeaseOwner {
    pub shard_id: u32,
    pub owner: String,
    pub acquired_at_ms: u64,
}

/// A candidate move selected by the deterministic incremental planner.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShardMove {
    pub shard_id: u32,
    pub source: String,
    pub destination: String,
}

/// Planner inputs that are independent of the database representation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RebalanceInput {
    pub shard_count: u32,
    pub active_nodes: Vec<String>,
    pub leases: Vec<ShardLeaseOwner>,
    pub now_ms: u64,
    pub cooldown_ms: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RebalanceError {
    InvalidShardCount,
    NoActiveNodes,
    DuplicateNode(String),
    MissingShard(u32),
    DuplicateShard(u32),
    UnknownOwner { shard_id: u32, owner: String },
}

impl fmt::Display for RebalanceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidShardCount => write!(f, "invalid shard count"),
            Self::NoActiveNodes => write!(f, "no active nodes"),
            Self::DuplicateNode(node) => write!(f, "duplicate active node {node}"),
            Self::MissingShard(shard) => write!(f, "missing shard {shard}"),
            Self::DuplicateShard(shard) => write!(f, "duplicate shard {shard}"),
            Self::UnknownOwner { shard_id, owner } => {
                write!(f, "shard {shard_id} has unknown owner {owner}")
            }
        }
    }
}

impl std::error::Error for RebalanceError {}

fn hash_parts(parts: &[&[u8]]) -> u64 {
    let mut hasher = Xxh3::new();
    for (index, part) in parts.iter().enumerate() {
        if index > 0 {
            hasher.update(&[0]);
        }
        hasher.update(part);
    }
    hasher.digest()
}

fn node_capacities(
    nodes: &[String],
    counts: &BTreeMap<String, usize>,
    shard_count: u32,
) -> BTreeMap<String, usize> {
    let n = nodes.len();
    let low = shard_count as usize / n;
    let remainder = shard_count as usize % n;
    let mut ranked = nodes.to_vec();
    ranked.sort_by(|left, right| {
        counts
            .get(right)
            .cmp(&counts.get(left))
            .then_with(|| {
                hash_parts(&[b"cap_tiebreak", right.as_bytes()])
                    .cmp(&hash_parts(&[b"cap_tiebreak", left.as_bytes()]))
            })
            .then_with(|| left.cmp(right))
    });
    let high_nodes = ranked
        .into_iter()
        .take(remainder)
        .collect::<std::collections::BTreeSet<_>>();
    nodes
        .iter()
        .map(|node| (node.clone(), low + usize::from(high_nodes.contains(node))))
        .collect()
}

/// Selects at most one deterministic move from the current ownership view.
///
/// The caller repeats the function after each successful PostgreSQL handoff.
/// This keeps the lease table as the sole coordination state and makes the
/// number of moves equal to the minimum needed to reach the `[floor, ceil]`
/// load interval, provided the caller uses a fresh snapshot for each move.
pub fn plan_next_move(input: &RebalanceInput) -> Result<Option<ShardMove>, RebalanceError> {
    if input.shard_count == 0 || input.shard_count > MAX_SHARD_COUNT {
        return Err(RebalanceError::InvalidShardCount);
    }
    if input.active_nodes.is_empty() {
        return Err(RebalanceError::NoActiveNodes);
    }

    let mut nodes = input.active_nodes.clone();
    nodes.sort();
    for pair in nodes.windows(2) {
        if pair[0] == pair[1] {
            return Err(RebalanceError::DuplicateNode(pair[0].clone()));
        }
    }

    let mut by_shard = BTreeMap::new();
    for lease in &input.leases {
        if lease.shard_id >= input.shard_count {
            return Err(RebalanceError::MissingShard(lease.shard_id));
        }
        if by_shard.insert(lease.shard_id, lease).is_some() {
            return Err(RebalanceError::DuplicateShard(lease.shard_id));
        }
        if nodes.binary_search(&lease.owner).is_err() {
            return Err(RebalanceError::UnknownOwner {
                shard_id: lease.shard_id,
                owner: lease.owner.clone(),
            });
        }
    }
    for shard_id in 0..input.shard_count {
        if !by_shard.contains_key(&shard_id) {
            return Err(RebalanceError::MissingShard(shard_id));
        }
    }

    let mut counts = nodes
        .iter()
        .map(|node| (node.clone(), 0usize))
        .collect::<BTreeMap<_, _>>();
    for lease in by_shard.values() {
        *counts.get_mut(&lease.owner).expect("owner validated") += 1;
    }
    let capacities = node_capacities(&nodes, &counts, input.shard_count);
    if counts
        .values()
        .max()
        .copied()
        .unwrap_or(0)
        .saturating_sub(counts.values().min().copied().unwrap_or(0))
        < 2
    {
        return Ok(None);
    }

    let over = nodes
        .iter()
        .filter(|node| counts[*node] > capacities[*node])
        .cloned()
        .collect::<Vec<_>>();
    let under = nodes
        .iter()
        .filter(|node| counts[*node] < capacities[*node])
        .cloned()
        .collect::<Vec<_>>();
    if over.is_empty() || under.is_empty() {
        return Ok(None);
    }

    type MoveScore = (usize, usize, i128, u64, std::cmp::Reverse<u32>, String);
    let mut best: Option<(ShardMove, MoveScore)> = None;
    for source in &over {
        for destination in &under {
            for lease in by_shard.values().filter(|lease| lease.owner == *source) {
                if input.now_ms.saturating_sub(lease.acquired_at_ms) < input.cooldown_ms {
                    continue;
                }
                let source_score =
                    hash_parts(&[b"shard", &lease.shard_id.to_le_bytes(), source.as_bytes()]);
                let destination_score = hash_parts(&[
                    b"shard",
                    &lease.shard_id.to_le_bytes(),
                    destination.as_bytes(),
                ]);
                let key = (
                    counts[source] - capacities[source],
                    capacities[destination] - counts[destination],
                    i128::from(destination_score) - i128::from(source_score),
                    destination_score,
                    std::cmp::Reverse(lease.shard_id),
                    destination.clone(),
                );
                let candidate = ShardMove {
                    shard_id: lease.shard_id,
                    source: source.clone(),
                    destination: destination.clone(),
                };
                if best
                    .as_ref()
                    .is_none_or(|(_, best_key)| key.cmp(best_key) == Ordering::Greater)
                {
                    best = Some((candidate, key));
                }
            }
        }
    }
    Ok(best.map(|(move_, _)| move_))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn namespace_routing_is_stable_and_bounded() {
        let expected = shard_of("tenant-a", 16);
        assert_eq!(expected, shard_of("tenant-a", 16));
        for count in [1, 2, 16, 64, 1024] {
            assert!(shard_of("tenant-a", count) < count);
        }
    }

    #[test]
    fn lease_ids_round_trip_optional_prefix() {
        let encoded = encode_lease_id(15, "550e8400-e29b-41d4-a716-446655440000");
        assert_eq!(parse_lease_shard_prefix(&encoded), Some(15));
        assert_eq!(
            parse_lease_shard_prefix("550e8400-e29b-41d4-a716-446655440000"),
            None
        );
        assert_eq!(parse_lease_shard_prefix("szzzz-not-a-uuid"), None);
        assert_eq!(parse_lease_shard_prefix("s+001-uuid"), None);
        assert_eq!(parse_lease_shard_prefix("s0001-"), None);
    }

    fn input(counts: &[(&str, usize)], cooldown_ms: u64) -> RebalanceInput {
        let mut leases = Vec::new();
        let mut shard_id = 0;
        for (owner, count) in counts {
            for _ in 0..*count {
                leases.push(ShardLeaseOwner {
                    shard_id,
                    owner: (*owner).to_string(),
                    acquired_at_ms: 0,
                });
                shard_id += 1;
            }
        }
        RebalanceInput {
            shard_count: shard_id,
            active_nodes: counts.iter().map(|(node, _)| (*node).to_string()).collect(),
            leases,
            now_ms: 1_000,
            cooldown_ms,
        }
    }

    #[test]
    fn planner_moves_only_one_shard_and_respects_cooldown() {
        let blocked = input(&[("a", 4), ("b", 0), ("c", 0)], 2_000);
        assert_eq!(plan_next_move(&blocked).unwrap(), None);
        let move_ = plan_next_move(&input(&[("a", 4), ("b", 0), ("c", 0)], 0))
            .unwrap()
            .expect("an overfull node must move a shard");
        assert_eq!(move_.source, "a");
        assert!(matches!(move_.destination.as_str(), "b" | "c"));
    }

    #[test]
    fn streaming_hash_parts_matches_oneshot_xxh3_64() {
        let large = vec![b'x'; 2048];
        let cases: &[&[&[u8]]] = &[
            &[],
            &[b""],
            &[b"cap_tiebreak", b"node-a"],
            &[b"shard", &7u32.to_le_bytes(), b"node-west-1"],
            &[b"a", b"", b"b", &large],
        ];
        for parts in cases {
            let mut expected = Vec::new();
            for (index, part) in parts.iter().enumerate() {
                if index > 0 {
                    expected.push(0);
                }
                expected.extend_from_slice(part);
            }
            assert_eq!(hash_parts(parts), xxh3_64(&expected));
        }
    }

    #[test]
    fn planner_reaches_floor_ceil_with_minimum_moves() {
        let mut state = input(&[("a", 8), ("b", 8), ("c", 0)], 0);
        let mut moves = 0;
        while let Some(move_) = plan_next_move(&state).unwrap() {
            let lease = state
                .leases
                .iter_mut()
                .find(|lease| lease.shard_id == move_.shard_id)
                .unwrap();
            assert_eq!(lease.owner, move_.source);
            lease.owner = move_.destination;
            moves += 1;
        }
        let mut counts = BTreeMap::new();
        for lease in state.leases {
            *counts.entry(lease.owner).or_insert(0) += 1;
        }
        assert_eq!(moves, 5);
        assert_eq!(counts.values().max(), Some(&6));
        assert_eq!(counts.values().min(), Some(&5));
    }
}
