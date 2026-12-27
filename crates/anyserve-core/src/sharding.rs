//! Deterministic virtual-shard routing and bounded-load rebalancing.

use std::cmp::{Ordering, Reverse};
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

/// Parses the optional shard prefix (`s<4hex>-<rest>`) on lease identifiers.
pub fn parse_lease_shard_prefix(lease_id: &str) -> Option<u32> {
    let bytes = lease_id.as_bytes();
    if bytes.len() <= LEASE_PREFIX_LEN + 1
        || bytes[0] != b's'
        || bytes[LEASE_PREFIX_LEN] != b'-'
        || !bytes[1..LEASE_PREFIX_LEN]
            .iter()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return None;
    }
    u32::from_str_radix(std::str::from_utf8(&bytes[1..LEASE_PREFIX_LEN]).ok()?, 16).ok()
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShardLeaseOwner {
    pub shard_id: u32,
    pub owner: String,
    pub acquired_at_ms: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShardMove {
    pub shard_id: u32,
    pub source: String,
    pub destination: String,
}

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
            Self::InvalidShardCount => f.write_str("invalid shard count"),
            Self::NoActiveNodes => f.write_str("no active nodes"),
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

/// Selects at most one deterministic move from the current ownership view.
pub fn plan_next_move(input: &RebalanceInput) -> Result<Option<ShardMove>, RebalanceError> {
    if input.shard_count == 0 || input.shard_count > MAX_SHARD_COUNT {
        return Err(RebalanceError::InvalidShardCount);
    }
    if input.active_nodes.is_empty() {
        return Err(RebalanceError::NoActiveNodes);
    }

    let mut nodes: Vec<&str> = input.active_nodes.iter().map(String::as_str).collect();
    nodes.sort_unstable();
    for pair in nodes.windows(2) {
        if pair[0] == pair[1] {
            return Err(RebalanceError::DuplicateNode(pair[0].to_owned()));
        }
    }

    let shard_count = input.shard_count as usize;
    let mut seen_shard = vec![false; shard_count];
    let mut owned_by_node: Vec<Vec<&ShardLeaseOwner>> = vec![Vec::new(); nodes.len()];
    for lease in &input.leases {
        let shard = lease.shard_id as usize;
        if shard >= shard_count {
            return Err(RebalanceError::MissingShard(lease.shard_id));
        }
        if std::mem::replace(&mut seen_shard[shard], true) {
            return Err(RebalanceError::DuplicateShard(lease.shard_id));
        }
        let Ok(owner_idx) = nodes.binary_search(&lease.owner.as_str()) else {
            return Err(RebalanceError::UnknownOwner {
                shard_id: lease.shard_id,
                owner: lease.owner.clone(),
            });
        };
        owned_by_node[owner_idx].push(lease);
    }
    if let Some(missing) = seen_shard.iter().position(|seen| !seen) {
        return Err(RebalanceError::MissingShard(missing as u32));
    }

    let counts: Vec<usize> = owned_by_node.iter().map(Vec::len).collect();
    let max_count = counts.iter().copied().max().unwrap_or(0);
    let min_count = counts.iter().copied().min().unwrap_or(0);
    if max_count.saturating_sub(min_count) < 2 {
        return Ok(None);
    }

    let low = shard_count / nodes.len();
    let remainder = shard_count % nodes.len();
    let mut ranked: Vec<(usize, u64)> = nodes
        .iter()
        .enumerate()
        .map(|(i, node)| (i, hash_parts(&[b"cap_tiebreak", node.as_bytes()])))
        .collect();
    ranked.sort_unstable_by(|&(li, lh), &(ri, rh)| {
        counts[ri]
            .cmp(&counts[li])
            .then_with(|| rh.cmp(&lh))
            .then_with(|| nodes[li].cmp(nodes[ri]))
    });
    let mut capacities = vec![low; nodes.len()];
    for &(idx, _) in ranked.iter().take(remainder) {
        capacities[idx] += 1;
    }

    let over: Vec<usize> = (0..nodes.len())
        .filter(|&i| counts[i] > capacities[i])
        .collect();
    let under: Vec<usize> = (0..nodes.len())
        .filter(|&i| counts[i] < capacities[i])
        .collect();
    if over.is_empty() || under.is_empty() {
        return Ok(None);
    }

    type MoveScore<'a> = (usize, usize, i128, u64, Reverse<u32>, &'a str);
    let mut best: Option<(u32, usize, usize, MoveScore<'_>)> = None;
    for &src in &over {
        let src_excess = counts[src] - capacities[src];
        for &lease in &owned_by_node[src] {
            if input.now_ms.saturating_sub(lease.acquired_at_ms) < input.cooldown_ms {
                continue;
            }
            let shard_bytes = lease.shard_id.to_le_bytes();
            let src_score = hash_parts(&[b"shard", &shard_bytes, nodes[src].as_bytes()]);
            for &dst in &under {
                let dst_score = hash_parts(&[b"shard", &shard_bytes, nodes[dst].as_bytes()]);
                let key: MoveScore<'_> = (
                    src_excess,
                    capacities[dst] - counts[dst],
                    i128::from(dst_score) - i128::from(src_score),
                    dst_score,
                    Reverse(lease.shard_id),
                    nodes[dst],
                );
                if best
                    .as_ref()
                    .is_none_or(|(_, _, _, best_key)| key.cmp(best_key) == Ordering::Greater)
                {
                    best = Some((lease.shard_id, src, dst, key));
                }
            }
        }
    }
    Ok(best.map(|(shard_id, src, dst, _)| ShardMove {
        shard_id,
        source: nodes[src].to_owned(),
        destination: nodes[dst].to_owned(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn routing_lease_prefix_and_bounded_rebalance() {
        assert_eq!(shard_of("tenant-a", 16), shard_of("tenant-a", 16));
        assert!(shard_of("tenant-a", MAX_SHARD_COUNT) < MAX_SHARD_COUNT);
        let encoded = encode_lease_id(15, "550e8400-e29b-41d4-a716-446655440000");
        assert_eq!(parse_lease_shard_prefix(&encoded), Some(15));
        assert_eq!(parse_lease_shard_prefix("plain-uuid"), None);
        assert_eq!(parse_lease_shard_prefix("s0001-"), None);

        assert_eq!(
            plan_next_move(&input(&[("a", 4), ("b", 0), ("c", 0)], 2_000)).unwrap(),
            None
        );

        let mut state = input(&[("a", 8), ("b", 8), ("c", 0)], 0);
        let mut moves = 0;
        while let Some(mv) = plan_next_move(&state).unwrap() {
            let lease = state
                .leases
                .iter_mut()
                .find(|l| l.shard_id == mv.shard_id)
                .unwrap();
            assert_eq!(lease.owner, mv.source);
            lease.owner = mv.destination;
            moves += 1;
        }
        assert_eq!(moves, 5);
    }
}
