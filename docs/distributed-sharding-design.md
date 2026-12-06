# Anyserve 分布式高可用与水平扩展技术方案（工程定稿草案）

> **文档状态**：Round 1–4 收敛方案已落地，并通过 workspace、PostgreSQL、Redis、NATS 和多进程 Chaos 验证。
> **适用对象**：负责实现与验收 Anyserve 多主分片及无状态网关的工程团队。

<p align="center">
  <img src="https://github.com/anyserve/anyserve/releases/download/media-v0.8/ha-sharding-3d.webp" alt="AnyServe 3D multi-shard HA and stateless gateway topology" width="100%" />
</p>

---

## 1. 已拍板的范围、非目标与关键不变量

### 1.1 Stage 1（MVP）锁定范围
- **虚拟分片多主调度**：固定虚拟分片数 `S`（单机默认 `S = 1`，多主 HA 推荐 `S = 16` 或 `64`，上限 `1024`），固化于 `cluster_config`。
- **分片键锁死为 `namespace`**：`shard_id = (xxhash3_64(namespace.as_bytes()) % S as u64) as u32`（`1 Namespace → 1 Virtual Shard`）。
- **单 PostgreSQL 主库作为唯一持久真相与 Fencing 裁决者**（可选挂载 Read Replica 仅用于冷历史查询与 Console 分析，严禁承接租约、写入、恢复与幂等检查）。
- **零外部中间件必选依赖**：MVP 默认不依赖 Redis/Valkey 或 NATS；PR 1 通过控制面 1-Hop 内部转发实现零改 SDK 多主接入，PR 2 引入无状态 `anyserve gateway` 与进程内本地 `Watch` 合并扇出；外部 `EventRelay` 为 PR 3 可选插件。
- **零 gRPC/Proto 破坏性变更**：现有 `execution.proto`（v2）保持完全兼容。

### 1.2 明确非目标（Stage 2+ 扩展，禁止挤入 MVP）
- ❌ **单 Namespace 热接口分区**（按 `interface`/`concurrency_key`/`job_id` 拆分）：受限于现有 `GetJob`/`Watch`/`Cancel` 无路由键、跨分区 `Submit(job_id)` 幂等冲突、以及多接口 Worker 共享 `total_capacity`（`execution.proto:97-104`）超卖风险，延后至协议 v3 演进。
- ❌ **跨物理 PostgreSQL 实例分库（Shared-Nothing Storage）**：MVP 在代码抽象层将 `ShardJournalHandle(shard_id)` 与底层 `PgPool` 解耦预留接口，但暂不实现跨库查询与分布式配置同步。
- ❌ **跨 Namespace 前缀强一致全局配额**（`TenantQuotas.prefix_overrides`）：`per-namespace` 配额保持单分片强一致；跨命名空间前缀限额（`machine.rs:384-391`）与进程级 `max_pending_jobs`/`ByteBudget` 明确降级为单节点局部限额，不引入分布式事务或中心配额服。
- ❌ **在线不停写扩缩 `S`（Online Resharding）**：修改 `S` 通过离线维护窗口命令 `anyserve db reshard` 完成。

### 1.3 五条不可违背的核心不变量
1. **Durable 写绝对单主（Asynchronous Safety）**：同一 `shard_id` 的一切 PG 持久写（`Accept`/`AttemptStart`/`Terminal`/`Purge`/`WorkerUpsert`）均在单语句 CTE 中以 `scheduler_lease(shard_id)` `FOR KEY SHARE` + `(holder_id, generation, expires_at > clock_timestamp())` 原子护卫；任何时刻至多 1 个 `generation` 能向 PG 提交成功。
2. **严禁跨分片合批写事务**：多 Shard 共享节点级 PG 连接池，但事务严格按 `shard_id` 独立提交，避免 Shard A 被 Fence 或超时连坐回滚 Shard B。
3. **优雅交接零人为双主（Local Fence-Before-Release）**：旧主在 PG 释放租约之前，必须先完成注销续租、本地 `LeaseDeadline` 立即失效、置 `leader_active = false`、断开会话/中断 `JobLog` 并刷空已入队写批次。
4. **`Watch` 绝不撒谎（Zero-Lying Stream）**：`after_sequence > 0` 代表要求无静默空洞的连续流；服务端/网关只要无法证明 `(after_sequence, next_event)` 无丢失，必须返回 `CursorExpired`（`Code::OutOfRange`），绝不静默跳过中间帧或跨代伪造 `Accepted`。
5. **非认证字段绝不驱动跨分片路由**：`lease_id` 前缀与外部传入的 `x-anyserve-expected-gen` 均属不可信输入，路由永远以鉴权后的 `Principal.namespace` 为权威。

---

## 2. Stage 1 拓扑、路由、Lease/Fencing、Worker/Attempt 与 Watch/Invoke 语义

### 2.1 拓扑与端到端请求路由

```text
[PR 1 模式: 无独立 Gateway]  Clients / Workers ─► L4 LB VIP ─► 任意 Control Plane Node
                                                                  ├─ 本地命中 shard_id ─► 0 跳执行
                                                                  └─ 非本地 shard_id ──► 1-Hop 内部 L7 透传 (ShardProxy) ─► 目标 Shard Leader
[PR 2 模式: 独立无状态网关]  Clients / Workers ─► Stateless Gateways (×M, 复用同一 ShardProxy) ─► 目标 Shard Leader (控制面切 --peer-routing=redirect)
```

- **路由计算**：入口鉴权层验签 `asv1.*` / API Key（或开发无鉴权模式读 `x-anyserve-namespace`）→ 提取权威 `Principal.namespace` → 计算 `auth_shard = shard_of(principal.namespace, S)`。
- **路由表缓存**：节点与 Gateway 均维护本地 `ShardRouteTable: shard_id → (holder_id, advertise_endpoint, generation)`，每 `500ms` 从 PG `scheduler_lease` 刷新，**强制 `generation` 单调不回退**；权威的代际值来自路由表刷新，错误响应当前只携带 `x-anyserve-error` 与可用的 `x-anyserve-leader`。
- **防环与防 SSRF**：
  - 公网接入端口强制剥离外部自带的 `x-anyserve-hop`、`x-anyserve-expected-gen`；
  - PR 1 内部转发走专用 `--peer-advertise-endpoint`（mTLS 或集群内部共享密钥认证），仅允许转发至当前 `cluster_nodes` / `scheduler_lease` 注册地址；携带 `x-anyserve-hop: 1`，目标节点若仍非 Leader **严禁二跳**，直接返回 `not-leader`；
  - 新版 SDK 若启用客户端直连跳转，仅允许跳往初始 `endpoints` 白名单内的地址，防止 Bearer Token 泄露。

### 2.2 Lease / Fencing 机制与跨平台时钟修正

- **PostgreSQL 锁矩阵（限定 `WHERE shard_id = $s`，分片间零锁冲突）**：
  - **Acquire**：`SELECT ... FROM scheduler_lease WHERE shard_id = $s FOR UPDATE` → 校验 `expires_at <= clock_timestamp() AND (handoff_target IS NULL OR handoff_target = $self OR handoff_until <= clock_timestamp())` → `UPDATE ... SET holder_id = $self, generation = generation + 1, expires_at = clock_timestamp() + $lease_ms, acquired_at = clock_timestamp(), handoff_target = NULL, handoff_until = NULL`。
  - **Fenced Write / Purge**：CTE 锁定 `scheduler_lease WHERE shard_id = $s AND holder_id = $self AND generation = $g AND expires_at > clock_timestamp() FOR KEY SHARE`，且所有 `jobs`/`workers` 写语句均加 `AND shard_id = $s`。
  - **节点级单 SQL 批量续租（`BatchLeaseRenewer`）**：每节点 1 条专用续租任务 + 共享 `lease_pool(max=2)`，每 `3s` 用单条 `UPDATE scheduler_lease ... FROM UNNEST(shard_ids, gens) ... WHERE holder_id = $self AND expires_at > clock_timestamp() RETURNING shard_id` 续租全部持有分片。`RETURNING` 中缺失的分片立即单独触发 `mark_lease_lost`，**零影响同节点其他健康分片**。
  - **恢复与激活前双确认**：先注册进 `BatchLeaseRenewer` 防止恢复期超时 → `REPEATABLE READ READ ONLY` 加载 `WHERE shard_id = $s` 快照 → 双检本地 `LeaseDeadline` 未过期且远程 PG 租约仍有效 → 激活 `ShardRuntime`。
- **本地单调时钟与跨平台修正（纠正 Round 3 仅提 `CLOCK_BOOTTIME` 的疏漏）**：
  - **Linux (`#[cfg(target_os = "linux")]`)**：`LeaseDeadline` 使用 `clock_gettime(CLOCK_BOOTTIME)`（单调且计入 VM suspend / hypervisor pause 时间，修补 `CLOCK_MONOTONIC` 在暂停期间停走的漏洞）。
  - **macOS (`#[cfg(target_os = "macos")]`)**：使用 `clock_gettime(CLOCK_MONOTONIC)`（Darwin 上底层为 `mach_continuous_time`，计入系统休眠；Rust `std::time::Instant` 用 `CLOCK_UPTIME_RAW` 不计休眠）。
  - **Windows (`#[cfg(target_os = "windows")]`)**：使用 `GetTickCount64`（计入系统休眠，而非忽略休眠的 `QueryUnbiasedInterruptTime`）。
  - **所有平台统一兜底**：附带 `SystemTime` 墙钟大跳变检测（若相对上次记录墙钟前跳超过 `effective_lease` 即保守自熔断）。
  - **诚实安全边界**：任何本地时钟都无法彻底消除极端时钟漂移，因此**不经过 PG 的纯内存路径（Ephemeral `Invoke` / 内存热读 `GetJob`）仅保证租约时间界内的弱线性化**；绝对异步安全仅由 PG `FOR KEY SHARE` 对 Durable 写提供。
- **`x-anyserve-expected-gen` 定位**：严格是内部受信任通道的**新鲜度 Hint，绝非安全条件**。控制面收到 `expected_gen > local_gen` 时，绝不直接 `mark_lease_lost`，而是对该分片触发限频（`>= 500ms`/次）PG 租约校验，仅以 PG 返回结果决定是否自熔断。

### 2.3 Worker `Session` / `Attempt` 与 `lease_id` 安全规则
- **路由与快速拒单**：`Worker.Session` 与 `Worker.Attempt` 均强制路由至 `auth_shard = shard_of(principal.namespace, S)`。
- **`lease_id` 格式 `s{shard_id:04x}-{uuid_v4}`**：
  - 若匹配 `^s([0-9a-f]{4})-([0-9a-f-]{36})$` 且 `prefix_shard != auth_shard`（或越界 `>= S`）→ **入口/Gateway 直接返回 `AttemptFinished(FENCED)`，零后端/PG 穿透**；
  - 无前缀旧格式 UUID（升级兼容期）→ 直接按 `auth_shard` 路由，零误路由。
- **服务端双重隔离**：`open_attempt_in_memory` 校验 `open.generation == st.generation && job.namespace == principal.namespace`；`receipt_on_disk` SQL 强化为 `WHERE winning_lease_id = $1 AND shard_id = $2 AND namespace = $3`，跨租户/未命中统一返回同文案 `FENCED`。

### 2.4 五大操作的一致性、重试边界与 `Watch`/`Invoke` 语义

先将代理/网关遇到的上游错误划分为三类：
- **Class 1（确定未受理）**：TCP/TLS 建连失败（零应用字节发出），或控制面返回 `Code::Unavailable` 且带 `x-anyserve-error: not-leader`（或 `shard-draining`）元数据。
- **Class 2（在途结果未知）**：发帧后 TCP RST / HTTP/2 reset / 超时 / 无 `not-leader` 标记的 `Unavailable`。
- **Class 3（业务/协议错误）**：`InvalidArgument`、`Unauthenticated`、`PermissionDenied`、`NotFound`、`AlreadyExists`、`FailedPrecondition`、`OutOfRange`、`ResourceExhausted`（**永不透明重试**）。

| RPC | 线性化与核心语义 | 网关/内部代理允许透明重试条件（`max=3`，守请求 deadline） | 必须立即返回错误条件 |
|---|---|---|---|
| **`Submit`** | Durable：PG `Accept` `FOR KEY SHARE` 提交后返回；幂等键 `(ns, job_id)` + `spec_hash` + `ConflictPolicy`。Ephemeral：内存线性化。 | • 任意 Submit 遇 **Class 1**；<br>• 显式 `job_id` + `UseExisting` 遇 **Class 1 或 Class 2**。 | • 空 `job_id` 遇 **Class 2**（防双单，且禁止代理私自填充 `job_id`）；<br>• 显式 `job_id` + `Fail` 遇 **Class 2**（防误报 `AlreadyExists`）；<br>• 一切 Class 3。 |
| **`GetJob` / `ListJobs`** | 热查 Shard 内存或冷查 PG（冷历史可走 Read Replica）。 | **Class 1 和 Class 2**。 | Class 3。 |
| **`Cancel`** | `cancel_in` 天然幂等；Durable 经 PG 终态提交后返回。 | **Class 1 和 Class 2**。 | Class 3（Ephemeral 崩溃后返回 `NotFound` 原样透传）。 |
| **`Watch`** | `sequence = (gen << 32) + idx`。PR 2 单网关本地合并 `<= 1` 条上游流（`M` 网关承接 `W` 订阅者，控制面总上游流 `<= M`）；静默/断链周期回查 PG 终态防挂起。 | • 首包前：**Class 1 和 Class 2**；<br>• 首包后：仅当重连回**同一 `gen`** 且 `seq == last_sent + 1` 严格连续时无缝续接。 | • 首包后换代、Relay 跳号/裁剪、或 PG 已终态但无法证明 `(last_sent, terminal)` 无丢帧 → **必须返回 `CursorExpired`**（绝不撒谎；`ExecutionClient::result()` 遇 `CursorExpired` 自动调 `GetJob(include_outputs=true)` 收敛）；<br>• `after_sequence == 0` 且尚未吐过事件时允许直接下发 PG 终态。 |
| **`Invoke`** | 强制 `Ephemeral` + **At-Most-Once**；严禁走 Redis/NATS，直连透传保留 `JobLog.primary` 逐帧反压；下游断连毫秒级 RST 上游触发 `CancelOnDrop`。 | 仅限读入首帧 `InvokeStart`、未传任何 `InputChunk`、未收任何上游事件前遭遇 **Class 1**。 | `InvokeStart` 发出后遇 **Class 2**、已开始传 `InputChunk`、或已下发任意 `ExecutionEvent`（含 `Accepted`）→ **立即报错绝不重试**。 |
| **`Worker.Session`** | 强状态控制流（`generation`/`Credit`/`held_lease_ids`）。 | 仅限缓冲首帧 `Hello`、未发 `Welcome` 前遇 **Class 1**。 | 遇 Class 2 或已透传 `Welcome` 后任何断开 → **立即断开**，由 Worker SDK 端到端重握手对账 `resumed_lease_ids`/`Fence`。 |
| **`Worker.Attempt`** | 幂等回执（`jobs_winner` + `outcome_digest` → `terminal_replay` 返回 `COMMITTED`/`REJECTED`/`FENCED`）。 | 首帧 `AttemptOpen` 尚未透传 `AttemptOpened` 前：**Class 1 和 Class 2**。 | 已透传 `AttemptOpened` 或开始传帧/结果后任何断开 → **立即断开**，由 `AttemptClient` 重新发起流。 |

---

## 3. 增量最小迁移 Rebalancer 精确定义与前提

### 3.1 算法定义（取代 Round 2 从头两阶段 HRW）
每台控制面节点在单次 `REPEATABLE READ READ ONLY` 快照中读取活跃节点 `A`（`cluster_nodes` 中 `state = 'active' AND last_heartbeat_at > now() - T_node_dead`，按 `node_id` 升序）与全部分片 `scheduler_lease(0..S)`，执行确定性函数 `plan_next_move(S, A, leases, now)`：

1. **前置门控**：若存在未归属/过期分片（Failover 进行中）、或存在 `handoff_until > clock_timestamp()`、或 `A` 连续稳定时长 `< T_stable`（20s）→ 返回 `None`。
2. **粘性最优配额 `cap[n]`**：令 $L = \lfloor S/N \rfloor,\; r = S \bmod N,\; H = L + \mathbb{1}_{r>0}$。按 `(-owned[n], -h64("cap_tiebreak", n), n)` 排序 `A`，前 $r$ 个获 `cap[n] = H`，其余获 `cap[n] = L`。
3. **死区检查**：若 `max(owned) - min(owned) < 2` 返回 `None`。否则令 `over = {n : owned[n] > cap[n]}`、`under = {n : owned[n] < cap[n]}`；由排序粘性保证 **任意 `(src ∈ over, dst ∈ under)` 恒满足 `owned[src] - owned[dst] >= 2`**，势能函数 $\Phi = \sum \text{owned}[n]^2$ 每步严格下降 $\Delta \Phi \le -2$，**数学上杜绝环路与 Ping-Pong**。
4. **HRW 亲和选片**：遍历所有 `(src ∈ over, dst ∈ under)` 及 `src` 上已过冷却期（`now - acquired_at >= T_cooldown`）的分片 `s`，选最大化 6 元键的唯一 `(s, src, dst)`：
   ```text
   (owned[src] - cap[src], cap[dst] - owned[dst], (h64(s, dst) as i128) - (h64(s, src) as i128), h64(s, dst), -(s as i64), dst)
   ```
5. **串行执行 6 步优雅交接（仅 `src == self` 执行）**：
   - ① `begin_drain()` 拒新流量并向 Worker 发 `Drain`；② 等最多 `drain_grace`（5s）；③ 从 `BatchLeaseRenewer` 注销该分片并等待在途续租返回 → 本地自熔断（`LeaseDeadline::expire_now()`、`leader_active = false`、断会话、`JobLog::abort()`）；④ flush 已入队最后批次 `JournalOp`；⑤ PG 提交移交 SQL（要求 `AND NOT EXISTS (SELECT 1 FROM scheduler_lease WHERE handoff_until > clock_timestamp())` 保证全局并发 `= 1`，设 `expires_at = clock_timestamp() - interval '1 millisecond'`, `handoff_target = $dst`, `handoff_until = clock_timestamp() + interval '4 seconds'`）；⑥ 卸载本地对象。

### 3.2 迁移数精确前提与边界修正（纠正 Round 3 缩容零搅动无条件表述）
- **通用最优性定理（无条件成立）**：给定 Failover 结束后的任意当前分布 `owned`，主动再平衡阶段执行的总迁移数**严格等于信息论下界** $M_{\min} = \max(E_H, D_L)$（5,000 组随机压力测试 100% 匹配；`S=64` 均衡扩容时 `3→4` 为精确 `16`、`5→6` 为精确 `10`）。
- **单节点崩溃缩容健康分片零搅动（`healthy_churn == 0`）的严格前提**：
  - 仅在同时满足以下两条前提时严格成立：
    1. **崩溃前集群已处于均衡态**（$\forall n,\; \text{owned}[n] \le \lceil S/N_{\text{old}} \rceil \le \lceil S/(N_{\text{old}}-1) \rceil$，即 $E_H = 0$）；
    2. **Failover 抢占实施配额上限**：存活节点抢占过期分片时，在过期后前 `failover_quota_grace`（`2s`）内严格要求 `owned[self] < cap_failover`（不超过 $\lceil S/N_{\text{surviving}} \rceil$），按 `h64(s, self)` 排名加 `rank * 150ms` 退避；仅当分片过期超 `2s` 仍无人领取（表明其他节点慢/异常）才放开超额兜底抢占。
  - **若前提不满足**（崩溃前本就不均衡，或快节点兜底超额抢占了死分片）：`healthy_churn` 不保证为 `0`；但算法仍保证后续纠偏迁移数精确等于最小下界 $\max(E_H, D_L)$ 且零 Ping-Pong。

### 3.3 推荐默认参数
`lease_duration = 10s` | `renew_interval = 3s` | `lease_safety_margin = 1s` | `handoff_grace = 4s` | `drain_grace = 5s` | `failover_quota_grace = 2s` | `node_heartbeat = 2s` | `T_node_dead = 15s` | `T_stable = 20s` | `imbalance_deadband = 2` | `T_cooldown = 120s` | `max_concurrent_handoffs = 1`（提供 `--disable-auto-rebalance` 开关）。

---

## 4. Schema v5 → v6、Cluster Settings CAS 与 `S = 1 → 16` 迁移及回滚规范

### 4.1 `cluster_settings` CAS 精确修正（纠正 Round 2/3 空表与 `DELETE` ABA 漏洞）
核对现有代码（`schema.sql:69-73`、`handlers.rs:516-559`）：v5 的 `cluster_settings` 初始为空表，`reset_settings` 直接 `DELETE` 行，且 `handlers.rs` 先改内存后落库。多主下直接做 `UPDATE ... WHERE version = $expected` 会命中 0 行并在 reset 后触发版本回退（ABA）。**修正契约如下**：
1. **永久单行 + 可空 JSON + 严格单调 `version`**：
   ```sql
   CREATE TABLE IF NOT EXISTS cluster_settings (
       id SMALLINT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
       settings_json TEXT, -- NULL 表示未覆盖，使用基线默认配置
       version BIGINT NOT NULL DEFAULT 1,
       updated_at_ms BIGINT NOT NULL DEFAULT 0
   );
   INSERT INTO cluster_settings (id, settings_json, version, updated_at_ms)
   VALUES (1, NULL, 1, 0) ON CONFLICT (id) DO NOTHING;
   ```
2. **禁止 `DELETE`**：`update_settings` 与 `reset_settings` 均执行 `UPDATE cluster_settings SET settings_json = $1 /* 或 NULL */, version = version + 1, updated_at_ms = $2 WHERE id = 1 AND version = $expected RETURNING version`。
3. **先落库后生效 + API 暴露版本**：`SettingsResponse` 暴露 `version: u64`，修改/重置接口接受 `expected_version`（或 HTTP `If-Match`），CAS 失败返回 `409 Conflict` 且**绝不污染内存**；仅 CAS 成功后更新本地内存；所有控制面节点每 `2s` 轮询（有 PR 3 Relay 时即时广播）刷新 `cluster_settings`，仅采纳 `row.version > local_version`。

### 4.2 v5 → v6 原地升级与防旧二进制误写
- **迁移流程**（持 schema advisory lock 单事务完成，`S` 固化为 `1`，零表重写）：
  1. 创建 `cluster_config`（插入 `shard_count = 1, resharding_state = 'ready'`）与 `cluster_nodes`；
  2. `scheduler_lease`：删 `CHECK (id = 1)` 与 `DEFAULT 1`，`RENAME COLUMN id TO shard_id` 改 `INT`，新增 `acquired_at`/`handoff_target`/`handoff_until`，并将 `shard_id = 1` 迁为 `shard_id = 0`、`generation = generation + 1`、`expires_at = clock_timestamp() - 1ms`；
  3. `jobs` / `workers`：`ADD COLUMN IF NOT EXISTS shard_id INT NOT NULL DEFAULT 0`（PG 11+ 纯元数据操作；**`jobs.job_id` 主键与 `objects` FK `ON DELETE CASCADE` 零修改**）；新建分片局部索引 `jobs_shard_recovery`/`jobs_shard_retention`/`workers_shard`，删除旧冗余索引 `jobs_recovery`/`jobs_retention`；
  4. `cluster_settings`：`ALTER COLUMN settings_json DROP NOT NULL`，`ADD COLUMN version BIGINT NOT NULL DEFAULT 1`，补齐永久 `id = 1` 行；
  5. `INSERT INTO cluster_schema VALUES (6)`。
- **双层物理阻断旧 v5 二进制**：(a) 新起 v5 进程在 `ensure_schema_v5` 读到 `version = 6 != 5` 直接 `bail!`；(b) 迁移时仍在运行的 v5 进程因 `scheduler_lease.id` 列已更名，下一条写/续租 SQL 立刻收到 PG `SQLSTATE 42703: column "id" does not exist` 并自熔断，**物理零可能误写**。

### 4.3 `S = 1 → 16` 离线重分片（`anyserve db reshard --shards 16`）与停写/回滚条件
- **强制停写前置条件**：运维先停止全部控制面节点（`SIGTERM` 排空）；工具校验无未过期租约（否则拒绝执行，除非显式 `--force-fence`），随即置 `cluster_config.resharding_state = 'resharding'` 并将 `scheduler_lease` 设为哨兵 `holder_id = '__resharding__'`, `generation = generation + 1`, `expires_at = now() + 1h` 封死任何漏停进程。
- **幂等分批回填与代际连续**：按 `DISTINCT namespace` 在 Rust 计算 `shard_of(ns, 16)`，按 `job_id` 游标每批 `5,000` 行小事务回填 `jobs.shard_id` 及 `workers.shard_id`（崩溃重跑断点续传）；核对零错行后读取 `max_gen = MAX(generation)`，单事务重建 `0..15` 租约行（**初始 `generation = max_gen + 1`，防历史 Worker 代际碰撞**）、清空 `cluster_nodes`、置 `shard_count = 16, resharding_state = 'ready'`。
- **回滚策略（显式边界）**：
  - **v5 → v6 升级前**：标准 PG 逻辑/快照备份；若 v6 上线后需回滚回 v5（仅限 `S = 1` 且未执行 `reshard`）：停全部 v6 节点 → 执行可逆降级 SQL（重命名 `shard_id → id SMALLINT`、`shard_id=0 → id=1`、恢复 `CHECK (id=1)`、删 `cluster_schema` 中 `6` 及 v6 新增列/表）；
  - **`S = 1 → 16` 重分片中途失败**：无需回滚，修复故障后重跑 `anyserve db reshard --shards 16` 幂等完成，或运行 `anyserve db reshard --shards 1` 幂等回退至 `S = 1` 后再启动；
  - **已运行多主 `S = 16` 后不可热降回 v5**：需停写执行 `anyserve db reshard --shards 1` 再按上条降级。

---

## 5. PR 1 / PR 2 / PR 3 实现顺序、代码模块与故障注入验收

### PR 1：Schema v6 多主引擎 + 1-Hop 内部转发 + 增量 Rebalancer
- **模块**：`postgres/{schema_v6.sql, mod.rs}`（节点级 `PgClusterStore`、`BatchLeaseRenewer`、`ShardJournalHandle`、CAS `cluster_settings`）、`journal.rs`（跨平台 suspend-aware `LeaseDeadline` + 墙钟跳变守卫）、`runtime/{shard_manager.rs, rebalancer.rs, machine.rs, mod.rs, worker.rs}`（`s{shard:04x}-` `lease_id`、`replayed_events` 修正）、`anyserve-router` 共享代理模块（PR 1 挂于控制面，PR 2 复用于 Gateway）、`cli/{serve.rs, db.rs, doctor.rs}`。
- **故障注入验收**：
  1. **Rebalancer 属性与仿真**：5,000 组随机分布验证 `actual_moves == max(E_H, D_L)`、$\Delta\Phi \le -2$；均衡态配额上限单点宕机验证 `healthy_churn == 0`；10s 周期节点闪烁 5 轮验证主动迁移 `== 0`。
  2. **多主并行与单分片隔离（真实 PG）**：3 节点 + `S = 16`、`pg_locks` 跨分片行锁等待 `== 0`、Ephemeral 1→3 节点吞吐扩展比 `>= 2.2x`；抢占 Shard 3 仅熔断 Shard 3，同节点其余分片零报错。
  3. **Fencing & 优雅交接**：延迟旧主 `BATCH_WRITE_SQL` 至新主 `FOR UPDATE` 后放行 → 100% `CommitOutcome::Fenced`；6 步优雅交接期间并发第三方抢占验证 4s 退让与本地先熔断，基准队列（`queued <= 1,000`, PG RTT `< 2ms`）下 **P99 交接黑洞 `<= 1.5s`**。
  4. **v5→v6 & `reshard` 防误写**：在旧 v5 进程存活时执行迁移，断言旧进程下一条写立刻收到 `SQLSTATE 42703` 自熔断零脏写；`reshard` 中途 `SIGKILL` 后重跑幂等完成且新分片 `generation == max_gen + 1`；并发 `cluster_settings` 修改验证 `409 Conflict` 且内存零脏写。
  5. **1-Hop 内部转发与 `AttemptOpen` 安全**：原版未改动的 Rust/Python SDK 连单 L4 VIP 跑通跨分片 `Submit`/`Invoke`/`Watch`/`Session`/`Attempt`；恶意 Worker 持 `tenant-a` Token 发 `s0007-...` 直接在入口被 `FENCED` 且目标分片计数器 `== 0`。

### PR 2：无状态网关 `anyserve gateway` + 精确重试矩阵 + 本地 Watch 合并 + 冷读分离
- **模块**：`crates/anyserve-gateway/`（复用 PR 1 `anyserve-router`、`RouteTable`、`WatchFanoutHub`、Console 冷读走 Read Replica + 热态并行聚合）、`anyserve-cli` 新增 `gateway` 子命令、`anyserve-client` & `clients/python` 补全 `ExecutionClient::result()` 的 `CursorExpired → GetJob` 闭环及白名单重定向支持、`deploy/ha/` & `charts/anyserve/`。
- **故障注入验收**：
  1. **7 类 RPC 重试矩阵全覆盖**：2 Gateways + 3 Control Planes + `S = 16`，分别注入 Class 1 与 Class 2 故障，断言零重复建单（空 `job_id`）、零假 `AlreadyExists`（`Fail` 策略）、零双次 `Invoke`、客户端断开 `< 500ms` 触发 Worker `Cancel`、跨代 `Attempt` 准确 `COMMITTED`。
  2. **PG Commit 后崩溃防 `Watch` 挂起**：`Terminal` 提交后立刻 `SIGKILL` Shard Leader，断言 `after_sequence > 0` 在探测窗口内收到 `CursorExpired`（不撒谎、不挂起），`ExecutionClient::result()` 100% 拿到正确结果。
  3. **本地 `Watch` 扇出与冷读分离**：单网关 100 并发 `Watch` 同作业断言控制面上游流 `== 1`；Console 历史查询与分析 100% 命中 PG Read Replica。

### PR 3（可选扩展）：可插拔 `EventRelay`（Redis/Valkey 优先）+ 生产可观测性与 Chaos 套件
- **模块**：`crates/anyserve-core/src/relay/`（`EventRelay` trait、`NoopRelay`、`RedisRelay`）、Gateway 接入（默认仅启用热快照 KV + 控制面路由/Token 撤销广播；`--relay-watch-stream=true` 时才启用**统一单通道有界完整事件流**，严禁“生命周期走 Relay、Output 走直连”双通道分裂）、Prometheus 分片指标与 `anyserve doctor` 拓扑巡检。
- **故障注入验收**：
  1. **Relay 全宕无感降级**：满载压测 `SIGKILL` Redis，`Submit`/`Assign`/`Finish`/`Invoke` 成功率 100%，`Watch` 自动回退 PR 2 直连或 PG 收敛；
  2. **有界 Stream 裁剪不撒谎**：极小 `MAXLEN` 触发淘汰，断言受影响 `after_sequence > 0` Watcher 100% 收到 `CursorExpired` 零跳号；
  3. **撤销传播 SLA**：Token 撤销后全网关有 Relay `< 200ms`（本地内网基准）、无 Relay 轮询兜底 `< 2s` 拒单；
  4. **15 分钟端到端 Chaos**：随机杀控制面、PG 丢包、重启 Redis、扩缩容，结束核对：**零双赢家（`jobs_winner`）、零丢失已确认 Durable 作业、零永久挂起 `Watch`、零孤儿 `Invoke`、零 Rebalance Ping-Pong**。

---

## 6. 现状对照：已实现能力与未完成边界

> 当前工作区已经包含 PR1 的核心分片实现。未完成的能力仍需保持明确边界，对外文档在对应 PR 合入并通过验收前不得宣称已支持。

| 能力 | 状态 | 证据或边界 |
|---|---|---|
| 稳定 namespace 分片函数、lease ID 前缀与增量最小迁移 planner | 已实现 | `crates/anyserve-core/src/sharding.rs`，含稳定性、冷却期和最小迁移单测。 |
| PostgreSQL v5→v6 分片表结构、分片写入/恢复/续租/Fencing | 已实现 | `crates/anyserve-core/src/postgres/mod.rs`，真实 PostgreSQL v6 双分片隔离、并发冷启动、停写回填和恢复测试通过。进程内 shard journals 共享三类 PostgreSQL 连接池。 |
| 多 Runtime namespace 路由与 gRPC/HTTP/WS Worker/Client 分片选择 | 已实现 | `crates/anyserve-core/src/router.rs`、`client_service.rs`、`worker_service.rs`、`http_ws_service.rs`。 |
| CLI `--shards` 与单分片失租重建 | 已实现 | `serve_runtime.rs`，手动注入租约代际后仅重建目标 shard，其他 shard 保持原 owner。 |
| `lease_id` 前缀校验、`not-leader` 元数据 | 已实现 | 认证 namespace 是路由权威，跨 shard 前缀在 Attempt 入口返回 `FENCED`。 |
| suspend-aware `LeaseDeadline` | 已实现 | Linux 使用 `CLOCK_BOOTTIME`，其他平台保留单调时钟回退。 |
| 完整 1-Hop 内部转发、自动 cluster_nodes 再平衡 | 已实现 | advertise endpoint heartbeat、bounded-load planner、handoff_target 交接和 unary/Watch/Invoke/Worker peer forwarding 均已接入，2/0→1/1 真实 PG 迁移已验证。 |
| `cluster_settings` 版本 CAS、在线 `reshard` 命令 | 已实现 | `anyserve db reshard --shards COUNT`、generation 单调、namespace 回填、Console `If-Match` CAS 和 Runtime 跨节点刷新均已验证。 |
| 无状态 Gateway、WatchFanoutHub、冷读 Read Replica 分离 | 已实现 | `anyserve gateway` 提供无 Runtime stateless proxy、多 peer retry、本地/Redis WatchFanout、Console operator snapshot 聚合和 PostgreSQL `read_url_env` read pool 分离。 |
| 冷终态 Watch 的 Zero-Lying `CursorExpired` 守卫 | 已实现 | 非零游标无法由持久快照证明连续性时返回 `CursorExpired`。 |
| EventRelay、Redis/Valkey/NATS 插件、跨网关 Watch 收敛 | 已实现 | `relay.rs` 提供 Noop/InMemoryRelay、Redis Streams、Core NATS、bounded JetStream adapters，真实 Redis/NATS integration tests、双 Gateway 业务 Watch、Redis lock/stream 共享和 15 分钟双控制面/双 Gateway/Redis Chaos smoke 均已通过。 |
| 单 Namespace 热接口分区、跨物理 PG 实例分库 | 非目标 | 明确属于 Stage 2+。 |
