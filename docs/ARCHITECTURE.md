# DogPaddle 架构设计

DogPaddle 是一个面向 **PostgreSQL 18**、以 **Feldera `dbsp`** 为唯一增量计算引擎的增量物化视图（Streaming Table）扩展。核心底线是**绝对数据正确性**：任意已提交位点 `applied_lsn = L` 下，目标表的多重集结果必须与在 `L` 时刻对原生 SQL 全量重算的结果 **100% 逐行一致**。

本文按**渐进式展开（C4 风格）**组织：先用 5 秒看清主线，再逐层下钻关键机制与源码模块。工程准则见根目录 [`AGENTS.md`](../AGENTS.md)。

---

## 1. 高屋建瓴：5 秒看懂全局

```mermaid
flowchart LR
    A["PG 源表 (WAL)"] --> B["Decoder (解码一次)"]
    B --> C["本地日志 (滚动保存)"]
    C --> D["固定 K 个 Worker (DBSP 算增量)"]
    D --> E["结果表 (原子写回)"]
```

整个系统只有 **4 类后台角色**（加一个不连库的极薄静态 Launcher 负责按 `dogpaddle.enabled` / `dogpaddle.database` 热启停 Supervisor）：

- **Decoder（恒定 1 个）**：独占全库唯一共享复制槽，把 `pgoutput` 仅解码一次并批量 `fsync` 到本地分段日志，随即向 PG 确认位点释放 `pg_wal`。
- **Pool Worker（恒定 K 个）**：按 `view_id % K` 分片托管全部 `active` 视图；每个视图在进程内保有独立 DBSP 引擎、日志游标、Checkpoint 目录与 SPI 事务，单视图故障只卸载自己。
- **Bootstrap Worker（按需 0..M 个短进程）**：专职冷启动/重同步，扫完快照、写好初始 Checkpoint 并置 `active` 后立即退出，不堵稳态增量。
- **Supervisor（动态 1 个，`dogpaddle.enabled=on` 时运行）**：同步共享 Publication、看护上述进程、执行本地日志滚动 GC 与共享槽滞后兜底熔断；关闭 `dogpaddle.enabled` 或切换 `dogpaddle.database` 时排空全部连接。

---

## 2. 核心机制下钻（一图一事）

### 2.1 新视图冷启动与热恢复

新视图加入**不打断**正在运行的 Decoder 与其他视图：

```mermaid
sequenceDiagram
    participant SQL as 用户 SQL
    participant Sup as Supervisor
    participant Boot as Bootstrap 短进程
    participant Pool as Pool Worker (shard)
    SQL->>Sup: create_streaming_table (只写目录 initializing)
    Sup->>Sup: ALTER PUBLICATION 追加源表
    Sup->>Boot: 限流拉起 (<= max_bootstrap_workers)
    Boot->>Boot: 临时槽导快照 C -> 立即删临时槽 -> 初始 DBSP 与 CP
    Boot->>Pool: 原子写目标表 + applied_lsn=C + status=active 后退出
    Pool->>Pool: 下次心跳自动挂载并从本地日志 C 之后微批消费
```

<details>
<summary><b>展开细节：`kill -9` 崩溃后如何热恢复且不重复写表？</b></summary>

1. Pool Worker 重启后读取目录中该视图的 `(checkpoint_lsn, checkpoint_uuid, applied_lsn)`。
2. 从 `<storage_dir>/view_<id>/` 加载 DBSP Checkpoint（状态停在 `checkpoint_lsn`），校验本地日志仍覆盖该位点。
3. 从本地日志读取 `(checkpoint_lsn, applied_lsn]` 区间，**只喂给 DBSP 恢复内部状态并丢弃输出 delta（静默重放）**，绝不重复写入 PG 目标表，也无需回溯 PG WAL。
4. 若本地日志已被滚掉（返回 `Trimmed`）或 Checkpoint 目录损坏/缺失，Pool Worker 仅将该视图置为 `resyncing`，交回 Bootstrap Worker 自动冷启动自愈，同分片其他视图不受影响。

</details>

### 2.2 三段解耦位点不变量与滚动 GC

```mermaid
flowchart LR
    Slot["PG 共享槽 (confirmed_flush_lsn)"]
    Journal["本地日志清单 (journal_manifest + seg_<seq>.dpj)"]
    View["单视图 (checkpoint_lsn <= applied_lsn)"]
    Slot -->|"confirmed_flush <= acked_safe_lsn"| Journal
    Journal -->|"保留 > retained_after_lsn 或按容量滚动"| View
```

- **单一权威清单 `journal_manifest` 与连续段链证明**：本地日志以 `DPJM` + 查表 CRC32 保护的 `journal_manifest`（经 `journal.lock` 互斥锁串行化原子 RMW + `rename`）作为唯一真相源，统一维护 `epoch`、`origin_lsn`、`retained_after_lsn`（严格开区间下界）、`durable_commit_lsn`、`acked_safe_lsn` 与无缺口 `SegmentMeta` 序号链（`seg_<seq:016x>.dpj`，段头携带 `(epoch, seq, prev_seq)` 自证链接）。超大事务按 4 MiB / 16,384 条消息写入未提交 `DPJC` 帧（或未登记的 staging 段），会话无论正常退出还是中途传输错误均无条件回滚未提交块；仅在 `DPJF` 提交帧 `fsync` 并原子提交 `journal_manifest`（推进 `committed_bytes`）后才向读端暴露并 ACK PG。读端严格限制在 `[hdr_end..meta.committed_bytes)` 内读取并以显式 `SegmentStop` 维护段内游标连续性；清单缺失/截断、中间段缺失或任意已提交帧 CRC 损毁均立即检出为 `Corrupt`，Decoder 重连/重启对账失败时递增 `epoch` 并将 `retained_after_lsn` 推进至 `slot.confirmed_flush_lsn`，强制落后视图冷启动自愈、杜绝静默跳数。
- **两层 Publication 因果与完整性栅栏**：`ensure_shared_publication` 自动校验并修复 `publish = 'insert, update, delete, truncate'`、`prqual IS NULL`（无行过滤）与 `prattrs IS NULL`（无列过滤），异常时保持 `PipelineHealth::PubSyncFailed` 阻断新视图 Bootstrap；Bootstrap 在导出冷启动快照 `C` **之前**调用 `verify_tables_published` 严格校验操作标志、无行过滤与无列裁剪（确立 `L_pub < C` 因果序）。
- **共享内存 `SetLatch` 主动唤醒**：Pool Worker PID 注册在 `PgAtomic` 数组中，Decoder 刷盘或目录 `CATALOG_EPOCH` 变更时直接 `SetLatch` 秒级唤醒，空闲保持 `200ms` 低开销等待。
- **本地日志锁串行化两轮 GC（Supervisor 每 ~150ms 触发，仅裁剪 `sealed` 前缀段）**：
  - **Pass 1（正常回收）**：在 `journal.lock` 保护下，若无视图正在冷启动/重同步，仅裁剪 `sealed == true` 且 `last_commit_lsn <= min(active/paused 视图 checkpoint_lsn)` 的前缀段，将 `retained_after_lsn` 推进为被删尾段的 `last_commit_lsn`（保留首段恒满足 `first_commit_lsn > retained_after_lsn`）。
  - **Pass 2（超容量 FIFO 滚动）**：已提交段总字节仍超 `dogpaddle.max_disk_mb` 时，继续按 FIFO 裁剪 `sealed` 前缀段，**先**原子更新 `journal_manifest` **再**删除旧 `.dpj` 文件，绝不触碰活跃尾段或未提交 staging 段；落后视图读到 `Trimmed` 时自动冷启动自愈（**零中心化驱逐逻辑**）。
- **空批次 `applied_lsn` 写节流**：Pool Worker 处理无关表提交时合并空 `applied_lsn` 目录更新（累计 16 批、满 500ms 或追平 `Empty` 时立即落盘），避免写放大且不增加屏障等待延迟。
- **单视图两阶段 Checkpoint 与错峰调度**：写新 CP 到盘 → PG 目录提交 `(checkpoint_lsn, checkpoint_uuid)` → GC 旧 CP；即使目录提交失败，旧 CP 仍完好无损。各视图挂载时按 `view_id` 确定性相位偏移（`tx` 与时间双维度）错开初始 Checkpoint 时机，避免多视图同毫秒齐刷刷写盘。
- **Pool Worker 公平调度与自适应微批**：同分片多视图按 `vruntime_us` 最小优先调度（空闲视图对齐 `min_vruntime`），单步耗时超 `50ms` 自动减半 `read_after` 批上限（最低 `1 tx`），低于 `15ms` 倍增恢复，防止重视图饿死同组轻量视图。
- **Pool Worker 内存主动回收与 OOM 前自保**：每 2s 采样 `/proc/self/statm` 对比 `dogpaddle.max_memory_mb`；达 **90%** 软红线主动触发脏视图 Checkpoint 并调用 `malloc_trim(0)` 归还堆页；回收后仍达 **120%** 硬红线时定向熔断当前分片最重视图（置 `status='error'` 并卸载释放 DBSP 状态），保住 PG 主进程与其他视图。
- **Supervisor 重同步指数退避止损**：对持续失败的 `initializing` / `resyncing` 视图按 `1s → 2s → 4s → 8s → 16s → 30s` 指数退避；连续失败 **5 次** 自动置 `status='error'` 防止死循环扫表雪崩，恢复 `active` 或手动 `refresh_streaming_table()` 立即清零重置。
- **运行态观测与同步屏障（零新表、零额外写事务）**：
  - `dogpaddle.status()` 输出全局 17 列快照（Supervisor/Decoder PID、存活 Pool Worker 数、进程 RSS 总量 vs 内存预算、本地日志字节 vs 磁盘预算、`catalog_epoch`、`journal_flushed_lsn`、含 `paused_views` 在内的各状态视图数与共享槽滞后）；
  - `dogpaddle.view_status` 输出单视图仪表盘字段：状态与冷启动进度（基于共享内存无锁 8 槽 `dogpaddle._bootstrap_progress()` + O(1) `pg_class.reltuples` 估算，未提交初始化事务期间亦实时可见）、血缘（`query_sql` / `source_tables`）、随同现有 `applied_lsn` 事务搭车落盘的吞吐与延迟（`tx_applied_total`、`deltas_applied_total`、`last_apply_ms`、`lag_seconds`）、稳定性与内核属性（`resync_count`、`checkpoint_age_sec`、`uncheckpointed_bytes`、`worker_shard`、`write_mode`）；对非 `pg_read_all_stats` 成员自动将 `query_sql`、`source_tables` 与 `last_error` 脱敏为 `NULL`（对齐 PG `pg_stat_activity` 惯例）；
  - `dogpaddle.cluster_slots` 与 `dogpaddle.drop_orphan_slots()` 以严格归属谓词（`pgoutput`、持久化、精确槽名语法）和生命周期状态机区分活跃/维护态保留槽与真正孤儿槽（已删库、OID 失配、遗留快照槽、非托管旧库槽），清理时在目标 `dogpaddle.database` 内原子二次校验 `is_orphan`；
  - `dogpaddle.wait_for_sync(table_name, timeout_ms)` 提供读己之写屏障（`SECURITY DEFINER`）：经私有构造的 `BarrierTarget` 绑定 `pg_current_wal_insert_lsn()`（覆盖异步提交），按 `applied_lsn >= target_lsn` 或（先读 `DECODER_SAFE_LSN` 后读 `JOURNAL_FLUSHED_LSN` 且已追平）判定同步完成；遇 `error`/`invalid`/`dropping`/`paused` 立即报错（非 `pg_read_all_stats` 的 `session_user` 自动脱敏 `last_error`）；未追平时发射刷盘的非事务唤醒消息（`pg_logical_emit_message(..., true)`）并以 `GetLatestSnapshot()` 每 5ms 轮询（响应取消中断）。
- **无 OID 可移植目录、`plan_version`、格式章与扩展平滑升级**：`dogpaddle.view_sources` 与 `LogicalPlan` 仅持久化 `(schema, table)` 逻辑表名，`pgoutput` 运行时通过 `RelationCache` 按表名动态绑定 OID；`LogicalPlan` 携带 `plan_version`（缺失字段兼容为 `1`，未知版本 fail-closed 置 `error`）；`PgNumeric` 反序列化兼容 `v0.1.1` 缺失 `dscale` 的历史字面量；每个视图 Checkpoint 目录写入 `dogpaddle_cp_format` 格式章（当前 `4`），升级后缺失或不匹配自动触发冷启动自愈；共享槽与状态目录按库 OID 隔离（`dogpaddle_slot_<db_oid>` / `db_<db_oid>`，升级前已存在 `dogpaddle_slot_shared` / 根目录则原地兼容复用），彻底消除同集群逻辑恢复换库撞槽。
- **多层流表级联（WAL-Cascading DAG）与低 WAL 放大写回**：直接复用 `dogpaddle.view_sources` 表达 `Streaming Table -> Streaming Table` 依赖；可证非空键（`non_null_unique_key_columns`）直接生成 `NOT NULL PRIMARY KEY` 并保持 `REPLICA IDENTITY DEFAULT`（仅无 PK 的上游按需切换 `REPLICA IDENTITY FULL` 并在最后一个下游删除后恢复 `DEFAULT`）；`dogpaddle.views` 与目标表分别配置 `fillfactor = 70` / `75`，纯更新路径走 `UPDATE ... FROM unnest(...)`（启用 HOT 更新），Pool Worker 稳态活跃期启用 8ms 内部突发微批合并（无新增 GUC）；上游刷新采用 `DELETE + INSERT`（非 `TRUNCATE`），`wait_for_sync()` 按祖先拓扑逐跳收敛，`DROP` 拦截被依赖上游，DDL 与 `invalid` 沿 DAG 级联。
- **提交后唤醒与暂停/恢复正交语义**：5 个用户态 DDL 函数通过 `RegisterXactCallback` 将 `CATALOG_EPOCH` 递增与 `SetLatch` 延迟至 `XACT_EVENT_COMMIT` 后执行；增量写回与 `update_checkpoint` SQL 附带 `AND status = 'active'` 原子回滚守卫。单表 `pause` 不摘除共享 Publication 监听（不碰源表 DDL 锁），立即卸载内存状态并让本地日志按 `max_disk_mb` 滚动保留：未超限则秒级热恢复，超限或共享槽熔断则由 `retained_after_lsn`/清旧 Checkpoint 自动触发冷启动自愈；全部视图暂停时立即停止 Pool Worker 释放计算内存，同时保持 Decoder 滚动抄写。
- **主备切换（HA Failover）自愈**：Supervisor 在 `RecoveryInProgress()` 期间保持静默不拉起子 Worker；备库 `promote` 后自动重拉共享槽，并在新建共享槽时调用 `JournalWriter::reset_to_origin(consistent_point)`（递增 `epoch`、先原子持久化 `journal_manifest` 再清理旧段），确保即使从旧备库/快照克隆也不产生静默缺口，落后视图自动冷启动自愈。

---

## 3. 代码分层与源码导航

全仓按稳定度与变化原因拆分为 **3 个单向依赖 Crate**（禁止反向或跨层引用）：

```mermaid
flowchart TB
    PGExt["crates/pgext (dogpaddle) — PG 18 适配与组合根 (唯一碰 pgrx / libpq)"]
    Engine["crates/engine (dogpaddle-engine) — DBSP 编译与运行时 (只碰 core + dbsp)"]
    Core["crates/core (dogpaddle-core) — 纯 Rust 内核 (零 PG / 零 DBSP)"]
    PGExt --> Engine
    Engine --> Core
    PGExt --> Core
```

| 层级 | 目录 / 模块 | 单一职责 | `unsafe` 边界 |
| --- | --- | --- | --- |
| **`pgext`** | `kernel/` | GUC、`SessionContract` / `PinnedSqlConn`（全连接固定规范化会话参数）、`PgAtomic` 共享内存与 `SetLatch` 唤醒、SPI 事务封装、Latch、`libpq` 复制连接、`pg_sys::Query` 安全抽取（含确定性 Collation 单点拦截） | **集中于此**（加 `_PG_init` 全局读与 4 个 BGW 入口属性） |
| **`pgext`** | `frontend/` | 零 `unsafe` 两阶段 SQL 前端：Phase 1 全树扫描冻结 `SourceTableSpec` 列布局（`DEFERRABLE` 主键配 `REPLICA IDENTITY FULL` 自动走无损 `ZSet` Bag 模式），Phase 2 只读 `&LowerCtx` 白名单校验与 `LogicalPlan` 降级 | 无 |
| **`pgext`** | `catalog/` | `dogpaddle.views` / `view_sources` / `view_status`（`pg_read_all_stats` 脱敏）/ `cluster_slots`（严格孤儿槽生命周期分类）、`wait_for_sync`（`BarrierTarget` 绑定 `pg_current_wal_insert_lsn()`）、非空输出列传播与 PK/`fillfactor` 建表、`maintenance.rs`（旧 `NUMERIC` 计划重编译、`drop_orphan_slots`）、防直写触发器、DDL 与 `ON table_rewrite` 熔断、`PublicationAdmin`（操作标志/行过滤/列清单校验自愈）与仓储 | 无 |
| **`pgext`** | `journal.rs` | 本地分段日志的 `OsFs`（`DurableFs` 实现）、PG 共享内存水位发布与 BGW Latch 等待极薄适配器 | 无 |
| **`pgext`** | `sink/` | 跨事务 `OwnedPreparedStatement` SPI 计划缓存写回（原生类型数组绑定、零分配单键 `KeyRef`、4,000 行批量 `UNNEST`/原地 keyed `UPDATE`/keyed `UPSERT`、`apply_deltas_stream_tx`） | 无 |
| **`pgext`** | `control/` | `FsStateStore::for_db`（按 `db_oid` 隔离及旧目录兼容）与 Supervisor（含 60s 跨库孤儿槽告警）/ Decoder / Pool / Bootstrap 四个 BGW 组合根 | 无 |
| **`engine`** | `types.rs` | `#[repr(transparent)]` 零拷贝 `DBData` 桥接（含 `DbspKey` / `DbspKeyRow` 单向键包装） | 无 |
| **`engine`** | `compiler/` | 按算子拆分（`source` / `repr` 冲突追踪与等价表示槽 / `join` / `aggregate` 含 `HAVING` / `topk` / `window` / `setop`）及随机差分单测 | 无 |
| **`engine`** | `runtime/` | 独立线程、`catch_unwind` panic 隔离、事务提交前拦截 `ConflictTracker`、16k 分块流式输出排空（`EVT_CHANNEL_CAPACITY=2` 背压）、大事务后 `malloc_trim(0)`、受限 `BufferCache`/`FBufSlabs` 磁盘溢写、`dogpaddle_cp_format` 格式章（`4`）与两阶段 Checkpoint | **仅 `signal.rs`**（`pthread_sigmask`, `malloc_trim`） |
| **`core`** | `types/` | `PgNumeric`（含无 `dscale` 旧 JSON 兼容）、`PgJsonb`（对齐 PG 18 `compareJsonbContainers` B-tree 序与 `rkyv` 归档序）、单向 `SqlKey`/`NumericKey`/`JsonbKey`/`SqlKeyRow` 与 `REPR_CONFLICT_PREFIX` 契约、`datetime`（UTC 规范化）、`PgType`（`BYTEA` 仅接受 `\x` 十六进制）、`Value`、`Row`、`RowPatch` | 生产代码 **0 处** |
| **`core`** | `plan/` + `eval/` | `LogicalPlan`（含 `HAVING`、分组 `TopK`、通用 `Window`、`json_has_legacy_numeric_literal`、`non_null_output_columns` 及 `non_null_unique_key_columns` 推导）、`Expr`/`ScalarFunc`（含 `JSONB` 嵌套 `@>`/`<@` 对齐 PG 18 `JsonbDeepContains`）、DP `LIKE`、SQL 三值逻辑与精确算术求值 | 无 |
| **`core`** | `wire/` + `journal/` | 零拷贝 `pgoutput` v1 解码、`Relation`/Tuple 映射、CRC32 `JournalManifest`（`DPJM`）与日志段帧编解码，以及对 `DurableFs` 泛化的分段日志状态机（`SegmentedJournalWriter` 的 `Healthy | Poisoned` 自愈、`Reader`/`Admin`、连续段链与目录 `fsync` 校验、锁串行化 FIFO GC） | 无 |
| **`core`** | `ports/` | 依赖倒置 Trait（`DurableFs`, `ComputeEngine`, `WalClient`, `Journal*`, `PublicationAdmin`, `DeltaSink`, `Catalog*`, `StateStore`, `WorkerHost`, `SlotAdmin`）与 `shared_slot_name_for_db(db_oid)` | 无 |
| **`core`** | `protocol/` | `LsnWatermark` 与 Sans-I/O 状态机（`decoder.rs`, `bootstrap.rs`, `pool_worker/` 含 `CheckpointPermit` 许可、`checkpoint.rs`、突发微批合并与 `memory.rs` RSS 守护, `supervisor.rs`） | 无 |
| **`core` / `engine`（测试）** | `dst/` + `dst_semantics_tests.rs` | 确定性模拟测试（DST）：`SimFs`（未落盘数据/目录丢弃、撕裂写、单次 syscall 失败、断电重启）、模拟 PG 复制流/时钟/RSS、多核分片 `run_seeds` | 无 |

---

## 4. 类型强制不变量矩阵与语义确定性契约

每条核心正确性不变量均遵循**“不变量 → 编译期/类型强制机制 → 确定性模拟 / E2E 验证”**三位一体约束：

| 核心不变量 | 强制类型 / 模块 | 验证性质（DST / E2E） |
| --- | --- | --- |
| **故障 Writer 绝不基于过期内存偏移续写** | `WriterState::{Healthy, Poisoned}` + `DurableFs`（任何失败即毒化，恢复强制 `sync_dir` + 清单校验） | `dst_decoder_journal_gc_readers`（断电、撕裂写、单次 IO 故障下无缺口、无重复、无丢 ACK） |
| **Checkpoint 位点精确匹配引擎内部状态** | `CheckpointPermit`（私有构造，仅在 `cursor_lsn >= applied_lsn` 且无暂存/挂起分块时发放） | `dst_pool_worker_checkpoint_recovery`（静默重放期随机 RSS 软限、定时 CP 与崩溃恢复） |
| **同步屏障覆盖异步提交 (`synchronous_commit=off`)** | `BarrierTarget`（私有构造，仅从 `pg_current_wal_insert_lsn()` 采集）+ 刷盘唤醒消息 | `e2e_correctness.py` `test_session_gucs_and_repr_contracts`（30 次紧循环异步写 + 屏障零陈旧读） |
| **规范化比较键绝不回流为输出值** | 单向 `NumericKey` / `JsonbKey` / `SqlKey` / `SqlKeyRow`（无任何逆转换方法） | `dst_semantics_byte_exact_and_repr_conflicts`（逐列 `to_pg_text()` 逐字节差分） |
| **同组多物理表示歧义一律 fail-closed** | `RowReprSlot` / `ValReprSlot` / `ExtremaState` + `ConflictTracker` → `ViewStatus::Invalid` | `dst_semantics_byte_exact_and_repr_conflicts` + `e2e_correctness.py`（`GROUP BY`/`DISTINCT`/`MIN`/`MAX` 冲突置 `invalid`） |
| **全 PG 会话固定规范化输出格式，`BYTEA` 拒绝非 hex** | `SessionContract` / `PinnedSqlConn`（启动 `options` + SQL `SET` + 校验）+ `parse_pg_bytea_text` 拒绝非 `\x` | `bytea_parse_requires_hex_prefix` + `e2e_correctness.py` / `e2e_resilience.py`（`DP_GUC_SEED` 随机化恶劣 GUC） |
| **线程与信号绝对隔离** | 3-crate 单向依赖 + `signal::spawn_with_signals_blocked` + `catch_unwind` | `panic_contained_in_worker` + `entropy.py` `cycles` / `unsafe_violations` |

### 语义白名单与表示确定性原则
- **表示不敏感算子**（支持同值不同标度共存且结果确定）：`JOIN` 等值匹配（输出保留双方原始表示）、`COUNT(DISTINCT)`、非极值位置存在并列但极值唯一的 `MIN`/`MAX`、以及单事务内整体将某组从一种统一表示原子更新为另一种统一表示。
- **表示敏感算子**（`GROUP BY` 键、`SELECT DISTINCT`、`SUM(DISTINCT)`、`AVG(DISTINCT)`、`MIN`/`MAX` 极值并列，含 `Aggregate` 与 `Window`）：当同一等价类内仅存在唯一物理表示时，原样保留完整 `NUMERIC` `dscale` 与嵌套 `JSONB` 数字标度；一旦检测到同值异表示共存（原生 PG 输出亦随扫描顺序不确定），执行引擎在发出任何输出 delta 前中止事务并将视图置为 `status = 'invalid'`（`last_error` 携带 `representation conflict:` 诊断）。
- **其他 Fail-Closed 底线**：不支持的 SQL、非 `IMMUTABLE` 函数、浮点 `SUM`/`AVG`、`CHAR(n)`/`BPCHAR`、非确定性 Collation、文本 `MIN`/`MAX` 及非 `C`/`POSIX` Collation 排序、非普通/非永久/传统继承父表、无主键且未开 `REPLICA IDENTITY FULL` 的源表、带 `DEFERRABLE` 主键且未开 `REPLICA IDENTITY FULL` 的源表一律拒绝；源表 `ALTER`/`DROP`/`ON table_rewrite`/新增继承子表/破坏推导 PK 的 `DROP NOT NULL` 由 Event Trigger 自动置 `invalid`，`TRUNCATE` 触发冷启动重同步。

---

## 5. 验证体系

- **定量熵增门禁（`python3 scripts/entropy.py check`）**：硬门禁覆盖依赖环、认知复杂度、`unsafe` 规范、文档/GUC 一致性、嵌套 `Result`、零测试单实现 Trait、集群管理收敛；棘轮门禁约束传播成本、克隆率、公开 Trait/GUC 数、最大嵌套深度与未解释吞错。
- **纯 Rust 单元测试（`cargo test --workspace --exclude dogpaddle`）**：覆盖核心语义（数值、`JSONB`、单向 `SqlKey`、`BYTEA` hex 校验、`pgoutput` 与 CRC32 日志帧）、分段日志状态机、`LsnWatermark`、Decoder/Bootstrap/Pool Worker/Supervisor 状态机，以及 DBSP 算子差分、表示冲突与 Checkpoint 格式章校验。
- **确定性模拟测试（`DST_SEEDS=100000 cargo test --release -p dogpaddle-core dst_` 与 `DST_SEEDS=5000 cargo test --release -p dogpaddle-engine dst_`）**：
  - `dst_decoder_journal_gc_readers`：在断电、撕裂写、单次 syscall 失败、复制流乱序/断开与并发滚动 GC 下验证无缺口、无重复、无丢 ACK 与终态活性；
  - `dst_pool_worker_checkpoint_recovery`：在随机 RSS 软限、定时 Checkpoint、注入时钟与崩溃重启交错下验证热恢复与参考模型逐字节一致；
  - `dst_semantics_byte_exact_and_repr_conflicts`：在随机多步事务（`NUMERIC`/`JSONB`/`BYTEA`/`NULL`）下对 `GROUP BY`/`DISTINCT`/`LEFT JOIN`/`Window` 与全量重算执行逐列 `to_pg_text()` 字节级差分及冲突一致性断言。
- **PG 18 扩展集成测试（`cargo pgrx test pg18`）**：版本、Supervisor BGW 启动、`create_streaming_table` Fail-Closed 校验、`FsJournal` 共享内存水位同步与清理。
- **正交 PG 18 端到端套件（统一复用 `tests/harness.py` 的 `PgCluster`，强制 `SET bytea_output = 'hex'` 下的 `(t.*)::text COLLATE "C"` 逐字节多重集差分，并支持 `DP_GUC_SEED` 随机化恶劣集群 GUC）**：
  - `tests/e2e_correctness.py`：Fail-Closed、自连接、布尔 `NULLIF` 连接、`JSONB` 嵌套数字标度保留与冲突熔断、窗口/聚合 `MIN`/`MAX` 极值并列冲突熔断、`bytea_output=escape` 全链路与 `synchronous_commit=off` 同步屏障、`wait_for_sync` 脱敏、多层 DAG、`TopK`、窗口、`NUMERIC` 全语义、大小混合事务突发合并、全路径 DDL 熔断与清理。
  - `tests/e2e_resilience.py`：Spill/CP 轮换/`SIGTERM` 热恢复、`kill -9`、缺 CP 自愈、滚动淘汰、已 ACK 日志帧 CRC 损毁强制重同步、Publication 同步栅栏、WAL 熔断、暂停/恢复、`pg_dump`/`pg_restore` 偏移 OID、`0.1.1 -> 0.2.0` 升级（含旧 `NUMERIC` 计划重编译、旧日志迁移与 Checkpoint 格式 `v3 -> v4` 自动冷重同步）、维护模式排空、孤儿槽清理/RBAC、主备 HA 切换。
  - `tests/e2e_bench.py` / `tests/e2e_soak.py` / `tests/e2e_chaos_fuzz.py`：性能基线与极限边界、混合大小事务 + 故障注入浸泡测试、模糊混沌与崩溃一致性。
