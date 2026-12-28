# 设计：共享复制槽 + 本地变更日志（Shared Slot & Change Journal）

> 状态：**已落地**（见 `crates/core/src/wire/journal.rs`、`crates/core/src/protocol/decoder.rs`、`crates/pgext/src/journal/mod.rs` 及 `tests/phase4_e2e.py`）。

## 1. 目标与核心取舍

**目标**
1. **单槽解码**：同一数据库内所有 Streaming Table 共用 **1 个 PG 逻辑复制槽 + 1 个共享 Publication + 1 条 WAL 流**，WAL 只解码一次。
2. **磁盘隔离（不钉住 `pg_wal`）**：解码后的已提交变更写入 DogPaddle 自己的**本地分段变更日志（Change Journal）**，`fsync` 后立即向 PG 确认槽位（`confirmed_flush_lsn`），彻底解除慢视图对 PG `pg_wal` 与 `catalog_xmin` 的长期占用。
3. **算力隔离（无队头阻塞）**：保留每个视图独立的 View Worker BGW 进程与独立 DBSP 线程，各自按游标异步消费本地日志、独立 Checkpoint、独立事务写回目标表；慢视图不拖累快视图，新增视图不打断现有视图。
4. **绝对正确性**：任意视图在任意 `applied_lsn` 下与原生 SQL 全量重算 100% 逐行一致，崩溃（`kill -9`）后不丢数、不重复。

**非目标（本期不做）**
- 跨视图合并 DBSP 电路（各视图仍独立电路与 Checkpoint）。
- 保留“一视图一槽”旧路径：按“零死代码”原则整体替换，单视图 = 1 个消费者的共享架构。

## 2. 总体架构

```text
  PostgreSQL 18 (WAL)
         │  1 个共享复制槽 (dogpaddle_slot_shared)
         │  1 个共享 Publication (dogpaddle_pub_shared)
         ▼
  ┌──────────────────────────────────────────────────────┐
  │  Decoder BGW（每库 1 个）                              │
  │  - 消费 pgoutput，仅解码一次                           │
  │  - 按提交事务写入本地分段日志 + CRC32C + fsync          │
  │  - 立即向 PG ACK confirmed_flush_lsn（释放 pg_wal）    │
  └─────────────────────────┬────────────────────────────┘
                            │ 顺序追加写（仅订阅表的已提交事务）
                            ▼
  ┌──────────────────────────────────────────────────────┐
  │  本地变更日志 Change Journal（<storage_dir>/journal/） │
  │  seg_000001.dpj  seg_000002.dpj  ...                 │
  │  （仅保留 >= min(各视图 checkpoint_lsn, holds) 的段）   │
  └──────┬──────────────────┬──────────────────┬─────────┘
         │ 独立游标读取      │ 独立游标读取      │ 独立游标读取
         ▼                  ▼                  ▼
   View Worker 1      View Worker 2      View Worker N
   (独立 BGW + DBSP)  (独立 BGW + DBSP)  (独立 BGW + DBSP)
   独立 Checkpoint    独立 Checkpoint    独立 Checkpoint
   独立目标表事务      独立目标表事务      独立目标表事务
```

## 3. 正交拆分（对齐 `AGENTS.md` 六大维度）

| 维度 | 变更范围 | 说明 |
| --- | --- | --- |
| `crates/core` · `ports` | 新增 `JournalWriter`、`JournalReader`、`JournalAdmin`、`SlotAdmin` 扩展、`PublicationAdmin` | 高层状态机不碰文件系统和 PG |
| `crates/core` · `wire` | 新增 `JournalTxFrame` 编解码（CRC32C 校验 + 段头 `Relation` 快照） | 纯 Rust，零 PG/DBSP 依赖 |
| `crates/core` · `protocol` | 拆分为两个纯状态机：<br>1. **`decoder.rs`**：WAL → Journal 落盘 → 立刻 ACK PG<br>2. **`view_session.rs`**：冷启动临时槽快照 + 读本地 Journal 增量消费 / 静默重放 / 两阶段 Checkpoint<br>3. **`supervisor.rs`**：调度 Decoder BGW + N 个 View BGW、日志 GC 与慢视图驱逐 | 全部可用内存 Fake 毫秒级单测与故障注入 |
| `crates/engine` | **零改动** | 每视图仍是独立 `ComputeEngine` |
| `crates/pgext` · `journal` | 新增本地分段日志磁盘适配器（实现 `JournalWriter/Reader/Admin`） | 顺序写、mmap/buffered 读、截断损坏尾帧、按 LSN 清理旧段 |
| `crates/pgext` · `control` | 新增 `decoder_worker.rs`；改造 `view_worker.rs` 与 `supervisor.rs` 组合根 | `unsafe` 仍严格关在 `kernel/` |
| `crates/pgext` · `catalog` | `dogpaddle.views` 移除每视图 `slot_name`/`publication_name` 依赖，新增 `dogpaddle.journal_holds` | `ALTER PUBLICATION ADD/DROP TABLE` 封装在 `kernel/` |

## 4. 新位点不变量（将同步更新 `AGENTS.md` 铁律 4）

旧架构的单一链条 `slot.confirmed_flush_lsn <= checkpoint_lsn <= applied_lsn` 拆分为**三段解耦不变量**：

1. **PG ↔ 本地日志**：`slot.confirmed_flush_lsn <= journal.flushed_lsn`
   - Decoder 只有在事务完整写入分段文件并 `fsync` 成功后，才向 PG 发送 `StandbyStatusUpdate`。
   - 若 Decoder 崩溃，重启时校验最后一个分段末尾帧的 CRC32C，截断半截尾帧，从 `confirmed_flush_lsn` 重连 PG，对 `commit_lsn <= journal.flushed_lsn` 自动去重跳过。
2. **本地日志 GC ↔ 视图**：`journal.min_retained_lsn <= min(所有 active 视图的 checkpoint_lsn, 所有活跃 hold 的 lsn)`
   - 只有整个分段的最大 `commit_lsn` 严格小于该最小值时，才允许删除该分段文件。
3. **单视图内部（不变）**：`view.checkpoint_lsn <= view.applied_lsn`
   - 视图仍走两阶段 Checkpoint：写新 CP → PG 提交 `(checkpoint_lsn, checkpoint_uuid)` → GC 旧 CP。
   - 视图崩溃（`kill -9`）热恢复时，从**本地日志**读取 `(checkpoint_lsn, applied_lsn]` 做静默重放（不写目标表），再继续消费 `> applied_lsn`，**完全不触碰 PG WAL**。

## 5. 本地变更日志设计要点

- **文件组织**：`<storage_dir>/journal/seg_<first_lsn_hex>.dpj`，每段上限可配置（默认 64 MB，写满切段）。
- **自包含段头（关键）**：`pgoutput` 只在连接首次遇到表或表结构变化时发送 `Relation` 元数据消息，不会每个事务都发。Decoder 在内存中维护 `active_relations: HashMap<u32, RelationMessage>`，**每次切新段时把当前全部 `active_relations` 写入段头**。这样任意 View Worker 从任意分段起读都能拿到完整列定义，无需回溯历史段。
- **帧结构与快速过滤**：`[magic/version][commit_lsn: u64][rel_ids][payload_len: u32][crc32c: u32][payload]`，payload 为该事务内按序收集的 `PgOutputMessage` 列表（仅包含订阅表的已提交变更，跳过空事务和回滚事务）。帧头附带 `rel_ids`，View Worker 遇到不含自己源表的事务直接跳过，零反序列化、零 DBSP 调用。
- **微批合并与批量 `fsync`**：
  - Decoder 在连续收到多笔提交时批量写盘并统一 `fsync` 后 ACK，避免高频小事务把 `fsync` 打成瓶颈；
  - View Worker 读本地日志时将连续积压的多笔事务合并为一个微批（最多 256 笔），一次 `engine.step()` + 一次 PG 事务批量写回并推进 `applied_lsn` 到批次末位点，吞吐提升一个量级。
- **唤醒机制**：Decoder `fsync` 推进 `flushed_lsn` 后，通过共享内存原子变量更新最新 `flushed_lsn` 并唤醒等待的 View Worker（无忙等）。

## 6. 关键生命周期流程

### 6.1 新视图冷启动加入（零打断其他视图）
```mermaid
sequenceDiagram
    participant U as 用户 SQL
    participant S as Supervisor
    participant V as 新 View Worker
    participant D as Decoder BGW（持续运行，不中断）
    U->>S: create_streaming_table（仅写目录 status=initializing）
    S->>S: 确保共享 Publication 包含新视图源表（ALTER PUBLICATION ADD TABLE）
    Note over D: PG18 pgoutput 通过 syscache 失效回调<br/>自动感知新表，无需重连
    S->>V: 启动 View Worker
    V->>V: 临时槽 CREATE_REPLICATION_SLOT ... SNAPSHOT 'export' → 一致点 C
    V->>V: 扫描快照 → DBSP 初始状态 → 原子写目标表 + 初始 Checkpoint(C)
    V->>V: 立即删除临时槽（生命周期仅几毫秒~秒级）
    V->>V: 从本地日志 C 之后开始消费（commit_lsn <= C 一律跳过）
```
- **顺序保证**：先 `ALTER PUBLICATION ADD TABLE`，再建临时槽取一致点 `C`，确保 `C` 之后该表的所有提交一定会被 Decoder 写入本地日志。
- **不中断现有视图**：Decoder 不需要重启或重连，其他 View Worker 零感知。

### 6.2 磁盘上限保护（Kafka 式滚动淘汰 + 自动自愈，零驱逐逻辑）
1. **本地日志滚动上限 `dogpaddle.max_journal_mb`（默认 1024 MB）**：
   - 正常情况下，Journal GC 删除 `max_lsn < min(所有 active 视图 checkpoint_lsn)` 的旧分段；
   - 若 `<storage_dir>/journal/` 总大小超过 `max_journal_mb`，日志模块直接按 FIFO 删除最老的分段文件（**无需 Supervisor 识别或驱逐任何视图**）；
   - 如果某个极慢视图下次读取时发现所需 LSN 已被滚出窗口，读取接口返回 `JournalRead::Trimmed`，该 View Worker **自动复用既有冷启动路径重扫最新快照追平**（带防抖冷却，避免病态 SQL 死循环），无需人工干预，视图不会停摆，其他视图全程零影响。
2. **PG 槽位兜底 `dogpaddle.max_slot_lag_kb`（沿用）**：
   - 仅当 Decoder BGW 自身异常长时间无法恢复导致 PG 共享槽积压超限时触发，保护 `pg_wal` 不被撑爆；正常情况下 Decoder 极简无重计算，且 Supervisor 会毫秒级自动拉起。

### 6.3 删除视图与源表 DDL
- **删除单个视图**：停其 Worker、删其目标表与 Checkpoint 目录；若无其他视图引用某源表，再从共享 Publication 中 `DROP TABLE`。**共享槽与 Decoder 继续运行。**
- **删除最后一个视图**：停 Decoder、删除共享槽与共享 Publication、清空本地日志目录。
- **源表 `ALTER`/`DROP`**：Event Trigger 仍只将引用该表的视图置为 `invalid`，其余视图不受影响。

## 7. 风险与应对

| 风险 | 应对 |
| --- | --- |
| `ALTER PUBLICATION ADD TABLE` 后正在运行的 Decoder 是否立即可见 | PG 18 `pgoutput` 内置 `PUBLICATIONRELMAP` 失效回调；将在 Phase 4 E2E 中专门做高并发写入下的动态加视图对账测试验证 |
| 写放大（本地日志顺序写 + `fsync`） | 仅记录订阅表的已提交变更，并对连续到达的多笔提交做批量 `fsync` |
| 崩溃产生半截日志帧 | 每帧带 CRC32C，Decoder 启动时扫描尾段并 `ftruncate` 到最后一个合法帧，PG 槽位保证缺失部分会被重放 |
| 极慢视图反复掉出滚动窗口 | View Worker 收到 `Trimmed` 自动冷启动前记录重刷冷却时间，避免高频死循环重刷 |

## 8. 分阶段实施计划（严禁跳步，每阶段跑完整验证门槛）

| 阶段 | 内容 | 验收标准 |
| --- | --- | --- |
| **Phase 4A（core 协议与帧格式）** | 在 `crates/core` 实现 `JournalTxFrame` + CRC32C + `rel_ids` 过滤、Journal Port、`decoder` 状态机、基于 Journal 的微批 `view_session`（含 `Trimmed` 自动自愈）与 `supervisor` 调度/滚动 GC 逻辑，配套纯 Rust 故障注入单测 | `cargo test -p dogpaddle-core` 全绿（覆盖尾帧截断恢复、微批、静默重放、`Trimmed` 自动重刷、滚动 GC） |
| **Phase 4B（pgext 本地日志 + 组合根）** | 实现 `pgext/journal/` 磁盘分段日志与唤醒；实现 `decoder_worker.rs`；改造 `view_worker.rs`、`supervisor.rs`、`catalog` 与 `ALTER PUBLICATION` 适配；新增 GUC `dogpaddle.max_journal_mb`；删除旧“一视图一槽”代码 | `cargo clippy -- -D warnings` 零警告、`cargo pgrx test pg18` 全绿 |
| **Phase 4C（PG 18 端到端验证）** | 新增 `tests/phase4_e2e.py`：①多视图共用 1 个复制槽（`pg_replication_slots` 仅 1 行）；②运行中动态新增视图 + 并发 DML 对账 0 差异；③`kill -9` Decoder 与 View Worker 崩溃热恢复；④极小 `max_journal_mb` 触发滚动淘汰，验证落后视图自动冷启动自愈且其余视图零影响；⑤删视图不删槽，删最后一个才删槽。同时确保 Phase 1/2/3 E2E 全绿 | 全部 8 项验证门槛全绿 |
| **Phase 4D（文档同步）** | 更新 `AGENTS.md`（新三段不变量）、`README.md`、`docs/ARCHITECTURE.md` | 文档与代码一致 |
