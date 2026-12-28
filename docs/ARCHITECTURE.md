# DogPaddle 架构设计

DogPaddle 是一个面向 **PostgreSQL 18**、以 **Feldera `dbsp`** 为唯一增量计算引擎的增量物化视图（Streaming Table）扩展。核心底线是**绝对数据正确性**：任意已提交位点 `applied_lsn = L` 下，目标表的多重集结果必须与在 `L` 时刻对原生 SQL 全量重算的结果 **100% 逐行一致**。

工程准则见根目录 [`AGENTS.md`](../AGENTS.md)。

---

## 1. 三层正交架构与依赖倒置

全仓按稳定度与变化原因拆分为 **3 个 Crate**，依赖方向严格单向向内：

### 运行时进程与数据流

```mermaid
flowchart TB
    PG["PostgreSQL 18 (WAL / pg_wal)"]
    Slot["共享复制槽 dogpaddle_slot_shared + 共享 Publication"]
    Decoder["Decoder BGW (每库 1 个: 仅解码一次 + CRC32 批量 fsync)"]
    Journal["本地分段变更日志 (<storage_dir>/journal/ + trimmed_lsn)"]
    Sup["Supervisor BGW (Publication 同步 / 滚动 GC / 槽滞后熔断)"]
    Boot["Bootstrap Worker (按需 0..M 个短进程: 临时槽快照 -> 初始 CP -> 退出)"]

    subgraph Pool["固定常驻 View Pool Workers (K 个, 按 view_id % K 分片)"]
        direction LR
        P0["Pool Worker 0 (独立 DBSP 引擎 + 游标 + 两阶段 Checkpoint)"]
        PK["Pool Worker K-1 (独立 DBSP 引擎 + 游标 + 两阶段 Checkpoint)"]
    end

    Target["目标结果表 (SPI 同事务原子写回 + applied_lsn)"]

    PG -->|"WAL 流"| Slot
    Slot -->|"pgoutput"| Decoder
    Decoder -->|"fsync 后立刻 ACK confirmed_flush_lsn"| Slot
    Decoder -->|"顺序追加已提交事务帧"| Journal
    Journal -->|"微批读取 / rel_id 零解码跳过"| P0
    Journal -->|"微批读取 / rel_id 零解码跳过"| PK
    P0 -->|"原子写回"| Target
    PK -->|"原子写回"| Target
    Boot -->|"初始快照 + status=active"| Target
    Sup -->|"生命周期调度"| Decoder
    Sup -->|"固定维持 K 个"| Pool
    Sup -->|"限流拉起冷启动 / Trimmed 自愈"| Boot
    Sup -->|"FIFO 滚动 GC"| Journal
```

### 代码三层单向依赖

```mermaid
flowchart TB
    subgraph PGExt["外层: crates/pgext (dogpaddle) — 唯一依赖 pgrx / pg_sys / libpq"]
        direction LR
        K["kernel/ (薄 unsafe 笼子: config, shmem, spi_tx, latch, repl, pg_ast)"]
        F["frontend/ (零 unsafe SQL 校验与翻译)"]
        C["catalog/ (dogpaddle.views, DDL 熔断, PublicationAdmin)"]
        J["journal/ (分段日志, CRC32 恢复, FIFO GC)"]
        S["sink/ (SPI DeltaSink)"]
        CTL["control/ (Supervisor, Decoder, Pool, Bootstrap)"]
    end

    subgraph Engine["中层: crates/engine (dogpaddle-engine) — 仅依赖 core + dbsp"]
        direction LR
        ET["types.rs (#[repr(transparent)] 零拷贝桥接)"]
        EC["compiler/ (source, join, aggregate, setop)"]
        ER["runtime/ (信号屏蔽, panic 隔离, Spill / Checkpoint)"]
    end

    subgraph Core["内核: crates/core (dogpaddle-core) — 零 PG / 零 DBSP"]
        direction LR
        CT["types/ (PgNumeric, PgType, Value, Row)"]
        CP["plan/ + eval/ (LogicalPlan, SQL 三值逻辑)"]
        CW["wire/ (pgoutput, mapper, journal CRC32)"]
        CO["ports/ (DIP Traits)"]
        CPR["protocol/ (decoder, bootstrap, pool_worker, supervisor)"]
    end

    PGExt -->|"单向依赖"| Engine
    Engine -->|"单向依赖"| Core
    PGExt -->|"单向依赖"| Core
```

### 关键架构收益
1. **恒定常驻进程数（Worker Pool + 一次性 Bootstrap）**：每库固定 `1` 个 Supervisor + `1` 个 Decoder + `K` 个常驻 View Pool Worker（`dogpaddle.worker_pool_size`，默认 `4`，按 `view_id % K` 分片托管所有 `active` 视图）；冷启动/重同步由受限并发的短命 Bootstrap Worker（`dogpaddle.max_bootstrap_workers`，默认 `2`）完成并在切为 `active` 后立即退出，不阻塞稳态增量。
2. **单槽解码 + 磁盘/故障隔离**：每库仅维护 1 个共享复制槽（`dogpaddle_slot_shared`）与 1 个共享 Publication（`dogpaddle_pub_shared`）。唯一 Decoder BGW 解码一次并批量 `fsync` 到本地分段变更日志，随即向 PG 确认位点释放 `pg_wal`。Pool Worker 内每个视图保有独立 DBSP 引擎、独立日志游标、独立 Checkpoint 目录与独立 SPI 事务；单视图报错、`Trimmed` 或 DDL 失效仅卸载该视图，不影响同分片其他视图。
3. **零重复类型定义**：`crates/core` 拥有唯一真相源 `PgNumeric`/`Value`/`Row`/`RowPatch`/`PgType`；`crates/engine` 用 `#[repr(transparent)]` 薄包装桥接 `dbsp::DBData`，零拷贝、零 `dbsp` 依赖泄漏。
4. **核心协议脱离 PG 可故障注入**：`decoder.rs`、`bootstrap.rs`、`pool_worker.rs` 与 `supervisor.rs` 在纯 Rust 中用内存 Fake 毫秒级验证了去重批量刷盘、临时槽用完即删、同分片多视图故障隔离、微批合并、静默重放、`Trimmed` 自动自愈、两阶段 Checkpoint 失败与 Bootstrap 限流。
5. **`unsafe` 严格关笼子**：
   - `crates/core`：生产代码 **0 处 `unsafe`**（仅单测中调用 `rkyv::archived_root`）。
   - `crates/engine`：`unsafe` **仅限** `runtime/signal.rs`（`pthread_sigmask`）。
   - `crates/pgext`：`unsafe` **仅限** `kernel/`（及 `_PG_init` 全局变量读取与四个 BGW 入口的 `#[unsafe(no_mangle)]` 属性）。

---

## 2. 不可妥协的正确性与安全不变量

1. **线程与信号绝对隔离**：PG BGW 主线程独占全部 PG 内核 C API；DBSP 运行在创建前通过 `pthread_sigmask` 屏蔽全部信号的独立 Rust 线程中，入口 `catch_unwind` 拦截 panic。
2. **事务外建槽**：`dogpaddle.create_streaming_table()` 只校验 SQL、建结果表并写目录提交；共享槽由 Decoder BGW 创建，冷启动一致点由一次性 Bootstrap Worker 使用短生命周期临时槽导出快照后立即删除。
3. **原子落盘与三段解耦位点不变量**：
   - 结果表 delta 写回与 `dogpaddle.views.applied_lsn` 更新必须在同一 PG 事务内提交；
   - **PG ↔ 本地日志**：`slot.confirmed_flush_lsn <= journal.flushed_lsn`（Decoder 仅在帧带 CRC32 `fsync` 落盘后推进 PG 槽位）；
   - **本地日志滚动保留**：正常按 `min(active 视图 checkpoint_lsn)` 清理旧段，超 `dogpaddle.max_journal_mb` 按 FIFO 滚动淘汰最老段，落后视图读到 `Trimmed` 后自动交回 Bootstrap Worker 冷启动自愈（零中心化驱逐）；
   - **单视图内部**：`view.checkpoint_lsn <= view.applied_lsn`，两阶段 Checkpoint 轮换（写新 CP → PG 提交 `(checkpoint_lsn, checkpoint_uuid)` → GC 旧 CP），热恢复时直接从本地日志静默重放 `(checkpoint_lsn, applied_lsn]`。
4. **Fail-Closed 白名单与双保险 DDL 熔断**：
   - 不支持的 SQL、非 `IMMUTABLE` 函数、浮点 `SUM`/`AVG`、文本 `MIN`/`MAX` 及非 `C`/`POSIX` Collation 排序、非普通/非永久表、无主键且未开 `REPLICA IDENTITY FULL` 的源表一律拒绝；
   - 源表 `ALTER`/`DROP` 由 Event Trigger 自动置 `invalid`，`pgoutput` `Relation` 消息逐列校验 schema drift，`TRUNCATE` 触发冷启动重同步。
5. **防 OOM 与防撑爆磁盘**：全视图启用 DBSP 磁盘溢写与 `max_rss_bytes`；本地变更日志受 `dogpaddle.max_journal_mb` 滚动上限保护；共享 PG 槽保留 `dogpaddle.max_slot_lag_kb` 兜底熔断。

---

## 3. 验证体系

- **纯 Rust 单元测试（`cargo test --workspace --exclude dogpaddle`）**：
  - `dogpaddle-core`：20 个单测（类型/数值/行序、`pgoutput` 与本地日志 CRC32 帧、三值逻辑、`LsnWatermark`、Decoder 去重批量刷盘、Bootstrap 临时槽清理、Pool Worker 多视图故障隔离/微批/静默重放/`Trimmed` 自愈、Supervisor 固定 Pool 与 Bootstrap 限流）。
  - `dogpaddle-engine`：5 个单测（400 步随机差分动态 `INNER JOIN + GROUP BY`、250 步 `LEFT JOIN` + `NULL` 键、全局聚合/Bag、`panic` 隔离、动态计划溢写/Checkpoint/静默重放）。
- **PG 18 扩展集成测试（`cargo pgrx test pg18`）**：版本、Supervisor BGW 启动、`create_streaming_table` Fail-Closed 校验。
- **真实 PG 18.7 端到端测试（`tests/phase{1,2,3,4}_e2e.py`）**：
  - Phase 1–3：TOAST/高精度 `NUMERIC`/回滚/`TRUNCATE`/120 随机事务、15 类拒绝/3 表 JOIN/空表聚合/Bag 重复/DDL 熔断/并发、`SIGTERM` 与 `kill -9` 热恢复/删目录自愈/WAL 积压熔断；
  - Phase 4：**6 个并发视图跑在恒定 2 个 Pool Worker 进程上**、共享单槽单 Publication、运行中动态加视图零中断、Decoder `kill -9` 崩溃恢复、暂停单个 Pool Worker 触发 `max_journal_mb=1` 滚动淘汰与跨分片自动冷启动自愈、删视图与全清验证。
