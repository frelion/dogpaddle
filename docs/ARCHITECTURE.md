# DogPaddle 架构设计

DogPaddle 是一个面向 **PostgreSQL 18**、以 **Feldera `dbsp`** 为唯一增量计算引擎的增量物化视图（Streaming Table）扩展。核心底线是**绝对数据正确性**：任意已提交位点 `applied_lsn = L` 下，目标表的多重集结果必须与在 `L` 时刻对原生 SQL 全量重算的结果 **100% 逐行一致**。

工程准则见根目录 [`AGENTS.md`](../AGENTS.md)。

---

## 1. 三层正交架构与依赖倒置

全仓按稳定度与变化原因拆分为 **3 个 Crate**，依赖方向严格单向向内：

```text
  [外层：crates/pgext (dogpaddle)]         唯一允许依赖 pgrx / pg_sys / libpq
     ├── kernel/      薄 unsafe 适配笼子（config, shmem, spi_tx, latch, repl, pg_ast/）
     ├── frontend/    零 unsafe 安全 Rust SQL 校验与翻译（catalog_meta, validate, scope, lower, lower_expr）
     ├── catalog/     dogpaddle.views / view_sources、防直写触发器、DDL 熔断与仓储实现
     ├── sink/        SPI 结果表写回适配器（实现 DeltaSink）
     └── control/     FsStateStore、Supervisor BGW 与 View Worker BGW 组合根
           │ 单向依赖                        │ 单向依赖
           ▼                                 │
  [中层：crates/engine (dogpaddle-engine)]   │  只依赖 core + dbsp，零 pgrx 依赖
     ├── types.rs     零拷贝 #[repr(transparent)] DBData 桥接（DbspNumeric/Value/Row/Patch）
     ├── compiler/    按算子正交拆分的 DBSP 电路构建（source, join, aggregate, setop）
     └── runtime/     信号屏蔽 unsafe 笼子（signal.rs）、panic 隔离、Spill / 两阶段 Checkpoint
           │ 单向依赖                        │
           ▼                                 ▼
  [内核：crates/core (dogpaddle-core)]       零 PG、零 DBSP 依赖（纯 Rust 毫秒级单测）
     ├── types/       PgNumeric、PgType（OID/DDL/解析唯一真相源）、Value、Row、RowPatch
     ├── plan/        LogicalPlan、PlanNode、Expr、AggSpec、SourceMutation
     ├── eval/        SQL 三值逻辑（NULL）与精确算术/类型转换求值
     ├── wire/        pgoutput v1 二进制解码器 + Relation/Tuple -> SourceMutation 映射
     ├── ports/       依赖倒置 Trait（ComputeEngine, WalClient, SnapshotScanner, DeltaSink, Catalog, StateStore, WorkerHost, SlotAdmin）
     └── protocol/    LsnWatermark + 显式枚举状态机（session.rs, supervisor.rs）
```

### 关键架构收益
1. **零重复类型定义**：`crates/core` 拥有唯一真相源 `PgNumeric`/`Value`/`Row`/`RowPatch`/`PgType`；`crates/engine` 用 `#[repr(transparent)]` 薄包装桥接 `dbsp::DBData`，零拷贝、零 `dbsp` 依赖泄漏。
2. **核心协议脱离 PG 可故障注入**：`session.rs`（`TxState` 显式状态机 + `LsnWatermark`）和 `supervisor.rs`（生命周期与 WAL 积压熔断）在纯 Rust 中用内存 Fake 毫秒级验证了两阶段 Checkpoint 失败、Keepalive 确认点封顶、静默重放不重复写 Sink、损坏目录降级、Schema Drift 与 `TRUNCATE`。
3. **`unsafe` 严格关笼子**：
   - `crates/core`：生产代码 **0 处 `unsafe`**（仅单测中调用 `rkyv::archived_root`）。
   - `crates/engine`：`unsafe` **仅限** `runtime/signal.rs`（`pthread_sigmask`）。
   - `crates/pgext`：`unsafe` **仅限** `kernel/`（及 `_PG_init` 全局变量读取与两个 BGW 入口的 `#[unsafe(no_mangle)]` 属性）。
4. **阶段性脚手架彻底清零**：已删除 Phase 0/1 探路用的 `circuit.rs`、`SmokeDistinct`、`MvpCustomersOrders`、Supervisor 空转 DBSP 线程与启动复制槽探针。

---

## 2. 不可妥协的正确性与安全不变量

1. **线程与信号绝对隔离**：PG BGW 主线程独占全部 PG 内核 C API；DBSP 运行在创建前通过 `pthread_sigmask` 屏蔽全部信号的独立 Rust 线程中，入口 `catch_unwind` 拦截 panic。
2. **事务外建槽**：`dogpaddle.create_streaming_table()` 只校验 SQL、建结果表/Publication 并写目录提交；`CREATE_REPLICATION_SLOT ... (SNAPSHOT 'export')` 仅由无活动事务的 View BGW 执行。
3. **原子落盘与水位线不变量**：
   - 结果表 delta 写回与 `dogpaddle.views.applied_lsn` 更新必须在同一 PG 事务内提交；
   - 始终维持 **`slot.confirmed_flush_lsn <= checkpoint_lsn <= applied_lsn`**（`LsnWatermark::keepalive_ack` 类型级强制）；
   - 两阶段 Checkpoint 轮换：**写新 CP 到盘 → PG 目录提交新 `(checkpoint_lsn, checkpoint_uuid)` → GC 旧 CP 并推进槽位**；
   - 热恢复时 `(checkpoint_lsn, applied_lsn]` 区间只喂给 DBSP 恢复状态（**静默重放**），绝不重复调用 `DeltaSink`。
4. **Fail-Closed 白名单与双保险 DDL 熔断**：
   - 不支持的 SQL、非 `IMMUTABLE` 函数、浮点 `SUM`/`AVG`、文本 `MIN`/`MAX` 及非 `C`/`POSIX` Collation 排序、非普通/非永久表、无主键且未开 `REPLICA IDENTITY FULL` 的源表一律拒绝；
   - 源表 `ALTER`/`DROP` 由 Event Trigger 自动置 `invalid`，`pgoutput` `Relation` 消息逐列校验 schema drift，`TRUNCATE` 触发冷启动重同步。
5. **防 OOM 与防撑爆磁盘**：全视图启用 DBSP 磁盘溢写与 `max_rss_bytes`；Supervisor 持续监控 `pg_replication_slots` 滞后，超过 `dogpaddle.max_slot_lag_kb` 立刻置 `error`、停 Worker 并删槽。

---

## 3. 验证体系

- **纯 Rust 单元测试（`cargo test --workspace --exclude dogpaddle`）**：
  - `dogpaddle-core`：17 个单测（类型/数值/行序、`pgoutput` 与映射、三值逻辑、`LsnWatermark`、Session 故障注入、Supervisor 熔断）。
  - `dogpaddle-engine`：5 个单测（400 步随机差分动态 `INNER JOIN + GROUP BY`、250 步 `LEFT JOIN` + `NULL` 键、全局聚合/Bag、`panic` 隔离、动态计划溢写/Checkpoint/静默重放）。
- **PG 18 扩展集成测试（`cargo pgrx test pg18`）**：版本、Supervisor BGW 启动、`create_streaming_table` Fail-Closed 校验。
- **真实 PG 18.7 端到端测试（`tests/phase{1,2,3}_e2e.py`）**：TOAST/高精度 `NUMERIC`/回滚/`TRUNCATE`/120 随机事务、15 类拒绝/3 表 JOIN/空表聚合/Bag 重复/DDL 熔断/5 视图并发、`SIGTERM` 与 `kill -9` Checkpoint 热恢复静默重放/删目录自愈/WAL 积压熔断。
