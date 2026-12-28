# DogPaddle 架构与模块划分（Phase 0 基线）

DogPaddle 是一个面向 **PostgreSQL 18**、以 **Feldera `dbsp`** 为唯一增量计算引擎的增量物化视图扩展。核心底线是**绝对数据正确性**：当视图元数据记录的已应用位点为 `applied_lsn = L` 时，目标表的多重集内容必须与在 `L` 时刻对原生 SQL 执行全量重算的结果完全一致。

---

## 1. Phase 0 环境与依赖摸底结论

已在本机实测通过以下组合与能力：

| 组件 | 实测版本 / 协议 | 摸底结论 |
| --- | --- | --- |
| PostgreSQL | **18.7** (`pgrx` 管理实例 + PGDG 头文件) | `shared_preload_libraries = 'dogpaddle'` 加载与 `pg_ctl stop -m fast` 干净退出通过 |
| Rust 工具链 | **1.100.0** (workspace MSRV `1.99.1`, edition `2024`) | `cargo clippy --workspace --all-targets -- -D warnings` 0 警告 |
| `pgrx` / `cargo-pgrx` | **=0.20.1** (`pg18` feature) | 原生支持 PG 18，与 `dbsp` 联合编译为 `dogpaddle.so` 通过 |
| `dbsp` / `feldera-storage` / `feldera-types` | **=0.401.0** (`MIT OR Apache-2.0`) | **开源包完整包含**磁盘溢写（`min_spill_size`）、Checkpoint 持久化与重启恢复（`checkpoint().run()` / `with_init_checkpoint`）、内存上限感知（`max_rss_bytes`）与键值映射输入（`add_input_map`），且默认不替换全局内存分配器 |
| 复制协议接入 | 系统 `libpq` (`replication=database` + `pgoutput`) | BGW 主线程通过本机 Unix Socket 建临时 `pgoutput` 槽并成功拿到 `consistent_point` LSN 与 `SNAPSHOT 'export'` 快照名 |

> **体积注记**：未 strip 的 dev 调试版 `dogpaddle.so` 约 645 MB（主要来自 `dbsp` 调试符号），发布构建使用 `release` + strip 控制产物大小。

> **Phase 0 踩坑记录（关键设计约束）**：在带 XID 的事务中同步调用 `CREATE_REPLICATION_SLOT` 会与自身产生死锁（PG 建逻辑槽必须等待所有已分配 XID 的在途事务结束）。因此**建视图 SQL 函数绝不直接建逻辑复制槽**，只写目录表并提交，由无在途事务的 BGW 异步建槽并导入快照。

---

## 2. 核心架构铁律与实现方式

### 2.1 编译期强制线程隔离与防炸库

```text
+-------------------------------------------------------------------+
| PostgreSQL 18 Background Worker Process (crates/pgext)            |
|                                                                   |
|  [PG BGW 主线程 - 独占全部 PG C API]                                |
|   - SPI 事务提交、系统目录读写、PG 信号处理 (SIGTERM/SIGHUP)         |
|   - libpq 逻辑复制连接 (PQsocket 接入 WaitLatchOrSocket)           |
|   - 所有 PG ERROR 用 PgTryBuilder 拦截，严禁跨越 Rust 栈             |
|                         |                  ^                      |
|           有界通道 (Cmd) |                  | 有界通道 (Event)      |
|                         v                  |                      |
|  [独立 Rust 线程 - crates/engine (零 pgrx 依赖)]                    |
|   - 创建前 pthread_sigmask 屏蔽全部 POSIX 信号（子线程自动继承）      |
|   - 运行 dbsp::Runtime 电路 + 磁盘溢写 + Checkpoint                 |
|   - 入口包一层 catch_unwind，panic 转成 EngineEvent::Panicked      |
+-------------------------------------------------------------------+
```

- **两个 crate 形成物理隔离**：`crates/engine`（`dogpaddle-engine`）完全不依赖 `pgrx`，编译期杜绝 DBSP 线程误调任何 PG 内核 API；同时支持脱离 PG 秒级跑纯 Rust 单元测试与属性测试。
- **信号安全**：在 `std::thread::spawn` 前用 `pthread_sigmask(SIG_BLOCK, all)` 短暂屏蔽调用线程信号并在 spawn 后立即恢复，确保 DBSP 线程及其内部全部工作/存储线程从诞生起就不接收任何 PG 信号（已在 Phase 0 实测 `pg_ctl stop -m fast` 3ms 内干净退出）。

### 2.2 拓扑模型（v1）：一视图一槽一电路

- **1 个静态 Supervisor BGW**（`_PG_init` 注册）：监听目录表变更与视图状态，拉起/回收每个视图对应的动态 Worker BGW，并监控复制槽 WAL 积压。
- **每个活跃视图 1 个动态 View BGW + 1 个逻辑复制槽 + 1 个 DBSP 电路**：
  - 新建视图时互不干扰，冷启动快照天然对齐该视图自己的 `consistent_point`；
  - 单个视图异常、触发 DDL 失效或需要全量重同步时，隔离在自身边界内，不影响其他视图。

### 2.3 冷启动对齐、稳态提交与崩溃恢复不变量

1. **冷启动（对齐初始 LSN）**：
   - View BGW 在**无活动事务**状态下通过 `libpq` (`replication=database`) 执行 `CREATE_REPLICATION_SLOT <slot> LOGICAL pgoutput (SNAPSHOT 'export')`，拿到 `(consistent_point, snapshot_name)`。
   - 在同一 PG 进程内开启 `REPEATABLE READ` SPI 事务，执行 `SET TRANSACTION SNAPSHOT '<snapshot_name>'`，读取所有源表初始数据并送入 DBSP，将初始结果与 `applied_lsn = consistent_point` 原子提交到目标表和目录表。
   - 随后在复制连接上执行 `START_REPLICATION SLOT <slot> LOGICAL <consistent_point>` 进入稳态流消费。
2. **稳态幂等提交**：
   - 每个源事务（`BEGIN ... changes ... COMMIT(commit_lsn)`）在 DBSP 中完成一个同步事务步（`dbsp.transaction()`），产出输出 Z-set 增量。
   - BGW 主线程在**同一个 PG 事务**内：把增量应用到目标表 + 更新目录表 `applied_lsn = commit_lsn`。
   - **仅在该 PG 事务提交成功后**，才向 `walsender` 发送 Standby Status Update 推进槽位。
   - 重启后跳过所有 `commit_lsn <= applied_lsn` 的事务，保证不丢不重。
3. **崩溃恢复的分阶段行为**：
   - **Phase 1（无 DBSP Checkpoint）**：进程崩溃后 DBSP 内存状态丢失，BGW 重启时删除旧槽、重新走冷启动快照对齐并原子替换目标表内容。
   - **Phase 3（启用 DBSP Checkpoint）**：维护不变量 `slot.confirmed_flush <= checkpoint_lsn <= applied_lsn`。重启后从 `checkpoint_lsn` 加载本地磁盘 Checkpoint，重放 `(checkpoint_lsn, applied_lsn]` 区间内的 WAL 到 DBSP（**只更新内存状态，不写 PG 目标表**），超过 `applied_lsn` 后无缝恢复正常写回。

### 2.4 严格 SQL 语义与“宁可报错，绝不静默出错”

- **统一动态行模型（Phase 1 起直接落地）**：DBSP 公共 API 为静态泛型，动态电路统一承载 `Row(Vec<Value>)`（实现 `Ord`/`Eq`/`Hash`/`rkyv`/`feldera-size-of`）。
  - `Value` 的全序比较语义明确区分：`GROUP BY` / `DISTINCT` 将 `NULL` 归为等价；`JOIN` 等值键在进入 Join 算子前必须先过滤 `NULL` 键（`INNER JOIN` 丢弃，`LEFT JOIN` 走未匹配分支补 `NULL`）。
  - `NUMERIC` 采用精确十进制表示（禁止用 `f64` 或仅 28 位精度的 `rust_decimal`）；算术类型提升（如 `SUM(int4) -> bigint`、`SUM(int8) -> numeric`）严格对齐 PG。
- **拒绝列表（创建时直接报错）**：
  - `float4` / `float8` 上的 `SUM` / `AVG`（浮点非结合导致不同扫描顺序结果漂移，无法保证与 PG 原生逐位一致）；
  - 非 `IMMUTABLE` 函数与受会话参数影响的表达式（如 `now()`、依赖 `TimeZone` 的转换）；
  - 依赖非确定性/locale Collation 的字符串 `MIN`/`MAX`；
  - 源表为分区表、外部表、`UNLOGGED` / `TEMPORARY` 表、视图或物化视图；
  - 无主键源表未配置 `REPLICA IDENTITY FULL` 时直接拒绝（有主键源表优先利用 `dbsp::add_input_map` + patch 闭包，支持默认 `REPLICA IDENTITY` 与未变更 TOAST 列 `'u'` 补齐）。
- **目标表与 Bag 语义**：
  - 无主键输出（Bag）在目标表中维护内部多重度计数列（或按计数展开并禁止用户直写），删除与更新使用 `IS NOT DISTINCT FROM` 精确匹配 `NULL`。
- **双保险 DDL 熔断**：
  - 通过 Event Trigger 捕获源表破坏性 `ALTER`/`DROP`，自动将关联视图置为 `invalid`；
  - 结合 `pgoutput` 的 `Relation` 消息校验列定义变化，并在收到 `TRUNCATE` 时立即熔断或触发受控重同步。

---

## 3. 代码与模块划分

```text
dogpaddle/
├── Cargo.toml                     # Workspace (crates/engine, crates/pgext)
├── docs/
│   └── ARCHITECTURE.md            # 本架构文档
└── crates/
    ├── engine/                    # dogpaddle-engine（纯 Rust，零 pgrx 依赖）
    │   └── src/
    │       ├── lib.rs             # 对外导出类型与通道协议
    │       ├── runtime.rs         # 信号屏蔽线程、有界通道、panic 隔离、DBSP 生命周期 (Phase 0 已落地)
    │       ├── value.rs           # [Phase 1] 动态 Value/Row、NULL 语义、精确 NUMERIC、rkyv/SizeOf
    │       ├── pgoutput.rs        # [Phase 1] pgoutput 二进制流解码器（Relation/Begin/I/U/D/Truncate/Commit）
    │       ├── circuit.rs         # [Phase 1 -> 2] 硬编码 MVP 电路 -> 动态计划到 DBSP 电路构建器
    │       └── expr.rs            # [Phase 2] 表达式与聚合求值器
    └── pgext/                     # dogpaddle（PG 18 pgrx 扩展）
        ├── dogpaddle.control
        ├── build.rs               # 链接 libpq
        └── src/
            ├── lib.rs             # _PG_init、SQL 入口函数、pg_test (Phase 0 已落地)
            ├── shmem.rs           # 共享内存状态与唤醒信号 (Phase 0 已落地)
            ├── bgw.rs             # Supervisor BGW 与动态 View BGW 调度 (Phase 0 骨架已落地)
            ├── repl.rs            # libpq 逻辑复制客户端、COPY_BOTH、Standby Status Update (Phase 0 探针已落地)
            ├── catalog.rs         # [Phase 1] 元数据目录表（视图定义、槽位、applied_lsn、状态）
            ├── apply.rs           # [Phase 1] SPI 原子写回目标表 + 更新 applied_lsn
            ├── planner.rs         # [Phase 2] 复用 PG 解析重写后的 Query 树校验与翻译为逻辑计划
            └── ddl.rs             # [Phase 2] Event Trigger DDL 熔断与视图失效处理
```

---

## 4. 分阶段交付路线

- **Phase 0（已完成）**：PG 18.7 / `pgrx 0.20.1` / `dbsp 0.401.0` 兼容性验证；信号隔离线程 + `dbsp` 溢写与 Checkpoint 恢复实测；空扩展 + Supervisor BGW 加载与干净退出验证；`libpq` 逻辑复制槽 + 导出快照验证；输出本架构文档。
- **Phase 1（下一步：硬编码闭环 MVP）**：动态 `Row`/`Value` + `pgoutput` 解码 + `libpq` `COPY_BOTH` 消费 + 硬编码双表 Join & 聚合 DBSP 电路 + 冷启动导出快照对齐 + 原子落盘（目标表 + `applied_lsn`）+ 随机 DML 差分对账测试 & 随机 kill BGW 恢复测试。
- **Phase 2（动态 SQL 翻译与运维）**：复用 PG 重写后 `Query` 树动态构建 DBSP 电路（`WHERE`、多表 `INNER/LEFT JOIN`、`GROUP BY`、`DISTINCT`、`UNION ALL`），完善创建/删除/重建视图函数与 Event Trigger DDL 熔断。
- **Phase 3（生产加固）**：接入 `dbsp` 磁盘溢写与 Checkpoint 断点续传（严格维护 `confirmed_flush <= checkpoint_lsn <= applied_lsn`）、内存软上限保护（`max_rss_bytes`）与 WAL 复制槽积压熔断。
