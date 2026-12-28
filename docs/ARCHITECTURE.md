# DogPaddle 架构与模块设计

DogPaddle 是一个面向 **PostgreSQL 18**、以 **Feldera `dbsp`** 为唯一增量计算引擎的增量物化视图（Streaming Table）扩展。核心底线是**绝对数据正确性**：当视图元数据记录的已应用位点为 `applied_lsn = L` 时，目标表的多重集内容必须与在 `L` 时刻对原生 SQL 执行全量重算的结果完全一致。

---

## 1. 环境与依赖基线

| 组件 | 实测版本 / 协议 | 关键结论 |
| --- | --- | --- |
| PostgreSQL | **18.7** (`pgrx` 管理实例 + PGDG 头文件) | `shared_preload_libraries = 'dogpaddle'` 加载与 `pg_ctl stop -m fast` 干净退出通过 |
| Rust 工具链 | **1.100.0** (workspace MSRV `1.99.1`, edition `2024`) | `cargo clippy --workspace --all-targets -- -D warnings` 0 警告 |
| `pgrx` / `cargo-pgrx` | **=0.20.1** (`pg18` feature) | 原生支持 PG 18，与 `dbsp` 联合编译为 `dogpaddle.so` 通过 |
| `dbsp` / `feldera-storage` / `feldera-types` | **=0.401.0** (`MIT OR Apache-2.0`) | 开源包完整包含磁盘溢写（`min_spill_size`）、Checkpoint 持久化与重启恢复（`checkpoint().run()` / `gc_checkpoint` / `with_init_checkpoint`）、内存软上限（`max_rss_bytes`）与键值映射输入（`add_input_map`），不替换 PG 全局内存分配器 |
| 复制协议接入 | 系统 `libpq` (`replication=database` + `pgoutput`) | BGW 主线程通过本机 Unix Socket 建逻辑槽、`SNAPSHOT 'export'` 快照对齐与 `COPY_BOTH` 消费 WAL |

> **关键设计约束**：在带 XID 的事务中同步调用 `CREATE_REPLICATION_SLOT` 会与自身产生 SnapBuild 死锁。因此 `dogpaddle.create_streaming_table()` 绝不直接建复制槽，只负责校验/翻译 SQL、建目标表、建 Publication 并写目录表提交，由无在途事务的 View BGW 异步建槽并导入导出快照。

---

## 2. 核心架构与安全不变量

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
|   - 运行 dbsp::Runtime 电路 + 磁盘溢写 + Checkpoint + max_rss_bytes  |
|   - 入口包一层 catch_unwind，panic 转成 EngineEvent::Panicked      |
+-------------------------------------------------------------------+
```

- **物理 crate 隔离**：`crates/engine` 完全不依赖 `pgrx`，编译期杜绝 DBSP 线程误调任何 PG 内核 API。
- **信号安全**：`std::thread::spawn` 前用 `pthread_sigmask(SIG_BLOCK, all)` 短暂屏蔽调用线程信号并在 spawn 后立即恢复，保证 DBSP 及其存储线程绝不抢夺 PG 的 `SIGTERM`/`SIGHUP`/`SIGUSR1`。

### 2.2 拓扑模型：一视图一槽一电路

- **1 个静态 Supervisor BGW**（`_PG_init` 注册）：巡检 `dogpaddle.views`，拉起/回收每个活跃视图的动态 View BGW；在视图 `dropping`/`invalid`/`error` 时停 Worker、删槽并清理磁盘存储目录；同时周期性检查 `pg_replication_slots` 的 WAL 积压并执行超限熔断。
- **每个活跃视图 1 个动态 View BGW + 1 个逻辑复制槽 + 1 个 DBSP 电路 + 1 个独立磁盘目录**（`<storage_dir>/view_<view_id>`）：
  - 视图之间完全故障隔离，单个视图 DDL 失效、重同步或超限熔断不影响其他视图。

### 2.3 冷启动对齐、稳态提交、两阶段 Checkpoint 与崩溃热恢复

1. **冷启动（对齐初始 LSN）**：
   - View BGW 在无活动事务状态下清空自身存储目录，通过 `libpq` 执行 `CREATE_REPLICATION_SLOT <slot> LOGICAL pgoutput (SNAPSHOT 'export')`，拿到 `(consistent_point, snapshot_name)`。
   - 另起一条只读 `libpq` 连接执行 `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET TRANSACTION SNAPSHOT '<snapshot_name>'`，扫描所有源表送入 DBSP 计算初始增量，并立刻落盘初始 Checkpoint `cp0`。
   - 在**同一个 PG SPI 事务**内：替换目标表内容 + 写入 `status = 'active', applied_lsn = consistent_point, checkpoint_lsn = consistent_point, checkpoint_uuid = cp0`。
   - 提交后再启动 `START_REPLICATION SLOT <slot> LOGICAL <consistent_point>`。

2. **稳态幂等提交与不变量 `confirmed_flush_lsn <= checkpoint_lsn <= applied_lsn`**：
   - 每个源事务（`Begin ... changes ... Commit(end_lsn)`）在 DBSP 内执行同步一步，产出合并后的 Z-set 增量；BGW 主线程在**同一个 PG SPI 事务**内写入目标表并推进 `applied_lsn = end_lsn`。
   - 未触发 Checkpoint 时，View BGW **绝不**把 `StandbyStatusUpdate` 推进到 `checkpoint_lsn` 之后（包括收到 `Keepalive` 时，仅当 `!in_tx && applied_lsn == checkpoint_lsn` 才允许推进 `confirmed_flush`）。
   - 达到 `dogpaddle.checkpoint_interval_tx` 或 `dogpaddle.checkpoint_interval_sec`（含空闲定时刷盘）时，执行**崩溃原子两阶段 Checkpoint 轮换**：
     1. DBSP 写新 Checkpoint `U_new` 到磁盘（此时旧 Checkpoint `U_old` 仍保留完好）；
     2. 在 PG 事务中提交 `UPDATE dogpaddle.views SET checkpoint_lsn = applied_lsn, checkpoint_uuid = U_new`；
     3. 仅在 PG 目录提交成功后，执行 `gc_checkpoints(keep = U_new)` 清理旧 Checkpoint，并向 PG 发送 `StandbyStatusUpdate(checkpoint_lsn)` 释放旧 WAL。

3. **热恢复与静默重放（Warm Resume + Silent Replay）**：
   - View BGW 重启且目录中视图为 `active` 时，先校验：Checkpoint 目录存在、复制槽存在、且满足 `applied_lsn == checkpoint_lsn` 或 `confirmed_flush_lsn <= checkpoint_lsn`。
   - 满足条件则直接通过 `with_init_checkpoint(checkpoint_uuid)` 加载磁盘状态，并从 `checkpoint_lsn` 启动 `START_REPLICATION`（**不重新扫描源表**）：
     - `end_lsn <= checkpoint_lsn`：跳过；
     - `checkpoint_lsn < end_lsn <= applied_lsn`：**静默重放**——送入 DBSP 恢复内存状态，丢弃输出增量，**不写 PG 目标表**；
     - `end_lsn > applied_lsn`：无缝恢复正常增量写回。
   - 若 Checkpoint 目录缺失、损坏或槽位不满足不变量，自动打印日志并安全降级回**冷启动快照重同步**，绝不静默出错。

### 2.4 严格 SQL 语义与“宁可报错，绝不静默出错”

- **统一动态行模型**：`Row(Vec<Value>)` 实现 `Ord`/`Eq`/`Hash`/`rkyv`/`OrdRepr`/`SizeOf`；精确任意精度 `PgNumeric` 对齐 PG 18 `numeric.c::select_div_scale` 与 half-away-from-zero 舍入；`JOIN` 等值键严格遵循 SQL `NULL != NULL`（`LEFT JOIN` 未匹配与 `NULL` 键行补 `NULL`），`GROUP BY` / `DISTINCT` 按 `IS NOT DISTINCT FROM` 归组。
- **拒绝列表（创建时直接报错）**：
  - `float4` / `float8` 上的 `SUM` / `AVG`；
  - 非 `IMMUTABLE` 函数与会话相关表达式；
  - 文本上的 `MIN` / `MAX` 及非 `C`/`POSIX` Collation 的字符串顺序比较；
  - 非普通表（分区表、外部表、`UNLOGGED`/`TEMP` 表、视图/物化视图）；
  - 无主键源表未设置 `REPLICA IDENTITY FULL`（有主键源表使用 `dbsp::add_input_map` + patch 闭包，支持默认 `REPLICA IDENTITY` 与未变更 TOAST 列 `'u'` 补齐）。
- **防误操作与双保险 DDL 熔断**：
  - 目标表挂载 `BEFORE INSERT/UPDATE/DELETE/TRUNCATE` 触发器，阻断非 `dogpaddle.internal_apply = 'on'` 的直接写入；
  - `ddl_command_end` + `sql_drop` Event Trigger 捕获源表 `ALTER`/`DROP`，自动置 `invalid` 并由 Supervisor 停 Worker、删槽与清存储目录；同时 `pgoutput` `Relation` 消息逐列校验 schema drift，`TRUNCATE` 触发受控冷启动重同步。

---

## 3. 代码与模块划分

```text
dogpaddle/
├── Cargo.toml                     # Workspace (crates/engine, crates/pgext)
├── docs/
│   └── ARCHITECTURE.md            # 本架构文档
├── tests/
│   ├── phase1_e2e.py              # Phase 1 端到端测试（TOAST/NUMERIC/回滚/TRUNCATE/随机120事务/崩溃恢复）
│   ├── phase2_e2e.py              # Phase 2 端到端测试（15种SQL拒绝/3表JOIN/空表聚合/Bag重复/DDL熔断/5视图并发）
│   └── phase3_e2e.py              # Phase 3 端到端测试（溢写/Checkpoint轮换/SIGTERM与kill-9静默重放热恢复/损坏降级/WAL积压熔断）
└── crates/
    ├── engine/                    # dogpaddle-engine（纯 Rust，零 pgrx 依赖）
    │   └── src/
    │       ├── lib.rs             # 对外导出类型与通道协议
    │       ├── runtime.rs         # 信号屏蔽线程、有界通道、panic 隔离、DBSP 溢写/两阶段 Checkpoint/GC/max_rss_bytes
    │       ├── value.rs           # 动态 Value/Row/RowPatch、NULL 语义、精确 PgNumeric、rkyv/OrdRepr/SizeOf
    │       ├── pgoutput.rs        # 纯 Rust pgoutput v1 二进制流解码器
    │       ├── plan.rs            # 可序列化 LogicalPlan / Expr / AggSpec / SourceMutation
    │       ├── expr.rs            # SQL 三值逻辑与精确算术/类型转换求值器
    │       ├── circuit.rs         # Phase 1 硬编码双表 Join+聚合电路及 400 步随机差分测试
    │       └── dynamic_circuit.rs # Phase 2 运行时动态 DBSP 电路构建器（PK Map / Bag ZSet / JOIN / Agg / Distinct / UnionAll）
    └── pgext/                     # dogpaddle（PG 18 pgrx 扩展）
        ├── dogpaddle.control
        ├── build.rs               # 链接 libpq
        └── src/
            ├── lib.rs             # _PG_init、SQL API（create/drop/refresh_streaming_table）、pg_test
            ├── shmem.rs           # 共享内存状态与唤醒信号
            ├── bgw.rs             # GUCs、Supervisor BGW（含 WAL 积压熔断）与 View BGW（冷启动/热恢复/静默重放/定时 Checkpoint）
            ├── repl.rs            # libpq 逻辑复制客户端、COPY_BOTH、Standby Status Update
            ├── planner.rs         # 复用 PG 18 raw_parser + pg_analyze_and_rewrite_fixedparams 校验与翻译为 LogicalPlan
            ├── catalog.rs         # dogpaddle.views/view_sources、防直写触发器、Event Trigger DDL 熔断与槽位查询
            └── apply.rs           # 通用导出快照扫描、pgoutput -> SourceMutation 翻译与 SPI 原子落盘
```

---

## 4. 分阶段交付状态

- **Phase 0（已完成）**：PG 18.7 / `pgrx 0.20.1` / `dbsp 0.401.0` 兼容性验证；信号隔离线程 + `dbsp` 溢写与 Checkpoint 恢复实测；空扩展 + Supervisor BGW 加载与干净退出验证；`libpq` 逻辑复制槽 + 导出快照验证。
- **Phase 1（已完成）**：动态 `Row`/`Value`/精确 `PgNumeric` + `pgoutput` 解码 + `libpq` `COPY_BOTH` + 冷启动导出快照对齐 + SPI 原子落盘（目标表 + `applied_lsn`）+ 随机 DML 差分对账与崩溃恢复。
- **Phase 2（已完成）**：复用 PG 18 解析重写后的 `Query` 树动态构建 DBSP 电路（`WHERE`、多表 `INNER/LEFT JOIN`、`GROUP BY`/空表全局聚合、`DISTINCT`、`UNION ALL`、PK 与非 PK Bag 表），补齐 `create/drop/refresh_streaming_table`、目标表防直写与 Event Trigger DDL 熔断。
- **Phase 3（已完成）**：接入 `dbsp` 磁盘溢写、崩溃原子两阶段 Checkpoint/GC 与静默重放热恢复（严格维护 `confirmed_flush <= checkpoint_lsn <= applied_lsn`）、内存软上限保护（`max_rss_bytes`）、Checkpoint 损坏自动降级冷启动以及 `SIGHUP` 动态生效的 WAL 复制槽积压熔断。
