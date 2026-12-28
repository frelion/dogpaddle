# DogPaddle

基于 **Feldera `dbsp`** 与 **Rust (`pgrx`)** 的 **PostgreSQL 18** 增量物化视图（Streaming Table）扩展。

核心底线是**绝对数据正确性**：任意已提交位点 `applied_lsn` 下的增量物化结果，必须与该位点原生 SQL 全量重算的多重集结果完全一致。

详细架构与设计细节见 [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)。

## 核心能力

- **纯血 DBSP 增量计算**：所有多表 `INNER/LEFT JOIN`、`WHERE`、`GROUP BY` / 全局聚合（`COUNT(*)`、`COUNT/SUM/AVG/MIN/MAX`、`COUNT/SUM/AVG DISTINCT`）、`DISTINCT`、`UNION ALL` 与撤销全部在 `dbsp` 内完成，不做 Delta SQL 改写。
- **编译期强制线程隔离**：`crates/engine`（`dogpaddle-engine`）零 `pgrx` 依赖；DBSP 运行在屏蔽全部 POSIX 信号的独立 Rust 线程中，与 PG BGW 主线程仅通过有界通道通信，panic 绝不跨 FFI 边界。
- **生产级持久化与自保护（Phase 3）**：
  - **DBSP 磁盘溢写与内存软上限**：通过 `dogpaddle.storage_dir`、`dogpaddle.min_spill_bytes`、`dogpaddle.max_rss_mb` 防止大状态 OOM 炸库。
  - **两阶段 Checkpoint 与静默重放热恢复**：严格维护 `slot.confirmed_flush_lsn <= checkpoint_lsn <= applied_lsn` 不变量；崩溃或重启后从本地 Checkpoint 热恢复并静默重放 `(checkpoint_lsn, applied_lsn]` 区间内的 WAL（不重复写 PG 目标表），仅当 Checkpoint 缺失或损坏时自动降级为冷启动快照重同步。
  - **WAL 复制槽积压熔断**：Supervisor BGW 实时监控 `pg_replication_slots` 积压，超过 `dogpaddle.max_slot_lag_kb` 立即熔断视图、停 Worker 并删槽释放 WAL 磁盘占用。
  - **防误操作与 DDL 熔断**：目标表默认禁止直接 DML/`TRUNCATE`；源表发生 `ALTER`/`DROP` 时由 Event Trigger 自动将关联视图标记为 `invalid` 并释放复制槽。

## 项目结构

- `crates/engine` (`dogpaddle-engine`)：纯 Rust DBSP 计算运行时（零 `pgrx` 依赖），包含动态 `Value`/`Row`/精确 `PgNumeric`、`pgoutput` 二进制解码、`LogicalPlan` 与表达式求值器、动态 DBSP 电路构建器、磁盘溢写与两阶段 Checkpoint/GC。
- `crates/pgext` (`dogpaddle`)：PostgreSQL 18 `pgrx` 扩展，负责复用 PG `Query` 树解析翻译、`libpq` 逻辑复制消费、Supervisor/View BGW 调度、SPI 原子落盘、目标表防直写与 Event Trigger DDL 熔断。

## SQL 使用示例

```sql
CREATE EXTENSION dogpaddle;

-- 创建增量物化视图（支持 WHERE、多表 INNER/LEFT JOIN、GROUP BY、DISTINCT、UNION ALL）
SELECT dogpaddle.create_streaming_table('sales_summary', $$
    SELECT
        c.id AS customer_id,
        c.name AS customer_name,
        COUNT(*) AS order_count,
        SUM(o.amount) AS total_amount,
        AVG(o.amount) AS avg_amount
    FROM customers c
    INNER JOIN orders o ON c.id = o.customer_id
    WHERE o.status = 'paid'
    GROUP BY c.id, c.name
$$);

-- 查看增量同步状态、已应用位点与 Checkpoint 位点
SELECT view_name, status, applied_lsn, checkpoint_lsn, checkpoint_uuid, last_error
FROM dogpaddle.views;

-- 手动全量重同步 / 删除
SELECT dogpaddle.refresh_streaming_table('sales_summary');
SELECT dogpaddle.drop_streaming_table('sales_summary');
```

## 配置参数（`postgresql.conf`）

| 参数 | 默认值 | 生效方式 | 说明 |
| --- | --- | --- | --- |
| `dogpaddle.enabled` | `on` | 重启 | 是否启动 Supervisor BGW |
| `dogpaddle.database` | `'postgres'` | 重启 | BGW 连接的数据库名 |
| `dogpaddle.storage_dir` | `<PGDATA>/dogpaddle_state` | 重启 | DBSP 磁盘溢写与 Checkpoint 存储根目录 |
| `dogpaddle.min_spill_bytes` | `65536` | `SIGHUP` | DBSP 批次溢写阈值（字节，`0` 表示积极溢写） |
| `dogpaddle.max_rss_mb` | `512` | `SIGHUP` | 单视图 DBSP 内存软上限（MiB，`0` 表示不限） |
| `dogpaddle.checkpoint_interval_tx` | `100` | `SIGHUP` | 每累计多少个源事务做一次 Checkpoint（`0` 禁用计数触发） |
| `dogpaddle.checkpoint_interval_sec` | `30` | `SIGHUP` | 距上次 Checkpoint 超过多少秒自动做一次 Checkpoint（`0` 禁用时间触发） |
| `dogpaddle.max_slot_lag_kb` | `1048576` (1 GiB) | `SIGHUP` | 复制槽 WAL 积压熔断阈值（KiB，`0` 禁用熔断） |

## 开发与测试（PG 18）

需要：Rust >= 1.99.1、`cargo-pgrx = 0.20.1`、PostgreSQL 18、`libpq-dev`。

```bash
# 1. 纯 Rust 引擎单测（信号隔离、动态行/PgNumeric、LEFT JOIN/聚合差分、溢写与静默重放恢复）
cargo test -p dogpaddle-engine

# 2. PG 18 扩展集成测试
cargo pgrx test pg18

# 3. 安装扩展并运行真实 PG 18 全套端到端差分对账 + DDL 熔断 + 崩溃热恢复 + WAL 积压熔断测试
cargo pgrx install --pg-config /home/antigravity/.pgrx/18.7/pgrx-install/bin/pg_config
python3 tests/phase1_e2e.py
python3 tests/phase2_e2e.py
python3 tests/phase3_e2e.py

# 4. 静态检查
cargo clippy --workspace --all-targets -- -D warnings
```
