# DogPaddle

基于 **Feldera `dbsp`** 与 **Rust (`pgrx`)** 的 **PostgreSQL 18** 增量物化视图（Streaming Table）扩展。

核心底线是**绝对数据正确性**：任意已提交位点 `applied_lsn` 下的增量物化结果，必须与该位点原生 SQL 全量重算的多重集结果完全一致。

工程准则见 [`AGENTS.md`](AGENTS.md)，详细架构设计见 [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)。

## 实操演示

![DogPaddle tmux 实操演示](docs/demo/demo.svg)

一个真实的 PostgreSQL 18 + tmux 三分屏会话（约 36 秒，循环播放）：

- **左：写入端** — 在 `psql` 中创建 `revenue_by_tier`（`JOIN + WHERE + GROUP BY`），随后对源表执行 `INSERT`、`UPDATE`（客户升级，行在分组间迁移）、`DELETE`（撤销），最后演示不支持的 SQL（`ORDER BY`）被明确拒绝（Fail-Closed）。
- **右上：DogPaddle 流式表** — 每次提交后由 WAL → `dbsp` 增量更新，无需 `REFRESH`。
- **右下：原生 PG 全量重算** — 同一查询直接对源表实时执行，作为 ground truth 逐步对账。

动画不是手绘：由 [`docs/demo/record_demo.py`](docs/demo/record_demo.py) 驱动真实的 PG 18 与 tmux，录制 tmux 客户端的原始终端输出（[`demo.cast`](docs/demo/demo.cast)，asciicast v2），再用 `svg-term-cli` 渲染为 SVG。重新生成：

```bash
python3 docs/demo/record_demo.py docs/demo/demo.cast
npx svg-term-cli --in docs/demo/demo.cast --out docs/demo/demo.svg --window --width 110 --height 32 --no-cursor --padding 12
```

> **说明**：增量结果中的 `NUMERIC` 以规范形式存储，显示为 `120.5`，而原生 `SUM` 保留输入标度显示为 `120.50`。两者数值相等（多重集对账 `EXCEPT ALL` 为 0 差异），仅文本显示的小数位不同。

## 核心能力

- **纯血 DBSP 增量计算**：所有多表 `INNER/LEFT/RIGHT/FULL OUTER JOIN`、非递归 `WITH` CTE、`FROM` 派生子查询、`WHERE`（含 `IN`/`NOT IN`/`BETWEEN`/`LIKE`/`NOT LIKE`）、`GROUP BY` / `HAVING` / 全局聚合（`COUNT(*)`、`COUNT/SUM/AVG/MIN/MAX`、`COUNT/SUM/AVG DISTINCT`）、`DISTINCT`、`UNION` / `UNION ALL`、确定性不可变标量函数（`LOWER`/`UPPER` 限 C Collation、`LENGTH`/`CHAR_LENGTH`、`SUBSTR`/`SUBSTRING`、`DATE_TRUNC`/`EXTRACT` 限 `DATE`/`TIMESTAMP`）与撤销全部在 `dbsp` 内完成，不做 Delta SQL 改写；支持 `BOOL`/`INT2`/`INT4`/`INT8`/`NUMERIC`/`TEXT`/`BYTEA`/`DATE`/`TIMESTAMP`/`TIMESTAMPTZ`/`UUID`。
- **三层正交架构 & 依赖倒置**：
  - `crates/core`（`dogpaddle-core`）：零 PG、零 DBSP 依赖的内核（类型、IR、求值、`pgoutput` 解码与映射、抽象 Port、`LsnWatermark`、Sans-I/O 视图同步与 Supervisor 状态机）。
  - `crates/engine`（`dogpaddle-engine`）：只依赖 `core` + `dbsp`（零拷贝 `DbspRow` 桥接、按算子拆分的电路编译器、信号屏蔽隔离线程、Spill / 两阶段 Checkpoint / GC）。
  - `crates/pgext`（`dogpaddle`）：唯一依赖 `pgrx` / `libpq` 的外层适配与组合根（`kernel/` 薄 `unsafe` 笼子、`frontend/` 纯安全 Rust 校验翻译、`catalog/` 目录与 DDL 熔断、`sink/` 写回适配器、`control/` BGW 装配）。
- **生产级持久化与自保护**：
  - **DBSP 磁盘溢写与内存软上限**：`dogpaddle.storage_dir`、`dogpaddle.min_spill_bytes`、`dogpaddle.max_rss_mb`。
  - **两阶段 Checkpoint 与静默重放热恢复**：严格维护 `slot.confirmed_flush_lsn <= checkpoint_lsn <= applied_lsn`；重启或 `kill -9` 后热恢复并静默重放 `(checkpoint_lsn, applied_lsn]`（不重复写 PG 目标表）；Checkpoint 缺失或损坏时自动降级冷启动重同步。
  - **WAL 复制槽积压熔断**：Supervisor BGW 实时监控 `pg_replication_slots`，超 `dogpaddle.max_slot_lag_kb` 立即置 `error`、停 Worker 并删槽。
  - **防误操作与 DDL 熔断**：目标表默认阻断直接 DML/`TRUNCATE`；源表 `ALTER`/`DROP` 由 Event Trigger 自动置 `invalid` 并释放复制槽与磁盘目录。

## 架构概览

```mermaid
flowchart LR
    A["PG 源表 (WAL)"] --> B["Decoder (解码一次)"]
    B --> C["本地日志 (滚动保存)"]
    C --> D["固定 K 个 Worker (DBSP 算增量)"]
    D --> E["结果表 (原子写回)"]
```

1. **一条主线**：唯一的 `Decoder` 从共享复制槽读取一次 WAL、写入本地分段日志并立刻释放 PG `pg_wal`；固定 `K` 个常驻 `Pool Worker` 各自读日志，用 `DBSP` 算出增量并同事务写回结果表。
2. **新视图冷启动**：由限流的一次性 `Bootstrap Worker` 用临时槽导出一致快照并落盘初始 Checkpoint，完成后立即删临时槽并退出，交回 `Pool Worker` 接管。
3. **后台管家（Supervisor）**：负责拉起/看护上述进程、同步共享 Publication 与滚动清理过期本地日志。

> 想逐层下钻查看冷启动时序、三段位点不变量、崩溃静默重放与三层代码导航，见 [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)。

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

-- 查看全局健康快照（Supervisor PID、日志位点、视图计数、共享槽滞后字节）
SELECT * FROM dogpaddle.status();

-- 查看各视图同步状态、已应用位点、Checkpoint 位点与 WAL 滞后字节
SELECT view_name, status, applied_lsn, checkpoint_lsn, wal_lag_bytes, uncheckpointed_bytes, last_error
FROM dogpaddle.view_status;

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
| `dogpaddle.max_slot_lag_kb` | `1048576` (1 GiB) | `SIGHUP` | 共享复制槽 WAL 积压兜底熔断阈值（KiB，`0` 禁用） |
| `dogpaddle.max_journal_mb` | `1024` (1 GiB) | `SIGHUP` | 本地变更日志总大小滚动上限（MiB，超限按 FIFO 淘汰最老段，落后视图自动冷启动自愈） |
| `dogpaddle.journal_segment_mb` | `64` | `SIGHUP` | 单个本地变更日志分段文件的切段目标大小（MiB） |
| `dogpaddle.worker_pool_size` | `4` | 重启 | 固定常驻 View Pool Worker 进程数（`active` 视图按 `view_id % K` 分片托管） |
| `dogpaddle.max_bootstrap_workers` | `2` | `SIGHUP` | 并发冷启动/重同步 Bootstrap 短进程上限 |

## 开发与测试（PG 18）

需要：Rust >= 1.99.1、`cargo-pgrx = 0.20.1`、PostgreSQL 18、`libpq-dev`。

```bash
# 1. 定量熵增门禁（内置 clippy::cognitive_complexity 与 -D warnings 零警告红线）
python3 scripts/entropy.py check

# 2. 纯 Rust 单测（core 语义/协议/状态机故障注入 + engine DBSP 差分与 Checkpoint）
cargo test --workspace --exclude dogpaddle

# 3. PG 18 扩展集成测试并重新安装非测试版扩展
cargo pgrx test pg18
cargo pgrx install --pg-config /home/antigravity/.pgrx/18.7/pgrx-install/bin/pg_config

# 4. 正交 PG 18 端到端日常门禁（语义契约 + 持久化容错）
python3 tests/e2e_correctness.py
python3 tests/e2e_resilience.py

# 5. 按需性能基线与极限边界 / 差分模糊与混沌 soak（可通过 DOGPADDLE_BIG_TX_ROWS=500000 放大压测）
python3 tests/e2e_bench.py
python3 tests/e2e_chaos_fuzz.py
```
