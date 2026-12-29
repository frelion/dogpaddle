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
  - **DBSP 磁盘溢写与进程级内存预算**：`dogpaddle.storage_dir`、`dogpaddle.max_memory_mb`（按 Pool Worker 进程动态均摊至活跃视图）。
  - **两阶段 Checkpoint 与静默重放热恢复**：严格维护 `slot.confirmed_flush_lsn <= checkpoint_lsn <= applied_lsn`；重启或 `kill -9` 后热恢复并静默重放 `(checkpoint_lsn, applied_lsn]`（不重复写 PG 目标表）；Checkpoint 缺失或损坏时自动降级冷启动重同步。
  - **本地日志滚动上限与 WAL 兜底熔断**：统一受 `dogpaddle.max_disk_mb` 约束，超限按 FIFO 淘汰旧段并自动重同步落后视图；共享槽滞后超限时置 `error`、停 Worker 并删槽。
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

-- 等待视图应用完当前会话之前已提交的 WAL（read-your-own-writes 同步屏障）
SELECT dogpaddle.wait_for_sync('sales_summary', 5000);

-- 查看全局健康与预算快照（进程存活、内存/磁盘预算与实际占用、日志字节、视图计数、槽滞后）
SELECT * FROM dogpaddle.status();

-- 查看单视图详情（阶段与进度、血缘、吞吐与延迟、写模式、分片、resync 次数与滞后）
SELECT view_name, status, phase, progress_pct, lag_seconds, wal_lag_bytes,
       tx_applied_total, deltas_applied_total, last_apply_ms, resync_count,
       worker_shard, write_mode, source_tables, last_error
FROM dogpaddle.view_status;

-- 手动全量重同步 / 删除
SELECT dogpaddle.refresh_streaming_table('sales_summary');
SELECT dogpaddle.drop_streaming_table('sales_summary');
```

## 配置参数（`postgresql.conf`）

仅暴露 **5 个正交预算参数**（全部有安全默认值，零配置可跑；受 `entropy.py` `public_guc_count` 门禁守护）：

| 参数 | 默认值 | 生效方式 | 说明 |
| --- | --- | --- | --- |
| `dogpaddle.database` | `'postgres'` | 重启 | 挂载的目标数据库名 |
| `dogpaddle.storage_dir` | `<PGDATA>/dogpaddle_state` | 重启 | DBSP 溢写、Checkpoint 与本地日志根目录 |
| `dogpaddle.worker_pool_size` | `4` | 重启 | 常驻计算进程数（`1..64`），`bootstrap` 并发自动推导为 `clamp(K/2, 1, 4)` |
| `dogpaddle.max_memory_mb` | `512` | `SIGHUP` | 每个 Pool Worker 进程内存软上限（MiB，`0` 不限），按活跃视图数动态均摊 |
| `dogpaddle.max_disk_mb` | `1024` | `SIGHUP` | 磁盘预算（MiB）：同时作为本地日志滚动上限、分段目标（`clamp(M/16, 1, 64)` MiB）与共享槽 WAL 滞后熔断阈值 |

> 禁用扩展只需从 `shared_preload_libraries` 移除 `dogpaddle`；底层调优与测试钩子已通过 `NO_SHOW_ALL` 隐藏。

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

## Docker 与权限模型

```bash
# 直接使用预构建镜像
docker run -d --name dogpaddle -e POSTGRES_PASSWORD=postgres -p 5432:5432 ghcr.io/frelion/dogpaddle:v0.1.0

# 或本地从源码构建
docker build -t dogpaddle:pg18 .
docker run -d --name dogpaddle -e POSTGRES_PASSWORD=postgres -p 5432:5432 dogpaddle:pg18
```

已有 PostgreSQL 18（Linux x86_64）也可直接下载 GitHub Release 的 `dogpaddle-v0.1.0-pg18-linux-x86_64.tar.gz`：

```bash
tar -xzf dogpaddle-v0.1.0-pg18-linux-x86_64.tar.gz
sudo cp dogpaddle-v0.1.0-pg18-linux-x86_64/lib/* "$(pg_config --pkglibdir)/"
sudo cp dogpaddle-v0.1.0-pg18-linux-x86_64/share/extension/dogpaddle* "$(pg_config --sharedir)/extension/"
```

在 `postgresql.conf` 中添加 `shared_preload_libraries = 'dogpaddle'` 与 `wal_level = logical` 并重启 PostgreSQL，然后执行 `CREATE EXTENSION dogpaddle;`。

- **普通业务角色**：默认可查 `dogpaddle.view_status`、调用 `dogpaddle.wait_for_sync`（`SECURITY DEFINER` + 固定 `search_path = pg_catalog, dogpaddle`）；目标表按需 `GRANT SELECT`。
- **受控管理面**：`dogpaddle.views` / `dogpaddle.view_sources` 与 `create_streaming_table` / `drop_streaming_table` / `refresh_streaming_table` / `status` 均对 `PUBLIC` 回收权限，仅扩展拥有者（超级用户）或显式授权角色可执行。
- **触发器安全**：防直写触发器与 DDL 熔断事件触发器均固定 `search_path = pg_catalog, dogpaddle`（DDL 熔断函数为 `SECURITY DEFINER`，增删无关列/表参数不误伤活跃视图，破坏性 DDL 按 fail-closed 自动置 `invalid`）。
- **CI/CD 门禁**：[.github/workflows/ci.yml](.github/workflows/ci.yml) 在每次 `push`/`PR` 上自动执行 `entropy.py check`、纯 Rust 单测、PG 18 `pgrx test` 及 `e2e_correctness.py` / `e2e_resilience.py`；[.github/workflows/release.yml](.github/workflows/release.yml) 在推送 `v*` 标签时自动构建并冒烟验证 Docker 镜像、打包 PG 18 预编译包、推送 GHCR 并发布 GitHub Release。
