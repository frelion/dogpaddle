# DogPaddle

基于 **Feldera `dbsp`** 与 **Rust (`pgrx`)** 的 **PostgreSQL 18** 增量物化视图（Streaming Table）扩展。

核心底线：**任意已提交位点 `applied_lsn` 下，目标表结果与该位点原生 SQL 全量重算 100% 逐行一致（宁可明确报错，绝不静默出错）。**

- **完整使用 / 运维 / AI 提示词手册**：[`docs/USAGE.md`](docs/USAGE.md)（SQL 白名单、API 全列定义、容量规划、告警与排障）
- **架构设计与源码导航**：[`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)
- **工程宪法与开发准则**：[`AGENTS.md`](AGENTS.md)

---

## 30 秒跑起来

### 1. 启动 PostgreSQL 18 + DogPaddle

```bash
# 方式 A：直接使用预构建 Docker 镜像（已预配 shared_preload_libraries 与 wal_level=logical）
docker run -d --name dogpaddle -e POSTGRES_PASSWORD=postgres -p 5432:5432 ghcr.io/frelion/dogpaddle:v0.2.0
```

> **已有 PG 18（Linux x86_64）**：从 [Releases](https://github.com/frelion/dogpaddle/releases/tag/v0.2.0) 下载 `dogpaddle-v0.2.0-pg18-linux-x86_64.tar.gz`，解压后把 `lib/*` 和 `share/extension/dogpaddle*` 拷入 `pg_config --pkglibdir` 与 `pg_config --sharedir`/extension/，在 `postgresql.conf` 加入 `shared_preload_libraries = 'dogpaddle'` 和 `wal_level = logical` 并重启（详见 [`docs/USAGE.md`](docs/USAGE.md#1-30-秒跑起来)）。

### 2. 启用并创建流式表

```sql
CREATE EXTENSION dogpaddle;

-- 源表必须是带 PRIMARY KEY（或 REPLICA IDENTITY FULL）的普通永久表
CREATE TABLE public.orders (
    id BIGINT PRIMARY KEY,
    region TEXT NOT NULL,
    status TEXT NOT NULL,
    amount NUMERIC(12, 2) NOT NULL
);

-- 异步冷启动（返回 view_id）；此后自动通过 WAL -> DBSP 实时增量维护，无需 REFRESH
SELECT dogpaddle.create_streaming_table('public.sales_summary', $$
    SELECT region, COUNT(*) AS order_cnt, SUM(amount) AS total_amount
    FROM public.orders
    WHERE status = 'paid'
    GROUP BY region
$$);

-- 强一致读己之写屏障（追平返回 true，超时返回 false，error/invalid 立刻报错）
SELECT dogpaddle.wait_for_sync('public.sales_summary', 5000);
SELECT * FROM public.sales_summary;

-- 监控与维护
SELECT * FROM dogpaddle.status();                                 -- 全局 17 列快照（paused_views / error_views / invalid_views）
SELECT view_name, status, phase, progress_pct, lag_seconds, last_error
FROM dogpaddle.view_status;                                       -- 单视图 28 列详情（非 pg_read_all_stats 角色对 query_sql/source_tables/last_error 自动脱敏为 NULL）
SELECT dogpaddle.pause_streaming_table('public.sales_summary');   -- 暂停维护（保留目标表，恢复时热续传或自动冷启动）
SELECT dogpaddle.resume_streaming_table('public.sales_summary');  -- 恢复维护
SELECT dogpaddle.refresh_streaming_table('public.sales_summary'); -- 手动重同步并重置退避
SELECT dogpaddle.drop_streaming_table('public.sales_summary');    -- 异步删除与资源清理
```

---

## SQL 速查（AI 必读）

- **支持**：`INNER/LEFT/RIGHT/FULL OUTER JOIN`、非递归 `WITH` CTE、`FROM` 子查询、`WHERE`（`IN`/`BETWEEN`/`LIKE`）、`GROUP BY`/`HAVING`/全局聚合（`COUNT`/`SUM`/`AVG`/`MIN`/`MAX`/`BOOL_OR`/`BOOL_AND`/`EVERY`、`DISTINCT` 聚合与 `FILTER (WHERE ...)`）、`DISTINCT`、`UNION`/`UNION ALL`、全局 Top-K（`ORDER BY ... LIMIT K [OFFSET M]`）、**分组 Top-K 快速路径**（子查询/CTE 内 `ROW_NUMBER() OVER ([PARTITION BY ...] ORDER BY ...)` + 外层 `WHERE` 常量上界 `<=`/`<`/`=`/`BETWEEN`）、**通用窗口函数**（`LAG`/`LEAD` 含自定义/负/`NULL` 偏移与默认值、`FIRST_VALUE`/`LAST_VALUE`（需非空 `ORDER BY`）、`ROW_NUMBER`/`RANK`/`DENSE_RANK`、全分区/累计/常量滑动窗口聚合 `COUNT`/`SUM`/`AVG`/`MIN`/`MAX`/`BOOL_OR`/`BOOL_AND`/`EVERY` 及 `FILTER`，支持 `ROWS` 与 `RANGE` 的 `UNBOUNDED`/`CURRENT ROW`、多 `OVER (...)` 叠加及 `GROUP BY` + 窗口）、不可变标量函数（`LOWER`/`UPPER`/文本 `MIN`/`MAX`/`GREATEST`/`LEAST` 限 `C` Collation、`LENGTH`/`CHAR_LENGTH`、`SUBSTR`/`SUBSTRING`、`BTRIM`/`LTRIM`/`RTRIM`/`TRIM`、`ROUND`/`ABS`/`NULLIF`/`CONCAT_WS`、`DATE_TRUNC`/`EXTRACT`）及 **`JSONB` 运算符与函数**（`->`/`->>`/`#>`/`#>>`/`jsonb_extract_path[_text]`/`@>`/`<@`/`?`/`?|`/`?&`/`||`/`-`/`#-`/`jsonb_typeof`/`jsonb_array_length`/`jsonb_strip_nulls`/标量 `to_jsonb` 及 `text::jsonb`/`jsonb::*` 强转）。
- **类型**：`BOOL`/`INT2`/`INT4`/`INT8`/`NUMERIC`/`TEXT`（含 `VARCHAR`）/`BYTEA`（全会话固定 `bytea_output=hex`，解析器拒绝非 `\x` 格式）/`DATE`/`TIMESTAMP`/`TIMESTAMPTZ`/`UUID`/`JSONB`（内嵌数字保留 `PgNumeric` 精确精度与 `dscale`，比较严格对齐 PG 18 `compareJsonbContainers` B-tree 顺序）。
- **明确拒绝（Fail-Closed）**：无 `LIMIT` 的 `ORDER BY`、无 `ORDER BY` 的 `LIMIT`、`FETCH ... WITH TIES`、`DISTINCT ON`、`GROUPS` 窗口帧、`RANGE` 偏移帧、窗口 `EXCLUDE`、`NTILE`/`NTH_VALUE`/`PERCENT_RANK`/`CUME_DIST`、无 `ORDER BY` 的 `ROW_NUMBER`/`LAG`/`LEAD`/`FIRST_VALUE`/`LAST_VALUE`/非全分区 `ROWS` 帧、浮点窗口聚合、子查询（`EXISTS`/`IN SELECT`）、`WITH RECURSIVE`、`GROUPING SETS`/`ROLLUP`/`CUBE`、浮点 `SUM`/`AVG`、`CHAR(n)`/`BPCHAR`、非确定性 ICU Collation、非 `C` Collation 文本排序/最值/大小写转换、易变函数（`NOW()`/`RANDOM()`）、旧版 `JSON`/JSONPath（`@?`/`@@`）/`JSONB` 表值函数/`ORDER BY jsonb LIMIT K`、分区/传统继承父表（`INHERITS`）/外部/`UNLOGGED`/`TEMP` 表与视图、以及未开 `REPLICA IDENTITY FULL` 的无主键或 `DEFERRABLE` 主键表；运行期在 `GROUP BY`/`DISTINCT`/`SUM(DISTINCT)`/`AVG(DISTINCT)` 或 `MIN`/`MAX` 极值并列中出现同值异物理表示（如 `1.0` 与 `1.00` 或 `JSONB` 内嵌同值异标度）时，视图自动置 `status = 'invalid'`。

> 完整白名单与改写示例见 [`docs/USAGE.md`](docs/USAGE.md#3-sql-写作契约fail-closed-白名单)。

---

## 实操演示

![DogPaddle tmux 实操演示](docs/demo/demo.svg)

真实的 PostgreSQL 18 + tmux 三分屏会话（约 36 秒）：左侧写入端做 `INSERT` / `UPDATE`（跨组迁移）/ `DELETE` 并演示 `ORDER BY` 被明确拒绝；右上为 DogPaddle 增量结果；右下为原生 SQL 全量重算对账。重新生成命令见 [`docs/demo/record_demo.py`](docs/demo/record_demo.py)。

> 说明：`NUMERIC` 完整保留 PostgreSQL 18 的 `dscale`、`select_div_scale`、`NUMERIC(p, s)` 标度转换与 `::INT2/4/8` 四舍五入（远离零）语义，同时在 `JOIN`、`COUNT(DISTINCT)` 与比较中遵循 `1.0 = 1.00` 的 SQL 数值等价性；在表示敏感算子内检测到同值异表示共存时，因原生 PG 输出依赖扫描顺序，视图 fail-closed 置 `invalid`。

---

## 配置参数（`postgresql.conf`）

仅暴露 **6 个正交参数**（全部有安全默认值，受 `entropy.py` `public_guc_count` 门禁守护）：

| 参数 | 默认值 | 生效方式 | 说明 |
| --- | --- | --- | --- |
| `dogpaddle.enabled` | `on` | `SIGHUP` | 总开关；设为 `off` 并 reload 排空全部数据库连接以执行 `DROP/RENAME/TEMPLATE` 维护 |
| `dogpaddle.database` | `'postgres'` | `SIGHUP` | 挂载的目标数据库名（支持免重启热切换） |
| `dogpaddle.storage_dir` | `<PGDATA>/dogpaddle_state` | 重启 | DBSP 溢写、Checkpoint 与本地日志根目录（按 `db_<db_oid>` 隔离；升级老库自动兼容原目录） |
| `dogpaddle.worker_pool_size` | `4` | 重启 | 常驻计算进程数（`1..64`），`bootstrap` 并发自动推导为 `clamp(K/2, 1, 4)` |
| `dogpaddle.max_memory_mb` | `512` | `SIGHUP` | **每个** Pool Worker 内存预算（MiB，`0` 不限）；90% 软回收，120% 单视图防 OOM 熔断 |
| `dogpaddle.max_disk_mb` | `1024` | `SIGHUP` | 磁盘预算（MiB）：本地日志滚动上限、分段目标与共享槽 WAL 滞后熔断阈值 |

---

## 架构概览与生产特性

```mermaid
flowchart LR
    A["PG 源表 (WAL)"] --> B["Decoder (解码一次)"]
    B --> C["本地日志 (CRC32 滚动)"]
    C --> D["固定 K 个 Pool Worker (DBSP)"]
    D --> E["结果表 (原子写回)"]
```

- **三层正交架构**：`crates/core`（零 PG/DBSP 纯内核）← `crates/engine`（DBSP 编译与隔离运行时）← `crates/pgext`（唯一依赖 `pgrx`/`libpq` 的 PG 18 适配层）。
- **生产韧性**：**多层流表级联**（`Streaming Table -> Streaming Table`，链式/扇出/菱形 DAG，可证非空键自动建 `PRIMARY KEY` 并保留 `REPLICA IDENTITY DEFAULT`，配合 `fillfactor=70/75`、原地 keyed `UPDATE` 与 8ms 突发微批合并降低 WAL 放大；可空键上游按需自动开启/回收 `REPLICA IDENTITY FULL`）、**按库 OID 隔离共享槽与状态目录**（`dogpaddle_slot_<db_oid>` / `db_<db_oid>`，同集群恢复换库零撞槽且兼容升级前 `dogpaddle_slot_shared`）、**跨版本平滑升级**（`PgNumeric` 旧版无 `dscale` JSON 兼容 + `dogpaddle_cp_format` 格式章 `4` 缺失/不匹配自动冷启动自愈）、**类型强制不变量 + 确定性模拟测试（DST）**（`WriterState` + `DurableFs`、`CheckpointPermit`、`BarrierTarget`、单向 `SqlKey`、`ReprSlot`/`ExtremaState`、`SessionContract`）、无 OID 可移植目录（`pg_dump`/`pg_restore` 自动清旧 LSN 自愈）、`pause`/`resume`、两阶段 Checkpoint + 静默重放热恢复、主备切换自愈、`dogpaddle.view_status` 与 `dogpaddle.wait_for_sync` 一致按 `pg_read_all_stats` 脱敏、90%/120% RSS 自保与重同步指数退避。
- **实测基准**（4 vCPU · PG 18.7 `--release`）：100 万行冷启动 `11.6–14.6s`，持续高压写入 `~38–39k rows/s`（`Decoder` 占 `1.7%` CPU）；单会话同步写 OLTP 基线（300× `INSERT/UPDATE/DELETE`）：裸 PG `366 TPS / p50 2.65ms` → 1 活跃 PK 视图 `223 TPS / p50 4.17ms (+1.52ms)` → 10 热点 PK 视图 `143 TPS / p50 6.78ms (+4.13ms)`；多层 DAG WAL 放大与 OLTP 隔离（200× I/U/D = 600 txns）：裸 PG `314 TPS / p50 2.996ms / 175 B/tx` → 1 层 `199 TPS / p50 4.592ms / 770 B/tx (4.41x) / catchup 74.8ms` → 3 层链 `170 TPS / p50 5.921ms / 2352 B/tx (13.47x) / catchup 34.7ms` → 菱形 DAG `164 TPS / p50 6.095ms / 2352 B/tx (13.47x) / catchup 126.3ms`；大分区窗口同步延迟（`part=100/1000/5000`）：`TopK` 恒定 `~9–19ms`，滑动窗尾追 `10–14ms`（`5000` 行头更新 `51.4ms`），累计 `SUM` `~57–173ms`（详见 [`docs/USAGE.md`](docs/USAGE.md#4-配置参数与容量规划)）。

---

## 开发与测试（PG 18）

需要：Rust >= 1.99.1、`cargo-pgrx = 0.20.1`、PostgreSQL 18、`libpq-dev`。

```bash
python3 scripts/entropy.py check                                            # 定量熵增门禁（含 clippy 零警告）
cargo test --workspace --exclude dogpaddle                                  # 纯 Rust 单测
DST_SEEDS=100000 cargo test --release -p dogpaddle-core dst_                # 协议与日志 DST
DST_SEEDS=5000 cargo test --release -p dogpaddle-engine dst_                # DBSP 语义差分 DST
cargo pgrx test pg18                                                        # PG 18 集成测试
cargo pgrx install --release --pg-config "$(which pg_config)"
cp crates/pgext/sql/dogpaddle--*--*.sql "$(pg_config --sharedir)/extension/"
python3 tests/e2e_correctness.py                                            # 逐字节差分 + 恶劣 GUC E2E
python3 tests/e2e_resilience.py                                             # 容错/GC/熔断/升级/主备切换 E2E
```

CI/CD：[`.github/workflows/ci.yml`](.github/workflows/ci.yml)（PR/push 自动门禁）、[`.github/workflows/release.yml`](.github/workflows/release.yml)（`v*` 标签自动构建验证、打包 PG 18 tarball、推送 GHCR 并发布 Release）。
