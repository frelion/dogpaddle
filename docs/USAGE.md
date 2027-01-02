# DogPaddle 使用与运维手册（Human & AI Reference）

> 本文档是 **DogPaddle `v0.2.0`**（PostgreSQL 18 增量物化视图扩展）的唯一使用说明书。
> 把本文件直接喂给任何 AI 编程助手，它即可正确建表、写 SQL、配参数、接监控和排障。
> 架构与源码导读见 [`ARCHITECTURE.md`](ARCHITECTURE.md)，开发规范见 [`../AGENTS.md`](../AGENTS.md)。

---

## 0. 给 AI 的速查提示词（可直接复制）

```text
你正在使用 PostgreSQL 18 的 DogPaddle 增量物化视图扩展（schema: dogpaddle）。
规则：
1. 源表必须是普通永久表（relkind='r', relpersistence='p'），且有非 DEFERRABLE 的 PRIMARY KEY 或开启了 REPLICA IDENTITY FULL。
2. 用 SELECT dogpaddle.create_streaming_table('schema.name', $$SELECT ...$$); 创建流式表；它是异步冷启动的。
3. 写后需要强一致读取时，先调用 SELECT dogpaddle.wait_for_sync('schema.name', 5000);（遇 error/invalid 会直接抛 ERROR，非 pg_read_all_stats 的 session_user 自动脱敏 last_error）。
4. 支持全局 Top-K（ORDER BY ... LIMIT K [OFFSET M]）、分组 Top-K 快速路径（子查询/CTE 内 ROW_NUMBER() OVER (...) + 外层 WHERE 常量上界 <=/</=/BETWEEN，O(K) 状态）以及通用窗口函数（LAG/LEAD、FIRST_VALUE/LAST_VALUE、ROW_NUMBER/RANK/DENSE_RANK、全分区/累计/常量滑动聚合 COUNT/SUM/AVG/MIN/MAX/BOOL_OR/BOOL_AND/EVERY + FILTER，支持 ROWS 常量偏移与 RANGE UNBOUNDED/CURRENT ROW、多 OVER 叠加、GROUP BY + 窗口；建议在 ORDER BY 末尾加主键作确定性 tie-breaker）。禁止：无 LIMIT 的 ORDER BY、无 ORDER BY 的 LIMIT、FETCH ... WITH TIES、DISTINCT ON、GROUPS 帧、RANGE 偏移帧、EXCLUDE、NTILE/NTH_VALUE/PERCENT_RANK/CUME_DIST、无 ORDER BY 的 ROW_NUMBER/LAG/LEAD/FIRST_VALUE/LAST_VALUE/非全分区 ROWS、浮点 SUM/AVG（含窗口聚合）、子查询(EXISTS/IN SELECT/标量子查询)、WITH RECURSIVE、GROUPING SETS/ROLLUP/CUBE、非 C collation 的文本比较/排序/最值/LOWER/UPPER、易变函数(NOW/RANDOM)、FOR UPDATE。
5. 目标表默认禁止直接 INSERT/UPDATE/DELETE/TRUNCATE；重建用 refresh_streaming_table，删除用 drop_streaming_table。
6. 表示敏感算子（GROUP BY / DISTINCT / SUM(DISTINCT) / AVG(DISTINCT) / 聚合或窗口 MIN/MAX 极值并列）若同组出现同值异物理表示（如 1.0 与 1.00 或 JSONB 内嵌同值异标度），视图会自动置为 status='invalid'（last_error 含 representation conflict:）；BYTEA 仅接受 hex 输出格式（全内部会话已强制 bytea_output=hex）。
7. 监控告警查 dogpaddle.status()（关注 error_views > 0 / invalid_views > 0）、dogpaddle.view_status（看 phase / progress_pct / lag_seconds / last_error；非 pg_read_all_stats 角色对 query_sql / source_tables / last_error 会被脱敏为 NULL）和 dogpaddle.cluster_slots（跨库孤儿槽滞留排查，在 dogpaddle.database 内调用 dogpaddle.drop_orphan_slots() 清理）。
8. dogpaddle.max_memory_mb 是每个 Pool Worker 的预算（总预算 = worker_pool_size * max_memory_mb）。
```

---

## 1. 30 秒跑起来

### 方式 A：Docker 镜像（推荐体验）

```bash
docker run -d --name dogpaddle \
  -e POSTGRES_PASSWORD=postgres \
  -p 5432:5432 \
  ghcr.io/frelion/dogpaddle:v0.2.0
```

镜像已自带 `shared_preload_libraries=dogpaddle` 和 `wal_level=logical`。

### 方式 B：已有 PG 18 预编译包（Linux x86_64）

从 [Releases](https://github.com/frelion/dogpaddle/releases/tag/v0.2.0) 下载 `dogpaddle-v0.2.0-pg18-linux-x86_64.tar.gz` 与 `.sha256`：

```bash
sha256sum -c dogpaddle-v0.2.0-pg18-linux-x86_64.tar.gz.sha256
tar -xzf dogpaddle-v0.2.0-pg18-linux-x86_64.tar.gz
sudo cp dogpaddle-v0.2.0-pg18-linux-x86_64/lib/* "$(pg_config --pkglibdir)/"
sudo cp dogpaddle-v0.2.0-pg18-linux-x86_64/share/extension/dogpaddle* "$(pg_config --sharedir)/extension/"
```

修改 `postgresql.conf` 并**重启 PostgreSQL**：

```ini
shared_preload_libraries = 'dogpaddle'
wal_level = logical

# 生产建议显式指定目标库与独立持久盘目录（不要放 /tmp）
dogpaddle.database = 'postgres'
dogpaddle.storage_dir = '/var/lib/postgresql/dogpaddle_state'
dogpaddle.worker_pool_size = 4
dogpaddle.max_memory_mb = 512
dogpaddle.max_disk_mb = 1024
```

### 方式 C：源码编译（需要 Rust >= 1.99.1、`cargo-pgrx = 0.20.1`、PG 18）

```bash
cargo pgrx install --release --pg-config "$(which pg_config)"
```

### 端到端最小验证

```sql
CREATE EXTENSION dogpaddle;

-- 1. 准备带主键的普通源表
CREATE TABLE public.orders (
    id      BIGINT PRIMARY KEY,
    region  TEXT NOT NULL,
    status  TEXT NOT NULL,
    amount  NUMERIC(12, 2) NOT NULL
);
INSERT INTO public.orders VALUES
    (1, 'east', 'paid', 100.50),
    (2, 'east', 'paid',  20.00),
    (3, 'west', 'pending', 50.00);

-- 2. 创建流式表（异步冷启动，立即返回 view_id）
SELECT dogpaddle.create_streaming_table('public.sales_by_region', $$
    SELECT region, COUNT(*) AS order_cnt, SUM(amount) AS total_amount
    FROM public.orders
    WHERE status = 'paid'
    GROUP BY region
$$);

-- 3. 等待冷启动与增量追平（true = 已追平）
SELECT dogpaddle.wait_for_sync('public.sales_by_region', 10000);
SELECT * FROM public.sales_by_region ORDER BY region;

-- 4. 写入源表，再同步查询（无需 REFRESH MATERIALIZED VIEW）
INSERT INTO public.orders VALUES (4, 'west', 'paid', 88.00);
SELECT dogpaddle.wait_for_sync('public.sales_by_region', 5000);
SELECT * FROM public.sales_by_region ORDER BY region;
```

---

## 2. 完整 SQL API 参考

所有用户接口都在 `dogpaddle` schema 下。表名参数支持 `'sales_summary'`（默认 `public`）或 `'analytics.sales_summary'`。

| 对象 | 签名 / 返回 | 说明 | 默认 `PUBLIC` 权限 |
| --- | --- | --- | --- |
| 函数 | `dogpaddle.create_streaming_table(table_name text, query_sql text) -> bigint` | 校验 SQL 并创建目标表、索引、防直写触发器与目录记录，返回 `view_id`；冷启动由后台异步执行 | 已回收（仅管理员/授权角色） |
| 函数 | `dogpaddle.wait_for_sync(table_name text, timeout_ms int default 5000) -> boolean` | **读己之写屏障**（支持多层流表 DAG 拓扑逐跳收敛）：阻塞直到目标及其全部上游流表应用完相关 WAL。追平返回 `true`；超时返回 `false`；目标或任意上游不存在/处于 `error`/`invalid`/`dropping`/`paused` **立即抛 `ERROR`**（非 `pg_read_all_stats` 的 `session_user` 自动脱敏 `last_error`） | 可执行（`SECURITY DEFINER`） |
| 函数 | `dogpaddle.pause_streaming_table(table_name text) -> boolean` | 暂停计算与写回（不删目标表、不摘除监听、不碰源表锁）；立刻释放内存状态，日志按 `max_disk_mb` 滚动保留 | 已回收 |
| 函数 | `dogpaddle.resume_streaming_table(table_name text) -> boolean` | 恢复已暂停视图：日志未滚掉时秒级热续传，若被 FIFO 滚掉或共享槽熔断则自动冷启动重同步 | 已回收 |
| 函数 | `dogpaddle.refresh_streaming_table(table_name text) -> boolean` | 触发全量一致快照重同步（`DELETE + INSERT`，不连带触发下游重同步），同时**重置重同步退避计数**；视图不存在或已 `invalid`/`dropping` 返回 `false` | 已回收 |
| 函数 | `dogpaddle.drop_streaming_table(table_name text) -> boolean` | 异步删除流式表、目标表、状态目录、目录记录（若被其他流表依赖则报错拦截；最后一张视图一并清理共享槽/Publication/日志） | 已回收 |
| 函数 | `dogpaddle.status() -> setof record` | 返回 1 行 **17 列**全局健康、内存/磁盘预算与滞后快照 | 已回收 |
| 视图 | `dogpaddle.view_status` | 返回每个流式表 **28 列**生命周期、进度、吞吐、延迟与血缘信息（非 `pg_read_all_stats` 角色对敏感列自动脱敏为 `NULL`） | 可 `SELECT`（敏感列需 `pg_read_all_stats`） |

> 目标表本身按普通 PostgreSQL 表授权（如 `GRANT SELECT ON public.sales_by_region TO app_reader;`），内置触发器禁止任何直写 DML / `TRUNCATE`（内部绕过开关 `dogpaddle.internal_apply` 为隐藏超级用户 GUC，普通账号无法篡改）。

### `dogpaddle.status()`（17 列）

| 列名 | 类型 | 含义 |
| --- | --- | --- |
| `supervisor_pid` | `int4` | Supervisor BGW PID（`0` 表示未运行） |
| `decoder_pid` | `int4` | 共享 Decoder BGW PID（无活跃视图时为 `0`） |
| `pool_workers_alive` | `int4` | 存活的 Pool Worker 数 |
| `worker_pool_size` | `int4` | 配置的 `dogpaddle.worker_pool_size` |
| `catalog_epoch` | `int8` | 目录变更单调版本号 |
| `journal_flushed_lsn` | `text` | 本地变更日志已 `fsync` 落盘的最高 LSN |
| `journal_bytes` | `int8` | 本地变更日志当前磁盘占用（字节） |
| `disk_budget_bytes` | `int8` | `dogpaddle.max_disk_mb` 对应字节预算 |
| `workers_rss_mb` | `float8` | 所有存活 Pool Worker 当前 RSS 之和（MiB） |
| `memory_budget_mb` | `int4` | 所有 Pool Worker 预算之和（`worker_pool_size * max_memory_mb`） |
| `active_views` | `int8` | `status = 'active'` 视图数 |
| `initializing_views` | `int8` | `initializing` / `refresh_requested` / `resyncing` 视图数 |
| `paused_views` | `int8` | `status = 'paused'` 视图数 |
| `error_views` | `int8` | `status = 'error'` 视图数（**告警指标**） |
| `invalid_views` | `int8` | `status = 'invalid'` 视图数（**告警指标**） |
| `slot_lag_bytes` | `int8` | 共享复制槽 `dogpaddle_slot_<db_oid>`（老库升级兼容 `dogpaddle_slot_shared`）滞后字节数（无槽时为 `NULL`） |
| `current_wal_lsn` | `text` | 当前 PG WAL LSN |

### `dogpaddle.view_status`（28 列）

- **标识与状态**：`view_id`, `view_name`, `target_schema`, `target_table`, `status`, `phase`, `last_error`*, `created_at`, `updated_at`
- **冷启动进度**：`progress_pct`（`0..100`；`active` 为 `100`，`checkpointing` 为 `99`）, `bootstrap_rows_done`, `bootstrap_rows_est`（基于 `pg_class.reltuples` O(1) 估算）
- **位点与滞后**：`applied_lsn`, `checkpoint_lsn`, `wal_lag_bytes`, `lag_seconds`, `uncheckpointed_bytes`, `checkpoint_age_sec`
- **吞吐与稳定性**：`tx_applied_total`, `deltas_applied_total`, `last_apply_ms`, `resync_count`, `last_applied_at`, `last_checkpoint_at`
- **内核属性与血缘**：`worker_shard`（`view_id % worker_pool_size`）, `write_mode`（`keyed_upsert` 或 `bag_unnest`）, `query_sql`*, `source_tables`*

> \* **敏感元数据脱敏（对齐 PG `pg_stat_activity` 惯例）**：`query_sql`、`source_tables` 与 `last_error` 仅对超级用户或具备 `pg_read_all_stats` 角色的会话可见（`pg_has_role(current_user, 'pg_read_all_stats', 'MEMBER')`），普通 `PUBLIC` 角色查询这三列一律返回 `NULL`；监控账号如需查看完整 SQL/血缘/报错详情，请执行 `GRANT pg_read_all_stats TO monitor_user;`。

---

## 3. SQL 写作契约（Fail-Closed 白名单）

创建时如果命中任何不支持的语法、类型或表属性，**会立即报错拒绝**，绝不静默出错。

### 3.1 源表前提

| 条件 | 要求 | 不满足时怎么修 |
| --- | --- | --- |
| 表类型 | 必须是无传统继承子表的普通表（`relkind = 'r'` 且无 `INHERITS` 子表）；拒绝分区表、继承父表、外部表、视图 | 改为引用独立物理普通表 |
| 持久化 | 必须是永久 WAL 表（`relpersistence = 'p'`）；拒绝 `UNLOGGED`/`TEMP` | `ALTER TABLE t SET LOGGED;` |
| 复制标识 | 有非 `DEFERRABLE` 的 `PRIMARY KEY` 时须为 `REPLICA IDENTITY DEFAULT` 或 `FULL`；无主键或主键为 `DEFERRABLE` 时须开启 `REPLICA IDENTITY FULL` | 加非延迟主键或 `ALTER TABLE t REPLICA IDENTITY FULL;` |

### 3.2 支持的数据类型

`BOOL`、`INT2`（`SMALLINT`）、`INT4`（`INTEGER`）、`INT8`（`BIGINT`）、`NUMERIC`、`TEXT` / `VARCHAR`、`BYTEA`、`DATE`、`TIMESTAMP`、`TIMESTAMPTZ`、`UUID`、`JSONB`。

> **注意**：`FLOAT4` / `FLOAT8`（`REAL` / `DOUBLE PRECISION`）**不能**用于 `SUM` / `AVG`（浮点加减不满足精确可逆撤销），请改用 `NUMERIC`；定长空白填充类型 `CHAR(n)` / `BPCHAR` 因尾随空格忽略比较语义被显式拒绝，请改用 `TEXT` 或 `VARCHAR`。
>
> **`JSONB` 说明**：底层基于精确 `PgNumeric` 存储规范化 `jsonb_out` 文本，对象内部键按 `(长度, UTF-8 字节)` 存储且重复键遵循后写覆盖，B-tree 比较（`=`、`<>`、`<`、`<=`、`>`、`>=`、`GREATEST`、`LEAST`）严格对齐 PostgreSQL 18 `compareJsonbContainers` 语义（根级空数组 `[] <` 根级标量 `<` 非空数组 `<` 对象，标量/键字符串按 UTF-8 字节序，数字在 `GROUP BY`/`DISTINCT`/`JOIN`/比较中保持 `1.0 = 1.00`）。支持：提取（`->`、`->>`、`#>`、`#>>`、`jsonb_extract_path`、`jsonb_extract_path_text`）、包含与键存在（`@>`、`<@`、`?`、`?|`、`?&`）、合并与删除（`||`、`-` 文本/整数/`text[]`、`#-`）、函数与转换（`jsonb_typeof`、`jsonb_array_length`、`jsonb_strip_nulls`、标量 `to_jsonb`、`text::jsonb`、`jsonb::text/bool/int2/int4/int8/numeric`）。明确拒绝旧版 `json`、JSONPath（`@?`/`@@`）、`jsonb_each`/`jsonb_array_elements` 等表值函数、`to_jsonb(timestamp/timestamptz)` 以及 `ORDER BY jsonb LIMIT K`。

### 3.3 支持的 SQL 语法与算子

- **查询结构**：`SELECT`、非递归 `WITH` CTE、`FROM` 派生子查询、`WHERE`、`GROUP BY`、`HAVING`、全局聚合、`SELECT DISTINCT`、`UNION` / `UNION ALL`、全局 Top-K（`ORDER BY ... LIMIT K [OFFSET M]`，支持 `ASC`/`DESC`/`NULLS FIRST`/`NULLS LAST`）、**分组 Top-K 快速路径（Partitioned Top-K）**以及**通用增量窗口函数（`PlanNode::Window`）**。
- **分组 Top-K 快速路径（`ROW_NUMBER() OVER ([PARTITION BY ...] ORDER BY ...)`）**：
  - 写法：在 `FROM` 派生子查询或非递归 `WITH` CTE 中计算单个 `ROW_NUMBER() OVER ([PARTITION BY ...] ORDER BY ...)` 列，并在外层 `WHERE` 对该排名列施加**常量上界**过滤：
    ```sql
    WITH ranked AS (
        SELECT region, id, amount,
               ROW_NUMBER() OVER (
                   PARTITION BY region
                   ORDER BY amount DESC, id ASC   -- 建议末尾加主键作确定性 tie-breaker
               ) AS rn
        FROM public.orders
    )
    SELECT region, id, amount, rn
    FROM ranked
    WHERE rn <= 5;
    ```
  - 支持的排名边界谓词：上界 `rn <= K`、`rn < K`、`rn = K`、`rn BETWEEN A AND B`（支持与可选下界 `rn >= A` / `rn > A` 以及其他普通 `AND` 条件组合，也支持常量写在左侧如 `5 >= rn`）。
  - 快速路径条件：单个子查询内最多一个无参无 `FILTER` 的 `ROW_NUMBER()`、`ORDER BY` 不能为空（文本列限 `C`/`POSIX` Collation）、无自定义窗口帧、子查询内无 `DISTINCT`/`ORDER BY`/`LIMIT`/`OFFSET`。命中时仅维护每分区 `O(K)` 状态；未命中则自动回落至通用 `PlanNode::Window`。
- **通用增量窗口函数（`PlanNode::Window`）**：
  - 支持函数：
    - 排名：`ROW_NUMBER()`、`RANK()`、`DENSE_RANK()`（无需外层上界）
    - 偏移与首尾值：`LAG(expr[, offset[, default]])`、`LEAD(expr[, offset[, default]])`（支持自定义/负/`NULL` 偏移与默认值）、`FIRST_VALUE(expr)`、`LAST_VALUE(expr)`（需非空 `ORDER BY`）
    - 窗口聚合：`COUNT(*)`、`COUNT(x)`、`SUM(x)`、`AVG(x)`、`MIN(x)`、`MAX(x)`、`BOOL_OR(x)`、`BOOL_AND(x)`、`EVERY(x)`（支持 `FILTER (WHERE ...)`）
  - 支持帧语义：`ROWS` 支持 `UNBOUNDED PRECEDING`、`N PRECEDING`、`CURRENT ROW`、`M FOLLOWING`、`UNBOUNDED FOLLOWING`（含常量滑动窗与空帧）；`RANGE` 支持 `UNBOUNDED PRECEDING`、`CURRENT ROW`、`UNBOUNDED FOLLOWING`（默认 `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` 精确按并列 peer 组计算）。支持同一 `SELECT` 内多个不同 `OVER (...)` 叠加，以及 `GROUP BY` + 窗口（如 `SUM(SUM(val)) OVER (...)`）。
  - 示例（累计与滑动窗口）：
    ```sql
    SELECT acct_id, ts, amount,
           LAG(amount, 1, 0) OVER (PARTITION BY acct_id ORDER BY ts, id) AS prev_amt,
           SUM(amount)       OVER (PARTITION BY acct_id ORDER BY ts, id
                                   ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_sum,
           SUM(amount)       OVER (PARTITION BY acct_id ORDER BY ts, id
                                   ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS sliding_sum,
           RANK()            OVER (PARTITION BY acct_id ORDER BY amount DESC) AS amt_rank
    FROM public.ledger;
    ```
  - **Tie-breaker 与性能提示**：`ROW_NUMBER()`/`LAG()`/`LEAD()`/`FIRST_VALUE()`/`LAST_VALUE()` 及非全分区 `ROWS` 帧必须带 `ORDER BY`，且**强烈建议在 `ORDER BY` 末尾追加唯一键（如主键 `id ASC`）**确保与原生全量重算 100% 逐行一致。通用 `PlanNode::Window` 在每次变更时会重算受影响的分区；分区基数高、单分区行数少时开销极小，但**单一大分区（如无 `PARTITION BY` 的大表累计窗）或高并发更新超大分区**应谨慎使用，能用分组 Top-K（`WHERE rn <= K`）请优先走 `TopK` 快速路径。
- **连接**：多表与自连接 `INNER JOIN`、`LEFT OUTER JOIN`、`RIGHT OUTER JOIN`、`FULL OUTER JOIN`。
- **聚合函数**（支持 `DISTINCT` 参数与 `FILTER (WHERE ...)` 短路过滤）：
  - `COUNT(*)`、`COUNT(x)`
  - `SUM(x)`、`AVG(x)`：仅限 `INT2`/`INT4`/`INT8`/`NUMERIC`
  - `BOOL_OR(x)`、`BOOL_AND(x)`、`EVERY(x)`：仅限 `BOOL`
  - `MIN(x)`、`MAX(x)`：支持 `INT2`/`INT4`/`INT8`/`NUMERIC`/`DATE`/`TIMESTAMP`/`TIMESTAMPTZ` 及 **`C`/`POSIX` Collation 的 `TEXT`**
- **表达式与运算符**：
  - 比较：`=`、`<>`、`<`、`<=`、`>`、`>=`、`IS [NOT] DISTINCT FROM`（文本 `<`/`<=`/`>`/`>=` **仅限 `C`/`POSIX` Collation**；全量表达式与源列禁止非确定性 Collation）
  - 算术与字符串：`+`、`-`、`*`、`/`、一元 `-`、`||`（仅 `TEXT`）
  - 逻辑与空值：`AND`、`OR`、`NOT`、`IS [NOT] NULL`、`IS [NOT] TRUE/FALSE/UNKNOWN`、`CASE ... WHEN ... THEN ... ELSE ... END`、`COALESCE(...)`、`NULLIF(a, b)`
  - 谓词：`IN (常量/表达式列表)`、`NOT IN (...)`、`BETWEEN`、`LIKE`、`NOT LIKE`
  - 标量函数：`LOWER(text)` / `UPPER(text)` / `GREATEST(...)` / `LEAST(...)`（文本**仅限 `C`/`POSIX` Collation**）、`LENGTH(text)` / `CHAR_LENGTH(text)`、`SUBSTR(text, int[, int])` / `SUBSTRING(...)`、`BTRIM`/`LTRIM`/`RTRIM`/`TRIM`、`ROUND(numeric[, int])`、`ABS(int/numeric)`、`CONCAT_WS(sep, ...)`（仅确定性类型，拒绝 `DATE`/`TIMESTAMP`/`TIMESTAMPTZ`/`BYTEA` 与 `VARIADIC`）、`DATE_TRUNC(text, timestamp)`、`EXTRACT(text, date|timestamp)`

### 3.4 明确拒绝的语法与改写方案

| 不支持 | 替代写法 |
| --- | --- |
| 无 `LIMIT` 的 `ORDER BY` / 无 `ORDER BY` 的 `LIMIT` / `FETCH ... WITH TIES` | Top-K 请同时写 `ORDER BY ... LIMIT K [OFFSET M]`；纯排序请在查询结果表时再加 `ORDER BY` |
| `SELECT DISTINCT ON (...)` | 改用分组 Top-K（`ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...) ... WHERE rn = 1`）或 `GROUP BY` |
| `GROUPS` 帧、`RANGE` 偏移帧、`EXCLUDE`、`NTILE`/`NTH_VALUE`/`PERCENT_RANK`/`CUME_DIST`、无 `ORDER BY` 的 `ROW_NUMBER`/`LAG`/`LEAD`/`FIRST_VALUE`/`LAST_VALUE`/非全分区 `ROWS`、浮点窗口聚合 | 改用 `ROWS` 常量偏移帧或 `RANGE` `UNBOUNDED`/`CURRENT ROW`；补齐 `ORDER BY`；金额用 `NUMERIC`；其余函数在查询端计算 |
| 子查询（`EXISTS`、`IN (SELECT ...)`、标量子查询） | 改写为 `JOIN` 或非递归 `WITH` CTE / `FROM` 派生子查询 |
| `WITH RECURSIVE`、数据修改 CTE | 拆到普通表或业务逻辑中 |
| `GROUPING SETS` / `ROLLUP` / `CUBE` | 拆成多条 `GROUP BY` 用 `UNION ALL` 合并 |
| `CHAR(n)` / `BPCHAR`、非确定性 ICU Collation | 改用 `TEXT` / `VARCHAR` 与确定性 Collation |
| 非 `C`/`POSIX` Collation 文本 `ORDER BY`/`MIN`/`MAX`/`GREATEST`/`LEAST` | 显式加 `COLLATE "C"` 或在查询端排序 |
| 传统表继承（`INHERITS`）与分区表 | 改为引用无继承子表的独立普通表 |
| 易变函数（`NOW()`、`CURRENT_TIMESTAMP`、`RANDOM()`） | 禁止进入增量定义，在查询端过滤时间窗口 |
| `FOR UPDATE` / `FOR SHARE`、RLS | 不支持，改用无锁查询与普通表 |

---

## 4. 配置参数与容量规划

仅暴露 **6 个正交参数**（全部有默认值，受 `entropy.py` 门禁守护）：

| 参数 | 默认值 | 生效方式 | 说明 |
| --- | --- | --- | --- |
| `dogpaddle.enabled` | `on` | `SIGHUP` | 总开关；设为 `off` 并 `pg_reload_conf()` 立刻排空全部数据库连接（用于 `DROP/RENAME/TEMPLATE` 维护） |
| `dogpaddle.database` | `'postgres'` | `SIGHUP` | 挂载的目标数据库名（支持免重启热切换） |
| `dogpaddle.storage_dir` | `<PGDATA>/dogpaddle_state` | 重启 | DBSP 溢写、Checkpoint 与本地日志根目录（按 `db_<db_oid>` 隔离，老库原地兼容原目录；**生产务必指到独立持久盘**） |
| `dogpaddle.worker_pool_size` | `4` | 重启 | 常驻 Pool Worker 数（`1..64`），视图按 `view_id % K` 分配；冷启动并发自动推导为 `clamp(K/2, 1, 4)` |
| `dogpaddle.max_memory_mb` | `512` | `SIGHUP` | **单个** Pool Worker 内存预算（MiB，`0` 不限）。总预算 = `worker_pool_size × max_memory_mb` |
| `dogpaddle.max_disk_mb` | `1024` | `SIGHUP` | 磁盘预算（MiB）：本地日志 FIFO 滚动上限、分段目标（`clamp(M/16, 1, 64)` MiB）与共享槽滞后熔断阈值 |

**内存两级自保**：每个 Pool Worker 每 2s 检查自身 `/proc/self/statm`：
- 达 **`max_memory_mb` 的 90%** → 提前对脏视图做 Checkpoint 并 `malloc_trim(0)` 回收堆页；
- 回收后仍达 **120%** → 定向熔断该分片最重视图（置 `status='error'` 并释放状态），保住 PG 主进程与其他视图。

**经验 sizing 参考**（4 vCPU / 15 GB RAM / PG 18.7 `--release` 实测）：4 视图百万行冷启动 ~12–15s、稳态写入约 `38–40k rows/s`（`Pool Workers` 占 ~76–79% CPU，`Decoder` 仅 ~1.7%），10 万行单事务尖刺约 `1s` 追平。

**OLTP 源表写入延迟基线**（单会话同步 `fsync` 提交，300 笔 `INSERT` + 300 笔 `UPDATE` + 300 笔 `DELETE`，`worker_pool_size=2`）：

| 场景 | TPS | P50 | P95 | P99 | 相对裸 PG P50 增量 |
| --- | --- | --- | --- | --- | --- |
| 0 视图（裸 PG `wal_level=logical`） | `366` | `2.651 ms` | `3.559 ms` | `4.285 ms` | — |
| 1 活跃视图（PK 表） | `223` | `4.169 ms` | `6.841 ms` | `8.301 ms` | `+1.518 ms (+57.3%)` |
| 10 活跃视图（同热点 PK 表） | `143` | `6.783 ms` | `9.753 ms` | `12.544 ms` | `+4.132 ms (+155.9%)` |
| 1 活跃视图（非 PK `REPLICA IDENTITY FULL`, 2KB） | `210` | `4.392 ms` | `7.424 ms` | `9.478 ms` | `+1.742 ms (+65.7%)` |

**多层流表 DAG WAL 放大与 OLTP 隔离实测**（`[bench 0b]` · `v0.1.5` PG 18.7 `--release` · 200 笔 `INSERT` + 200 笔 `UPDATE` + 200 笔 `DELETE` = 600 笔同步提交事务，`worker_pool_size=2`）：

| 拓扑 | TPS | P50 | P95 | P99 | 相对裸 PG P50 增量 | WAL（B/tx） | WAL 放大倍数 | 追平耗时（catchup） |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 视图（裸 PG `wal_level=logical`） | `308` | `3.203 ms` | `3.937 ms` | `4.752 ms` | — | `175 B/tx` | `1.00x` | — |
| 1 层流表（`src -> L1`） | `200` | `4.562 ms` | `7.643 ms` | `9.402 ms` | `+1.359 ms (+42.4%)` | `764 B/tx` | `4.38x` | `78.4 ms` |
| 3 层链式（`L1 -> L2 -> L3`） | `152` | `6.533 ms` | `8.249 ms` | `10.315 ms` | `+3.330 ms (+103.9%)` | `2517 B/tx` | `14.42x` | `109.5 ms` |
| 菱形 DAG（`src -> A, B -> C`） | `156` | `6.359 ms` | `8.505 ms` | `10.800 ms` | `+3.155 ms (+98.5%)` | `2345 B/tx` | `13.43x` | `109.8 ms` |

**大分区窗口同步延迟实测**（`[bench 5]` · `v0.1.5` PG 18.7 `--release` · 每次仅挂载 **1 个活跃视图**，统一在 DML 提交后从同一起点计 `wait_for_sync` 耗时，2 分区 × `part_size` 行，0 diffs）：

| 单分区行数 | 尾追 `running SUM+LAG` | 尾追滑动窗（含 `FIRST/LAST_VALUE`） | 尾追 `TopK (rn<=5)` | 历史 `ts=1` 更新 `running` | 历史 `ts=1` 更新滑动窗 | 历史 `ts=1` 更新 `TopK` |
| --- | --- | --- | --- | --- | --- | --- |
| `100` | `100.9 ms` | `91.6 ms` | `70.5 ms` | `36.7 ms` | `37.7 ms` | `26.8 ms` |
| `1000` | `127.3 ms` | `122.2 ms` | `78.7 ms` | `62.9 ms` | `41.8 ms` | `25.3 ms` |
| `5000` | `205.2 ms` | `203.7 ms` | `129.5 ms` | `163.9 ms` | `172.0 ms` | `31.4 ms` |

> 说明：可证非空输出列会沿 DAG 自动传播 `NOT NULL`，因此直接或经多层过滤投影后的 `NOT NULL GROUP BY` 目标表也能自动推导 `PRIMARY KEY` 并保持 `REPLICA IDENTITY DEFAULT`（若上游执行 `DROP NOT NULL` 会触发 Event Trigger 熔断）。配合 `fillfactor = 70`（`dogpaddle.views`）/ `75`（目标表）、原地 keyed `UPDATE ... FROM unnest(...)`（启用 HOT 更新）与 8ms 突发微批合并，高基数/大分区请优先使用 `TopK` 快速路径（历史 `ts=1` 更新延迟稳定在 `25–31 ms`）。

---

## 5. 监控、状态机与故障自愈

### 5.1 推荐监控告警 SQL

```sql
-- 全局告警：error_views > 0 或 invalid_views > 0 立即报警
SELECT supervisor_pid, decoder_pid, pool_workers_alive, worker_pool_size,
       paused_views, error_views, invalid_views,
       round((journal_bytes::numeric / NULLIF(disk_budget_bytes, 0)) * 100, 1) AS disk_pct,
       round((workers_rss_mb::numeric / NULLIF(memory_budget_mb, 0)) * 100, 1) AS mem_pct,
       slot_lag_bytes
FROM dogpaddle.status();

-- 排障视图明细：按异常优先排序
SELECT view_name, status, phase, progress_pct, lag_seconds, wal_lag_bytes,
       resync_count, worker_shard, last_error
FROM dogpaddle.view_status
ORDER BY (status IN ('error', 'invalid')) DESC, wal_lag_bytes DESC NULLS LAST;

-- 跨库孤儿槽排查（同集群恢复换库后旧库未删时会保留 WAL，Supervisor 每 60s 会告警）
SELECT slot_name, database, is_current_database, active, retained_wal_bytes, wal_status
FROM dogpaddle.cluster_slots;
-- 确认不再需要旧库槽后执行（仅删除非当前库且 inactive 的 dogpaddle_slot_%）：
SELECT * FROM dogpaddle.drop_orphan_slots();
```

### 5.2 视图状态与处理手册

| `status` | 含义 | 该怎么做 |
| --- | --- | --- |
| `initializing` / `resyncing` / `refresh_requested` | 正在冷启动或重同步 | 看 `phase` 与 `progress_pct`；失败会自动按 `1s→2s→4s→8s→16s→30s` 指数退避重试，最多 5 次 |
| `active` | 正常运行并实时追平 | 关注 `lag_seconds` 与 `wal_lag_bytes` |
| `paused` | 已暂停计算与写回（不摘除监听，本地日志按 `max_disk_mb` 滚动保留） | 保持目标表可读，Pool Worker 内存已卸载；调用 `resume_streaming_table` 恢复（未超日志上限则热续传，否则自动冷启动） |
| `error` | **熔断停机**（保住 PG 主库） | 看 `last_error` 定位原因并修复后，执行 `SELECT dogpaddle.refresh_streaming_table('视图名');` 恢复 |
| `invalid` | 源表发生**破坏性 DDL**（删表、改/删已引用列、删/改主键、`USING` 表重写、`DROP NOT NULL` 破坏推导 PK/非空列、挂载 `INHERITS` 子表、`RENAME`/`SET SCHEMA`） | 流式表定义已失效，需 `drop_streaming_table` 后按新表结构重建 |
| `dropping` | 正在异步清理资源 | 等待几百毫秒自动消失 |

### 5.3 常见 `last_error` 处理

| `last_error` 关键词 | 原因 | 修复动作 |
| --- | --- | --- |
| `exceeded 120% of dogpaddle.max_memory_mb` | 单 Pool Worker RSS 触发防 OOM 熔断 | 调大 `dogpaddle.max_memory_mb` 或 `worker_pool_size` 后 `reload`，再 `refresh_streaming_table` |
| `automatic resync failed after 5 consecutive attempts` | 冷启动连续失败 5 次自动止损 | 查看 PG 日志根因（磁盘满、权限、源表问题）修复后 `refresh_streaming_table` |
| `WAL replication slot ... exceeded dogpaddle.max_disk_mb` | 共享槽 WAL 滞后超磁盘预算已删槽熔断 | 确认 Decoder 正常与磁盘空间，必要时调大 `max_disk_mb` 并 `reload`，对受影响视图执行 `refresh_streaming_table` |
| `unsupported persisted LogicalPlan version` | 目录中的计划 JSON 版本与当前扩展不匹配 | 升级扩展到匹配版本，或删除并重建该流式表 |
| `legacy NUMERIC literal plan ... recompilation failed` | `v0.1.1` 旧计划缺少原始 `dscale` 且自动重编译失败（fail-closed） | 排查 `query_sql` 依赖对象是否缺失/变更后，重建该流式表 |
| `source table ... altered/dropped/rewritten by DDL` / `missing or renamed` | 源表执行了破坏性 DDL（含表重写、删主键、`DROP NOT NULL`、新增继承子表）或重命名/跨 schema 移动（增删未引用列**不会**触发熔断） | `drop_streaming_table` 后按新 schema 重建 |

### 5.4 扩展升级、维护模式、主备切换与备份恢复

- **平滑升级**：安装新版 `.so`、`.control` 及 `dogpaddle--*--*.sql` 后，重启 PG（如需加载新 `.so`），在目标库执行 `ALTER EXTENSION dogpaddle UPDATE;` 即可原地升级。升级脚本（及 `load_view_record` 恢复兜底）会自动从 `query_sql` 重编译缺少原始 `dscale` 的 `v0.1.1` `NUMERIC` 字面量计划并重置重同步（重编译失败则 fail-closed 置 `error`），同时将不兼容的旧版无 `REPLICA IDENTITY FULL` `DEFERRABLE` 主键视图置 `invalid`；旧 Checkpoint 目录或旧日志格式会自动自愈重建 `journal_manifest` 与 `dogpaddle_cp_format` 格式章。
- **库级维护模式（排空后台连接）**：需要 `DROP DATABASE` / `ALTER DATABASE ... RENAME` / `CREATE DATABASE ... TEMPLATE` 时，执行：
  ```sql
  ALTER SYSTEM SET dogpaddle.enabled = off;
  SELECT pg_reload_conf();
  -- 维护完成后恢复（若库已改名，同时热更新 dogpaddle.database）：
  ALTER SYSTEM SET dogpaddle.enabled = on;
  SELECT pg_reload_conf();
  ```
- **逻辑备份与恢复（`pg_dump` / `pg_restore`）**：目录与计划完全去 OID 化（按 `(schema, table)` 持久化），并通过 `pg_extension_config_dump` 导出 `dogpaddle.views`、`views_view_id_seq`、`view_sources`。在新实例或同集群恢复换库时（共享槽 `dogpaddle_slot_<db_oid>` 与状态目录 `db_<db_oid>` 按库 OID 隔离，不与保留的老库撞槽），`BEFORE INSERT` 触发器会自动清空旧 LSN/CP：`active` 视图自动冷启动自愈，`paused` 视图保持暂停态；旧库遗留的失活孤儿槽可通过 `dogpaddle.cluster_slots`（`is_orphan` / `lifecycle_state`）观测，并在 `dogpaddle.database` 内调用 `dogpaddle.drop_orphan_slots()` 安全回收。
- **主备切换**：备库在恢复期间不启动任何 `dogpaddle` 后台进程；`pg_ctl promote` 升主后，Supervisor 自动重建共享槽、递增 `epoch` 并原子重置 `journal_manifest` 后清理旧段，自动冷启动自愈视图。
- **紧急回滚 / 彻底卸载**：从 `postgresql.conf` 的 `shared_preload_libraries` 移除 `dogpaddle` 并重启 PostgreSQL；如需清理残留复制槽：
  ```sql
  SELECT pg_drop_replication_slot(slot_name)
  FROM pg_replication_slots
  WHERE slot_name IN (
      'dogpaddle_slot_shared',
      'dogpaddle_slot_' || (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database())
  );
  ```

---

## 6. 常见踩坑与权限边界

1. **裸查结果表不报错**：视图进入 `error` 或 `invalid` 后，直接 `SELECT * FROM 目标表` 会读到**熔断前最后一次提交的旧快照**（保护读看板不 500）。强一致场景必须调用 `dogpaddle.wait_for_sync()` 或接 `error_views`/`invalid_views` 告警。
2. **创建是异步的**：`create_streaming_table()` 返回 `view_id` 不代表数据已灌完，立即查可能是空的；请用 `wait_for_sync()` 或检查 `view_status.status = 'active'`。
3. **`NUMERIC` 完整 PG 18 语义**：已保留 `dscale`、`select_div_scale`、`NUMERIC(p, s)` 标度转换（含负标度）与 `::INT2/4/8` 四舍五入（远离零）语义，并在 `GROUP BY`/`JOIN`/`DISTINCT`/比较中保持 `1.0 = 1.00` 等价性。
4. **源表 `TRUNCATE` 会自动重同步**：无需手工介入，但会导致该视图短暂进入 `resyncing`。
5. **最小权限与 RLS 边界**：
   - `PUBLIC` 仅可查询 `dogpaddle.view_status` 与调用 `dogpaddle.wait_for_sync()`（目标表按普通表单独 `GRANT SELECT`）；`dogpaddle.view_status` 的 `query_sql`/`source_tables`/`last_error` 与 `dogpaddle.wait_for_sync()` 报错中的 `last_error` 均对非 `pg_read_all_stats` 角色自动脱敏（`wait_for_sync` 基于 `session_user` 判断）；
   - `create`/`drop`/`refresh`/`pause`/`resume`/`status()`/`drop_orphan_slots()`/`cluster_slots`、`dogpaddle.views`/`view_sources`/`views_view_id_seq` 及内部触发器/升级函数均已对 `PUBLIC` 回收；
   - `dogpaddle.internal_apply` 为隐藏超级用户 GUC（`GucContext::Suset`），即使普通角色被误授目标表写权限也无法绕过防直写/防 `TRUNCATE` 触发器；
   - **RLS 提示**：后台 Worker 以数据库初始化超级用户（具备 `BYPASSRLS`）连接复制并写回目标表，若需行级隔离请在目标表上单独配置 RLS 或按库/schema 隔离，切勿依赖源表 RLS 限制流式表内容。
6. **避免把 `dogpaddle.storage_dir` 与 `pg_wal` 放同一小盘**：DBSP 溢写、Checkpoint 和本地日志都会写该目录；若被系统或手动删掉 Checkpoint 目录，视图会自动冷启动自愈，但会产生全表扫描 I/O。
7. **长稳浸泡压测（CI 60s 冒烟 vs 预发 72h）**：CI 日常冒烟运行 `python3 -u tests/e2e_soak.py --duration-sec 60 --report-interval-sec 15 --fault-interval-sec 25 --large-tx-interval-sec 20`（含周期性 `18,000` 行分块大事务 + 突发小事务 + `SIGKILL`/`pause+resume`/`refresh`）；**上线前请运维在预发环境运行完整 72 小时**：`python3 -u tests/e2e_soak.py --hours 72 --jsonl-out /tmp/dp_soak.jsonl`。
8. **多层流表级联（`Streaming Table -> Streaming Table`）**：支持链式、扇出与菱形 DAG。可证非空键的上游流表（含经 DAG 传播的 `NOT NULL GROUP BY` 键）会自动建 `PRIMARY KEY` 并保持 `REPLICA IDENTITY DEFAULT`；仅无 PK 的上游在被引用时自动开启 `REPLICA IDENTITY FULL`（所有下游删光后自动恢复 `DEFAULT`）。`drop_streaming_table` 会拦截仍被依赖的上游。层间通过 WAL 异步接力，强一致读请调用 `dogpaddle.wait_for_sync('下游表')`（自动按拓扑序逐跳等待全部上游收敛）。
