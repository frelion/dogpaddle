# DogPaddle

基于 **Feldera `dbsp`** 与 **Rust (`pgrx`)** 的 **PostgreSQL 18** 增量物化视图（Streaming Table）扩展。

核心底线是**绝对数据正确性**：任意已提交位点 `applied_lsn` 下的增量物化结果，必须与该位点原生 SQL 全量重算的多重集结果完全一致。

详细架构与分阶段设计见 [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)。

## 项目结构

- `crates/engine` (`dogpaddle-engine`)：纯 Rust DBSP 计算运行时（零 `pgrx` 依赖，编译期强制隔离 PG 内核与计算线程），包含动态 `Value`/`Row`/精确 `PgNumeric`、`pgoutput` 解码、`LogicalPlan` 表达式求值器与动态 DBSP 电路构建器。
- `crates/pgext` (`dogpaddle`)：PostgreSQL 18 `pgrx` 扩展，负责复用 PG `Query` 树解析翻译、`libpq` 逻辑复制消费、BGW 调度、SPI 原子落盘、目标表防直写与 Event Trigger DDL 熔断。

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

-- 随时查看增量同步状态与水位线
SELECT view_name, status, applied_lsn, last_error FROM dogpaddle.views;

-- 手动全量重同步 / 删除
SELECT dogpaddle.refresh_streaming_table('sales_summary');
SELECT dogpaddle.drop_streaming_table('sales_summary');
```

## 开发与测试（PG 18）

需要：Rust >= 1.99.1、`cargo-pgrx = 0.20.1`、PostgreSQL 18、`libpq-dev`。

```bash
# 1. 纯 Rust 引擎单测（信号隔离、动态行/PgNumeric、LEFT JOIN/聚合差分、溢写与 Checkpoint）
cargo test -p dogpaddle-engine

# 2. PG 18 扩展集成测试
cargo pgrx test pg18

# 3. 安装扩展并运行真实 PG 18 端到端差分对账 + DDL 熔断 + SIGTERM / kill -9 崩溃恢复测试
cargo pgrx install --pg-config /home/antigravity/.pgrx/18.7/pgrx-install/bin/pg_config
python3 tests/phase1_e2e.py
python3 tests/phase2_e2e.py

# 4. 静态检查
cargo clippy --workspace --all-targets -- -D warnings
```
