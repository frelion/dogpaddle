# DogPaddle

基于 **Feldera `dbsp`** 与 **Rust (`pgrx`)** 的 **PostgreSQL 18** 增量物化视图扩展。

核心底线是**绝对数据正确性**：任意已提交位点 `applied_lsn` 下的增量物化结果，必须与该位点原生 SQL 全量重算的多重集结果完全一致。

详细架构与分阶段设计见 [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)。

## 项目结构

- `crates/engine` (`dogpaddle-engine`)：纯 Rust DBSP 计算运行时（零 `pgrx` 依赖，编译期强制隔离 PG 内核与计算线程）。
- `crates/pgext` (`dogpaddle`)：PostgreSQL 18 `pgrx` 扩展，负责 BGW 生命周期、`libpq` 逻辑复制消费与 SPI 原子落盘。

## 开发与测试（PG 18）

需要：Rust >= 1.99.1、`cargo-pgrx = 0.20.1`、PostgreSQL 18、`libpq-dev`。

```bash
# 1. 纯 Rust 引擎单测（含信号隔离、dbsp 磁盘溢写与 Checkpoint 恢复）
cargo test -p dogpaddle-engine

# 2. PG 18 扩展集成测试（含 shared_preload_libraries、BGW 启动、libpq 逻辑复制槽与导出快照）
cargo pgrx test pg18

# 3. 真实 PG 18 端到端差分对账 + SIGTERM / kill -9 崩溃恢复测试
cargo pgrx install --pg-config /home/antigravity/.pgrx/18.7/pgrx-install/bin/pg_config
python3 tests/phase1_e2e.py

# 4. 静态检查
cargo clippy --workspace --all-targets -- -D warnings
```
