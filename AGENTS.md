# AGENTS.md — DogPaddle 架构宪法与工程准则

> **定位**：基于 **Feldera `dbsp`** 与 **Rust (`pgrx`)** 的 **PostgreSQL 18** 增量物化视图（Streaming Table）扩展。
> **绝对底线**：任意已提交位点 `applied_lsn = L` 下，目标表的多重集结果必须与在 `L` 时刻执行原生 SQL 全量重算 **100% 逐行一致**。**宁可明确报错，绝不静默出错。**

本文件是本仓库所有人类开发者与 AI Agent 的最高工程约束。写代码、改架构、做评审时，必须先对齐以下准则。

---

## 1. 三大核心设计哲学（强制遵循）

### 1.1 依赖倒置（Dependency Inversion, DIP）
- **高层策略绝不依赖底层细节**：同步与恢复状态机、SQL 语义校验与翻译、Supervisor 调度策略，只能依赖自己定义的**极简抽象接口（Trait / Port）**，绝不能直接硬编码 `libpq`、`pgrx::Spi`、裸 `pg_sys` 指针、文件系统或具体 `dbsp::Runtime` 句柄。
- **依赖箭头严格单向向内**：外层适配器（PG 内核、DBSP 运行时、本地磁盘）实现内核定义的 Port，并在最外层的组合根（Composition Root）完成装配。
- **可独立测试**：核心语义、状态机和调度决策必须能脱离 PostgreSQL 进程，用内存 Mock/Fake 在纯 Rust 中毫秒级完成测试与故障注入。

### 1.2 正交设计（Orthogonality）
将系统按**变化原因**拆分为彼此正交的维度，修改任意一维不得波及其他维度：

| 正交维度 | 职责范围 | 典型变化（不应影响其他维度） |
| --- | --- | --- |
| **1. 核心语义与 IR** | `Value`、`PgNumeric`、`Row`、`LogicalPlan`、`Expr` 求值 | 新增数据类型、函数或表达式规则 |
| **2. 协议编解码** | `pgoutput` 二进制流解码 | 升级 `pgoutput` 协议版本、支持流式大事务 |
| **3. 同步与恢复协议** | 冷启动、热恢复、静默重放、两阶段 Checkpoint、槽位确认状态机 | 优化微批合并、调整 Checkpoint 策略 |
| **4. 增量计算引擎** | `LogicalPlan -> DBSP 电路` 编译、隔离线程、Spill/Checkpoint 托管 | 新增算子（`HAVING` / `FULL JOIN`）、升级 `dbsp` 版本 |
| **5. PG 内核适配** | `unsafe` AST 抽取、`libpq`、SPI 事务、BGW Latch/GUC、Event Trigger | 升级 PG 19、换批量写回 Sink（`UNNEST` / `UPSERT`） |
| **6. 控制面编排** | Catalog 仓储、Supervisor 协调、WAL 积压熔断、Worker 生命周期 | 从“一视图一槽”演进到“多视图共享槽” |

### 1.3 持续熵减（Entropy Reduction）
- **用类型系统消灭隐式状态**：禁止在长循环里堆叠松散的布尔标志（如 `in_tx` / `needs_resync` / `is_replaying`）和隐含前置条件；优先用显式 `enum` 状态机让非法状态无法表达（Make illegal states unrepresentable）。
- **唯一真相源（Single Source of Truth）**：类型映射、列布局、位点不变量、拒绝规则只在一处定义，严禁跨层复制同一套判断逻辑。
- **及时删旧，零死代码**：阶段性探路脚手架、废弃枚举分支、无用兼容层一旦被替代**立即删除**，不在生产代码里保留历史包袱。
- **小而内聚的模块**：每个文件只承担单一职责，建议控制在 **150–400 行**；超过 **500 行** 必须审视拆分，严禁出现千行“上帝文件”。
- **`unsafe` 严格关笼子**：所有 `unsafe`（PG C 结构体解引用、`libpq` FFI、`pthread_sigmask`）必须集中在极薄的底层适配模块内，第一时间转换为安全 Rust 类型，每处 `unsafe` 必须附带清晰的 `// SAFETY:` 证明。

---

## 2. 目标分层架构与依赖红线

代码按依赖方向从内到外严格分层（禁止反向或跨层污染）：

```mermaid
flowchart TB
    PGExt["crates/pgext (dogpaddle) — 唯一依赖 pgrx / pg_sys / libpq"]
    Engine["crates/engine (dogpaddle-engine) — 仅依赖 core + dbsp"]
    Core["crates/core (dogpaddle-core) — 零 PG / 零 DBSP"]
    PGExt --> Engine
    Engine --> Core
    PGExt --> Core
```

| 层级 | 模块组成 | 依赖红线 |
| --- | --- | --- |
| **`crates/pgext`** | `kernel/`（薄 `unsafe` 笼子）、`frontend/`（两阶段冻结源列 + 安全 SQL 翻译）、`catalog/`（目录/DDL 与 `table_rewrite` 熔断/`PublicationAdmin`）、`journal.rs`（共享内存/Latch 极薄适配）、`sink/`（SPI `DeltaSink`）、`control/`（Supervisor/Decoder/Pool/Bootstrap） | 唯一允许依赖 `pgrx` / `pg_sys` / `libpq` |
| **`crates/engine`** | `types.rs`（零拷贝桥接）、`compiler/`（`source`/`join`/`aggregate`/`topk`/`window`/`setop`）、`runtime/`（信号屏蔽/panic 隔离/Spill/Checkpoint） | 仅依赖 `core` + `dbsp`，严禁依赖 `pgrx` |
| **`crates/core`** | `types/`、`plan/`、`eval/`、`wire/`（`pgoutput`/映射/日志帧 CRC32）、`journal/`（纯 Rust 分段日志/ACK 水位对账/FIFO GC）、`ports/`（DIP Traits）、`protocol/`（`decoder`/`bootstrap`/`pool_worker`/`supervisor`） | 零 PG、零 DBSP 依赖，纯 Rust 可测 |

> **注**：上述 3-crate 正交架构已全面落地。任何新功能开发都必须严格保持单向依赖、模块内聚与零死代码，不得打破边界。

---

## 3. 不可妥协的正确性与安全铁律

1. **纯血 DBSP 运行时**：所有有状态增量计算（Join、外连接、聚合、去重、撤销）必须在 `dbsp` 内完成，**严禁 Delta SQL 改写**。
2. **线程与信号绝对隔离**：
   - PG BGW 主线程独占全部 PG 内核 C API（SPI、`libpq`、Latch、GUC、信号）；
   - DBSP 跑在独立 Rust 线程中，**创建线程前必须用 `pthread_sigmask` 屏蔽全部 POSIX 信号**，入口必须用 `catch_unwind` 拦截 panic，严禁 panic 或 PG `ERROR` 跨 FFI 边界。
3. **事务内严禁同步建复制槽**：在带 XID 的 SQL 事务内执行 `CREATE_REPLICATION_SLOT` 会触发 PG SnapBuild 自死锁；建视图 SQL 函数只写目录表并提交，建槽与导出快照只能由无活动事务的 BGW 执行。
4. **原子提交与三段解耦位点不变量**：
   - 目标表增量写回与更新 `dogpaddle.views.applied_lsn` 必须在**同一个 PG 事务**内提交；
   - 共享解码与视图消费通过基于单一权威清单 `journal_manifest`（`DPJM` + CRC32 + `journal.lock` 原子重命名）的本地分段变更日志（`seg_<seq:016x>.dpj`）解耦，维持三段不变量：
     - **PG ↔ 本地日志**：`slot.confirmed_flush_lsn <= manifest.acked_safe_lsn`（Decoder 仅在提交帧并原子更新 `journal_manifest` 的 `durable_commit_lsn`/`acked_safe_lsn` 落盘 `fsync` 后才推进 PG 槽位；重启与 `confirmed_flush_lsn` 对账，若清单缺失/损坏、段序号链断裂或已确认帧损毁则递增 `epoch` 并推进 `retained_after_lsn` 强制落后视图冷启动自愈）；
     - **本地日志滚动保留**：`journal` 仅在持锁下按 `min(active/paused 视图 checkpoint_lsn)` 或 `dogpaddle.max_disk_mb` 裁剪已封口（`sealed`）前缀段，将 `retained_after_lsn` 推进为被删尾段的 `last_commit_lsn`，落后视图读到 `Trimmed`/`Corrupt` 后自动冷启动自愈；
     - **单视图内部**：`view.checkpoint_lsn <= view.applied_lsn`，Checkpoint 走两阶段轮换（**写新 CP 到盘 → PG 提交新 `(checkpoint_lsn, checkpoint_uuid)` → GC 旧 CP**）；
   - 崩溃热恢复时，`(checkpoint_lsn, applied_lsn]` 区间直接从本地日志喂给 DBSP 恢复状态（**静默重放**），绝不重复写入 PG 目标表，也无需回溯 PG WAL。
5. **Fail-Closed 白名单原则**：
   - 不支持的 SQL 语法、非 `IMMUTABLE` 函数、浮点 `SUM`/`AVG`、`CHAR(n)`/`BPCHAR`、非确定性 Collation、非 `C`/`POSIX` Collation 的文本排序/最值、非普通表（分区/传统继承父表/外部/UNLOGGED/TEMP/视图）、无主键且未开 `REPLICA IDENTITY FULL` 的源表、以及带 `DEFERRABLE` 主键但未开 `REPLICA IDENTITY FULL` 的源表，一律在创建时明确报错拒绝；
   - 表示敏感算子（`GROUP BY`/`DISTINCT`/`SUM(DISTINCT)`/`AVG(DISTINCT)`/`MIN`/`MAX` 极值并列）检测到同值异物理表示时，自动将视图置为 `invalid`；内部会话统一通过 `SessionContract` 固定规范化输出格式，`BYTEA` 解析拒绝非 `\x` 输入；
   - 源表发生破坏性 `ALTER`/`DROP`、主键删除/变更/改为 `DEFERRABLE`、表重写（`ON table_rewrite`）或新增继承子表时，通过 Event Trigger 自动将关联视图置为 `invalid` 并级联停止其 Worker。
6. **防 OOM 与防撑爆磁盘**：
   - 所有视图 DBSP 实例必须启用磁盘溢写并受 Pool Worker 进程级 `dogpaddle.max_memory_mb` 软上限均摊约束；
   - 本地变更日志滚动上限与共享 PG 槽兜底熔断统一受 `dogpaddle.max_disk_mb` 保护。

---

## 4. 变更前自检与验收门槛（Definition of Done）

### 动手前自检三问
1. **依赖方向对吗？** 高层逻辑有没有偷偷直接依赖 PG/`libpq`/`dbsp` 实现细节？
2. **是否正交？** 这次改动有没有把两个无关的变化轴耦在一起？
3. **是在熵减还是熵增？** 有没有引入新的隐式布尔标志、重复逻辑、死代码或膨胀文件？

### 必须全绿的验证清单
开发与测试统一使用本机用户态 PostgreSQL 18（`/home/antigravity/.pgrx/18.7/pgrx-install/bin/pg_config`）：

```bash
# 0. 定量熵增门禁（已内置 cargo clippy --workspace --all-targets -- -D clippy::cognitive_complexity -D warnings）
python3 scripts/entropy.py check

# 1. 纯 Rust 单测（核心语义、协议、状态机、DBSP 差分与 Checkpoint）
cargo test --workspace --exclude dogpaddle

# 2. 确定性模拟测试（DST：Journal / Pool Worker / 语义差分）
DST_SEEDS=100000 cargo test --release -p dogpaddle-core dst_
DST_SEEDS=5000 cargo test --release -p dogpaddle-engine dst_

# 3. PG 18 扩展集成测试
cargo pgrx test pg18

# 4. 重新安装非测试版扩展（重要：cargo pgrx test 会覆盖写入含 tests schema 的 sql，
#    跑 E2E 前必须重新执行 install！）
cargo pgrx install --release --pg-config /home/antigravity/.pgrx/18.7/pgrx-install/bin/pg_config
cp crates/pgext/sql/dogpaddle--*--*.sql /home/antigravity/.pgrx/18.7/pgrx-install/share/postgresql/extension/

# 5. 正交 PG 18 端到端日常门禁（逐字节差分 + DP_GUC_SEED 恶劣 GUC 随机化）
python3 tests/e2e_correctness.py
python3 tests/e2e_resilience.py

# 6. 按需性能基线与极限边界 / 模糊混沌与 soak（性能优化或 --release 验收时运行）
python3 tests/e2e_bench.py
python3 tests/e2e_chaos_fuzz.py
```

### 协作约定
- **本地提交即可，未经用户明确要求不要 `git push`**。
- **架构或对外行为变更时，同步更新 `README.md` 与 `docs/ARCHITECTURE.md`**，保持文档与代码为同一真相源。
