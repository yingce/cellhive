# CellHive E2E 测试清单

从仓库根目录执行。常规本地脚本先运行 `make build`，准备 workerd、Node、curl、jq、openssl 和空闲端口。下表中的脚本名可直接点击看实现；Shell 入口用 bash，Python 入口用 python3。DO 分页用例需将 `CELLHIVE_WORKERD` 指向支持相应 paging 特性的 fork。各套件的专用依赖见脚本和 [运行说明](README.md)。

## 默认功能回归

`make e2e` 构建服务后运行下面 **6 套**。单跑时使用对应的 Make 目标。[Makefile](../../Makefile)

| 单跑命令 | 验证内容 |
|---|---|
| `make e2e-bindings` | 从 Worker 的 env 读写 KV、D1、R2，验证 R2 metadata。[bindings.sh](bindings.sh) |
| `make e2e-workflow` | Workflow 的长 sleep、事件等待超时、持久化重试和 R2 metadata。[workflow.sh](workflow.sh) |
| `make e2e-queue` | Queue 消费、重试、死信队列和 R2 HTTP metadata。[queue.sh](queue.sh) |
| `make e2e-queue-multinode` | 两个 agent 间切换 Queue owner，检查重试及死信。[queue-multinode.sh](queue-multinode.sh) |
| `make e2e-queue-concurrency` | 检查消费者实际并发执行及 D1 去重。[queue-concurrency.sh](queue-concurrency.sh) |
| `make e2e-service-headers` | Service Binding 走 HTTP 回退时保留租户请求和响应头。[service-headers.sh](service-headers.sh) |

## 如何判断是否测到了 fleet + 真实 COS

| 入口 | 数据桶 | 普通写入的耐久模式及断言 |
|---|---|---|
| 默认环境的 `make e2e` | 本地临时 FS 桶 | agent 默认 `auto`。Queue 多节点用例启动两个 agent；这组功能回归没有统一要求 follower ACK。 |
| `hk-review.py --suite epoch-stress` | 真实香港 COS | 子脚本显式设置 `fleet`，等待 fleet 提交后执行多轮 owner 故障和冷恢复。 |
| `hk-review.py --suite batch-recovery` | 真实香港 COS | 两个 agent，`auto`。预热检查 fleet 计数大于零，故障后逐项读回；正式批次没有逐项校验 ACK 来源。 |
| `hk-review.py --suite do-paging-fleet` | 真实香港 COS | 两个 agent，`auto`。脚本要求 DO 工作负载期间出现新的 fleet 提交。 |
| 其余香港套件 | 真实香港 COS | 编排器的默认值为 `bucket`；`performance-dual`、`performance-tail`、`routing-safety` 设为双节点 `auto`。 |
| SQLite / DO 的两套 10 GiB | 真实香港 COS | 验证大文件写桶、恢复与数据完整性。普通提交的 follower 确认由 fleet 套件验证。 |

`fleet` 控制普通提交何时能向客户端确认，COS 是对象存储后端。Redis/Kvrocks 是协调权威的另一个选择。[agent 默认值](../../internal/config/config.go) · [本地启动配置](lib.sh) · [香港编排](hk-review.py)

## 数据、复制和故障恢复

| 入口 | 故障或操作 | 核对内容 |
|---|---|---|
| [owner-lease.sh](owner-lease.sh) · `make owner-e2e` | owner 存活、租约和重启 | 重启前后所有权行为 |
| [owner-takeover.sh](owner-takeover.sh) · `make takeover-e2e` | 双节点共享桶，跨节点接管 | 新 owner 和数据恢复 |
| [crash-e2e.sh](../crash-e2e.sh) · `make crash-e2e` | 两批各 30 个并发部署，中途 SIGKILL，清本地盘后重试 | 所有已确认部署仍在，同幂等键重试只有一个版本 |
| [rpo-zero-fault.sh](../rpo-zero-fault.sh) · `make rpo-test` | bucket 模式写 KV，中途杀 owner、删除本地数据、换节点 | 逐键读回已确认值；应按 bucket 模式的确认和刷桶边界解释 |
| [kv-batch-recovery.sh](kv-batch-recovery.sh) | 等到真实 fleet 提交，写 100 个值后强杀 owner；接管节点排空后清 SQLite 缓存 | follower 接管后、对象存储冷恢复后分别核对 100/100 |
| [kv-epoch-stress.sh](kv-epoch-stress.sh) | 默认 10 万次确认写，多次杀 owner，A → B → A → B | 跨 epoch、压缩、冷恢复后逐项比对写入账本 |
| [cold-write-cos.sh](cold-write-cos.sh) · `make e2e-cold-write` | 热写、句柄驱逐、同盘强杀重启、跨节点接管、清盘冷写 | 延迟和已确认值 SHA-256。默认本地 FS，可显式选真实 COS |
| [session-recovery.sh](session-recovery.sh) · `make e2e-session-recovery` | 两端地址变化、恢复被中断、替代节点空盘、原 follower 盘重新上线 | 80 个已确认值、控制注册项、旧 session 的 sealed 状态 |
| [kv-routing-safety.sh](kv-routing-safety.sh) | 从非 owner 转发，资源删除再创建 | 代际隔离和授权隔离 |
| [cell-transfer.sh](cell-transfer.sh) | SQLite 导出、导入空资源、拒绝重复导入、写后清缓存 | 100 个值、更新、SQLite 完整性，以及普通 SQLite 的 BLOB 和索引 |
| [workflow-recovery.sh](workflow-recovery.sh) | 真实 workerd、HTTP 响应丢失和冷恢复 | 检查 Workflow 持久状态与重试；[workflow-recovery.py](workflow-recovery.py) 注入故障 |
| [redis-scheduling.sh](redis-scheduling.sh) | 本地 Redis 或 Kvrocks 协调权威、共享到期索引、真实 workerd | 业务调度；支持额外开启协调故障场景。参数为 `redis` 或 `kvrocks` |

**跨版本严格 fleet 验收**现有两个独立入口，均启动真实 agent 进程。[测试驱动](fleet-upgrade.py)

| 命令 | 验证内容 |
|---|---|
| `make e2e-fleet-upgrade` | 旧版严格 fleet 写入 → 排空并离线转换控制库和 KV → 新版空盘启动、再写入 → follower 中断再加入 → 强杀 owner 并移走数据目录 → follower 接管 → 独立新节点从桶冷恢复，逐项核对确认账本。 |
| `make e2e-fleet-follower` | 新版单独验证失去 follower 后的普通 KV 写。测试确认值已写到 owner SQLite，owner 的桶探测成功，跨过 follower 租约到期仍无 HTTP 成功响应；follower 恢复后，同一请求获得确认，随后检查接管与冷恢复。 |

两个 Make 入口默认使用临时 FS 桶。香港 COS 参数、旧版构建方式和远端数据保留见[运行说明](README.md#strict-fleet-upgrade-and-follower-loss)。迁移工具另有[部分发布和重跑回归](../migrate-host-sqlite/main_test.go)及[操作手册](../../docs/operations.md)。

## Durable Objects

| 入口 | 验证内容 |
|---|---|
| [do-paging-fleet.sh](do-paging-fleet.sh) | 两个真实 agent、两个受监督的 DO runtime，覆盖分页数据和所有权接管。 |
| [do-idle-retirement.sh](do-idle-retirement.sh) | 空闲回收、并发冷读、重复重开和 owner 丢失；[do-owner-recovery.py](do-owner-recovery.py) 是该套件的故障驱动。 |
| [do-multiclass.sh](do-multiclass.sh) | 不同 DO class 的独立 epoch、空缓存恢复和多轮回收。 |
| [do-transfer.sh](do-transfer.sh) | 原生 DO SQLite 导出导入，新 runtime 缓存从对象存储恢复。 |
| [do-network-recovery.sh](do-network-recovery.sh) | Docker 中运行真实 DO runtime，以测试后端模拟旧地址请求挂起和域名换址，验证重新连接。 |
| [DO 分页集成测试](../../internal/doruntime/paging_integration_test.go) · [fail-stop](../../internal/doruntime/paging_failstop_integration_test.go) | 完整或分页冷读、再次 capture、读取跨越租约、分页故障后的独立恢复。分页用例显式开启 `CELLHIVE_DO_PAGING_TEST=1`。 |

## 部署、示例、外部服务和可观测性

| 入口 | 验证内容或依赖 |
|---|---|
| [deploy-e2e.sh](../deploy-e2e.sh) · `make deploy-e2e` | 真实单节点部署、版本切换与回滚。 |
| [runtime-baseline-e2e.sh](../runtime-baseline-e2e.sh) | Docker 运行环境基线，覆盖源码部署、租户 env 隔离、KV、DO 和重启持久性。 |
| [k3d-runtime-e2e.sh](../k3d-runtime-e2e.sh) | k3d 多 Pod 部署、DO owner、冷接管和滚动期间可用性。 |
| [examples.sh](examples.sh) | 经生产 CLI 和 runtime 部署示例。默认 26 个项目路径，含 KV/D1/R2、DO counter/RPC/WebSocket/alarm、Queue、Workflow、Cron、静态站点、Astro、服务间调用等；AI 使用本地协议 fixture。可用 `E2E_EXAMPLES` 选择。[项目与断言](examples.py) |
| [assets.sh](assets.sh) | 真实静态资源部署、不可变内容重试和公开读取回退。 |
| [bindings-d1-id.sh](bindings-d1-id.sh) | Worker 的 D1 binding 名称与实际数据库 ID 不同时，仍访问正确资源。 |
| [review-fixes.sh](review-fixes.sh) | R2 同内容和不同内容覆盖、HEAD/GET/range，以及 D1 两万行查询。 |
| [mysql-auto.sh](mysql-auto.sh) · `make e2e-mysql` | Docker 下创建资源，自动配置 ProxySQL，再从 Worker 用 mysql2 查询。Make 目标先构建 fixture。 |
| [cf-tail-multinode-e2e.sh](../cf-tail-multinode-e2e.sh) | 原版 Wrangler 经节点 B 订阅 tail，读取节点 A 上产生的 Worker 事件。 |
| [otlp-collector-smoke.sh](../otlp-collector-smoke.sh) | 部署 Worker 发日志、写 KV，经真实 OpenTelemetry Collector 查验。 |
| [openobserve-e2e.sh](../openobserve-e2e.sh) | agent、runtime、Worker、Collector 到真实 OpenObserve 的遥测链路。 |

## 对象存储和香港 COS

| 入口 | 环境、规模及覆盖 |
|---|---|
| [s3-integration.sh](../s3-integration.sh) · `make s3-test` | 默认 Docker MinIO；也能指向已有 S3 兼容测试端点，覆盖存储契约与复制恢复链。 |
| [cos-contract.py](cos-contract.py) | 香港专用桶，默认 16 个 Go 契约用例，包括原生追加、条件删除、owner 条件写、资源 fencing、分页、follower 冷恢复和 multipart。 |
| [large-cell-cos.py](large-cell-cos.py) | **真实 COS，默认 10 GiB SQLite BLOB**，检查恢复数据与哈希。小规模用 `--payload-mib 16`，按页查询用 `--partial-query`。 |
| [do-cold-cos.py](do-cold-cos.py) | **真实 COS，原生 DO**，capture、冷读、更新、独立恢复。指定 `--workerd`；`--paged` 开分页，`--large` 开 **10 GiB**。 |
| [hk-review.py](hk-review.py) | 本地计算、香港专用 COS 存储。通过 `--suite` 编排已有脚本，使用独立测试 namespace；默认 `review`。 |
| [idle-cos.py](idle-cos.py) | 真实 COS 空闲前后请求和 trace；[idle-trace-report.py](idle-trace-report.py) 汇总采样结果。 |

`hk-review.py --suite` 支持 **15 个取值**：

- 业务：`review`、`background`、`workflow`、`queue-multinode`、`assets`。其中 `background` 的示例子集为 cron、do-alarm、queues、workflows。
- 恢复和路由：`batch-recovery`、`routing-safety`、`epoch-stress`、`cell-transfer`、`do-transfer`、`do-idle-retirement`、`do-paging-fleet`。
- 性能：`performance`、`performance-dual`、`performance-tail`。

## 性能和容量

| 入口 | 实际测量路径 |
|---|---|
| [kv-performance.sh](kv-performance.sh) | 对比直连 agent、转发和 Worker binding 的 KV 读写，记录并发、分位延迟和提交模式。支持空闲探测；按配置追加真实 Wrangler 子进程测量。[KV 负载](kv-performance.cjs) · [空闲负载](kv-idle-performance.cjs) · [Wrangler 负载](wrangler-performance.py) |
| [performance-compare.py](performance-compare.py) | 真实 COS 上用同一套负载交替跑基线和候选二进制。 |
| [do-runtime-rps.sh](do-runtime-rps.sh) · `make e2e-do-rps` | 对已运行的测试栈测 DO storage 写和 WebSocket echo，需 wrk/Node。 |
| [bench-fleet.sh](../bench-fleet.sh) · [bench-capture-cells.sh](../bench-capture-cells.sh) | 双节点 fleet 的 follower spool 和异步桶上传；单 cell 与双 cell 的 capture 吞吐和恢复链。 |
| [bench-runtime-dual-local.sh](../bench-runtime-dual-local.sh) · [bench-workerd-bare.sh](../bench-workerd-bare.sh) | 双 agent、双 user-runtime 的本地 KV 基线，以及直接访问 workerd 的 HTTP 基线。 |
| [runtime-memory-stress.py](../runtime-memory-stress.py) | 真实 workerd 内存压力探测，保留 Docker OOM 证据。 |

## 其他代码级入口及 CI

| 入口 | 覆盖 |
|---|---|
| [CLI 部署](../../cmd/cellhive/e2e_test.go) · [bindings 和 triggers](../../cmd/cellhive/bindings_e2e_test.go) | Go CLI 到运行时；可用 workerd 决定部分用例是否运行。 |
| [KV TTL/metadata](../../internal/server/kvttl_test.go) · [CAS/incr](../../internal/server/kvcas_test.go) · [GC](../../internal/server/gc_scope_e2e_test.go) · [分页恢复](../../internal/compaction/paged_restore_test.go) | 包级端到端验收，分别检查 KV 语义、按 scope 安全 GC/L9 快照、cell-agent 分页恢复。 |
| [原版 Wrangler](../../internal/server/wrangler_real_e2e_test.go) | Control 和 Vectorize，需显式提供 `CELLHIVE_WRANGLER_BIN`。 |
| [dev runtime](../../cli/test/dev-runtime-e2e.test.ts) · [dev assets](../../cli/test/dev-assets-e2e.test.ts) | `make cli-test` 中的 Bun/Miniflare E2E，覆盖 KV/D1/R2、模块规则、热重载、静态资源和 SPA 回退。 |
| [Makefile](../../Makefile) · [workerd 兼容探测](../workerd-compat-probe.sh) | `make js-test` 含实际 user-runtime/DO runtime Go 测试；兼容探测单独校验指定 workerd。 |
| [GitHub CI](../../.github/workflows/ci.yml) · [本地 CI](../ci.sh) | GitHub 有 `make e2e` 和单独的 MySQL job。本地 `make ci` 按工具及环境运行不同门禁。真实香港 COS、大文件和专项故障测试有各自入口。 |

清单按可执行场景编排。Make 别名、香港 COS 的套件名、故障驱动和负载生成器可能指向同一次执行。历史报告、一次性工作目录、普通单元测试和归档 spike 不计入独立套件。测试结果需对应具体运行记录和环境。
