# 配置与环境变量

配置实现见 `internal/config/config.go`、runtime/CLI 入口。**ADR-304 无状态 issuer 修订实施与验收中，未部署**；此前有状态测试不证明本次修订通过。部署必须同步迁移，不提供旧 header 双接受过渡。

## 解析规则

| 类型 | 规则 |
|---|---|
| 字符串 | 未设置或空串 → 默认值 |
| 布尔 | `true`/`1` 为真，其余（含 `false`/`0`）为假；例外：`CELLHIVE_DO_PREVENT_EVICTION` 只接受**恰好** `true`/`false`（否则启动失败） |
| 时长 | **统一用 Go 语法**：`100ms`、`30s`、`5m`、`24h`；非法值回退默认。没有 `_MS`/`_S` 后缀的整数变量 |
| 字节 | 纯整数（字节）或 `512MB`/`2GiB`/`1g`；KB/MB/GB 十进制，KiB/MiB/GiB 二进制 |
| 列表 | 逗号分隔，逐项去空白，空项忽略 |
| 成对/速率 | `a:b`（如 `CELLHIVE_LOG_BUFFER=1000:200`）或 `rps/burst`（如 `CELLHIVE_NS_RATE=100/200`） |

**凭据模型（ADR-304）**：root 仅在受信平台派生环境使用，不要求所有组件共享 root。向调用方分发所需短期 JWT；可信本地签发组件只获必要用途 key：

```
JWT key = HKDF-SHA256(decoded_root_key, nil, "cellhive/jwt/v1/" + kid, 32)
kid = issuer/<pattern> or token/<purpose>
```

普通 HTTP 仅 `Authorization: Bearer <HS256 JWT>`，默认 audience `cellhive`。`token/admin` 签全局 bootstrap admin JWT，不直接传 key；业务 issuer 无状态，以 kid pattern 为上限。旧 `ScopeSecret` 派生保留给 Hyperdrive 非 HTTP 凭据，不用于 JWT；不要顺带重派生存量 secret 加密 key。长期组件必须刷新 JWT。

**迁移提醒**：ADR-136/137 删除或改名的变量（如 `CELLHIVE_TOKEN_*`、`CELLHIVE_S3_*`、`CELLHIVE_NS_RPS`、`CELLHIVE_*_MS`/`_S`）如果仍被设置，各组件启动时会打印 WARN 并给出替代名（`config.LegacyEnvWarnings`），不会静默生效。

## 安全 / 凭据

### CLI profile 与项目配置

生产/开发 CLI 可以把非敏感项目归属放在项目目录的 `.cellhive/project.json`：

```json
{"profile":"staging","namespace":"acme","workers":{"web":"apps/web/wrangler.jsonc","api":"apps/api/wrangler.jsonc"}}
```

凭据放在用户配置目录（默认 `~/.config/cellhive/config.json`，权限 `0600`），通过：

```bash
cellhive login --profile staging --url https://cellhive.example.com --token "$CELLHIVE_DEPLOY_TOKEN"
cellhive project init --namespace acme --profile staging
cellhive wrangler deploy
# 或使用官方 Wrangler：
eval "$(cellhive env)"
npx wrangler deploy
```

`CELLHIVE_CLI_CONFIG` 可指定 profile 文件路径，`CELLHIVE_PROFILE` 可覆盖项目 profile。命令行环境变量优先于 profile，显式 `--namespace` 优先于项目配置。项目文件不得保存 root key、admin token 或 JWT。

多 Worker 项目可以写入 `workers` 映射，然后按名称部署：

```bash
cellhive wrangler deploy --name api
cellhive wrangler deploy --name web
```

命令会自动选择对应的 Wrangler 配置；也可以继续显式传 `--config` 覆盖。

| 变量 | 默认 | 作用 |
|---|---|---|
| `CELLHIVE_ROOT_KEY` | 空 | 平台根密钥（base64 或 hex，≥16 字节，建议 32）；仅受信派生环境持有，不分发到普通客户端/租户 |
| `CELLHIVE_ROOT_KEY_FILE` | 空 | 根密钥**文件**路径（Docker/K8s secret 挂载；读取后 trim）。优先于 dev 回退、低于内联 `CELLHIVE_ROOT_KEY`；文件不可读/为空则**失败关闭**（ADR-150） |
| `CELLHIVE_ALLOW_INSECURE_DEFAULTS` | `false` | 允许本地开发根（`DevRootKey`）。生产必须 false |

`CELLHIVE_ADMIN_TOKEN` 静态覆盖与 `CELLHIVE_OIDC_*` 认证已移除。issuer pattern 为精确/前缀 `*`/`*`，固定最大 TTL 86400 秒；恰好32位十六进制旧 ID 拒绝且无回退。无 issuer CRUD、owner/持久化检查或 namespaces 注册表授权，历史 issuer 表可保留惰性数据而不破坏性迁移。无即时单 issuer 撤销，只有 exp 到期/root 轮换；泄露 key 仍可持续签发，必须轮换 root 止损。

## 对象存储

| 变量 | 默认 | 作用 |
|---|---|---|
| `CELLHIVE_BUCKET` | 空 | 空值为单节点本地 FS；`s3://<bucket>` 需原子条件写/删除；`oss://<bucket>`、`cos://<bucket>` 使用原生 AppendObject 帧保存 owner/lease 等可变权威对象，其他对象走 S3 API。任何 provider 未通过启动探针均拒绝服务；COS 支持须逐桶验证（`cell-1376795072` 通过，原 `vwork-hk-1376795072` 返回 405） |
| `CELLHIVE_BUCKET_DIR` | `./.cellhive/bucket` | 文件系统桶目录。必填 |
| `AWS_ENDPOINT_URL` | 空 | S3 端点（MinIO/云；标准 AWS 变量名） |
| `AWS_REGION` | `us-east-1` | 区域 |
| `AWS_ACCESS_KEY_ID` | 空 | 访问凭据 |
| `AWS_SECRET_ACCESS_KEY` | 空 | 密钥 |
| `CELLHIVE_S3_PATH_STYLE` | 有自定义端点→`true`，否则 `false` | path-style；默认按是否有自定义端点推断（本地/兼容存储常用 path-style，云端常用 virtual-host） |
| `OSS_ENDPOINT`、`OSS_ACCESS_KEY_ID`、`OSS_ACCESS_KEY_SECRET` | 空（凭据回退 AWS 变量） | OSS 原生追加与普通对象 S3 API 端点；endpoint 可省略 `https://` |
| `COS_ENDPOINT`、`COS_SECRET_ID`、`COS_SECRET_KEY` | 空（凭据回退 AWS 变量） | `COS_ENDPOINT` 为完整 HTTPS 桶 URL（例如 `https://bucket-appid.cos.ap-hongkong.myqcloud.com`），`cos://` 后的桶名须与主机前缀完全一致；普通对象请求从中推导区域服务端点；该桶必须实际支持 AppendObject |

## cell-agent：进程与监听

| 变量 | 默认 | 作用 |
|---|---|---|
| `CELLHIVE_NODE_ID` | `node-1` | 节点稳定身份（owner/handoff key），必填 |
| `CELLHIVE_SESSION_ID` | 启动纳秒 | 本次会话 id，重启即新 |
| `CELLHIVE_ADVERTISE` | `127.0.0.1:7001` | 对内广告地址（owner 转发目标）；内部只有 REST `:7001` |
| `CELLHIVE_PEER_URL` | `http://127.0.0.1:7001` | 本节点 REST 回指地址（peer 复制目标） |
| `CELLHIVE_DATA_DIR` | `./.cellhive/data` | 本地工作目录根（spool、DO 盘等由此派生） |
| `CELLHIVE_RUNTIME_DIR` | `$TMPDIR/cellhive` | 一次性运行目录根；各 runtime 用其子目录 |
| `CELLHIVE_REST_ADDR` | `:7001` | 内部 REST（Go↔Go 与 workerd bindings 共用，无 gRPC） |
| `CELLHIVE_ADMIN_ADDR` | `:8082` | admin/控制面监听；同时提供 Cloudflare 兼容 API（`/client/v4/**`） |
| `CELLHIVE_DO_RUNTIMES` | 空 | do-runtime 列表（DO 放置）；空则禁用 `/v1/do/invoke` |

## 持久性 / 复制 / RPO

| 变量 | 默认 | 作用 |
|---|---|---|
| `CELLHIVE_DURABILITY` | `auto` | ack 姿态：`auto`/`fleet`/`bucket`；`fleet` 必须 follower fsync，绝不静默 ack |
| `CELLHIVE_LEASE_TTL` | `10s` | owner 租约，必须为正 |
| `CELLHIVE_PEER_LATENCY` | `0` | 合成单向延迟（压测，往返 ×2） |
| `CELLHIVE_PEER_PIPELINE` | `4` | 每 lane 在途批次数，1=关流水线 |
| `CELLHIVE_PEER_HEDGE_MS` | `adaptive` | 副本 hedge（ADR-164）：先写 primary；`adaptive`/`auto`（默认）超 `max(250ms, 4×最近最慢 append)` 再发第二份；`0`=只发 primary（单份）；`>0`=固定等待 ms |
| `CELLHIVE_PEER_HEDGE_MAX_MS` | `2000` | 自适应 hedge 等待上限（backstop） |
| `CELLHIVE_OTLP_ENDPOINT` | 空=关 | OpenTelemetry OTLP/HTTP 导出端点（如 `http://collector:4318` 或 OpenObserve `http://openobserve:5080/api/default`；完整 `/v1/traces` URL 也接受）。空 = 完全关闭、零开销（ADR-167；见 [`tracing.md`](./tracing.md)） |
| `CELLHIVE_OTLP_HEADERS` | 空 | OTLP 导出请求头，`k=v,k2=v2`（鉴权用） |
| `CELLHIVE_TRACES_SAMPLE_RATIO` | `0.01` | 入口新 trace 的头部采样比例（上游 `traceparent` 的 sampled 位优先） |
| `CELLHIVE_SERVICE_NAME` | `cellhive-cell-agent` | OTLP Resource 的 `service.name`（user-runtime 里入口采样用同一变量） |
| `CELLHIVE_OTLP_LOGS` | `off` | OTLP logs 导出：`off`=关；`tail`=只有 `cellhive tail` 订阅的 worker 导出；`all`=全部（ADR-172；需 `CELLHIVE_OTLP_ENDPOINT`） |
| `CELLHIVE_UPLOAD_SHARDS` | `0`→NumCPU(≤8) | 并行桶上传通道 |
| `CELLHIVE_CAPTURE` | 启用 | `off`/`0`/`false` 关闭捕获=写仅本地无复制证明 |
| `CELLHIVE_CAPTURE_GROUPCOMMIT` | `0`→2ms | WAL 合并窗口 |
| `CELLHIVE_CAPTURE_PIPELINE` | `0`→8ms | 提交延迟阈值，超过则多 chunk 在途 |
| `CELLHIVE_CELL_WAL_CHECKPOINT` | `1MiB` | 捕获 cell WAL 截断阈值，`0` 关闭 |
| `CELLHIVE_FORGET_ON_LOSS` | `true` | 失所有权删本地文件（false 需配盘预算） |

## cell-agent：本地盘与内存预算

| 变量 | 默认 | 作用 |
|---|---|---|
| `CELLHIVE_MAX_OPEN_CELLS` | `128` | 驻留句柄软上限（含 control）；`0` = 不限。周期性 LRU 回收，busy/pinned 可暂时超限，不是并发或硬内存限制 |
| `CELLHIVE_CELL_IDLE` | `5m` | 空闲句柄关闭；`0` 关闭 TTL 驱逐 |
| `CELLHIVE_CELL_DISK_MAX` | `0` 无限 | cell 文件字节预算（LRU 删非 owned） |
| `CELLHIVE_CELL_DISK_SWEEP` | `1m` | janitor 间隔 |
| `CELLHIVE_DISK_HIGH` | `0` 关 | 高水位→overloaded 拒 claim |

### 2 核 cell-agent 驻留配置建议（ADR-286）

以下按 **cell-agent 本身可使用 2 核**、独立内存预算、普通 KV/Queue 混合负载给出起始配置，不是 SQLite 数据库数量的硬限制：

| cell-agent 内存预算 | MAX_OPEN_CELLS | CELL_IDLE | 建议 |
|---|---:|---|---|
| 2 GiB | 32 | 5m | 小内存显式配置；大值/重 D1 查询需进一步留余量 |
| 4 GiB | 64 | 5m | 通用起点；同机共享 2 核时先保持 32 |
| 8 GiB | 64，压测后可尝试 128 | 5m | CPU 不随内存增加；不建议仅凭内存直接调到 256 |

例如 2 核/4 GiB 独立 cell-agent：

```bash
CELLHIVE_MAX_OPEN_CELLS=64
CELLHIVE_CELL_IDLE=5m
```

- 空闲时间从最后一次 Store.Cell 访问算起，后台任务也可能刷新；正常 sweeper 每 30 秒检查，忙碌项暂缓，control Pin 不参与普通回收。5m 通常表示空闲约 5m–5m30s 后具备回收机会，不保证到点强关。
- 固定热集可尝试 10m；大量一次性访问可尝试 2m，先观察重复打开与 p95。不要同时把句柄上限和 TTL 设为无限。
- 回收只关闭 SQLite/capture 并保留磁盘文件；同 owner 重开可继续本地文件与 capture hint，不等同于每次从 bucket 冷恢复。
- 每 cell 的连接池最多 3 个连接；本机实测 SQLite cache_size=-2000（约每连接 2MiB 目标缓存，并非预分配或硬上限）、mmap_size=0。RSS 还含 WAL 游标、Go/C 分配与恢复暂存，不能只看 Go heap。
- capture 默认 2ms 检查 WAL。2 核亲和性下，64 个闲置但开启 capture 的 cell 消耗约 0.21 核；128 个约 0.43 核；256 个约 0.88 核。只打开 SQLite、没有 capture 的对照几乎无空闲 CPU。64 个各有 2MiB 值、预热两个连接的进程 RSS 约421MiB；该数字不包含完整服务、HTTP、fleet、恢复和负载突发。
- 调整时观察 cellhive_cellstore_open_cells、cellhive_cellstore_evicted_total、cellhive_capture_ensure_total（标签区分重开）、Pod CPU/RSS、HTTP p95。软上限不能防住大量同时 active 的 cell；高写入并发应分流/加节点。
- 2026-11-10 默认已调整为128/5m；上表保留小内存节点的显式配置建议，历史压测并非本次默认值的完整容量验收。完整方法与范围见 [实测记录](archive/bench/recovery-residency-2026-10-24.md)。

## cell-agent：归属 / 伸缩

| 变量 | 默认 | 作用 |
|---|---|---|
| `CELLHIVE_CELLS_PER_NODE` | `100` | 每节点容量目标 |
| `CELLHIVE_PLACEMENT_WEIGHT` | `0`→CPU | ownership 份额 |
| `CELLHIVE_PLACEMENT_AZ` | 空 | 本节点故障域（rack/zone）；设置后 follower 选择**优先不同 AZ**（ADR-151）。空=无偏好 |
| `CELLHIVE_REBALANCE_INTERVAL` | `0` 关 | 再平衡循环 |
| `CELLHIVE_REBALANCE_MAX_MOVE` | `32` | 单轮最多释放 |
| `CELLHIVE_AUTOSCALE_MIN` | `1` | 目标下限 |
| `CELLHIVE_AUTOSCALE_MAX` | `0` 不限 | 目标上限 |
| `CELLHIVE_AUTOSCALE_INTERVAL` | `30s` | 评估间隔 |
| `CELLHIVE_AUTOSCALE_COOLDOWN` | `5m` | 动作**变化**的冷却窗口（防抖；0=关，ADR-151）。冷却期内返回 `hold/cooldown` + `cooldown_remaining_ms` |

## cell-agent：后台循环

| 变量 | 默认 | 作用 |
|---|---|---|
| `CELLHIVE_TIMER_INTERVAL` | `1s` (0 关) | 到期计时派发 |
| `CELLHIVE_TIMER_BATCH` / `_FIRED_TTL` | `256` / `24h` | 单 pass 到期上限 / fired 标记保留 |
| `CELLHIVE_CRON_MAX_ATTEMPTS` | 已移除 | 2026-11-24 起不再读取；Cron 固定最多 6 次失败尝试，采用 celld 重试策略 |
| `CELLHIVE_QUEUE_INTERVAL` | `1s` (0 关) | Queue 本地通知和到期检查，正常对账每分钟一次 |
| `CELLHIVE_QUEUE_BATCH` / `_LEASE` | `0`（store 默认） | 单批消息数 / 可见性租约 |
| `CELLHIVE_QUEUE_RETRY_DELAY` | `30s` | 失败批次的重投延迟（重试上限/DLQ 由 per-consumer 配置） |
| `CELLHIVE_CRON_INTERVAL` | `30s` (0 关) | Cron 未完成物化或发现失败的重试间隔，正常按 UTC 分钟检查 |
| `CELLHIVE_WAKER_INTERVAL` | `60s` (0 关) | fleet waker（TTL 取 2×interval，上限 10s） |
| `CELLHIVE_WAKER_BATCH` / `_FIRED_TTL` | `256` / `24h` | 单 pass 上限 / fired 标记保留 |
| `CELLHIVE_WAKER_BACKOFF_MAX` | `1m` | 连续错误时的退避封顶（base=interval，`interval·2^fails`） |
| `CELLHIVE_WAKE_REPAIR_INTERVAL` | `5m` (0 关) | 本地 wake 索引修复扫描（ADR-177）；启动先跑一次 |
| `CELLHIVE_WAKE_REPAIR_BATCH` | `256` | 单 pass 检查的本地 cell 数（轮转窗口，几趟覆盖全部） |
| `CELLHIVE_DRAIN_TTL` | `30s` | drain token 有效期（关停等待 = 同值） |
| `CELLHIVE_RESTORE_PARALLEL` | 整数，默认 `4` | 每次恢复的对象读取并发；整库恢复与分页探测未覆盖的 L0 共用。Helm 可选 `cellAgent.restoreParallel`（默认 `null`，不注入环境变量）；提高前须按并发 hydrate 槽位和解码尾页内存评估，不会改变超时或槽位数 |
| `CELLHIVE_PAGED_RESTORE` | bool，默认 `true` | cell-agent：冷恢复时对"已 compaction 且链 ≥ MIN_BYTES"的 cell 用 fault-in VFS 按页加载（ADR-160） |
| `CELLHIVE_PAGED_MIN_BYTES` | 字节，默认 `32MiB` | 按 SQLite image 字节（`pageSize*commit`）比较；达到阈值且原生链内嵌索引完整时分页，否则整库克隆；`0` = 有完整内嵌索引时一律分页 |
| `CELLHIVE_PAGED_HYDRATE_MBPS` | 整数，默认 `16` | paged cell 后台补齐速率（MiB/s，每节点同时一个）；`0` = 保持稀疏、每个冷页读桶 |
| `CELLHIVE_PAGED_READAHEAD_BYTES` | 字节，默认 `1MiB` | 一次 paged read 的字节预算；按实际 pageSize 换算页数（至少 1 页） |
| `CELLHIVE_PAGED_PREFETCH_WORKERS` | 整数，默认 `4` | child 并发预取 worker 数 |
| `CELLHIVE_COMPACTION_TIMEOUT` | `5m` | 每个 scope 单独的 compaction deadline；非正值在循环中回退 5m，不是关闭超时 |
| `CELLHIVE_COMPACTION_MIN_SEGMENTS` | `64` | 保留。后台晋升不看段数 |
| `CELLHIVE_COMPACTION_MIN_BYTES` | `64MiB` | L1 光标之后的 L0 存放字节门槛，与文件个数是或的关系。每次 L0 上传和每次 L1 都按光标重算。只决定是否开始，不把一批按这个值切开，也不为这个判断列桶 |
| `CELLHIVE_COMPACTION_MIN_OBJECTS` | `256` | 共用个数。异步 L0 上传凑满这么多段就刷；L1 光标之后的 L0 文件达到它就收 L1。非正值按 256。没有定时扫描 |
| `CELLHIVE_D1_PITR` | `true` | D1 和 DO PITR 管理开关默认开启，设为 `0` 或 `false` 关闭归档处理和管理接口。D1 依赖原生捕获，DO 依赖原生 DO LTX。具体库或实例仍须通过管理接口启用。同一集群内各 cell-agent 应使用相同设置。 |
| `CELLHIVE_UPLOAD_INTERVAL` | `30s` | 桶上传合批周期。bucket 模式和 auto 无备机回退的写先 fsync 到本地 spool 再返回，和后台队列一起按这个周期、256 段或 1MiB 合成一次上传。spool 写失败才立即上传 |
| `CELLHIVE_L9_ON_EVICT` | `true` | 已弃用，仅兼容解析，不再生效。自动 Fold 改为换代后异步执行；空闲和交权不触发同代刷新 |
| `CELLHIVE_EPOCH_SNAPSHOT_MAX` | `1GiB` | 显式整库 L9（`--snapshot`）和换代时新合成 L9 的逻辑库上限，也是这一次快照能吃下的输入字节。显式快照超过就跳过。换代合成超过就改收到 L2，不拆已有 L9。已有 L9 仍整份拷贝。后台 L1 不按这个值切。换代后台 Fold 的 L2 分块仍是 256MiB。换代续链不看这个值 |
| `CELLHIVE_EPOCH_GC_INTERVAL` | `1h` | 每节点集中遍历 OwnedScopes 的 epoch GC 周期；0 关闭 |
| `CELLHIVE_EPOCH_GC_INITIAL` | `1m` | 启动后的首次 epoch GC 检查延迟 |
| `CELLHIVE_EPOCH_GC_KEEP` | `1` | Safe 退休时保留的上一代 epoch 数 |

运维使用 `cellhive gc scope <ns/class/id> --dry-run` 查看原生压缩计划和存储统计，`--safe` 执行原生 epoch GC，`--snapshot` 在当前 owner 上发布一次完整 L9 快照（不删除源对象，不加 epoch GC）；`--grace` 默认 3600 秒，按对象上传时间计龄。同 epoch 空闲回收：**不**提供 `--prune-l9`；自动删多余 L9 / 被覆盖 L0–L3 需 `IdleDeleteOK`（排空保护+无读者），Fold/空闲驱逐默认不删。L9 水位之上的碎 L0 在线删除仍 DEFERRED。已移除 `--keep-l1`。后台仅在 resident cell 已完成分页补齐且 owner 验证通过时回收旧 epoch。

| `CELLHIVE_BUNDLE_GC_INTERVAL` | `0` 关 | bundle/assets GC |
| `CELLHIVE_BUNDLE_GC_GRACE` | `24h` | 未引用保留期 |
| `CELLHIVE_AUDIT_RETENTION` | `720h` (0 永久) | 审计保留 |
| `CELLHIVE_WORKFLOW_RETENTION` | `0` 永久 | 终态实例修剪 |
| `CELLHIVE_LOG_BUFFER` | `1000:200` | 日志尾缓冲 `<entries>:<workers>`；另有每 worker entries/events 各 1MiB 字节预算，不是进程 RSS 上限 |
| `CELLHIVE_METRICS_NS_MAX` | `1000` | `/metrics` 上租户可归因指标的 ns 标签上限：超出记 `other`，空 ns 记 `platform`，0=不限（ADR-179） |
| `CELLHIVE_BINDING_CACHE` | `1s` (0 关) | binding 声明缓存 |
| `CELLHIVE_NS_RATE` | 空（关） | 每 ns 写准入 `rps[/burst]`（缺省 burst=rps） |

### 当前工作树的固定 I/O 边界（未部署）

**复制 GC 契约（ADR-307，实施与验收中）**：compaction 继续发布，物理删除 covered L0/旧 L1/`RetireEpochs` payload 默认 DEFERRED。Go option `OfflineQuiescent bool` 默认 `false`，不是环境变量；`Options.GC` 仅表示清理意图。仅调用者外部停止并排空 writers **和 readers** 且持续保持静默时才可显式启用离线破坏性删除。生产后台不得启用，compaction interval/timeout/阈值不能绕过；无 owner 或 nil `Verify` 不是许可。配置的逐次删除前 `Verify` 只停止已观察到的 owner 丢失，不是原子 fence；可选 payload ETag 也不能证明 owner。保护对象、完整证明及确定性 `ReportDeferredGC`/`GCSkipped` 见 [存储](storage-and-s3.md)。桶增长与历史 List 成本保留，不新增 pending-deletion registry；bundle/assets GC 配置与运维语义不变，无新增生产/env 开关，未部署。

原生 COS/OSS 与 S3 的对象读取默认 **512MiB**，S3 可通过 Go `S3Options.MaxReadBytes` 覆盖（不是环境变量）。provider 默认连接/响应头各 30s、TLS 10s，无统一 body 总超时，正文依赖调用 context。默认 peer HTTP client **30s 总超时**，do-supervisor `HTTPStore` **60s 总超时**（包括 body）；注入自定义 client 可改变默认值，慢链路的大传输仍可能超时。

supervisor blob/segment 读取 **64MiB**，Range 按请求长度且不超过 segment 上限；blob PUT 超过 64MiB 返回 **413**，不得静默截断成功。分页 `MinBytes` 按 SQLite image 判断，索引提前退出仅适用于零 L0；不是任意小压缩尾部都可跳过。详见 ADR-306 与 [存储](storage-and-s3.md)。

## cell-agent：控制面 / 域名 / DO

| 变量 | 默认 | 作用 |
|---|---|---|
| `CELLHIVE_BASE_DOMAIN` | 空 | 内置域 `<ns>-<worker>.<base>`；空=禁用 |
| `CELLHIVE_AUTO_CREATE_APP` | `true` | deploy 首次自动建 app |
| `CELLHIVE_DO_EAGER_RESTART` | `false` | deploy 急切重启 DO |
| `CELLHIVE_DISPATCH_URL` | 空 | 计时/queue/cron/workflow 派发目标 —— 必须是 **user-runtime 内部特权端点**（`http://user-runtime:8088`）。空则派发循环不启动（compose/k8s/Helm 默认已设） |

## workerd / 打包

| 变量 | 默认 | 作用 |
|---|---|---|
| `CELLHIVE_WORKERD` | 自动查找 | cellhive-workerd 路径（镜像内固定 fork `cellhive-v1.20260916.1-3`） |
| `CELLHIVE_WORKERD_DIR` | 空 | 本地包存储目录（按 `@cloudflare+workerd-linux-64@*` 搜索，pin 优先） |
| `CELLHIVE_ESBUILD` | 自动查找 | esbuild 路径 |
| `CELLHIVE_ESBUILD_DIR` | 空 | 本地包存储目录（按 `esbuild@*` 搜索） |

生产基线固定 esbuild `0.28.2`。平台 secret 不通过用户可见 env 传递：runtime 把它们映射到 Cap'n Proto `fromEnvironment` 的宿主 binding，并为 workerd 构造严格的子进程环境；父进程其它 env 不继承。tenant env 仍完全由用户 vars/bindings 拥有。

## user-runtime

| 变量 | 默认 | 作用 |
|---|---|---|
| `CELLHIVE_CELL_URL` | `http://127.0.0.1:7001` | cell-agent REST |
| `CELLHIVE_ROOT_KEY` | 仅受信派生环境 | 历史 runtime 启动配置迁移中；目标只交付所需用途凭据，不要求所有 runtime 共享 root |
| `CELLHIVE_USER_RUNTIME_PORT` | `8081` | 公开入口 |
| `CELLHIVE_USER_RUNTIME_INTERNAL_PORT` | `8088` | 内部派发 |
| `CELLHIVE_USER_RUNTIME_JS` | `workerd/user-runtime` | loader JS |
| `CELLHIVE_FACADES_JS` | `workerd/platform/facades.js` | facade 源 |
| `CELLHIVE_RUNTIME_DIR` | `$TMPDIR/cellhive` | 运行目录（子目录 `user-runtime/`） |
| `CELLHIVE_TENANT_LOG_CAPTURE` | `on` | `on` 允许按订阅挂载 native Tail（ADR-238：默认不采集，只有活跃 tail 订阅/`OTLP_LOGS=all` 时采集）；`off` 为节点硬上限，不附加 native Tail；仅接受 `on`/`off` |
| `CELLHIVE_INVOCATION_LOGS` | `on` | 节点级 Queue/Cron/Workflow 完成记录和 HTTP fetch 摘要开关（ADR-239）。`on` 时结束才导出一条 OTLP 日志，不含 console，不写 cell；有日志卷轴时先入卷轴再转发，否则直接 POST `CELLHIVE_OTLP_ENDPOINT`。`off` 不导出，不改变业务执行与 Queue ack。与 `CELLHIVE_OTLP_LOGS` 无关，后者只控制 cell-agent 从 Tail 补导出。仅接受 `on`/`off` |
| `CELLHIVE_ISOLATE_MAX` | `128` | user-runtime 公网 loader 驻留的 warm isolate 上限（worker 版本 × tail 变体），由部署环境变量注入；正整数 |
| `CELLHIVE_ISOLATE_BYTES` | `268435456`（128 × 2MiB） | 驻留 isolate 的估算字节预算上限（实际 RSS 会略高）；省略时按 `CELLHIVE_ISOLATE_MAX × 2MiB` 推导；整数 bytes（≥1MiB） |
| `CELLHIVE_INGRESS_PORT` | `0` | 可选 Go ingress 监听端口（ADR-240）；0 关闭。启用后 Traefik 静态转发到该端口，ingress 按 Host 路由到静态 workerd socket 或动态 loader |
| `CELLHIVE_INGRESS_TABLE` | 空 | 路由表 JSON 路径：`{"routes":{"host":"127.0.0.1:19001"},"default":"127.0.0.1:8081"}`；文件变化自动热加载（原子替换） |
| `CELLHIVE_INGRESS_UPSTREAM` | `127.0.0.1:<publicPort>` | ingress 的动态 loader 兜底后端 |
| `CELLHIVE_STATIC_PLAN` | 空 | 静态 generation 的 Plan JSON 路径（ADR-242）；文件变化自动重渲染/切代；需配合 ingress 使用 |
| `CELLHIVE_STATIC_PORT_BASE` | `19000` | 静态代际的 loopback 端口基址；每代使用独立端口段 |
| `CELLHIVE_STATIC_HOSTS` | 空 | 逗号分隔的 host 列表；设置后从 cell-agent 投影自动构建静态 Plan，每 30s 重建、变化才切代。仅无平台 binding 的 worker 会被静态化，其余保持动态（ADR-243） |
| `CELLHIVE_HOT_MAX` | `0` | 每 pod 静态热集上限；>0 启用自动热集（需 `CELLHIVE_INGRESS_PORT`），0 关闭（ADR-241/244） |
| `CELLHIVE_HOT_INTERVAL_SEC` | `60` | 热集评估间隔 |
| `CELLHIVE_HOT_WINDOW_SEC` | `300` | 热集评分窗口 |
| `CELLHIVE_HOT_MIN_QPS` | `10` | 进入静态集的最低请求率 |
| `CELLHIVE_HOT_SWAP_RATIO` | `0.1` | 每轮最多替换比例 |
| `CELLHIVE_HOT_REPLACE_FACTOR` | `2` | challenger 超过 incumbent 的倍数门槛 |
| `CELLHIVE_HOT_DEPLOY_STABILITY_SEC` | `300` | 部署后保持动态观察的时间 |
| `CELLHIVE_PLAN_REFRESH_SEC` | `30` | 用当前静态集重建 Plan 的间隔（版本变化在此窗口内生效） |
| `CELLHIVE_ROUTE_POLL_SEC` | `5` | 路由 revision 轮询间隔；变化时立即重建当前静态 Plan（部署更快生效，仍保留定时刷新兜底） |
| `CELLHIVE_STATIC_MINIMAL` | `auto` | 静态 worker 入口选择（ADR-249）：`auto` 在 binding 仅含 kv/queue/ai/service/workflow/vectorize/hyperdrive/assets 且无 subrequest limit 时直接运行 tenant bundle；`1` 强制、`0` 始终用完整 wrapper |
| `CELLHIVE_INGRESS_ADMIN_PORT` | `0` | ingress 运维端点（0 关闭）：`/ready`、`/metrics`；建议仅私网/Traefik 健康检查使用 |
| `CELLHIVE_SERVICE_NATIVE` | 空=启用 | `0` 关闭原生 service RPC |
| `CELLHIVE_DO_DIRECT` | 空=启用 | `0` 关闭 owner-hint 直达 |
| `CELLHIVE_TENANT_OUTBOUND` | 空→`public` | 出网类别 `public`/`private`/`local` |
| `CELLHIVE_HYPERDRIVE_MODE` | `direct` | Hyperdrive binding 模式：`direct` 返回源库 connectionString；`proxy` 把 host/port 改写成协议池（需配 `CELLHIVE_HYPERDRIVE_PROXY`） |
| `CELLHIVE_HYPERDRIVE_PROXY` | 空 | `proxy` 模式的池化地址。裸 `host:port` 表示 PostgreSQL（兼容旧配置）；也可写 `postgres://proxysql:6133,mysql://proxysql:6033`，一个变量同时表达两种协议。未配置某协议的 entry 时，该协议绑定 fail closed；配置的 endpoint 每 5s TCP 探测，任一 endpoint 不可达时 `/readyz` 返回 503，该协议绑定也 fail closed |
| `CELLHIVE_HYPERDRIVE_DB_MODE` | `origin` | `origin` 保留源库 database 名；`binding` 改成 `hd_<resource>`，用于多个资源同名数据库的 PostgreSQL 池映射 |
| `CELLHIVE_HYPERDRIVE_MANAGED_USERS` | `0` | `1` 时为每个 binding 在源库创建/更新 `hd_<hash>` 角色，worker 只拿到生成凭据；origin URL 需有 `CREATE USER`/`GRANT` 权限 |
| `CELLHIVE_PROXYSQL_ADMIN` | 空 | ProxySQL admin DSN，如 `admin:admin@tcp(proxysql:6032)/`；支持逗号分隔多个 admin（多副本 fanout）；设置后 Hyperdrive 资源 create/delete 与 30s reconcile 自动 upsert/delete backend+user 并 `LOAD ... TO RUNTIME` |
| `CELLHIVE_PROXYSQL_SAVE` | `0` | 设为 `1` 时同时 `SAVE ... TO DISK`，ProxySQL 重启后保留 |
| `CELLHIVE_CAP_EGRESS` | 空（推荐默认） | capability 数据面出口（PLATFORM binding）额外放行的网络段（CIDR/类别，逗号分隔，OR 关系）。capability 走公网域名+TLS 时**无需配置**（私网默认被拒=安全默认态）；runtime-services 要走内网直连时补其 CIDR 段（如 `10.20.0.0/16`）或单 IP（`10.20.1.5/32`） |
| `CELLHIVE_AI_URL` / `CELLHIVE_AI_KEY` | 空 | BYO AI 端点与密钥；空=不注入 |

## do-runtime

| 变量 | 默认 | 作用 |
|---|---|---|
| `CELLHIVE_DO_ADDR` | `*:8788` | workerd 监听 |
| `CELLHIVE_DO_NODE` | 主机名 | 节点 id |
| `CELLHIVE_DO_ADVERTISE` | `http://127.0.0.1:8788` | 广告地址（owner 转发目标） |
| `CELLHIVE_DO_PREVENT_EVICTION` | `true` | resident/evictable，须恰好 `true`/`false` |
| `CELLHIVE_DO_LEASE` | `30s` | DO owner 租约（Go duration，转为整秒给 host actor） |
| `CELLHIVE_DO_RUNTIME_JS` | `workerd/do-runtime` | host actor JS |
| `CELLHIVE_DO_GATE_URL` | 本地 gate 地址（默认 `http://127.0.0.1:18901`） | 默认由统一入口生成；仅显式 `-gate=false` 的隔离测试关闭输出门 |
| `CELLHIVE_DO_OBJECT_INDEX` | `false` | 对象注册表持久化到桶（`true`/`1`） |
| `CELLHIVE_DATA_DIR` | `./.cellhive/data` | DO SQLite 盘 = `<DATA_DIR>/do` |
| `CELLHIVE_RUNTIME_DIR` | `$TMPDIR/cellhive` | 运行目录（子目录 `do-runtime/`） |
| `CELLHIVE_CELL_URL` / `CELLHIVE_ROOT_KEY` / `CELLHIVE_TENANT_LOG_CAPTURE` / `CELLHIVE_INVOCATION_LOGS` / `TENANT_OUTBOUND` / `AI_*` | 同上 | 与 user-runtime 相同 |

## CLI（`cellhive`）

| 变量 | 默认 | 作用 |
|---|---|---|
| `CELLHIVE_ADMIN_URL` | `http://127.0.0.1:8082` | admin 端点 |
| `CELLHIVE_CONTROL_URL` | `http://127.0.0.1:7001` | 内部端点 |
| `CELLHIVE_ROOT_KEY` | 普通客户端不需要 | 仅平台 bootstrap/受信派生操作使用；业务客户端使用 JWT 或获授权的 issuer key |
| `CELLHIVE_TOKEN` | 空 | CLI JWT 首选；其次 `CELLHIVE_ADMIN_TOKEN`（仅 JWT），再 profile token/adminToken；无显式 token 时可信 CLI 从 root 签5分钟 admin JWT |
| `CELLHIVE_BIN` | 自动 | dev `--strict-build` 用的打包器 |

## 测试 / CI（非运行时）

ADR-304 无状态修订实施与验收中，未部署。CLI 不读取 `CELLHIVE_ADMIN_JWT`；`CELLHIVE_ADMIN_TOKEN` 仅为 CLI JWT 输入别名，不是服务端静态覆盖或旧 header 回退。`creds issuer 'vwork-*'` 本地从 root 派生原始32字节 key 的无填充 base64url；`token --issuer 'vwork-*' --key "$key" --ns vwork-42 --ttl 5m` 本地签发。TTL 默认5m、固定最大86400秒，无记录 TTL 配置，见 [控制面示例](control-plane.md)。

`issuer/*` 且显式 `ns=["*"]` 允许全部全局业务及运维读/GC/全量指标；issuer CRUD 已移除。私网免鉴权 `:7001/metrics` 与鉴权过滤的 `:8082/v1/control/metrics` 分离。

| 变量 | 默认 | 作用 |
|---|---|---|
| `CELLHIVE_S3_TEST_ENDPOINT` | 空 | 指向既有 S3；空则 `make s3-test` 尝试起 MinIO，docker 不可用则 skip |
| `CELLHIVE_S3_TEST_ACCESS` / `_SECRET` / `_BUCKET` | `minioadmin`/`minioadmin`/`cellhive` | S3 集成测试凭据 |
| `CELLHIVE_PERF_GATE` | 空 | `make perf-test` 设置，启用性能门断言 |
| `TEST_BYTES` | — | `internal/config` 单测用 |

## 相关文档

- 服务与端口、K8s、滚动升级：[`deployment.md`](./deployment.md)
- 运维 runbook：[`operations.md`](./operations.md)
- 安全边界与凭据分层：[`security.md`](./security.md)
- 桶角色与凭据：[`storage-and-s3.md`](./storage-and-s3.md)

_最后更新：2026-09-22_

## 租户 env 命名空间

加载 worker 与 DO facet 的 `env` 只包含用户声明的 `vars`、该版本的 managed secrets 和用户命名的 binding stub；平台键为 **0**。secrets 在 control cell 按版本保存信封密文，由 cell-agent 按版本解密；同名 secret 覆盖 var。已有 Worker 的 secret put/delete/bulk 自动生成并发布新版本，回滚会恢复旧版本的 secret。已加载 isolate/facet 不原地热改，新加载/重建时生效。升级前历史版本的 secret 值无法追溯，升级时用当前值初始化其快照。`CH_*`、`CELL_*`、`__cellhive*`、`PLATFORM`、`LOG_*` 与 `WF_*` 都是用户可用名称，不会因平台保留名而被部署或 secret 写入拒绝。DO 的 WebSocket 升级与普通调用仍经平台侧 stub（ADR-184），不需要租户可见的私网传输。Workflow step 回调则由可信 internal host 创建、带 dispatcher-bound 身份的 `WorkflowBridgeTarget extends RpcTarget` 作为 JSRPC 参数传给 wrapper；它不是 `ctx.exports.X({props})` 创建的 `ServiceStub`，也不进入 tenant env（ADR-185）。

### Object storage debug logging

Set `CELLHIVE_LOG_LEVEL=debug` on cell-agent to enable request diagnostics (default: `info`; also accepts `warn` and `error`). This is a startup setting and requires a process rollout; it is not enabled in production by this change. Logs include operation, HTTP method, host, escaped object path, byte range, numeric multipart part/append position, SDK attempt/retry marker when supplied, local request sequence, provider request ID, status, DNS/connect/TLS/first-byte timing, connection reuse/remote address, deadline remaining, uploaded/downloaded bytes, and body completion/early close. Each HTTP retry has its own local sequence. No raw query string, authorization, signature, upload ID, request/response body, or raw network error text is logged. Paths are operational metadata and should only be visible to operators. An unfinished request has a start record without completion; lease failures/fencing remain WARN/ERROR. Debug performs synchronous logging and should be enabled for diagnosis, not throughput benchmarks.

## Redis/Kvrocks 协调后端

- 只需 `CELLHIVE_COORDINATION_BACKEND=redis://host:6379/0`（或 TLS `rediss://...`）：同时启用 Redis/Kvrocks 协调权威与共享调度。凭据通过 secret 注入。
- Helm 使用 `cellAgent.coordinationSecret` 指向包含 `CELLHIVE_COORDINATION_BACKEND` 的独立 Secret，仅注入 cell-agent，避免向业务 runtime 分发 Redis 凭据。默认空值不注入。
- Helm 可用 `cellAgent.durability: fleet` 显式启用既有 fleet 证明策略（空值保持进程默认 auto；仅接受 auto/fleet/bucket）。协调后端与业务数据复制是两个配置维度；普通 fleet 写无 follower 确认时失败。
- 不设置、`object` 或 `cos`：使用既有对象存储权威和 cluster 调度；桶地址仍由现有 `CELLHIVE_BUCKET` 配置决定，不限定实际 provider 必须 COS。
- 独立 `CELLHIVE_SCHEDULE_MODE`、`CELLHIVE_SCHEDULE_REDIS_URL`、`CELLHIVE_SCHEDULE_REGION`、`CELLHIVE_COORDINATION_REDIS_URL`、`CELLHIVE_COORDINATION_REGION` 已移除；即使设置为空也报错，需从配置中删除。
- Redis namespace 根据 bucket URL + endpoint（本地 FS 使用规范化绝对目录）自动生成，同一桶所有 agent 与离线初始化使用一致配置。Redis URL 的凭据轮换不改变 namespace；一个 namespace 使用一个 hash slot。
- 初始化仍需停止所有写者并执行 `cell-agent coordination-init --offline`，详见 [运维](operations.md)。旧实验 region 的绑定不能直接用新 namespace 启动，也不能删绑定绕过校验；不提供自动迁移/重建。
- Queue/Timer 通过持久 outbox 补发；Cron/purge/resource-cleanup 投影下一 deadline，失效 owner 的到期提示触发现有 CAS 接管门。低频对账保留，索引不授予业务写权。详见 [调度报告](reports/2026-11-24-redis-scheduling.md)。

无效 URL 会报错，Redis 故障不回退 object；业务数据、恢复日志与 R2 数据仍使用原桶。未部署。
