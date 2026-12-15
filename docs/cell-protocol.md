# Cell 协议

> 2026-11-24 可选 Redis/Kvrocks 协调后端：本文的 bucket owner/lease 条件操作描述默认 object 后端；redis 模式将这些协调读写路由到 Redis，保留 session/epoch、租约 self-fence、恢复与耐久证明语义。普通 claim 的代次分配与 owner 发布合为单次 Lua；维护路径的代次分配也使用原子 Lua。初始化、后端绑定及故障边界见 [设计](superpowers/specs/2026-11-24-redis-authority-design.md) 与 [运维](operations.md#可选-rediskvrocks-协调权威2026-11-24本地实现未部署)。本地实现，未部署。


本文件定义 CellHive 状态层的核心协议：身份与寻址、单写者租约、代次围栏、复制与持久化证明、发现机制、bucket 约束。实现语言为 Go，复制实现参照 LiteFS/`superfly/ltx`。

## 1. 什么是 cell

**cell = 一个有名字、有独立 SQLite 数据库的状态单元。** 它是最小的一致性/故障/迁移单位，等价于一个 Durable Object。

```
scope = <namespace>/<class>/<id>
```

| class 示例 | 承载 |
|---|---|
| `__kv__` | 一个 KV namespace |
| `__d1__` | 一个 D1 数据库 |
| `__queue__` | 一个队列 |
| `__workflow__` | 一个 Workflow 定义实例集 |
| `__cron__` | cron 投影（计时器） |
| `<DOClass>` | 用户 Durable Object 类 |

**持久寻址**：`(class, id)` 稳定不变，运行时按 scope 解析 owner。对象未激活时仅存在于对象存储，成本近似为零。

## 2. 两种存储后端，一套协议

cell 协议只有一套（租约 / epoch / 复制 / RPO / 寻址 / 发现 / 诊断），但有两种 SQLite 属主：

| 后端 | 工作 SQLite 属主 | 用于 | 捕获方式 | owner 节点 |
|---|---|---|---|---|
| **A** | `cell-agent`（Go） | KV / D1 / Queue / Workflows / Cron | 自己控制事务与 WAL，精确捕获 | `cell-agent` 节点 |
| **B** | workerd（`do-runtime`） | Durable Object | do-runtime 的 supervisor 只读观察 WAL | `do-runtime` 节点 |

统一规则：**owner = 持有该 cell "工作 SQLite"的节点。** 后端 B 的 owner 记录由 `cell-agent` 协调并写入（指向 do-runtime 地址 + epoch）。后端 B 的差别与风险见 [`durable-objects.md`](./durable-objects.md)。

### A/B 协议一致性与差异

**一致（同一套 cell 协议）**：scope/身份、owner 记录条件写、epoch fence、LTX 复制与 `e<epoch>` 前缀、持久化证明与输出门（RPO=0）、epoch 链/快照恢复、接管/recovery、桶硬要求、禁止 LIST、计时器抽象。

**差异（后端 B）**：

| 维度 | A（普通 cell） | B（DO） |
|---|---|---|
| 工作 SQLite 属主 | `cell-agent` | workerd（do-runtime 本地） |
| 捕获方式 | 自己控制事务/WAL（可 hook、可调 checkpoint） | supervisor 外部只读观察 WAL |
| owner 节点 | `cell-agent` 节点 | `do-runtime` 节点（owner 记录含 `role`） |
| owner 记录写入者 | cell-agent 自己 | cell-agent 代 do-runtime 写 |
| LTX 上传者 | cell-agent 直接上传 | do-runtime 捕获 → 上报 cell-agent → cell-agent 上传 |
| 写 ack 路径 | cell-agent 内部 | 多一跳（捕获→cell-agent，可跨节点） |
| 存储形态 | 每 cell 一个 SQLite | workerd actor 存储多文件（共享 metadata + 每 actor） |
| 快照 | 精确可控 | 受 workerd checkpoint 行为约束 |
| FUSE 选项 | 不适用 | 可选（自管环境） |

## 3. owner 记录与单写者

每个 cell 在对象存储上有一个 owner 记录：

```
cells/<scope>/own.json
{ "node": "<owner-node-id>", "role": "cell-agent|do-runtime",
  "session": "<session-id>", "epoch": 42,
  "expiry": 1730000000000, "address": "10.0.0.12:8788",
  "admin_address": "10.0.0.12:8082" }
```

**获取**：条件写。

- 无记录 → **条件创建**（`If-None-Match: *`）；
- 已有记录 → **CAS**（`If-Match: <etag>`）。

对象存储只接受其中一次写，因此两个节点不可能同时拥有同一个 cell。

**写入者**：后端 A 由 owner 的 `cell-agent` 自己写；后端 B 由 `cell-agent` 代写（do-runtime 不持桶凭据，claim 时把自己的 advertise 地址交给 cell-agent）。

**续租**：cell 的 owner 记录**不在热路径续租**，只在激活/接管/迁移时写；存活由节点 lease / 复制活动判定（见 §4）。

**自 fence**：节点在 lease 过期前无法续租且无法复制时，停止其名下所有 cell、拒绝未完成请求、退出（由外部 supervisor 重启）。fence **不写存储**：对端凭 lease 记录已判其死亡。

## 4. 节点 lease 与存活判定

### cell-agent 集群（固定，自注册）

```
nodes/<node>.json
{ "node": "...", "session": "...", "advertise": "10.0.0.12:7001",
  "expiry": ..., "format": ..., "load": { ... } }
```

- 每节点一条，按 TTL/3 续租；TTL 默认 10s（可配）。
- `liveness=node-lease-fence-v2` 是历史兼容标识；当前删除 fencing 使用 owner lineage（见 ADR-310），旧 sidecar 只读迁移，不再新增。
- 节点 lease 是**存活证明**：节点失联 → 其名下所有 cell 可被接管。
- `load` 暴露伸缩信号：`owned_cells`、`placement_weight`、`resident_cells`、`host_websockets`、`rss_bytes`、`cpu_percent_x100`、`pressured`、`memory_headroom`、`shed_cells`、`restoring`、`sampled_ms`。
- **fleet capacity sample**：每节点每 5s 读一次共享快照；由一个节点刷新（读各 lease），其余读结果，避免 O(cells)。

### do-runtime（弹性，无自注册）

- do-runtime **不持桶凭据**，因此不能像 cell-agent 那样写 `nodes/*`；
- 每个已激活 DO 的 owner lease 由 runtime/supervisor 续约；停止续约后 owner lease 到期，其他 runtime 才可接管；
- `CELLHIVE_DO_RUNTIMES` 配置一个或多个**任意入口**；K8s 下配置 ClusterIP Service `do-runtime:8788`，由 Service 在 ready Pod 间负载均衡，Endpoints 自动随 Pod 扩缩。请求可先落到任意 runtime，runtime 再按 owner 记录中的 per-Pod advertise 地址转发；无需 do-runtime 节点注册表。

### 4.1 发现机制

| 目标 | 机制 |
|---|---|
| `cell-agent` 集群 | `nodes/*` bucket lease（自注册） |
| A 类 cell owner | bucket owner 记录 + 本地缓存（**点查，不 LIST**） |
| DO owner | owner 记录（指向 do-runtime 地址 + epoch），cell-agent 写 |
| `user-runtime` 派发 | 逻辑服务名（mesh），任意健康副本 |
| do-runtime 已激活对象存活 | owner lease 续约；停止续约后可接管 |
| do-runtime 冷激活候选 | `CELLHIVE_DO_RUNTIMES` 逻辑 Service/LB（K8s 下 Endpoint 自动更新） |

**调用方（workerd / supervisor）如何找 cell-agent**：用**逻辑服务名**（mesh / K8s Service），任一副本即可；非 owner 副本会按 owner 解析把请求**转发给 owner**，所以调用方无需知道具体机器。

**peer（cell-agent 之间）如何找具体节点**：

- 每节点启动/续租时写 `nodes/<node>.json`（bucket），含 **advertise 私网地址（或 pod DNS）、session、epoch、format、load**；
- 需要找 peer 时读这些 lease（**点查**）+ 共享 fleet sample（每 5s，由一个节点刷新，避免 O(n) 读）；
- ensemble 的 follower：owner 从**活 lease** 中选（排除自己，最多 2 个）；
- 接管/转发：用 owner 记录里的地址（DO 指向 do-runtime，A 类指向 cell-agent）；地址失效先按 lease TTL 判死再重选。

**地址内容与失败检测**：`advertise` 是内网可达地址；`session`/`epoch` 区分实例代次；**`expiry` 总是 ≤ 节点 lease TTL**（default 10s），以保证"节点 lease 过期 → owner 记录同步失效"语义一致；TTL/3 续租。节点 lease 是存活主证明；owner record 的 expiry 是快路径判断用，二者过期时间绑定。

**跨编排器**：bucket node lease 是**权威**；K8s headless Service / pod DNS 只提供**传输可达性**，不承担身份与 epoch。

**与 do-runtime 的区别**：do-runtime 不持桶凭据、不写 `nodes/*`；Service 只提供任意入口，已激活对象的 owner lease 和 owner 记录负责身份、存活与定向转发。

**非 K8s 环境（含 do→cell 端点发现）**：

- **调用方 → cell-agent**：当前配置一个 service name / DNS / LB 地址；非 owner 节点会转发。裸机/VM 用稳定 DNS 或内部 LB。
- **do-runtime → cell-agent**：同样使用配置的 `CELLHIVE_CELL_URL`；do-runtime **不持桶凭据、不能**通过 `nodes/*` 自发现。
- **cell-agent → do-runtime**：`CELLHIVE_DO_RUNTIMES` 配置一个或多个任意入口。K8s 使用 Service/Endpoints 自动纳入或移除 Pod；非 K8s 使用稳定 DNS/LB 或显式多入口列表。入口无需知道 owner：落到非 owner 后按 owner 记录中的 advertise 地址内部转发。
- 核心 peer 发现（`nodes/*` lease）与 owner 记录仍基于 bucket，**不依赖 K8s**。do→cell 为内部直连（HTTP），**不经 Traefik**。

## 5. epoch fence

- 每次激活/接管/迁移：`epoch += 1`。
- 复制数据写入 `cells/<scope>/ltx/e<epoch>/...`。
- 丢失 owner 的节点即使继续写，其数据只落到**已废弃的 epoch 前缀**，恢复时只选取当前 lineage。

即：**epoch 是"写入有效性"的围栏**，配合 owner 记录上的代次校验，让旧 owner 的写入无害化。

KV/Queue 的删除 fencing 与 celld owner lineage 一致，状态保存在 `cells/<scope>/own.json` 的 retired/job/epoch 字段。释放 owner 时保留空记录和 epoch；旧 `owner.json` 与 sidecar 不属于当前格式，也不再读取。

## 6. 复制与 RPO=0

### 复制格式

- SQLite 提交事务被捕获为 **LTX**（事务日志段），上传到当前 epoch 前缀（普通 PUT）。
- 后端 A：`cell-agent` 直接捕获自己拥有的 SQLite（**ADR-092**：KV/D1/Queue/Workflow/Vectorize/timer/control 写路径经 `internal/cellcapture` 接 `sqlcapture` → LTX → fleet 证明，bucket 异步；冷恢复经 `cellstore.Hydrate` + `replica.LatestEpoch`；`/v1/internal/{append,commit}` 亦可供外部 committer）。
- 后端 B：`do-runtime` 的 supervisor 捕获 WAL 段，**上报给 cell-agent**，由 cell-agent 执行复制与证明（见 [`durable-objects.md`](./durable-objects.md)）。
- 快照是全库逻辑基线；恢复组合快照及后续各 level/epoch 的连续增量。大 cell 可按内嵌索引分页读取，不要求接管时物化全库，也不要求每次 epoch 切换都产生 L9。换代只写 `[cut+1, cut+1]` 续链：有 L9 就继续读上一代 L9，没有就读上一代 L1 和它后面的 L0。不在换代时再上传一份整库对象。空闲驱逐或交权把这条链收进本代 L9，放不下就收进 L2。
- 冷恢复与分页索引选择**能接上完整、连续增量后缀的最新快照**。跨越快照水位的批量增量不能整段丢弃；若没有较早快照能提供连续链，则拒绝恢复，不能把重叠段当作已包含的事务。
- 初始快照先流式写入本地临时 spool，完成并 fsync 后以一个 `ltx/e<epoch>/<level-4hex>/<min>-<max>.ltx` 完整对象发布，允许同名幂等重传。生产路径不创建 `snapshot-started`、`snapshot-done`、`epoch-cut` 或其它完成 sidecar；恢复只信任完整原生 LTX 对象及其内嵌页索引。
- **compaction**：后台把大量 L0 段折叠为 L1（`min_txids` / `min_mb` 触发），使接管只读少量对象而非成千上万。
- compaction 把未覆盖范围逐级晋升为原生 `.ltx` 对象，不删除源对象；L9 保存完整快照，min TXID=1 识别基线，不读写独立 manifest/index。
- **paging**：超过阈值的 cell 采用稀疏文件 + 按需分页，冷启动不必整库下载。
- **checkpoint 对齐**：分页 native checkpoint 通过 prepare/commit 协议在 WAL reset 前完成持久捕获；普通 WAL 捕获按 salt/frame 跟踪事务。恢复使用原生 LTX 范围、WAL 坐标及内嵌索引，不写 snapshot→delta 独立衔接标记。

### 持久化证明（输出门）

写入在向调用方确认前，必须被证明已持久化：

| 模式（`CELLHIVE_DURABILITY`） | 证明 |
|---|---|
| **fleet** | 普通写入必须获得至少一个其他 cell-agent 的 fsync 确认。桶副本随后异步上传。未获得 follower 确认则写入失败。 |
| **bucket** | 先 fsync 本地 spool 再确认，spool 写失败时等对象 PUT。 |


- owner 本地提交算 1 份；**再加 ≥1 个 follower 落盘**即构成证明，故 **2 个 cell-agent 节点即可**（owner + 1 follower）。
- owner 招募**最多 2 个 follower**（最多 3 副本）；只要还剩 1 个 follower 就继续 fleet 确认，不必退回逐笔等 bucket。
- follower 必须是**其他节点**（owner 从不把自己算作 follower）。
- **S3 不在写 ack 路径**（fleet 模式）：同区稳态写延迟约 ~25ms，由 follower fsync 决定。
- 多节点下 **bucket 上传是后台异步、可合批/周期进行**（LTX 段合并 / group commit），**不是逐笔 PUT**；bucket 仍是长期权威与恢复来源。
- **auto 无可用 follower**（单节点，或 ensemble 不可用降级）时，ack 也在本地 spool fsync 之后返回（`bucket-spool`）。连续请求因此可以合成同一次 PUT。对象仍按 30 秒、256 段或 1MiB 上传。spool 写不下去才等这一次上传（`bucket-batch`）。
- 返回 fleet ACK 前先上传该 cell 和平台控制 cell 仅在 owner spool 的前序写；已有 follower 证明的异步副本仍按窗口合批。
- 请求头 `x-cellhive-bucket-proof: 1`（`sqlcapture.RequireBucket`）要求对象已进桶：服务端跳过 peer，并等 PUT（`bucket` / `bucket-batch`），不得用本地 `bucket-spool` 充当证明；客户端也拒绝把 `bucket-spool`/`fleet` 当成该证明。
- 后端 B（DO）：do-runtime 上报给 cell-agent 后，由该 cell-agent 作为 owner 向其他 cell-agent（follower）做同样的 ensemble 证明。
- 后端 B 的写 ack 路径为：workerd 提交 → supervisor 捕获 → **cell-agent（可能跨节点）** → 证明 → 输出门；跨节点内网延迟必须纳入 P0 性能门。
- 后端 B 的 fleet 证明在冷接管前还需 ADR-212 的 per-capture-scope 恢复：首次 follower ack 前持久记录恢复指针；新 DO shard owner 先按 host manifest 补传其文件在活跃 cell-agent session 中的已确认尾部，期间不封存其他 cell 共用的进程 session。恢复失败则拒绝激活；未提供有效 DO owner 身份的全目录捕获等 bucket 证明。
- 响应体流式输出时，逐块同样受输出门约束——调用方不会基于"可能丢失"的值行动。
- **有 follower 时**：已确认的写在至少一份备机 fsync 之后返回，本机进程崩溃不丢。**auto 回退时**：确认发生在本地 spool fsync 之后。进程重启会重放这些段。这台机器的盘在对象上传前损坏，窗口内已确认的写会丢。

### 单节点（bucket）模式（`CELLHIVE_DURABILITY`）

单节点默认 auto 模式没有 follower。写确认发生在本地 spool fsync 之后，对象上传跟着后台合批走。

- **`CELLHIVE_DURABILITY`** = `auto`（默认）| `fleet` | `bucket`：选证明方式。
  - `auto`：有 live follower 走 fleet，否则走 bucket。
  - `bucket`：只用 bucket，不尝试 peer。
  - `fleet`：普通提交必须取得 follower fsync。原生快照、超大 DO 流式事务、显式桶证明保留直接 PUT 路径。

bucket 提交**以"块"为单位**（同一 `(scope, epoch)` 的一批写攒成一个对象，块名用 txid 区间、有序）：

| bucket 子模式 | ack 时机 | RPO | 触发 |
|---|---|---|---|
| `spool`（默认） | 段先 fsync 到本地 spool，再按 30 秒、256 段或 1MiB 合成上传。连续请求不必各自等 PUT | 进程重启可重放；盘损坏会丢窗口 | bucket 模式或 auto 回退且 spool 可用 |
| `batch` | spool 写不下去时，**等这一次上传完成**再 ack | 对象已经在桶里 | spool 不可用，或调用方显式要求对象 PUT 证明 |

- `spool` 和 `batch` 共用 `internal/upload` 合批器，分别调用 `EnqueueSpool` 和 `EnqueueWait`。**未配置合批器**时退化为逐笔直接 PUT（`mode:"bucket"`）。
- 还在上传队列里的 spool 项不会被 5 秒重放提前单传。重放只补上传失败和进程重启留下的项。
- **顺序保证**：合批器是**单循环**——`AppendBatch` 完成前不收下一批，因此同一 `(scope, epoch)` **不会有两个块并发上传**；块内按写入顺序打包，块名 `txid 区间` 递增；`Restore` 按 txid 重排。测试 `TestBatcherBlocksOrderedAndSerial` 覆盖（成块 `< N`、顺序 `0..N-1`、`maxInflight == 1`）。
- **约束**：LTX 按 epoch/TXID 区间命名，同一写入代际的 TXID 单调推进。普通 PUT/multipart 允许同名幂等重传；不得把新的业务事务复用为已发布的 TXID。owner/epoch 与单写者捕获、压缩串行保证边界，不以对象条件创建实现写者隔离。
- **远程/跨洋对象存储**下，单机应答不再等这一次 PUT。对象仍按合批周期到达。若要求普通写入在确认后就能承受 owner 整盘丢失，应使用有可用 follower 的严格 `fleet` 模式。

### 接管

1. 检查前任 owner 的 node-log 记录；若 open/recovering，先 **recovery**：fence 记录、seal followers、上传目标 scope 保留段，全局封存交给后台；
2. 沿 epoch 链恢复（快照起点或 predecessor 的衔接点）；
3. 领取 owner 记录（epoch+1）后开始服务。

目标 scope 大量积压可能让恢复持续数分钟；期间请求等待，按退避重试，超过预算才失败（可配）。

### node-log 与 recovery 协议（C-03 fix）

**node-log** 是每个 cell-agent 节点在 **fleet 模式**下维护的会话记录，用于保证 "follower fsync 已确认但 bucket 上传尚未完成" 的写入在节点崩溃后可被恢复。

**存储位置**：bucket `node-logs/<node>/<session>.json`，由本节点写。

**生命周期**：
- **open**：节点第一次准备走 fleet-mode ack **之前**条件创建；只有创建成功且 `{node, session, epoch, followers}` 与既有记录完全一致，才允许 follower ack。一个进程 session 的 follower 身份集合不可变，cell epoch 可以不同；身份集合不一致时普通 fleet 写失败，auto 可走桶回退。
- follower 将每个已 fsync batch 写为该 owner session 下的连续序号 fragment；seal 与 append 使用同一 session 锁，seal 返回最终序号，之后 append 被拒绝。
- **recovering**：另一节点看到 open 记录并开始执行 recovery 时设为 recovering（CAS）。
- **sealed**：recovery 完成后写入每个 follower 的 `covered_seq` 并设为 sealed；节点优雅停止只有在 bucket 上传已排空后才可 seal。
- **失效**：节点重启后不使用旧 session；旧 log 留给 recovery 处理。

**Recovery 执行**（新 owner 接管前）：
1. 读取前任 owner 的 `{node, session}` node-log；不存在或 sealed 才可走 fast path；
2. open/recovering 记录 CAS 为 recovering；
3. 对记录中的每个 follower 发 seal，取得该 session 的最终序号；
4. v2/v3 由 follower 验证连续序号到 final，仅返回目标 scope 的保留段。接管方验证分页推进、scope 和序号，补传未覆盖写入。旧格式仍完整恢复；
5. 成功后才 CAS owner 并恢复 bucket 链。失败保留旧 owner。局部恢复不推进全局 checkpoint；
6. 后台独立从持久 checkpoint 逐页恢复所有 scope。全部 follower 到达 final 后 CAS 写 covered_seq 和 sealed，再回收日志（ADR-316）。

**fast path**：若 node-log 不存在（该 session 从未以 fleet 证明 ack）或已经 sealed，接管无需联系 follower。优雅停止必须先排空异步 bucket 上传，再写 sealed，不能仅因收到 SIGTERM 就声明完整。

**身份与启动恢复（ADR-285）**：v3 node-log 保存 follower 的 `{node, instance}` 及创建时 URL。身份在首次 fleet ACK 前固定，HTTP/stream 校验目标身份与响应证明。恢复按身份点查当前地址，v1/v2 仅使用原 URL，不自动推断映射。`nodes/<node>/recovery/<instance>` 是启动恢复地址，不是 lease；Sample 不枚举它作为成员。启动监听先提供恢复接口，同步重放本地 upload-spool 并点查确认新 session 未使用后即可发布新租约及开放业务。稳定 DNS 仍推荐，headless Service 须允许未 Ready 节点互相寻址。

**自动编排**：按 `{node, session}` 判断旧会话；当前租约存活且 session 相同则跳过，读取不确定则失败关闭。包括本机在内的旧 session 独立重试并记录失败/进度，后台恢复不阻塞 timer 派发。

**follower 不可达或缺失**：不能以空日志或 bucket 中现有部分宣布恢复成功。维持 `recovering`，直到所有所需 follower 的连续日志覆盖得到验证并上传；不自动降低 RPO=0。

## 7. 优雅 handoff

节点关停（SIGTERM）时：

1. 标记 draining，停止接受新 cell；
2. 逐批（如最多 32 个）对 cell：停止本地新路由 → 等待在途完成 → 关闭数据库并发布完整快照、校验可恢复 → 释放 owner 记录 → 请求一个兼容 peer 领取（peer 确认后保持 dormant）；
3. `cell-agent`：确认复制/快照完成后再退出；`do-runtime`：确认后再停 workerd。

同时关停由 **bucket drain token** 串行化，避免瞬时冲击存活节点。

**drain token 协议（M-07 fix）**：
- drain token 是 bucket 对象 `fleet/drain-token.json`，持有节点名 + session + expiry（默认 30s）；
- 关停时节点通过条件创建/CAS 抢 token；抢到才开始逐批迁移 cell；
- 节点优雅停止后删除 token（或让其过期），下一个节点可继续；
- 若持有节点崩溃，token 在 TTL 后自动过期，新节点可抢；
- 多节点并发关停（如滚动升级）时，至多一个节点处于活跃 drain 阶段；其余在等待队列中自旋重试（退避间隔 5–10s）。

## 8. bucket 硬要求

对象存储必须提供：

1. **条件创建**（不存在时写才成功）；
2. **条件覆盖**（读后被改则写失败）；
3. **read-after-write 一致性**；
4. **ranged read**（返回请求的字节范围）；
5. **条件删除**（旧版本不得删除新 owner/lease；S3 用 `If-Match`，原生追加式 provider 用当前位置的 tombstone）。

| 供应商 | 是否合格 |
|---|---|
| S3 API 对象存储 | 逐实例验证条件创建、目标 CAS、条件删除与 ranged read；不能仅凭协议名称判定合格 |
| 本仓固定 MinIO `RELEASE.2025-02-18T16-25-55Z` | ❌ 2026-09-22 实测忽略 stale `DeleteObject If-Match`；旧四条件写通过不等于 owner fencing 可用 |
| 实测 COS/OSS S3 端点 | ❌ 实测普通 S3 条件创建不成立；不能将其用于 owner/lease |
| 原生 `oss://` | OSS 北京测试桶的追加式并发 claim、owner 接管与启动探针通过；其它桶逐实例验收 |
| 原生 `cos://` | COS 香港 `cell-1376795072` 测试桶的追加式并发 claim、CAS/条件删除与启动探针通过；原 `vwork-hk-1376795072` 桶返回 405；其它桶逐实例验收 |

**启动探针**：每个节点运行条件创建、重复拒绝、CAS、旧版本拒绝、ranged read，以及旧版本条件删除拒绝 / 当前版本删除；任一失败即退出。运维的 `cellhive diagnose` 在已启动节点上再次执行该**写入式**探针，不是只读检查。详情见 `storage-and-s3.md` / ADR-188。

### 桶命名空间（当前实现）

当前只有一个 `CELLHIVE_BUCKET` 与一组 endpoint/region/credentials。`cells/`、`nodes/`、`node-logs/`、`fleet/`、`bundles/`、`deploys/`、`assets/`、`r2/`、`r2meta/`、`r2usage/` 等保留前缀在同一桶内隔离。

独立 `state/code/assets/r2/backup` 桶、per-role 凭据/生命周期和 backup 归档写入路径尚未实现。长期凭据只由 `cell-agent` 持有（ADR-023）。

## 9. 禁止扫描（bucket 交互预算）

- 热路径**只允许按 key 点查**，**禁止 LIST**。
- bucket 交互预算 = **O(节点数 + 激活/迁移次数）**，与 cell 数、请求数、计时器数解耦。
- 枚举（如列出某 class 的实例）只允许在运维命令中，且有界分页（如 ≤1000/页，游标续读）。

## 10. 计时器（统一 due 抽象）

所有定时事件统一为：

```
timer = { dueAt, kind, scope, token }
kind ∈ { do-alarm, cron, queue-delay, queue-retry, workflow-sleep, workflow-timeout }
```

- **存储**：due 记录落在**各自所属 cell 的 SQLite**（按时间建索引/时间桶）。**不建 bucket 计时索引。**
- **触发**：两层——
  - **本地 due**：每个 `cell-agent` 为其拥有的计时器 cell 维护本地最早到期结构；到点本地派发到目标（`do-runtime` / `user-runtime.scheduled()` / `user-runtime.queue()` / workflow 执行），零 bucket 交互；
  - **单 fleet waker**：bucket 租约选出的一个 leader，兜底 **owner 已死/失联**的到期项——先按 owner 记录接管相应 cell，再读其 SQLite 派发。
- **派发寻址**：cron/queue/workflow 统一发给 `user-runtime` 的**逻辑服务名**（mesh），任一健康副本，无需节点表；避免重复派发靠 **queue cell 的 claim/租约**，与目标副本无关。
- **前提**：含待触发计时器的 cell 必须 **resident/pinned**，否则无人 tick；owner 失效由 waker 接管激活。
- **保证**：at-least-once + `token/epoch` 去重；cron 分钟对齐、best-effort、**不补跑**；queue 至少一次 + DLQ；workflow sleep 使用绝对时间。

## 11. 失败语义

- 非幂等操作在 owner 传输失败后**不盲目重放**：返回 `result-unknown`，由调用方决定是否以稳定 operation id 重试。
- 陈旧 owner 返回专属控制错误时，调用方可**重新解析 owner 并重试一次**（仅当能证明 handler 未开始）。
- 跨版本遵循 reader-before-writer 滚动顺序。

### 协议版本化（M-09）

- **owner 记录**含 `proto_version`（如 `"v1"`）；**LTX 段头带版本字节**。
- 升级遵循 **reader-before-writer**：新版 reader 先上线（能读旧格式），旧 reader 全部下线后再启用新版 writer。
- **回滚安全规则：读写版本差 ≤ 1**；跨 ≥2 个版本的不兼容变更必须走显式迁移（离线/停机或双写），不做隐式兼容。

## 12. 节点间通信与延迟

### 12.1 通信内容

| 类型 | 方向 | 是否热路径 | 说明 |
|---|---|---|---|
| **LTX append / tail** | owner → follower | ✅ 热路径 | 流式追加 LTX 段；follower fsync 后 ack |
| ack | follower → owner | ✅ | 首个 ack 即构成证明 |
| seal / tail（recovery） | 恢复节点 ↔ followers | 冷路径 | 接管时收集前任未上传数据 |
| acquire / release | peer → peer | 冷路径 | 优雅 handoff、接管 |
| fleet sample | bucket（一节点刷新） | 否 | 非 peer 读，避免 O(n) |
| owner 解析/提示 | bucket + 缓存 | 否 | 非 peer |

### 12.2 传输选型

- 私网内**持久连接 + 多路复用**（HTTP/2 或自定义二进制帧流），**避免每笔写重新握手**；
- **控制通道与数据通道分离**，避免队头阻塞（大 LTX 段不阻塞 owner hint/acquire）；
- 私网明文 + fleet HMAC/内部 token（安全要求高时用 mTLS）；
- 二进制/长度前缀，**禁止 JSON** 上热路径。

**协议选型（内部统一 REST/HTTP，取消 gRPC 平面）**：

> **修订（ADR-136）**：本节原先规划 Go↔Go 用 gRPC（ADR-026/028）的 `:7000` 平面**从未实现**，且已明确**不再做**。现网内部全部走 HTTP：peer LTX 热路径是**长度前缀二进制帧 + HTTP 101 持久流**（ADR-042），其余为 REST/JSON。下表描述**当前实现**。

| 链路 | 协议 | 说明 |
|---|---|---|
| `cell-agent` ↔ `cell-agent`（peer RPC：acquire/release/seal/tail/recovery） | **REST/JSON（HTTP/1.1）** | 同一连接池；无 HTTP/2/gRPC |
| `cell-agent` → `cell-agent`（**LTX append/tail 热路径**） | **长度前缀二进制帧 + HTTP 101 持久流**，失败回退 `/append_batch` | 每 follower 多条 scope-hashed lane、每 lane 在途多批（ADR-042） |
| do-runtime supervisor（Go）→ `cell-agent`（WAL 上报/claim/restore） | **REST/JSON** | Go↔Go，同上 |
| `cell-agent` → `user-runtime` :8088（scheduled/queue/workflow 派发） | **REST/JSON** | 目标是 workerd(JS) |
| `user-runtime`（workerd JS）→ `cell-agent` :7001（bindings） | **REST/JSON** | workerd JS；见 ADR-013 |
| `user-runtime`（host adapter）→ owner `do-runtime` :8788（DO 调用/WS 代理） | **HTTP / JSRPC** | JS↔JS |
| do-runtime 内部 supervisor ↔ workerd | 本地（loopback/JSRPC） | 同 Pod；WAL 捕获是**文件读取** |
| 对外/租户 API | **REST/JSON** | 见 ADR-013 |

- **内部无 gRPC**；凡 workerd(JS) 或 Go 参与的内部链路都走 HTTP/REST/JSRPC。
- LTX 大段用**长度前缀二进制帧**流式分帧，避免单条超大消息造成队头阻塞。
- 若将来 HTTP 成为瓶颈，可选方案是**同接口下沉为原始 TCP 帧流**或用 Connect(Buf) 统一定义；默认不引入。

### 12.3 降低延迟（分层）

| 层 | 做法 |
|---|---|
| 网络 | **同区/同 AZ/同机架**；NVMe；避免跨 AZ/跨区；owner 与 follower 同 AZ 不同机（低延迟 + 故障独立） |
| 连接 | 长连接、连接池、keepalive、多路复用 |
| 批量 | ✅ **group commit**：owner 侧 `ShipBatcher`（1ms 窗口、≤256 段/批）把并发 commit 合成一帧多段；HTTP batch 由 follower `Spool.AppendBatch` 一次写 + fsync。HTTP 101 持久流还会在不额外等待网络的前提下 drain 已完整缓冲的连续 frame（≤64、编码总量≤1 MiB），把同一 owner session 的 frame 写入一个连续 session log 并一次 fsync，再按 frame 数回 ACK；半帧/超组上限 frame 留待下一轮（ADR-040/041/042） |
| 冗余 | ✅ **自适应 hedge（ADR-164，默认）**：先写 primary（1 份），超过 `max(250ms, 4×最近最慢 append)`（上限 `CELLHIVE_PEER_HEDGE_MAX_MS`=2000）再向下一 follower 发**第二份**，取先到者（法定 1）；`CELLHIVE_PEER_HEDGE_MS=0` = 只发 primary（单份），primary 失败才顺序 failover。重复副本安全：spool **按 `ltx.Header.ID()` 幂等** |
| 协议 | ✅ 长度前缀二进制帧 + **HTTP 101 持久流 `cellhive-peer-v2`**；node-log 同步标记 `v2` session-log recovery。升级前空版本/`v1` 记录继续走 legacy `Held()` 收集；旧 follower 拒绝 v2 stream 或 session-bound HTTP append 缺少 `X-Cellhive-Session-Protocol: v2` 响应证明时，直接退化 bucket，禁止 legacy append 构成不可恢复的 fleet ACK。每 follower 4 条 scope-hashed lane、每 lane最多 4 批在途；sealed tail 按 ≤256 fragments / 48 MiB 原始数据分页到 `final`（ADR-042）；❌ gRPC 平面**已取消**（ADR-136） |
| 存储 | NVMe + batched fsync；避免写放大 |
| 读路径 | 只读本地，不碰 peer/bucket |
| 部署 | 节点亲和（同一失败域）；bucket 上传仅后台 |

### 12.4 计划采用

- ✅ **持久 peer 流 + group commit + 首个 ack + 自适应 hedge（ADR-164，默认；常态 1 份、慢时补第 2 份）**；
- owner 与 follower **同 AZ 亲和**；
- bucket 仅后台合批上传；
- 控制/数据通道分离；内部 token/HMAC。

## 13. P0 验证项（与性能门）

| 指标 | 门槛（建议） |
|---|---|
| cell-agent 双节点稳态写 p50 / p99 | ≤ 30ms / ≤ 100ms（同区 bucket） |
| 单节点降级写 p50 | ≤ 120ms（记录，非默认） |
| 跨区 bucket 写 p50 | 记录（预期 ~600ms） |
| **DO：捕获→cell-agent→证明（跨节点）p50 / p99** | 需单测并设门 |
| 冷启动 restore：100 MiB cell | p50 ≤ 5s，p99 ≤ 15s |
| `kill -9` 接管 | RPO=0，接管 ≤ 5s |
| 每 ack 的对象 PUT 数 | 高并发下显著 < 1（group commit 生效） |
| 条件写冲突/重试率 | < 1% |
| 大 DB 接管读取对象数 | 有 L1 compaction 时 ≤ ~50 |
| 热路径 LIST 次数 | 0 |
| **peer append 往返 p50 / p99** | 需单测并设门（同 AZ） |
| **hedge 命中 / 无效比例** | `/metrics` `cellhive_peer_hedge_fired_total`（发出副本）/`cellhive_peer_hedge_won_total`（副本赢得 ack）；等待用滚动窗口的最近最慢 append 推导（ADR-164/165） |
| **group commit 合批比** | 高并发下每 ack 的 append/fsync 次数显著 < 1 |

_最后更新：2026-09-25_

### 运维接受历史日志缺失（2026-10-24）

正常恢复仍要求全部 follower 尾日志持久化后才能 sealed。仅当操作者明确接受指定历史 session 的潜在数据丢失时，离线迁移工具可对该 session 执行终止恢复：先保存原始权威对象、逻辑记录及 SHA256 审计，再校验它不是当前活跃 session，使用原版本 CAS 写 sealed 和 `recovery_resolution`。该字段记录 `operator_accepted_missing_tail`、接受时间、审计对象键及原记录摘要。不得伪造 `covered_seq`，不得把此类 session 统计为完整恢复。该路径不是自动恢复策略，也不允许绕过仍可恢复的日志。已有桶数据保持不变；丢失尾日志涉及的历史写入可能无法恢复，仍有链缺口的 cell 可以继续报错，不能承诺所有历史数据可用。

恢复 TailPage 在下一个完整 fragment 超过页字节预算时返回当前页；正常分页不是日志截断。真正 EOF、序号缺口、CRC 错误仍须失败。

### 固定驻留与 owner 切换

`Pin` 只保护 LRU/磁盘回收等驻留策略，不是本地副本有效性的证明。owner 切换时使用 `Invalidate`/`TryInvalidate` 失效旧副本，即使控制 cell 固定驻留也必须重新从持久链恢复；普通 `Forget`/`TryForget`/`ForgetWithVerify` 仍遵守 Pin。失效过程仍遵守请求与打开中的互斥，不能直接删除正在使用的 SQLite 文件。2026-10-24 USW 真实发布发现固定驻留阻止旧控制副本失效，导致新 owner 的资源注册落后；此约束由 pinned takeover 回归测试覆盖。


### ADR-286 接管本地准备与 sealed tail 游标（2026-10-24）

后台 queue/timer 在 ClaimWithReset 内先恢复前任 session，再以非阻塞本地失效回调清理旧副本，最后条件发布 owner；同 scope 的进程内 Claim 共用可取消门，不允许并发绕过正在准备的接管。busy/失效失败不发布新 owner；请求入口同样必须传播预清理错误。该顺序不改变 bucket CAS、node lease 或 epoch fence 的权威。

sealed tail 仅缓存服务端已经校验过的 sequence/offset，after、sealed final、文件身份/大小/修改时间均匹配才复用；重启或未命中从头校验一次。每页仍检查连续序号与完整 frame，覆盖 checkpoint 仅在该页持久化后推进，读游标不是持久化证明。HTTP/node-log 格式不变。

### owner 路由缓存（ADR-290）

普通请求使用 lease-bounded ResolveRoute，远端路由复用到观察到的节点租约截止时间；本机路由在连续的安全租约窗口内随续租延长，跨窗口必须重新解析。同 cell 并发 miss 合并，失效 revision 阻止迟到结果回填/返回；claim/release 立即撤销旧路由。路由附带的远端租约证据可用于转发存活判断，但不得替代接管确认、接收端 self-fence 或提交 epoch fence。Legacy/DO 路由最多缓存 1 秒；无租约视图的测试兼容路径沿用短缓存。所有 lookup 为点查。

### 节点续租连续性（ADR-291）

已获得的节点租约一旦跨过实际发布期限，该 session 不可逆失效；迟到的写成功不能复活。续租 ETag CAS 防止旧进程覆盖替代进程；独立 watchdog 在失租或冲突后立即退出，不执行已失去权限的交接。新进程通过持久 instance 锁、新 session 和既有启动恢复重新进入服务。安全余量内但尚未真正过期的续租允许恢复健康。

活跃 follower 会话的已回收前缀记录原始序号和字节位置。live scope 分页可越过已覆盖前缀；sealed tail 在请求游标落后时先返回显式 bucket-covered 检查点，再继续逐序号读取后缀。只有完整桶端恢复证明或对应代次已被权威退役才能回收。本地 spool 确认不能用作回收证明。


副本追加预计超过 512 MiB 时，follower 可以保留原日志并在同一 owner session 下启用新文件。两个文件共享连续的绝对序号和恢复游标，各自受 512 MiB 上限约束。前一代仍待验证而新文件再次达到上限时，follower 拒绝超额写入，记录 `session_capacity` 告警并累加 `cellhive_peer_session_capacity_rejections_total`。现有 fleet ACK 仍须等待写入和 fsync。

按 ADR-317，后台每 30 秒检查达到 8 MiB 的副本日志，首轮和之后每 5 分钟也检查更小的日志，按完整证明组回收。失败的 scope/epoch 保留原文，后续已证明区间可独立回收，序号和逻辑字节位置保持不变。含中间覆盖区间的磁盘格式要求 ADR-317 读取器。已有封存和上传检查点的会话如果发生过切换，回收可延迟至剩余记录都有桶恢复链及内容证明。物理切换的本地磁盘格式需要支持 ADR-314 的 follower 读取，跨节点的恢复接口沿用原协议。

命名空间 purge 删除 Cron 的 LTX 前，先在该 scope 的 owner 记录中持久化退役 epoch 上界并释放旧 owner。退役凭证随 owner 记录保留，副本回收及尾日志重放可确认旧记录已授权删除。晚到的旧 epoch 上传会被拒绝，新建的同名 Cron 从更高 epoch 开始恢复。

ADR-316 旧 Cron 凭证补录要求已完成命名空间清理，且旧代缺少前序或经核实历史已清空。有 owner 时按原版本 CAS。仅在空历史且 owner 缺失时允许按正数 owner-gen 条件创建退役记录，未知结果按 ADR-316 显式核对。不对活跃命名空间、未封存会话或未知缺口放宽恢复校验。预览只读。提交前在控制库事务内复核删除记录并建立命名空间级清理保护。保护持久化到桶后才允许执行退役 CAS。结果不明时保留保护，显式核对原版本。若原版本未变，条件写入 cron_backfill_cancel 操作号以阻止迟到的 CAS，再解除保护。详见 ADR-316。
