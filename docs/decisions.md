# 决策记录（ADR）
### Workflow 步骤重试截止时间

可重试的步骤失败时，在同一事务内写入失败次数、错误、绝对重试时间和唤醒 timer，并释放当前运行租约。提前派发时沿用原截止时间，只有到期后才再次调用步骤。旧记录缺少截止时间时保留已有次数并沿用旧行为。

### 2026-11-27 宿主 cell 移除 SQLite 事务水位

冷激活先证明该 scope 已确认的上传，再流式校验并物化 LTX 链。无链的本地 KV 仅在只读检查确认它只有原生 bootstrap schema 且无条目时，允许原地作为初始空库重新打开。普通提交、请求确认与 checkpoint 的证明仍须校验 WAL；空闲轮询不得为同一提交反复读取 WAL 内容。离线 KV 转换需识别可选的完整 TTL 定时器及 outbox，并保存原有记录。

生产启用 capture 时，普通宿主 cell 的新库与离线转换产物均无平台水位表。现有 TTL 索引使用受保护的名称 `_cf_native_kv_expires` 来识别格式。写后屏障使用激活范围内的票号与真实 WAL commit 边界，复制位置由原生 LTX 表示。冷恢复先回收已确认的复制证据，在所有权校验下恢复完整镜像。当前实现使用完整恢复，不支持分页原地续用。显式关闭 native capture 或关闭持久复制的配置沿用兼容路径。停写转换和新目标导入见 operations.md，本地实施、未部署。

SQLite 宿主格式切换补充：离线准备阶段从排空后的源恢复链生成迁移清单；对独立的完整目标副本追加原 epoch、旧水位加一的完整快照，经目标冷恢复比对后一次切流。保留已有 LTX、非宿主数据和原环境。工具随仓库运维脚本执行。

### ADR-311 celld LTX 物理布局与完整快照发布（2026-11-08）

本 ADR supersedes earlier snapshot-sidecar and legacy-layout clauses in ADR-272/307/308/309 and the historical implementation notes below; those entries remain historical records only.

CellHive 的唯一物理布局与 celld 保持一致：owner 使用 `cells/<scope>/own.json`；LTX 使用 `cells/<scope>/ltx/e<epoch>/<level-4hex>/<min>-<max>.ltx`。L0/L1 的对象发现按 level 使用 continuation，已知 TXID 时把 offset 推进到该 TXID，不在热路径使用 List。旧 `owner.json`、`L1/`、十进制名称和 snapshot sidecar 不属于当前格式，也不再读取兼容。

完整快照先流式写入本地临时 spool，fsync 后通过普通 PUT/multipart 发布完整 `.ltx` 对象（同名重传语义见 2026-11-10 修订）；发布失败只清理 spool，不留下远端半快照。生产路径不创建 `snapshot-started`、`snapshot-done` 或其它快照完成 sidecar。恢复以完整 LTX 对象及其内嵌索引为准。

### ADR-310 owner lineage retirement fence（2026-11-08）

资源删除 fencing 与 celld 对齐：owner 记录是唯一权威元数据，普通读取不创建 owner；claim 或 cleanup 才条件写入。删除期间普通 admission、旧 epoch LTX 和延迟重试均拒绝，cleanup job 以 job ID 继续执行 purge。purge 后保留空 owner、epoch 和 retirement 标记，namespace purge 也不得删除 `own.json`。资源重新激活时清除 retired 状态但保留单调 epoch floor，后续 owner epoch 必须递增。

## ADR-300 Queue 响应确认、跨队列隔离与 Workflow schedule 去重（2026-10-26）

Queue HTTP 派发只有完整、有效且 ok=true 的 JSON envelope 才能确认消息；仅显式 HTTP 204 保留无正文 ACK 兼容。读取失败、超出 1 MiB、解析失败或无成功标记均走既有失败重试/DLQ 策略，不得默认为成功。租户返回值不构成消息确认凭据。

单次 Queue Pass 使用最多 8 个队列任务并发；每队列仍受 max_concurrency 限制，同一队列在一次 Pass 中只派发一次。等待所有任务完成再开启下一轮，取消后停止领取新队列。全局上限限制队列级并发，不取消每批持久证明。

Workflow 每分钟按命中的不同表达式生成独立任务。按表达式字典序选出的首条保留历史分钟 occurrence，其余使用分钟与表达式 SHA-256；因此旧版该分钟已生成/完成的任务可作为首条保留，重复 Pass 和表达式重排不重建任务。同一分钟修改表达式集合可能改变首条映射，不保证跨配置修改逐表达式去重；普通 Cron 不变。

## ADR-299 Workflow 回调事务栅栏与事件步骤原子提交（2026-10-26）

携带 run token 的回调必须在实际写事务内校验当前 token；前置 HTTP 校验仅用于快速拒绝，不能替代事务栅栏。步骤、重试记录、等待记录删除和终态更新均遵守此约束，失效回调返回 409。暂停/终止的状态和 lease 清理必须原子提交。保留无 token 的可信内部兼容操作，运行时回调始终携带 token。

waitForEvent 使用 (instance, step name) 作为消费幂等键，在同一 cell 事务中校验 token、读取已保存步骤或选择最早匹配事件、标记消费并保存步骤结果。响应丢失或运行时重启后可重读同一步骤；不同步骤不能消费同一事件。事件读取、选择和更新不可跨事务。无步骤名的旧内部消费接口仅保留原子单次消费语义，不宣称可在未知结果后安全重试；携带 run 的事件消费必须提供步骤名。

2026-11-15 事件接收边界补充（工作区修复，未部署）：`sendEvent` 对应的事件请求体上限为 1 MiB。超限必须在追加事件与唤醒执行之前返回 HTTP 413；不得截断后返回成功。恰好上限的内容保持完整，读取错误不追加事件，长度检查依据实际字节数而非声明的 Content-Length。

提前重派发遇到尚未到期的已记忆 sleep 时，必须按原 deadline 再次 park 并释放当前 run lease，不能只抛 SleepSignal 留下运行中租约。

schema 迁移缓存绑定实际 cell 句柄；同 scope 删除重建或失效重开后不能复用旧句柄的已迁移标记。

所有上述写入继续推进 cell txid，并通过既有 capture 输出门等待持久证明。不得以本地事务成功替代 COS/peer 确认。无需 schema 迁移；升级前已消费但未保存的历史事件无法自动推断所属步骤，不自动重新投递。

## ADR-298 后台快照边界、跨 epoch 回退与删除前验证（2026-10-26）

SG现场证明独立backup可落在尚未捕获的WAL批次中间。保持严格连续性校验：后台复制与capture poll协调，复制完成取得水位后、上传前登记增量批次切分边界，禁止后续delta跨越该快照水位。协调锁不得覆盖后台快照上传；不重置cursor、不提前释放durability barrier。

历史链恢复先尝试最新基线；完整性/连续性验证失败时按需加载前一基线及中间epochs，仍要求最终链完整连续，不能丢弃有更新尾部的跨水位delta。正常恢复保持一次List与最新基线快路径。compaction允许从验证后的跨epoch链重建当前epoch快照，发布前保持owner/epoch校验；旧epoch GC必须验证当前epoch自身可恢复，仅snapshot-done标记不足以授权删除前驱。缺段、冲突和无法恢复时保留所有输入并失败。


## ADR-297 日志配置拉取必须有完整请求上限（2026-10-26）

实际DO runtime故障注入确认：后台log-capture请求挂在旧地址时，workerd共享HTTP客户端保持活动，不能drain并清理已解析地址；改DNS后即使curl访问新地址成功，ready的800ms超时仍可能连续失败。readiness自身有超时不等于同目标后台请求有超时。

DO host、user-runtime public loader和internal dispatcher共用platform/log-tail.js的有界配置读取，2秒上限覆盖连接、响应头和JSON body；无论成功失败都结束取消作用域，避免未读body留存。失败保留既有capture策略及legacy fallback，不延长业务权限、不变更数据持久证明。并发拉取仍合并；超时释放captureInflight以允许下次重试。该值是小型控制面GET的故障上限，不应用于租户长请求或DO执行。

验收必须包含：响应头不返回、响应头后body挂起、旧地址仍接TCP但不响应且DNS已改为新地址；实际DO runtime不重启即可恢复ready和配置拉取。USW历史Pod已删除，复现证明可导致同症状的代码缺陷，不声称已通过历史日志唯一归因。

## ADR-296 Peer stream故障边界与DO就绪诊断（2026-10-26）

连接池全局锁仅管理map；同target/lane建立连接合并，其他目标不等待网络I/O。握手、单帧写入和ACK停滞分别设置5秒上限，较短的调用context优先约束握手/写入；未发出的等待可取消而不破坏共享连接。已经开始写入后取消或失败须退役连接，禁止盲目重放未知结果。ACK等待的调用取消只结束该调用，不把取消当作持久证明，也不立即取消其他在飞帧；每帧从进入发送阶段起最多5秒仍未收到ACK则退役连接、失败全部pending、释放槽位。空闲连接不适用ACK上限。连接退役后的新调用可重新建连；Close永久拒绝新建并取消在途握手。现有session/instance/epoch fence、FIFO和桶持久证明规则不变。

DO readiness保留ready/reason兼容字段，增加无凭据的分类（HTTP/timeout/network）、HTTP状态及耗时；失败日志按30秒限频并累计次数，恢复记录一次。HTTP响应体显式释放。该观测改动不代表USW未自动恢复已获根因或已修复。本轮不取消上传队列满的安全背压，不变更生产服务入口。

## ADR-295 已知节点租约独立刷新（2026-10-25）

全量 nodes 采样继续负责发现；cell-agent 生命周期内独立后台任务刷新缓存中的已知非本机节点，不等待 List，也不由业务请求执行桶 I/O。默认每2秒（min(LeaseTTL/5, 2s)）一轮，最多8个并发点查，每次deadline不超过1秒和刷新周期；轮次不重叠，退出取消并等待本轮结束。只追踪仍存活或过期不超过一个LeaseTTL的节点，历史死节点不持续轮询。

点查成功按桶中原始session/instance/address/expiry替换缓存，不在本地延长租约；404移除，超时/错误保留旧记录但不修改expiry，过期仍不能作为follower证明。节点身份必须与点查key一致。后台扫描结果与点查通过读取开始时间合并：扫描开始后取得的点查结果（包括404）不得被慢扫描覆盖；快照采用copy-on-write，正在遍历旧快照的请求不受写入数据竞争影响。旧扫描返回后不得把新的进程身份、地址或删除状态回退。全量采样会跳过失败的GET，因此扫描遗漏不等于权威删除：保留仍有效或处于一个TTL重试窗口内的已知节点，由独立点查404确认移除；不延长其expiry。保持owner接管fresh check、session/instance fence、RPO=0和无可用follower时的桶回退。

验证目标：阻塞全量List仍刷新已知peer；旧扫描不能覆盖新点查或复活404节点；错误不续期；取消终止后台I/O；双节点真实HTTP在发现阻塞/旧缓存到期后仍取得fleet证明，真实peer过期仍回退桶。SG revision66最终69,299次计量写入无失败且无新增桶提交回退；真实失租和进程恢复回归仍通过。残余复制尾延迟及完整记录见 [独立租约刷新验收](archive/known-follower-refresh-2026-10-26.md)，不宣称消除全部尾延迟。

## ADR-294 后台基线快照独立于增量捕获（2026-10-25）

marker 恢复后的 RequestBaseline 使用 SQLite backup 复制固定版本（保留页编号），在 cell 写锁内仅做本地复制，上传使用独立临时文件并释放原库锁。不对原库 checkpoint、重置 WAL cursor 或推进持久性 barrier；并发写仍必须由增量提交获得证明。临时文件中的 txid 是快照唯一水位，started/done 仍按该水位标记。失败或取消不发布 done，不停止原增量链；复制前按 SQLite page_count/page_size 检查 SnapshotMaxBytes（含 WAL 中的新页），流式编码保持分片内存预算；结束清理临时文件。capture 退出会取消并等待后台复制/上传，防止关闭 DB 时仍有后台任务。cell-agent 获得数据目录独占锁后，在启动阶段清理 cells/<ns>/<class> 下专用临时目录，回收 SIGKILL 遗留。首次无可恢复链的快照与 WAL 截断后的 rebaseline 仍采用同步输出门。不能用 VACUUM INTO 替代 backup，因为后续 WAL delta 依赖原页编号。

## ADR-293 节点租约点查与首次发现非阻塞（2026-10-25）

查询已知 node 的租约时仅读取已有内存快照，未命中则点查该 node；不得调用全量节点采样。SampleCached 的冷缓存和过期缓存均只安排一次后台刷新，使用独立 15s deadline 和既有失败退避，立即返回已有快照（未初始化时 nil）。后台扫描和单节点权威查询互不等待。没有 follower 快照时继续既有 bucket 持久性回退，不视为已有 peer fsync 证明；owner 接管的 fresh lease 校验、session/epoch fence、输出门不变。

这修复了 NodeLease 注释承诺“不在请求路径 List”但首次调用实际同步扫描 nodes/ 的违约。HK COS 历史节点较多时，绑定检查/路由判活因此阻塞约 9–11s。后台枚举历史节点的总成本尚未在本条解决。管理员日志订阅是诊断路径，冷缓存时仍显式采样以保留向所有节点传播订阅的功能，不把空快照视为已完成 fanout。恢复已有 L1 manifest 的 epoch 时，在下载前按可验证的对象名范围跳过完全被 manifest 水位覆盖的 L0 对象；不省略 epoch marker、未知/混合 batch、跨越水位的对象，保留 manifest 前后版本检查和恢复链校验。此前下载后才过滤造成无效 COS 请求。不以文件名推断未知 batch 的安全性。详见 [计划](superpowers/plans/2026-10-25-cold-recovery-performance.md)。

## ADR-292 跨模块资源边界与数据响应修复（2026-10-25）

- Queue consumer `max_concurrency` 接受 0（默认串行）到 100；控制 API 和 Cloudflare 兼容入口拒绝超额值，runner 对历史值再次限幅。该上界是每队列在飞批次数，不是节点总并发准入。
- 冷恢复任务类型在添加内部 deadline 前确定；REST/admin HTTP 入口显式标记交互任务，因为入站 HTTP context 通常没有 deadline。后台任务使用后台池。同 cell 打开/驱逐等待支持请求取消，不取消共享生产者；请求计数为零即删除 bookkeeping。生产调用使用 `BeginRequestContext`。
- adaptive router 等待 flight 完成后重新进入加锁查询并检查取消，不能沿用已经解锁的临界区。
- JWKS 未知 kid 刷新采用全局最小间隔 `min(30s, TTL)`，从刷新完成时计时；失败也退避，保留原 stale-key 行为。新轮换 key 最多等待该刷新窗口；不建立随机 kid 的无界负缓存。
- D1 结果预算逐行累计，计入最终保留的字符串、数值和 BLOB 展开的 `[]int` 载荷；BLOB 扩展分配前先检查 32 MiB 总预算，每行检查取消。预算不含 Go 接口/切片头等全部内存开销，也不是最终 JSON 字节上限。
- R2 每次 PUT 先点读旧 sidecar 的存储 ETag，成功写入对象后仅条件删除这一旧版本；并发替换导致条件不匹配时保留新 sidecar。已知不支持条件删除的 provider 在存在旧 sidecar 时于对象写入前返回不支持，不能降级为无条件删除。无 metadata 覆盖也处理旧 sidecar，包括相同内容覆盖。读取必须匹配对象的 ETag/size，sidecar 不得覆盖权威 size/ETag；range 读与 Stat 版本不一致返回 503。sidecar 读取/清理/发布失败不能返回成功。
- R2 的对象和 sidecar 仍是两个非原子对象：迟到发布仍可能覆盖新 sidecar，读取过滤不同对象版本的 metadata，但不能区分相同内容 ETag 的并发写；失败响应也可能已写入对象。完整原子发布需要独立的版本/manifest 协议。本次成本是每次 PUT 增加一次 sidecar Get，存在旧 sidecar 时增加一次条件删除，带 metadata 时另有发布 Put；不新增热路径 List。此条取代 ADR-163 的“无 metadata 单写”和“range 优先 sidecar.size”。
- GitHub Go 检查统一使用 `make vet`、`make test`，复用 Makefile SQLite tags。owner/epoch/复制输出门不变。

实现与验收见 [修复记录](archive/project-review-fixes-2026-10-25.md) 和 [计划](superpowers/plans/2026-10-25-review-fixes.md)。

## ADR-291 节点租约不可逆失效与条件续租（2026-10-25）

节点续租使用上次成功写入的 ETag CAS；首次发布先点读，使用条件创建或匹配原记录的 CAS，同持久 instance 的重启仍由数据目录锁保护。成功发布后的实际租约期限同时受单调时间和墙上时间约束；超过原期限，无论续租随后成功、失败或仍挂起，该 session 永久 fenced，禁止重新获得健康状态。TTL/5 的提前安全余量只暂停服务，原租期内成功续租仍可恢复；初次发布未获得有效租约则启动失败。

独立 watchdog 不等待桶 I/O，也在正常排空期间继续检查租约；真正失租或续租 ETag 冲突时直接非零退出，跳过旧 session 的 snapshot/release/handoff，由新 session 启动恢复处理。模糊写结果不猜测成功：后续 CAS 冲突保守退出，允许可用性损失，不允许覆盖新进程租约。默认 10s、TTL/3 续租频率不变，不引入每 cell 续租。

## ADR-290 owner 路由按租约缓存与查询合并（2026-10-25）

请求路由改用 ResolveRoute：远端 node-lease owner 缓存到本次观察到的节点租约截止时间，同时受单调时间及墙上时间约束，不随远端续租无限延长旧 cell 路由。本进程同 session 的路由只在原已观察安全期限内、当前本机租约健康时随本机续租延长；跨过原期限或失租后必须重新查询 owner，不能用恢复后的租约复活旧路由。冷启动/claim/恢复仍走现有协议，SQLite 打开或 OwnedScopes 辅助列表不是 ownership 证明。

路由缓存最多保留 4096 条，淘汰只触发下次重新解析。同 scope 的并发解析共享一次查询；等待可取消；领取、释放、明确失效会撤销缓存，失效前开始的查询不能回填或作为当前解析结果返回。Legacy/DO owner 保留最多 1s 的短缓存。Resolve/ResolveCached(ttl=0)、接管条件写、epoch/session/输出门与数据恢复保持原语义；路由缓存不是 follower 副本关系，也不是持久性证明。后台热 KV 预热复用同一路由缓存，不再每 500ms 强制读 owner。路由过期仍按需点查，不在请求路径 List，不新增模糊写结果重放。

## ADR-289 DO capture 存储 epoch 与接收节点租约分离（2026-10-25）

SG 升级验收发现：supervisor 的持久 capture epoch 固定为 1，而 cell-agent 重启接管后的 owner epoch 已增长，输出门永久 epoch_mismatch。DO commit 保留原 LTX epoch/恢复链，另携带 capture owner epoch；仅有有效 DO shard 身份的请求可使用此字段。接收端和最终提交边界同时验证当前 capture owner epoch 与 DO shard fence；普通 KV/D1 仍严格使用 LTX epoch。客户端缓存 claim/resolve 得到的 capture owner epoch，409 清缓存供后续输出门重新解析，不自动重放租户操作。supervisor 必须保留未确认的原始 LTX 片段及快照剩余分片；后续 gate 先以相同字节补确认，再继续 Poll，避免 WAL cursor 已推进造成漏传。

## ADR-288 DO HTTP 字节与响应头、完整清空及续租边界（2026-10-25）

- 发布验收补充：DO invoke 的 worker/class 绑定鉴权必须点查控制 cell 的当前 owner；禁止读取 follower 的本地 Projection（可能永久缺少新 Worker）。仅转发只读元数据查询，DO 请求体和响应仍走原代理，保持大小、多值头和不重放语义。无法确认 owner 时返回 503。

- DO fetch 请求在现有 JSON envelope 中增加 `request.body_base64`，按原始字节编码；host 仍接受旧 `body` 文本。旧 host 不支持新字段，部署须暂停/排空 DO 调用流量，升级全部 do-runtime，再升级调用方后恢复流量（do-runtime 自身也可调用其它 DO）；不能把混合版本的二进制传输称为兼容。RPC tagged envelope 和 WebSocket 独立路径不变。
- 返回值在 do-runtime、cell-agent 和 binding 全链路按字节传递，保留租户响应头（包括重复 Set-Cookie、Location），移除逐跳头及内部 x-cellhive-*；owner/ticket/app 标记仅由平台添加，在 tenant binding 返回前剥离。代理不得跟随 DO 返回的重定向；204/205/304 和 HEAD 使用空 body。仍为有界代理/缓冲路径，不宣称流式 DO fetch。
- deleteAll 的 KV list 返回 Map，无 cursor；重复删除第一页直到为空/不足一页，并清除全部 alarm shim 元数据。保持原有清理用户 SQL 表的行为，不新增并发写入下的原子清空承诺。
- 后台续租每次本地 HTTP 调用有期限；host 对单个 owner renew 的 fetch 和读取响应体设置期限，异常只影响该租约并继续处理其余条目。失败时不继续派发，不绕过 epoch/output gate；短 TTL 配置和大量 shard 的续租容量仍需单独评估。

## ADR-287 user-runtime 不可变执行身份与路由刷新（2026-10-25）

- host pointer 增加已有 worker `storage_id`（实例代际）；执行身份使用 namespace/worker/storage_id/version/bundle SHA，删除清理后重建即使复用版本号与相同代码也不得复用旧变量、绑定、compat 或 resident。无 storage_id 的旧指针必须重新读取 worker env，不得仅按数字版本永久命中缓存。
- active 指针缓存与指定 version/SHA 的不可变 env 缓存隔离。指定身份读取失败或响应身份不符必须失败关闭，不能回退另一版本；延迟 404 只能影响对应查询，不能覆盖 active 或其它版本。已持有合法旧身份的在途请求可继续完成。
- host 刷新以 5s deadline 覆盖 fetch 与响应体读取，AbortController 取消底层请求，并用 flight generation + route epoch 拒绝被替换请求的迟到结果/异常/finally。暖缓存也能替换超时 flight；路由仍保留既有 stale-while-revalidate/失败退避策略，不宣称部署同步强一致。
- pool 公共路由、FunctionKey、专属 child target 与可信头传播 storage_id；过滤外部 Connection 对 x-cellhive-* 的提名，防止 ReverseProxy 移除固定身份。内部 dispatch 保留可选 storage_id，bindings 元数据返回 version/bundle_sha/storage_id，spec 缓存与 worker/workflow loader ID 带代际；没有代际的旧请求每次重新查询，保留已有 SHA-only service pin 与旧元数据缺字段/不可用的兼容行为（未提供可信代际时不宣称完整身份校验）。
- 本地回归覆盖身份复用、错误回退、active 污染、404 竞态和挂起刷新；尚未部署。该修复不等于确认 request_id `53900423061812ab6983f683207f7742` 命中漏洞（该请求早于新版创建）。

## ADR-286 异常接管与驻留回收（2026-10-24）

- 所有请求入口必须传播旧副本失效错误，成功后才可标记预清理完成。
- 后台 queue/timer 的接管顺序为：恢复前任 session → 清理旧本地副本 → 条件发布新 owner。通过 owner 的按 scope、可取消 claim 门串行化本进程认领；清理失败不得发布新 owner，下次重试仍须清理。清理回调不可等待持有请求门的调用方，忙碌时返回可重试错误。
- sealed tail 复用服务端校验后的 sequence/byte offset 游标，仅在文件身份、大小、修改时间和 sealed final 未变化且 after 精确匹配时使用。冷启动/游标未命中仍从头校验；不改变 HTTP/node-log 格式或完整性要求。
- TryInvalidate 的 verify 失败必须保留原句柄、LRU 与 capture；空闲回收仅能关闭实际超时的候选，最旧项被 Pin/busy 保护不得驱逐仍新鲜的其他项。
- MAX_OPEN_CELLS 是周期性回收的驻留软上限，包含 control cell，不能当作硬内存上限。配置建议按 cell-agent 内存预算和活跃工作集给出；不改变现有默认32/5m。

## ADR-285 follower 身份与重启恢复（2026-10-24）

- **问题**：v2 node-log 固化 follower URL，Pod 换 IP 后历史 session 无法 seal；自动恢复跳过同名存活节点的全部历史 session。
- **决策**：新增 v3 node-log，保留 URL 兼容字段并记录每个 follower 的 node/instance 身份。首次 fleet ACK 前锁定身份；HTTP 和 stream 握手校验目标身份与响应证明。恢复通过节点租约或带 instance 的启动恢复地址点查当前地址，逐请求校验身份，不将空盘同名节点当作原 follower。v1/v2 保持原地址语义，不猜测历史 URL 的身份。
- **启动**：持有数据目录 flock 后先开放只允许 peer seal/tail/head 的监听，在 `nodes/<node>/recovery/<instance>` 发布恢复地址（只用于寻址，绝不证明 owner 存活）。按 ADR-316 核验新 session 后发布正常 lease，旧会话归档由后台执行。同时重启的节点可先互相读取持久 spool；headless Service 发布未 Ready 地址。
- **恢复**：新 session 与 node lease 中的 session 不同即可触发历史会话恢复；当前活 session 不得封存。恢复逐页严格校验连续 tail 到 final，记录覆盖进度并以 CAS 封存；中断/身份不符/缺失日志均保留恢复状态。后台每 session 独立退避重试，失败不阻塞 timer 派发。恢复成功后才允许 spool 回收。
- **升级**：节点 liveness 协议标识升级，禁止旧 recovery 写者与 v3 混跑。部署需要停止旧版后启动新版；旧 URL 记录需先验证并修复可达性，失败时相关 cell 不可接管。SG 旧 session 的生产修复需完整日志验证，不能仅凭 head 推断完整。
- **验证**：真实 HTTP 身份错配、空盘、地址变化、同名新 session、当前活 session、恢复中断/分页 checkpoint 回归通过；真实双进程换地址、恢复中强杀、空盘替换后换回原盘，80 个已确认值全部读回。`make test/vet/build`、相关包 race、Helm/kustomize 渲染通过；详见 [恢复验证记录](archive/bench/session-recovery-2026-10-24.md)。

## ADR-284 COS 不可变 LTX Append 复用响应 ETag（2026-10-24）

- **问题**：bucket 模式的 KV PUT 必须等资源删除 fence 点读、不可变 LTX 对象持久写入与 RPO=0 证明。COS 原生 Append 成功后，`ProviderBucket.ConditionalCreate` 还同步做一次 S3 HEAD，仅为取回 ETag；这让每次 LTX 写多一次 COS 往返。对测试桶的临时探针验证，15 次 Append 响应均带 ETag，且与随后 HEAD 的 ETag 15/15 相同。
- **决策**：COS appender 可选返回成功 Append 响应的 ETag；不可变 LTX `ConditionalCreate` 直接使用非空响应 ETag，缺失时保持原 HEAD 回退。已有对象冲突仍按原流程点读确认，资源 fence/epoch 与删除清理继续使用实际 ETag；OSS 等没有该能力的 provider 保持原路径。数据持久化确认仍来自已成功的原生 Append，不提前应答。
- **验收边界**：单测覆盖响应 ETag 免 HEAD 和缺失回退；真实 COS 用独立 namespace 验证 PUT/GET/删除，并与旧二进制顺序 A/B 测延迟。跨地域 COS 尾延迟及 SG 同区 fleet/公开入口另行验收，不以一次小样本差值宣称固定收益。

## ADR-283 活跃 KV 读写的短缓存提前刷新（2026-10-24）

- **问题**：已打开的 KV cell 连续热读为亚毫秒，但 binding、owner 与资源删除 fence 的 1 秒缓存同时到期时，请求会串行等待对象存储点读。本机到香港 COS 的单 agent 试验中，连续 300 次 GET p50 约 0.35ms，而每隔 1.15 秒的 8 次 GET 为 44–185ms。共享桶操作计数包含后台工作，不能据此逐次归因；代码路径证明失效请求至少可能同步触发 owner/fence 点读。
- **决策**：只跟踪近期重复 GET 或成功 PUT 的有限数量 KV scope，由 cell-agent 后台在短缓存到期前刷新 binding、fence 和 owner。请求仍执行原有鉴权、generation gate、owner 路由、读写与写入持久化证明；后台刷新仅更新原有缓存，不提供额外授权或跳过请求检查。刷新失败不延长缓存有效期，过期请求仍同步验证并失败关闭。资源删除/重建与 owner 本地变更必须使异步旧结果不能重新填入缓存。已发布且处于 self-fence 健康窗口的本机 node lease 可以直接证明本机 owner 存活，不必因节点列表快照滞后而对 `nodes/<self>.json` 做同步点读；本机 lease 不健康时拒绝在原 owner 记录上自行重认领并继续读。
- **边界**：同一 scope 在 2 秒内第二次 GET 或成功 PUT 才进入提前刷新；活跃集合有容量和空闲淘汰上限，刷新并发有上限；超出容量或刚恢复活跃的 scope 走原有同步路径。后台工作不改变资源删除和 owner 切换最多 1 秒的缓存可见边界，不向租户 runtime 提供桶凭据。PUT 的 RPO=0 持久化证明仍同步等待，故热 PUT 不以亚毫秒 GET 为性能目标。
- **验证**：单测覆盖缓存命中/过期、PUT 激活提前刷新、异步刷新与撤销并发、失败不续期；真实 COS 的间隔热 PUT/GET、混合 put/get 对照与冷请求单独记录。修复版 SG 同区 fleet/公开入口另行验收。

## ADR-282 KV TTL 写入复用已有最早唤醒（2026-10-24）

- **问题**：`expiration_ttl` 的每次 KV put 在数据写入获得 RPO=0 证明后，仍同步执行 `RemoveByOccurrence`、`Upsert` 及多次 COS `wake/` 索引读写；即使该 cell 已有更早的过期 timer，也重复支付跨网络往返。SG 同 Pod 对照中普通小值 put 多次约 9–11ms，TTL put 约 191–300ms；本地 FS 对照中位数分别为 4.2/5.4ms。
- **决策**：TTL put 和过期清理在每 cell 的同步锁下重新查询 SQLite `NextExpiry` 与**已持久化**的唯一 `kv-expire` timer。已有 timer 尚未到期、且不晚于当前最早到期时复用它，仅在进程内注册该到期时间；缺失、重复、已经到期（派发端即将删除旧 token）或晚于当前最早到期时才重建 timer 并同步更新 wake 索引。过期清理也重新读取当前到期，避免并发 put 之后依据旧 `next=0` 误删新 timer。锁只序列化 timer 对账，不包住 KV 事务或 RPO=0 证明。旧 timer 过早触发可安全地重新计算，不能让新、更早的到期没有唤醒记录。
- **边界**：KV 写入的 follower fsync／桶回退证明不变；`wake/` 仍用于跨节点发现到期工作。已有 timer 但 wake 索引丢失时沿用后台索引修复机制，不把本地内存当权威；首次或更早到期仍可能同步访问 COS。当前 timer 发布失败后 KV 已提交而请求仍返回成功的语义单独审视，不以本次性能修复悄悄改变。
- **验证**：单测覆盖重复 TTL 不产生额外索引写、较早到期会提前唤醒、并发重武装不把到期时间推后、已到期 timer 不可复用；真实进程 FS 验证 1 秒/3 秒物理清理，真实 COS 测试桶验证普通/TTL put A/B 与 2 秒/6 秒到期读回。SG 同区 fleet 模式与公开入口尚待部署复测，详见 `docs/archive/bench/kv-ttl-wake-2026-10-24.md`。

## ADR-281 已物化 Cron slot 在移除触发器后继续派发（2026-10-24）

Cron 调度器只为当前 `Version.Crons` 物化新 slot；已物化 slot 是持久化的待投递事件，部署时移除或修改 Cron 表达式不撤销它。派发时从当前投影中的**活跃 worker**解析版本和 bundle，即使该 worker 的 `Crons` 已为空；事件仍从 occurrence 保留原表达式及原计划时间。投影读取失败、scope 无效或活跃 worker 不存在时，派发端返回明确错误并保留 timer 按原退避重试，不向 user-runtime 发送缺失身份的请求。租户 `scheduled()` 失败仍按 ADR-211 重试；移除触发器不会自动取消已物化事件，删除 worker 后的未投递事件需要单独的显式处置策略。此决策修复 SG `vwork-24/kv-cache-counter` 旧 timer 因活跃版本 `Crons=[]` 缺少 `worker`/`bundle_sha` 而持续 HTTP 400 的问题。

## ADR-280 owner 负向租约缓存须点读确认（2026-10-24）

- **现场故障**：SG 同一个 control owner 在一个节点被判 `expired=false`，在另一节点被判 `expired=true`；后者每 2 秒清理任务尝试 `Claim`，随即被 fresh 租约拒绝为 `owner: live owner exists`。`SampleCached` 的 stale-while-revalidate 快照可能超过节点租约 TTL；`owner.Live` 把旧快照的负向结论当成当前事实，路由和后台任务因此错误地绕开仍存活的 owner。
- **决策**：`owner.Live` 对节点租约快照的“缺失、过期或 session 不匹配”结论，使用 `NodeLeaseFresh` 对该节点做一次权威点读；读失败则返回错误并失败关闭。缓存中的正向存活结论仍走热路径缓存；`Claim` 的负向确认复用这个逻辑，不再重复点读。不引入 bucket List，不改变单写者/epoch fence 或已执行写的重试规则。
- **验收**：定向测试以旧快照和新租约复现负向误判，并覆盖 fresh 读取失败、真实失权；SG 发布后两个节点对同一 owner 的 `expired` 判定一致，清理任务不再因活 owner 反复 Claim。

## ADR-279 节点租约列举复用已列出的分段键（2026-10-24）

- **问题**：`lease.Sample` 调 `ProviderBucket.List("nodes/")`。后者已拿到完整物理键列表，却又对每个 logical node 调 `Get`；历史节点没有当前小时分段时，`SegmentedAuthority.newestWindow` 会为每个节点重新 `List(<node>.json.w*)`。共享 COS 桶历史测试节点多时，后台一次采样膨胀为数十次 List，和热写竞争 COS 请求资源。
- **决策**：provider 的诊断/采样 `List` 从已列出的物理 `.w<window>` 键中为每个 logical authority 选择最大窗口，直接点读其末帧并过滤 tombstone；没有分段的 legacy 键直接点读。若列举与读取间遇到对象被 GC，回退到原 fresh `Get`。这一接口本来是一次列举的快照，不能据此替代 owner 接管时的 fresh 节点租约点查，也不改变 CAS/条件创建的 authority 规则。写热路径仍不调用 List。
- **验收**：多个历史分段/旧节点的逻辑列举只执行一次物理 List，返回最新非删除记录；真实 COS 对照观察全局 List 与写尾延迟，任何延迟结论以实测为准。

## ADR-278 初始快照标记使用实际快照水位（2026-10-24，已实现）

- **故障**：初始 `cellcapture.Ensure` 在 checkpoint 前用本地 `baseline` 写 `<txid>.snapshot-started`，快照落桶后却再读 `c.TxID()` 写 `<txid>.snapshot-done`。新 KV cell 可出现 `0.snapshot`、`0.snapshot-started`、`1.snapshot-done`；restore 把水位 0 的快照当作未完成而跳过，仅剩 delta 时返回 `restore: no snapshot in chain`。跨节点接管时 F1/F3/F5 等已确认 filler cell 500，违反 RPO=0 的可恢复要求。
- **修复**：同步初始快照在首个 part 上传前拿到 checkpoint 后的实际 `wm`，以该值写 started；全部 part 提交成功后返回同一值写 done。写 started 失败即中止快照和写入；写 done 失败时仅清理同一水位的 started 标记。后台基线已使用 `RequestBaseline` 返回值，继续保持同一规则。
- **验收**：新 KV cell 的 started、snapshot part、done 三者水位相同；FS 多 cell 淘汰、跨节点接管与 COS 完整冷写 e2e 回读已确认值。

## ADR-277 冷恢复保留仅有 L1 manifest 的 epoch（2026-10-24，已实现）

- **故障**：COS 稳态写入约 1,200 次后后台 compaction 把 700 余个 L0 折叠到 L1 并删除 L0。重启后的 `RestoreChain` 先用 `isSegmentKey` 过滤 `L1/manifest.json`，导致只剩 L1 的 epoch 整体消失；进程从空数据开始写，已确认的 80 个 key 全部返回 404，违反 RPO=0。`integrity_check=ok` 只能证明新 SQLite 文件结构正确，不能证明旧数据仍在。
- **修复**：按 scope 列举恢复链时先识别 `L1/manifest.json`，把它所在 epoch 登记为完整基线，再过滤普通 LTX 段。后续 `restoreOnceKeys` 按 manifest 引用读取 L1。回归测试删除该 epoch 的全部 L0 后断言仍能恢复原快照。
- **验收**：固定版本 COS 五场景冷写 e2e 在 compaction 后重启、跨节点接管和冷恢复均读回所有已确认值（missing=0、wrong=0），SQLite `integrity_check=ok`；性能未达标项单独列出，不因数据恢复成功而视为完成。

## ADR-276 资源删除栅栏使用稳定点查记录（2026-10-24，已实现，性能验收未达标）

- **问题**：KV/Queue 的 LTX 上传每次在 `resourceWriteGuard` 中 fresh 读取删除栅栏。原 `resource-fence.json` 走按时间窗口分段的 authority；大多数资源没有栅栏，miss 会列举 `resource-fence.json.w*`。COS 冷写 e2e 的稳态约 600 次 put 对应约 770 次全局 List，但这只是相关性，仍须用按调用点计数确认。
- **决策（已由 ADR-310 supersede）**：历史版本曾使用稳定的 `resource-fence.v2` append-position 记录；当前版本改为 owner lineage，旧对象只读兼容。
- **不变量**：不缓存提交路径的缺失结果；跨节点删除后下一次提交必须看到最新栅栏；旧栅栏中的 `JobID/Deleted/Epoch` 必须逐字迁移；旧代际上传不得复活；权威读取不依赖 bucket List。
- **验收**：缺失栅栏多次 fresh 读取的 List=0（首次迁移的历史查找单独计数），跨节点 Block 后旧 epoch 上传被拒，旧 JSON 与旧分段栅栏迁移通过；固定版本真实 COS e2e 记录 p50/p99、每阶段 List/Get、缺失/错值、integrity check。Cron 用独立的真实 runtime 故障 e2e 验收，不能用 KV 测试替代。

## ADR-273 cell owner 由节点租约判活，取消 per-cell 续约（2026-10-24，阶段1 已实现）

- **背景**：owner 记录用 `Expiry=now+LeaseTTL`，后台每 `TTL/3` 串行续所有 `OwnedScopes`；owned 只增不减，单个 owner 续约要多次串行 COS 权威读/写。cell 一多，一轮续约就超过 TTL，正在读写的 cell 也会过期；随后 `Claim` 自我 bump epoch，capture 重建、整库快照，`watchOwner` 再 `Forget`，表现为偶发 10s 冷写。
- **决策**：
  1. owner 记录新增 `Liveness:"node-lease"`，新记录 `Expiry=0`；存活由 `<node>` 的 `nodes/<node>.json` 节点租约判定：`Live(lease) && lease.Session == owner.Session`。legacy 记录（`Liveness==""`）仍按 `Expiry` 判活，DO `ClaimAs/RenewAs` 路径不变。
  2. 删除 cell-agent 的 per-cell 续约循环。owner 记录只在 claim/takeover/release 时写；同 node 同 session 的 Claim 原样返回，不写桶、不 bump epoch。
  3. `lease.Manager` 记录最后成功发布 `lastOK`，超过 `TTL - margin` 时 `Healthy=false`；写确认路径与 capture commit 在入口 self-fence（503），直到重新发布成功，保证别人判定本节点过期前本节点已停止 ack。
  4. owned 集合新增 `Forget(scope,epoch)`（只删本地条目）；`cellstore` 新增 `OnEvicted/OnForget` 回调。LRU/idle 驱逐不 Release owner record，只取消本地条目，避免每次重建都换 epoch。
  5. 同 node id 重启用 `<DataDir>/.lock` flock + `<DataDir>/instance-id` 快速判定前任已退出；启动先恢复前任 node-log，再发布新租约。`Instance` 不同且前任租约仍 live 时拒绝启动；旧租约无 `Instance` 按保守路径等 TTL。
- **不变量**：I1 单写者、I2 epoch fence、I3 RPO=0、I4 写热路径不 List、I5 恢复只选连续 lineage。
- **升级**：新旧版本不能在同一个桶上混跑；全量替换，旧 record 可读并按 Expiry 判活。
- **验证**：owner/lease/server 单测覆盖同 session 不 bump、活性判定、self-fence、legacy、DO 不变；cellstore 覆盖 OnEvicted；e2e 模拟 owned 增长、续约停顿、同目录 SIGKILL 和跨节点接管。
- **P8 KV deadline 热修（2026-10-24）**：`vwork-sg-demo/functions/v1/kv-cache-counter` 报 `KV invocation deadline exceeded`，不是 user-runtime 502 的延续。cell-agent 在一次 claim 里同步 `registerPendingTimers`，冷 timer cell 的 hydrate 把 invocation/KV 请求堵住；同时后台 queue 的 `vwork-24/__queue__/events` hydrate 卡在一个 COS GET 上，占满当时唯一的 hydrate slot，KV get 永远拿不到槽。修复：pending timer 注册改为异步 + 去重；`hydrateSlot` 等待可取消；`CELLHIVE_HYDRATE_TIMEOUT=30s`；`CELLHIVE_HYDRATE_PARALLEL=2`。修复后 endpoint 200，首写冷 1.2–2.0s，warm 0.3–0.5s。
- **审查修订（2026-10-24）**：
  1. **负向判活用点读**：`Claim` 对“已死”的判定要再做一次 `nodes/<node>.json` 点读确认（`LeaseView` 可选实现 `NodeLeaseFresh`）。`SampleCached` 的 stale-while-revalidate 在后台刷新持续失败时可能几分钟不更新，用旧快照判定一个仍然存活的 owner 已死会造成双写者；点读失败则不接管。ADR-280 将同一确认扩展到路由/转发与后台任务的负向结论；正向结论仍使用缓存。
  2. **self-fence 从已发布的 Expiry 起算**：`Healthy` 以最近一次成功写入的租约 `Expiry` 减 `TTL/5` 为界，而不是以 PUT 返回的时刻为界。PUT 变慢只会缩小窗口，不会让节点在 peer 已可接管之后继续 ack。`Publish` 不会把已发布的 Expiry 往回拨。
  3. **Wait 返回后复查**：`captureWaitTxID` 在持久证明返回后再次检查 `ackAllowed`，租约在等待期间失效则返回 503，不释放 ack。
  4. **混合版本失败关闭**：节点租约新增 `Liveness:"node-lease"`。启动时若 `nodes/` 里存在存活且不带该字段的节点，拒绝启动；运行中租约快照里出现这样的节点，`ackAllowed` 返回 false（停止确认写入）。此前这条只写在文档里，代码里没有检测。
- **P7 全量发布（2026-10-24）**：SG/USW 先优雅停掉旧 cell-agent，等待 `LEASE_TTL` 后启动新协议，旧/新二进制没有同时服务。首次全量替换暴露 mass-hydrate OOM：`restoreOnceKeys` 曾为每个对象起 goroutine 再等信号量，COS SlowDown 时 300+ goroutine 卡在 chan send；改为固定 worker pool，并限制 `CELLHIVE_HYDRATE_PARALLEL=1`、`CELLHIVE_RESTORE_PARALLEL=4`，cell-agent 内存上限调到 4Gi。发布后 10 分钟两区 0 restart，endpoint 0.14–0.16s。

## ADR-274 种子化 capture 位置 + 单次列举冷恢复（2026-10-24，核心实现）

- **决策**：capture 位置优先使用 `resume hint`（同 epoch 淘汰）、hydrate 得到的 `RestoreInfo`、fresh epoch；只有未知时才执行一次 `ChainView`（`CommonPrefixes` + 每个需要的 epoch 一次 `ListSizes`），后续 restore plan/durable watermark/has-epoch 都从该视图回答。`Fetch` 并发 16。`.batch` 名称带 `.d/.s/.m` span 标记，减少为解析 span 而下载对象。compaction 增加对象数阈值（默认 8），让小 cell 不长期挂 64 个 L0。该阶段目标是 A2/A5。
- **状态**：resume hint、RestoreChain 单次列举 + 并行 Fetch、batch span 名、对象数 compaction 阈值已落地。
- **审查修订（2026-10-24）**：
  1. `LatestEpoch`/`Epochs`（被 `Hydrate`、`Paged`、`HasEpoch`、epoch GC 使用）改为 `CommonPrefixes(<scope>/ltx/, "/")`，代价不再随链上对象数增长；不支持分隔符列举的 bucket 回退全量 List。`FSBucket.CommonPrefixes` 现在不再报告已被删空的目录（对象存储里没有空目录）。
  2. `DurableWatermark`/`spansForEpoch` 对 `.d.batch`、`.s.batch` 直接按文件名取 span，不再下载解码；旧名和 `.m.batch` 仍解码。
  3. **未做**：设计稿里的 `ChainView`（hydrate 与 capture 共享同一次列举）和 `RestoreInfo` 透传。冷恢复现在是 `LatestEpoch`(1 次 CommonPrefixes) + `RestoreChain`(1 次 List) + capture 侧的 `Epochs`(1 次 CommonPrefixes) + `DurableWatermark*`(1 次 List)，仍是 2 次对象 List 加 2 次 CommonPrefixes，不是 1 次。此前这条被写成“后续优化，不阻塞”，说轻了。
  4. 这里的 A2/A5 此前没有 COS 实测证据；本地 FS 上的 `list_delta` 不能代表对象存储。见 `scripts/e2e/cold-write-cos.sh`。

## ADR-275 跨 epoch 续链 marker（2026-10-24，核心实现）

- **决策**：新 epoch 允许不开整库快照，但必须先 durable 写 epoch marker（`<cut+1>.marker`，语义为 epoch e 从 cut+1 开始，旧 epoch txid>cut 的对象作废）；marker durable 前不服务。restore 先做 epoch 截断，再选最新完整快照和连续 delta；被 fence 旧 owner 晚到的 delta 不得进入新 lineage。paged/长链走后台基线，不在请求路径 HydrateAll。该阶段目标是写路径不再整库快照、A4 的恢复窗口可预测。
- **状态**：marker 写入、restore 截断、跨 epoch 续链、capture-loop 后台基线、周期 GC 已落地。
- **审查修订（2026-10-24）**：
  1. **marker 对恢复不可见（严重）**：`isSegmentKey` 不认 `.marker`，所以 `RestoreChain`/`ListL0Segments` 把 marker 丢掉，`selectChain` 拿不到 cut，被 fence 的旧 owner 迟到的 delta 会进入恢复结果。原有单测直接把手工构造的 header 交给 `selectChain`，绕过了这一层。现已修复，并新增走 `MarkEpoch → RestoreChain` 的 replica 层测试；`parseSegmentSpan` 也识别 `.marker`，`DurableWatermarkChain` 对旧 epoch 中超过 cut 的 span 不再计入水位。marker 在 L1 floor 之下也不会被折叠掉。
  2. **paged 的 marker epoch 现在有基线**：后台基线不再对 paged cell 直接跳过，而是等后台 hydrate 完成（`PagedComplete`）后再用完整镜像取基线，这样 epoch GC 的“当前 epoch 有独立 snapshot-done”条件最终会满足，链不会无限增长。
  3. **基线的 done 标记用快照自己的水位**：`RequestBaseline` 返回快照实际使用的 txid，done 标记写在这个 txid 上，而不是事后读到的 cell txid（那时可能已有新写入）。并在上传第一个 part 前写 `snapshot-started`，防止崩溃在 part 之间时，恢复把残缺快照当成完整快照。
  4. **仍未验证**：A1–A6 在 COS 上的实测数字。

## ADR-272 capture 冷启动沿用 celld/Litestream：durable position + 连续性续链（2026-10-23）✅P0 实现

- **背景**：capture 重建时 `Ensure` 无条件做全页快照；控制 cell 约 90MiB 时冷路径 7s，而 warm 只有 84ms。`cellhive_durability_proof_seconds` 只包 `Wait`，看不到 `Ensure/Snapshot`，容易误判。celld 的 `Replica::sync` 是增量续写：只有 continuity break 才 snapshot；本地 eviction snapshot 可复用。CellHive 的存储/恢复理念本来就参照 celld，这里按同一模型收敛。
- **决策**：
  1. `replica.DurableWatermark` 计算 scope/epoch 的 durable 连续水位：L1 manifest 的 `MaxTxID`，或带完成标记的最新 snapshot，再向其上接连续 L0 delta；遇到 gap 停止。这是冷路径（List）。
  2. 全页快照提交完成后写 `<txid>.snapshot-done` 标记；`DurableWatermark` 只把带 marker 的 snapshot 当作 baseline，避免崩溃中断的部分快照被误认为可续链。
  3. `cellcapture.Ensure` 在创建新 capture 时比较 `local txid`、cursor baseline 与 durable 水位：三者相等且 durable>0 → **跳过 Snapshot**，直接 `sqlcapture.New(..., baseline=durable)` 续 delta；本地领先（未 ack 尾巴）→ 维持全量快照兜底；本地落后于 durable → `ErrLocalBehindDurable` fail closed，避免在链上分叉。
  4. 只在创建 capture 时检查，warm `Ensure` 不读 bucket；热路径不新增 List。
  5. 2026-11-15 安全补充（工作区已实现，未提交、未部署）：已配置的 `HasEpoch`、`DurableEpoch` 或 `Durable` 查询失败时，初始化必须保留原始错误并 fail closed，不能将未知历史当作空链而发布本地快照。失败 capture 不可服务，后续请求可重试；成功查询得到零水位的新库初始化、已验证的本地领先快照和有效 resume hint 行为不变。不得通过忽略查询错误绕过 `ErrLocalBehindDurable`。
- **验证**：`internal/replica TestDurableWatermark`（manifest/snapshot marker/连续与 gap）、`internal/cellcapture TestEnsureContinuesDurableChain/TestEnsureFallsBackToSnapshotWhenBehind/TestEnsureFailsClosedWhenLocalBehindDurable`、`internal/server TestDeployResumesCaptureWithoutSnapshot`（模拟重启：第二次 deploy 只产生 1 条 delta，bucket 链可 restore 出 2 个版本）。
- **补充（P1，同日）**：
  1. 控制 cell 通过 `cellstore.Store.Pin` 排除出 LRU/idle 驱逐；`Cell.Closed()` + `control.Store.cell()` 在迁移遇到已关闭 cell 时重新取 cell 重试一次，消除 `control: migrate: sql: database is closed` 竞态。
  2. 新增 `cellhive_capture_ensure_seconds{ns}` 直方图与 `cellhive_capture_ensure_total{ns,mode}` 计数（mode=warm/resume/snapshot/plain/error），由 `capture.Manager.OnEnsure` 上报；proof 直方图继续只覆盖 `Wait`。
- **补充（P2/P3，同日）**：
  1. **流式快照**：`cellstore.SnapshotStream/SnapshotStreamPages` + `ltx.EncodeSnapshotPart`，按 part 读取/编码/提交，内存 O(part)；`SnapshotMaxBytes`（`CELLHIVE_CAPTURE_SNAPSHOT_MAX`，默认 8GiB）超限返回 `ErrSnapshotTooLarge`，不开始读库。
  2. **批量/并发提交**：`sqlcapture.BatchCommitter`；server 的 `CommitBatch` 在有 follower 时以 4 路并发 replicate，无 follower 时按 ≤32MiB 合并成少量对象走 `EnqueueBatchWait`；`SnapshotBatchParts=8`。同一 watermark 的 snapshot part 批次名带 part 区间（`<txid>.p<first>-p<last>.batch`），避免多个 8MiB 组互相覆盖。
  3. **完成标记**：snapshot 先写 `<txid>.snapshot-started`、全部 part 成功后写 `.snapshot-done`；restore 跳过“started 但未 done”的部分快照，legacy 无标记快照仍视为完整。
  4. **跨 epoch 续链（后由 P4 修正）**：`replica.Epochs/DurableWatermarkChain/RestoreChain` 保留给大库；小库按 celld format 1 在新 epoch 开全量快照，避免旧链无限增长。
  5. **优雅停机 drain**：SIGTERM 后先等 HTTP quiesce，再 `captureMgr.Drain`（5s）并 Stop；`Drop` 也先 drain 再停；control schema 迁移改为不推进 txid，避免重启后本地恰好领先一个 txid。
  6. **capture 前安装控制 schema**：控制 schema 的 DDL 提交不推进 txid；若在第一个 captured write 里懒安装，capture 会把这些提交当作 txid，导致 watermark 错位（并发 + SIGKILL 测试会丢已 ack 的 deploy）。`capturedWrite` 在 `Capture.Ensure` 前调用 `Control.EnsureSchema`；`Pin` 同时覆盖 `Forget/TryForget/ForgetWithVerify/ForgetPrefix`，control cell 不再被 janitor 驱逐；`FailPurge` 改走 `tx` 以推进 txid。
- **Crash/并发验证**：`scripts/crash-e2e.sh`（`make crash-e2e`）用 40 路并发 deploy，在第二轮请求飞行中 `SIGKILL`，随后删除本地 cell 目录强制从 bucket 恢复；断言所有 200 ack 的版本仍在、失败请求用同 idempotency key 重试后每个 worker 恰好 1 个版本。当前 `N=40, DELAY_MS=15` 通过。
- **验证**：新增/扩展 `internal/sqlcapture`、`internal/cellstore`、`internal/ltx` 流式/预算/批量测试；`internal/replica` 跨 epoch watermark/restore 与部分快照跳过；`scripts/deploy-e2e.sh` 默认用 `CELLHIVE_CAPTURE_SNAPSHOT_PART=65536` 强制多 part 快照，并新增“重启后发布 v3”阶段：`DEPLOY-E2E: PASS`，deploy v3 proof_delta=1、`ensure_snapshot 0->1`、`ensure_resume 0->0`，并断言旧 epoch 已 GC、真实 workerd 返回 v3。
- **边界**：`L>D`（崩溃造成的未 ack 尾巴）仍回退全量快照；`L>D` 的 WAL gap 增量、paged 跨 epoch 续链留待后续。
- **补充（P4：celld 式 epoch 生命周期，同日）**：
  1. **新 epoch 开快照**：`cellcapture` 通过 `HasEpoch` 判断 bucket 里当前 epoch 是否已有数据；新 epoch 且库大小 ≤ `CELLHIVE_EPOCH_SNAPSHOT_MAX`（默认 256MiB）时强制全量快照，不再跨 epoch 续 delta。只有大库才保留跨 epoch 续链（后续接 paged）。仅同 epoch 内 `L==D` 时续链。
  2. **epoch GC**：`replica.RetireEpochs` 只在当前 epoch 有 `.snapshot-done` 时删除更老的 epoch 前缀，默认保留当前和上一个（`CELLHIVE_EPOCH_GC_KEEP=1`）；后台每 `CELLHIVE_EPOCH_GC_INTERVAL`（默认 5m）跑一次，`CELLHIVE_EPOCH_GC_INITIAL` 控制首跑延迟。这修掉了“25MB 库拖几千个 delta、首请求 20s”的问题。
  3. **稳定地址**：chart 的 `CELLHIVE_ADVERTISE/PEER_URL` 从 `$(POD_IP)` 改为 `$(POD_NAME).<release>-cell-agent:7001`，避免 StatefulSet 重启换 IP 后 recovery 拨旧 IP 等 30s。
  4. **eviction 死锁回归**：`Store.evictOne` 持 `openMu` 调 `Drop`，`Drop` 不得再调用 `Store.Cell`；新增 `TestSweepEvictsCapturedCellWithoutDeadlock`。
- **P4 验证**：`TestEnsureSnapshotsNewEpochForSmallCell` / `TestEnsureResumesLargeNewEpoch` / `TestRetireEpochsRequiresCurrentSnapshot` / `TestSweepEvictsCapturedCellWithoutDeadlock`；`deploy-e2e` 重启后变为 `ensure_snapshot 0->1`、`ensure_resume 0->0`，并在 `CELLHIVE_EPOCH_GC_*` 测试参数下断言旧 `e1` 对象为 0。

- **补充（P5：KV 热路径 200ms 与 eviction drain 死锁）**：
  1. 每个 native KV/queue 请求要做两次 resource-fence 检查；fence 对象通常不存在，`SegmentedAuthority` 的 miss 路径是 current-window GET + 前缀 List + legacy GET，两次就是 ~200ms。现在只缓存 **absent fence** 1s；存在/已删除的 fence 不缓存，写提交前仍用 `resourceWriteGuard` 做 fresh 检查，本地删除会立即更新/清除缓存。
  2. `Store.forget` 原先先置 `evicting` 再等 `busy`，而 busy 请求在 `BeginRequest` 之后调 `Cell` 会等 `evicting`，互相死锁；改为先在 `s.mu` 下等 `evicting/busy` 清零，再原子置 `evicting`。`prepareResourceAccessSnapshot` 的 stale-generation 路径改用 `TryForget`，不再在请求路径上阻塞。
  3. 实测（SG，pod 内直连）：warm GET 多数 **0.5–3ms**，每 1s owner 缓存刷新一次 ~100ms；warm PUT ~36–78ms；40 路并发 GET 全部 200。首次 PUT 仍有一次新 epoch 快照/旧链扫描（~9s），epoch GC 后应下降。
  4. 回归测试：`TestForgetDrainsBusyRequestWithoutDeadlock`、`TestSweepEvictsCapturedCellWithoutDeadlock`、`TestPreparedResourceAdmissionCachesAbsentFenceAndRejectsRevoke`。

- **补充（P6：FQDN 与 per-scope cold open）**：
  1. `pod.service` 短名依赖 resolv.conf 的 search path；cell-agent 的 forwarder / worker 路径按字面查询会得到 NXDOMAIN（`forward_failed` 502）。chart 改为 `<pod>.<service>.<namespace>.svc.cluster.local`，worker 与 Go 两条解析路径都能用。
  2. `Store.Cell` 之前在整个 cold open/hydrate 期间持有全局 `openMu`；一个慢的 bucket restore 会阻塞所有 cell open，滚动重启后表现为 KV 全挂。改为 `s.mu` 下的 per-scope `opening` 标记：不同 cell 可并行 hydrate；Forget 等待 opening 清零；TryForget/evictOne 跳过 opening；`openMu` 只用于 close/delete 的互斥。
  3. 回归：`TestSlowHydrateDoesNotBlockOtherCells`；SG 重启后 vwork-77/vwork-40 KV 返回 200/404 而非 502，warm ~0.12s（含 port-forward），pod 内 ~0.5ms。
## ADR-271 deploy 只等一次 durability proof；App 已存在时不再重写（2026-10-23）✅实现

- **背景**：`POST /v1/control/deploy` 依次执行 3 个 `capturedWrite`（DO migrations、自动 CreateApp、版本提交），每次各自 `Capture.Wait` 一次 RPO=0 证明。控制面自 ADR-117 起是单个 `__platform__` cell，所以这些 proof 的 `ns` 标签是 `__platform__`，不是租户 namespace（例如 `vwork-24`）；空 migrations 不写库，但那次 capturedWrite 仍做一次 Wait；`CreateApp` 即使 App 已存在也每次写 `apps` 行 + `app.create` 审计并推进 txid。因此真实部署会有 2–3 次串行证明等待，发布风暴时控制 cell 的 proof 可排到数秒。
- **决策**：
  1. deploy 把 migrations + 自动 CreateApp + 版本提交收进**同一个 capturedWrite**：一次 Ensure、一次 Wait，响应前所有写都已被证明覆盖（RPO=0 不变）。
  2. deploy 先用 `control.Store.AppActive` 只读判断 App 是否活跃；活跃则跳过 CreateApp（不写 apps/审计、不推进 txid）。显式 `/v1/control/app` 的 CreateApp 语义不变（仍写 `app.create` 审计），软删的 App 由 CreateApp/Deploy 复活。
  3. 错误码保持分阶段：`migration_failed` / `app_create_failed` / `deploy_failed`（Ensure/Wait 失败归 `deploy_failed`）。
- **验证**：`internal/server TestDeployUsesOneDurabilityProof`（新 namespace 与已存在 App 两种 deploy 均只记录 1 次 proof；`app.create` 审计只 1 条）、`internal/control TestAppActive`（只读、不推进 txid；软删后为 false）；40ms 慢 committer 下同一 deploy 从 ~90ms 降到 ~45ms；`go test ./internal/control ./internal/server` 通过。
- **边界**：控制面仍是全局单 cell，proof 延迟取决于该 cell 的 capture backlog；本 ADR 只去掉冗余等待/写入（3→1），不改变 capture 吞吐。若部署仍慢，应看 `cell.durability_proof` span 的 scope（应为 `__platform__`）与 p99，而不是租户 ns 的 proof 指标（deploy 不写租户 cell）。把三段写合并成单个 SQL 事务（1 个 txid）是后续可选项。

## ADR-270 provider 资源删除栅栏走 append authority（2026-10-22）✅实现

- **背景**：namespace 卡在 `control: resource data cleanup is pending`，cleanup job `attempts=10`、`last_error="bucket: not supported"`。`ResourceCleanupPass -> BlockResource -> updateResourceFence -> ConditionalCreate` 写 `cells/<ns>/__kv__/<id>/resource-fence.json`，但 `ProviderBucket.ConditionalCreate` 只放行 authority、LTX 和 bundle，栅栏 key 直接返回 `ErrNotSupported`。只把该 key 转给 `S3Bucket.ConditionalCreate` 也不行：COS 会忽略 `If-None-Match`（第二次仍覆盖），OSS 返回 `NotImplemented`，都不是原子栅栏。
- **决策**：
  1. `authorityKey` 识别 `cells/<ns>/__<kind>__/<id>/resource-fence.json`，栅栏的 create/CAS/delete、读、列表和 stat 全部走 `SegmentedAuthority`，线性化点仍是 COS/OSS 的 `AppendObject(position)`。
  2. 热补丁产生的 plain JSON 栅栏作为 legacy raw value 读取；第一次 CAS 时迁移到当前窗口并删除 plain 对象，保证已存在的 deletion fence 不会在升级后丢失。
  3. S3/R2 的 `s3://` 路径保持原生条件 PUT/DELETE，不强制 append。
  4. `attempts<10` 的自动重试预算不扩大；历史 10 次失败 job 仍通过 `POST /v1/control/resource/cleanup/retry` 显式重置，避免无限重试。
- **验证**：`internal/bucket` 新增 `TestProviderResourceFence`（真实 COS/OSS：首次 create、第二次 `ErrPrecondition`、CAS 更新、legacy plain JSON 读取/迁移）与 `TestSegmentedAuthorityLegacyResourceFence`、`TestAuthorityKeyRoutesResourceFence`；`TestProviderCloudDiagnose` 继续覆盖 provider 启动探针。
- **边界/代价**：栅栏从普通点对象变为 append 权威记录（窗口分段、token 带 window/instance/length），旧/新二进制不能混跑；USW 热补丁的 plain 栅栏在第一次 CAS 前仍可读，升级需停机替换。
- **补充（admin 请求转发）**：admin 请求从 follower 的 `AdminHandler` 进入，但 owner 记录原先只有 `Address`（REST `:7001`），`forwardOrClaim` 把 admin 请求发到 REST mux，导致 `DELETE /v1/control/resource` 在 owner 上 405。owner 记录新增可选 `admin_address`；`forwardOrClaim` 对 control-cell 的 admin 请求改走 owner 的 admin listener，保留 method/path/body 和 admin 凭证，由 owner 重新执行 `adminAuth`。REST mux 不再为 admin 补路由；旧记录缺 `admin_address` 时按 `Address` 的 host + 本机 `CELLHIVE_ADMIN_ADDR` 端口兜底。新增 follower DELETE 回归测试。

## ADR-269 资源名与 scope 必须是可寻址的 cell 组件（2026-10-22）✅实现

- **背景**：`control.CreateResourceWithConfig` 只校验 `kind`/`name` 非空，`name`/`scope` 直接入库。资源名默认成为 cell id（`<ns>/__<kind>__/<name>`），同时是 registry 主键、binding/token 名和 Cloudflare 兼容 URL 的路径段。`name: vwork-74/CHTEST` 这类带 `/` 的名字会被接受并返回 200，但存下的默认 scope 是 4 段 `acme/__kv__/vwork-74/CHTEST`，不是合法 cell scope：KV 数据调用 5xx（`invalid cell scope`）、`/v1/kv/stats` 500 `resource_scope_invalid`、Cloudflare 兼容 `keys` 在 `%2F` 编码下 503、未编码时 404，而且 `DELETE` 因 `ResourceDataScope` 解析失败返回 500——登记既不可用也不可删。反斜杠、`.`/`..`、含 `..` 的组件同理（`cell.Scope.Validate` 的目录/协议约束）。
- **决策**：
  1. `control.CreateResourceWithConfig` 在写事务前校验 `name`：必须是单个合法 cell 组件（非空、非 `.`/`..`、不含 `..`、不含 `/` 或 `\`）。名字是默认 cell id / registry key / binding token 名，必须可寻址。
  2. 校验 `scope`：允许空（配置型资源、无 id 声明）；非空时允许两种历史形态——完整 cell scope（`<ns>/__<kind>__/<id>`，必须能被 `cell.ParseScope` 解析）或裸 cell id（如 `sessions`，必须是单个合法组件）。不在此处强制 scope 的 namespace/class 与资源一致：跨 ns scope 仍由数据面读取时拒绝（ADR-097），保持既有语义。
  3. 校验放在 store 单一入口，因此原生 `/v1/<kind>/resources`、`/v1/control/resource`、CLI、Cloudflare 兼容创建、Workflow/Vectorize 创建全部一致返回 400（`resource_create_failed` / `workflow_put_failed` 等）。
  4. 当时可用显式 `--scope` 将名称登记到指定物理 cell。新建 UUID 资源的现行规则见 [Cell 资源身份](#2026-12-01-cell-资源身份本地修订)。
  5. **存量修复**：本修复前已创建的非法登记不再让吊销失败——`DeleteResource` 遇到无法解析的物理 scope 时只删 registry 行 + 写墓碑、跳过数据清理作业（本来就没有可寻址的物理 cell）；`revokeResource` hook 与 `doResourceDelete` 把"没有 cleanup job"当作正常结果（`cleanup:null`），因此这类登记现在可以正常 `resource delete`。
- **验证**：`internal/control` 新增 `TestCreateResourceRejectsUnscopableNameAndScope`（5 种非法 name、6 种非法 scope 均拒绝且不落行；裸 id、完整 scope、跨 ns scope、空 scope、含点合法名继续可用）与 `TestDeleteResourceRevokesMalformedLegacyRegistration`（模拟存量非法行可吊销、无 cleanup job、墓碑生效）；`internal/server` 新增 `TestCloudflareResourceNamesMustAddressACell`（Cloudflare namespace/D1 创建 400、无残留登记、原生别名同样 400、单段合法名仍 200 且列表可见）与 `TestResourceDeleteRevokesMalformedLegacyRegistration`（存量非法行经 API 吊销返回 200 `cleanup:null`）。`go test ./internal/control ./internal/server ./cmd/cellhive ./internal/wranglercompat` 通过。
- **边界/代价**：存量非法登记可吊销但不会自动修复为合法 cell；资源名字符集保持与 cell 组件一致（只拒绝分隔符/穿越 token），Cloudflare 兼容 URL 的路径段仍建议使用 `[A-Za-z0-9._-]`（`%`/空格等需客户端正确转义）。

## ADR-268 Cloudflare 兼容资源注册表读写必须走 control owner（2026-10-22）✅实现

- **背景**：生产 `GET /client/v4/accounts/vwork-74/storage/kv/namespaces/CHTEST/keys` 返回 `kv resource "CHTEST" not found: control: not found`，同一 namespace 在发布时又报 `no registered kv resource named CHTEST`。根因是 Cloudflare 兼容层的资源注册表操作直接读写**接入节点本地**的 control cell SQLite：`handleCloudflareKVKeys -> cloudflareBindingCall -> Control.GetResource` 只查本地副本，`cloudflareResourceCreate/List` 还把注册行写到本地副本。admin 流量被负载均衡到任意 cell-agent 副本，非 control owner 的本地副本可能为空或过期，于是已注册 namespace 被读成不存在；更严重的是 `wrangler kv namespace create` 落在非 owner 时会把注册行写进非权威副本并返回 200，control owner 永远看不到该 namespace，之后 owner 侧的发布校验（wranglercompat）与 `/v1/kv/stats` 都报“未注册”。这与 ADR-209/228/229 是同一类错误，当时只修了绑定授权、版本配置与 stats 读取。
- **决策**：
  1. **注册表读**：`cloudflareBindingCall` 与 D1 import/export 的存在性检查改为 `requireCloudflareResource`——经 `bindingInfo`/`bindingFromOwner` 在 control owner 解析（与绑定授权同源），不再读本地副本；owner 不可达时返回 5xx `resource_lookup_failed` 失败关闭，绝不伪装成“资源未注册”。
  2. **注册表写**：KV/D1/R2/Queue namespace 与 Workflow/Vectorize 的 create/put/delete 在读取请求 body 之前先 `forwardOrClaim(control.Scope())` 转发到 control owner；`cloudflareResourceCreate` 的 app/resource 写入带 `capturedWrite` 持久证明并 `invalidateBindings`。非 owner 副本不再被写入。
  3. **管理读**：namespace/资源列表、D1/R2/Queue get、Queue consumer list/get、Workflow/Vectorize list/get、worker routes 与 secret 列表/读取先 `forwardRead` 到 control owner；worker route 的写也先 `forwardOrClaim` 并带 `capturedWrite` 证明。大 body 数据面（KV values/bulk、R2 object、D1 query/import/export body）不整包转发，只把注册表解析改为 owner 路由，避免 25MiB value 受转发上限影响。
  4. **边界**：`bindingInfo` 的绑定缓存默认 1s，follower 上刚创建的 namespace 最多 1s 后可见（与既有绑定授权语义一致）；owner 不可达期间这些端点失败关闭。
- **验证**：新增 `internal/server/cloudflare_owner_test.go` 双节点回归（共享桶：owner 持有 control cell，follower 本地 control cell 为空）：follower 的 KV keys/list 与 D1/R2/Queue get 必须读到 owner 注册；follower create 后 owner 必须可见、follower 本地不得留下注册行，且 `/v1/kv/stats` 不再报未注册；`follower create + owner 转发发布` 不再出现 `no registered kv resource named ...`；follower 的 route put/list 落到 owner 投影；owner 不可达时 keys 返回 5xx。`go test ./internal/server -run 'TestCloudflare|TestStats|TestControl'` 通过。
- **代价**：CF 兼容管理请求在非 owner 副本上多一次内部转发；大 body 数据面仍按原路径处理。

## ADR-266 provider 权威对象按时间分段，禁止无限追加（2026-10-22）✅实现

- **背景**：ADR-189 用原生 `AppendObject(position)` 在 COS/OSS 上实现条件创建、CAS 和条件删除，但每个逻辑 key（`owner.json`、`owner-gen`、`nodes/<node>.json`、`node-logs/...`、`fleet/waker.json`）是一个永久 append-only 对象。默认 `CellHive LeaseTTL=10s`、每 `TTL/3` 续约一次，单个 owned cell 的 owner 日志每天约 4.4MB，节点 lease 约 9.7MB/天，waker 约 2MB/天；对象只增不减（tombstone 也只追加），`Get`/`CAS` 还要全量下载并解码历史。ADR-189 明确写了“日志轮换尚未实现；上线前需监控追加对象增长”，这不是可接受的长期形态。
- **决策**：在 provider bucket 层引入 `SegmentedAuthority`，保持原有 `Bucket` 条件写语义不变，但把每个逻辑权威 key 映射为**按时间窗分段的物理对象** `key + ".w" + window`：
  1. 每个窗口一个物理段；段内仍是 append-only 帧。新帧 `CHL2` 在尾部带 `frameLen + CRC32`，并带 8 字节 instance；读取只做有界 tail probe（4096B）取最后一帧，必要时只补读该帧，不再下载整段历史。
  2. token 变为 `s<window>:<instance>:<length>`；`window` + `instance` + `length` 共同构成 fencing 版本。跨窗口的旧 token 不会误追加；同窗口的并发 CAS 仍由 `AppendObject(position)` 原子裁决。
  3. 写入始终落到当前窗口；如果 token 来自旧窗口（idle/续约跨段），CAS 把新值原子创建到当前窗口（position=0），旧段保留给读侧后由 GC 清掉。`ConditionalCreate`/`ConditionalDelete` 同理。
  4. 保留“当前 + 上一窗口”；rollover 时做一次单 key 前缀列出的 deep GC，删除更老的段。没有新写入的 key 只保留最新段，不会因为空闲丢失（读侧当前窗口点查 miss 时，做**单个逻辑 key** 的前缀查找，不 List 全 bucket）。
  5. 硬上限固定为 8MiB（不再新增环境变量）：段超过上限时返回 `ErrAuthoritySegmentFull` 失败关闭，绝不继续增长。
  6. **legacy 迁移**：已有 CHL1 单对象仍可读；第一次写（owner 续约/lease publish/claim）会创建当前窗口并物理删除旧对象，已膨胀的 `owner.json`/`waker.json` 在升级后第一次写入即缩小。
- **固定参数**：窗口固定 `1h`，单对象硬上限固定 `8MiB`，不新增环境变量。窗口必须显著大于节点间时钟偏差（当前设计默认只在窗口边界附近额外看未来一窗；窗口的 1/10 是边界保护区）。
- **安全边界**：分段不改变 owner/epoch 协议，只改变物理布局；条件创建/CAS/条件删除的线性化点仍是 `AppendObject(position)`。tombstone 仍追加、逻辑删除仍由读侧隐藏；`Delete`（无条件）会物理删除该 key 的所有分段和 legacy 对象。混合版本升级不安全（旧二进制只认 legacy key，新二进制迁移后会删 legacy），因此**必须停机或全量滚动替换**，不做混合版本兼容。
- **验证**：`internal/bucket` 新增 `TestSegmentedAuthorityRotatesAndCollects`（同窗口 50 次续约仍 1 个 ≤4KiB 对象；跨窗口后物理段 ≤2；5 个窗口后旧段被清）、`TestSegmentedAuthorityMigratesLegacyLog`（CHL1 大日志首次 CAS 迁移后 legacy 删除、窗口对象 ≤1KiB）、`TestSegmentedAuthorityHardCapFailsClosed`、`TestSegmentedAuthorityTombstoneAndRecreate`、`TestSegmentedAuthorityConcurrentCreate`、`TestSegmentedAuthorityFindsSegmentAfterLongIdle`（10 个窗口空闲后 epoch 仍可读、CAS 不重置）与 `TestParsePhysicalAuthorityKey`；`go test ./internal/bucket ./internal/config ./internal/owner ./internal/lease ./internal/waker ./internal/server` 通过。真实 COS/OSS 桶的 suffix-range、旧对象迁移和混合版本边界仍需按 ADR-189 的实桶验收流程验证。
- **代价/边界**：单个权威对象大小从“无界”变为 `窗口时长 × 写入速率`（默认 1h；owner 约百 KB，node lease 约几百 KB），每 key 常驻当前+上一段；rollover 多一次单 key List；空闲 key 读路径多一次前缀查找；混合版本不可用；真实 provider 的 tail range 需逐桶验证。

## ADR-267 wake 索引改为按 due minute 分桶（celld 风格）✅实现（2026-10-22）

- **背景**：ADR-099/ADR-177 的索引是 `wake/<scope>.json`，waker 每个 pass 都要 `List("wake/")` 并把每个 scope 的 entry `Get` 出来按 due 过滤；timer scope 数量大时，扫描成本随**全部有 timer 的 scope** 增长，且无法只打开到期分钟。celld 的 alarm discovery 用 `wake/entries/<minute>/<cell>/<id>`，waker 只枚举分钟前缀、打开到期分钟。
- **决策**：
  1. 每个 scope 写两个对象：`wake/due/<UTC minute>/<scope>.json`（到期条目，内容仍是 `{scope,due_ms,kind,token}`）和 `wake/ptr/<scope>.json`（该 scope 的当前指针，用于 O(1) 删除/过期检测）。两者都是**覆盖写**，不是 append。
  2. `Put` 先写 pointer，再写 due entry；due entry 成功后删除旧 minute 的 due entry。这个顺序保证 Cleanup 可以安全删除没有 pointer 的 due 孤儿，而不会误删一次 in-flight Put。`Delete` 按 pointer 删除 due entry + pointer。`wake/<scope>.json` 旧对象作为 legacy 保留，`Put`/`Delete` 会清理；启动时 `Migrate` 一次性把 legacy entry 搬到新布局，`List`/`Count` 在迁移期仍兼容读取（`Due` 只扫新布局，避免旧 keyspace 破坏分钟前缀扫描）。
  3. waker 的 `Due` 先通过新的 `bucket.PrefixLister.CommonPrefixes("wake/due/", "/")` 枚举分钟前缀，只打开 `minute <= now` 的桶；同一 scope 多桶时取最早 due。`objectstore.CommonPrefixes` 在 backend 不支持 delimiter 时回退到全量 `List` 后聚合（正确但较慢）。
  4. waker leader 每 10 分钟跑一次有界 `CleanupDrain`（默认每页 512、每轮最多删除 16384 条，同时最多检查 16384 个键；删不掉的 pointer 命中也计入检查预算。单次调用还有 1 秒时间上限，到点保存游标并返回，不把这一轮派发停在清理上。游标留在进程内，下一轮从上次停下的位置继续。见 2026-11-20 wake due 孤儿回收修订）：删除 minute 早于 1 小时且已不被 pointer 指向的孤儿 entry；pointer 仍指向的过期 timer 保留，不能误删。
  5. `wake/ptr/`、`wake/due/` 是保留前缀；scope 的 namespace 恰为 `ptr`/`due` 时用**路径深度**区分 pointer/due entry 与 legacy `wake/<scope>.json`，不作为普通 entry 误删。
- **验证**：`internal/wake` 新增 `TestWakeDueMinuteBucketsAndCleanup`（future minute 不扫、孤儿 entry 清理、pointer 保留）、`TestWakeDeleteRemovesDueEntry`；原 `TestWakeIndexPutDueDelete` 继续通过；`go test ./internal/wake ./internal/waker ./internal/timer ./internal/bucket ./internal/objectstore` 通过。`internal/waker` 现有 leader/派发测试未改语义。
- **边界/代价**：每 scope 常态两个小对象（pointer + 当前 due entry）；分钟粒度意味着最多提前一个 pass 打开（`DispatchDue` 仍按 now 过滤）；`CommonPrefixes` 在 FS/S3 实现，未知 backend 回退全量 List；旧 `wake/<scope>.json` 由启动 `Migrate`（以及 Put/Delete）迁移，未迁移成功的条目在下次启动重试；`Cleanup` 只由 waker leader 执行，长时间无 leader 时孤儿 entry 会暂时保留但不影响正确性。

## ADR-265 `cellhive` CLI 迁移到 cobra；原生命令是唯一实现，wrangler 只是兼容层（2026-10-22，P1/P2 命令面完成；P3 收尾中）

- **背景**：`cmd/cellhive` 现有 45 个 `cmdXxx` 命令函数、30 处 `flag.NewFlagSet`，主体堆在 2961 行的 `main.go` 里；入口是手写 `dispatch` switch（38 个 case）+ 108 行手写 `usage()`。ADR-038 早已把 CLI 框架定为 **cobra（后续）**，但代码一直用 stdlib `flag`，文档与实现不一致。同时命令面出现两套名字：原生 `queue`/`workflow`/`kv`/`d1`/`r2` 与 wrangler 兼容的 `queues`/`workflows`/`versions`/...，容易被误读为"功能被重复实现"。
- **决策**：
  1. **框架**：`cmd/cellhive` 接入 `github.com/spf13/cobra`（连带 `pflag`）；其他 `cmd/*` 服务/工具入口继续用 stdlib `flag`（它们不是子命令树，迁移无收益）。cobra 只承担命令树、帮助、补全与 flag 解析；HTTP/业务仍在原 handler 与 `internal/`。
  2. **命令面（唯一实现原则）**：
     - **原生命令是 canonical surface**：`cellhive <domain> <verb>` 是唯一实现，也是脚本、CI、e2e 使用的表面。CellHive 特有操作（`app`/`resource`/`route`/`domain`/`token`/`creds`/`status`/`capacity`/`gc`/`audit`/`service-acl`/`bundle`/`asset`/`skills`/`login`/`auth`/`project`/`env`/`diagnose`）没有 wrangler 等价，必须保持原生。
     - **`cellhive wrangler ...` 是兼容翻译层**：`translateWrangler` 把 wrangler 子命令与 flags 映射成原生 argv 后重新执行，**不持有业务逻辑**；禁止把功能"搬进" wrangler 前缀。顶层 `versions`/`deployments`/`triggers`/`queues`/`workflows` 是兼容别名，在帮助中隐藏（`Hidden`），但保持可用。
     - **CF 有、平台无的语义**（`pages`/`containers`/`pubsub`/...）继续用表驱动结构化拒绝（ADR-138/148），不新增原生实现。
  3. **原生组补齐而不是复制**：`queue` 吸收 `consumer`/`purge`（`queues` 保留为隐藏别名）；`workflow`/`workflows` 的定义/实例命名统一留到 P2（当前两者都可用，`workflows` 隐藏），避免在迁移中改变语义；`kv`/`d1`/`r2` 已是原生组，wrangler 前缀只做翻译；`worker` 保持 `delete`（wrangler `delete` 映射到它）。
  4. **分阶段迁移**：
     - **P1（本次）**：cobra 根命令 + 全部现有命令注册为兼容叶子（`DisableFlagParsing`，内部仍用原 handler/flag），保留退出码 2/1、`error:` 前缀、stdout JSON 与 `-c` shorthand；`wrangler` 重入使用新的 root 实例；新增 `executeRoot()` 测试助手。
     - **P2（命令面完成）**：`app`/`resource`（`app.go`/`resource.go`）、`domain`/`route`/`secret`/`service-acl`、`deploy`/`promote`/`rollback`、`kv`/`d1`/`r2`/`hyperdrive`（注册/统计 typed flags；KV/R2/D1 数据面及 D1 migrations 已抽 `kv_core.go`/`r2_core.go`/`d1_core.go` typed core）、`queue`（registry/status/replay/consumer/purge，status/replay 已 core）、`bundle`/`asset`/`worker`/`workflow`/`releases`/`gc`/`audit`/`status`/`capacity`/`routes`、`auth`/`login`/`project`/`env`、`skills`/`types`/`init`、`diagnose`/`tail`（tail 已 core）、`vectorize` 子命令树与 typed core（`vectorize_core.go`）均已迁到 cobra；`cmdApp`/`cmdResource`/`cmdCreds` 等仅保留为进程内兼容 shim。所有面向用户的命令均已走 typed flags → typed core；只有 `cmdKind`/`cmdCompat`/`wrangler` 作为显式兼容层保留。
     - **P3（收尾中）**：手写 `usage()` 已删除（no-arg/未知命令改用 cobra help）；`client.go`/`wrangler.go` 已从 `main.go` 拆出；`normalizeLegacyLongFlags` 已恢复 `-config`/`-force` 等单横线长 flag；剩余补全/man、IO 注入。
  5. **兼容护栏**：pflag 会把 `-config` 解释成 `-c onfig`（stdlib 接受单横线长 flag），已在入口用 `normalizeLegacyLongFlags` 归一化（`-c`/`-v`/`-h` 与 `--` 语义不变）；`wrangler` 重入不得复用全局 flag 状态；数据命令的 stdout 只输出 JSON/数据，错误走 stderr。
- **验证（P1/P2/P3）**：`make build`、`go vet ./cmd/cellhive`、`go test -count=1 ./cmd/cellhive` 全绿（70 个 Test）；新增 `root_test.go`、`app_resource_test.go`、`deploy_test.go`、`kind_test.go`、`access_test.go`、`dataplane_test.go`、`queue_test.go`、`auth_test.go`、`vectorize_test.go` 覆盖命令树、typed flags/HTTP、别名、arity、配置命令、`-config` 归一化与兼容 shim；真实 workerd 的 `TestCLIEndToEndWithWorkerCode` PASS；`scripts/e2e/bindings.sh`、`scripts/e2e/queue.sh`、`scripts/e2e/workflow.sh` 均 PASS。
- **残余（P3）**：`cmdKind`/`cmdCompat`/`wrangler` 仍是兼容层（有意保留，非用户主命令面）；IO 尚未全部统一注入；`main.go` 约 816 行（主要是 `cmdKind`/`cmdCompat`/构建/传输 helper）；`cellhive commands`/man 未生成（shell completion 已有）。

---

## ADR-264 计算层切换到 cellhive-workerd fork ✅

- **背景**：上游 stock workerd 无法执行 CellHive 需要的逐调用 CPU/subrequest/deadline 限额；用户决定改为维护 fork。
- **决策**：运行时 workerd 统一使用 `https://github.com/yingce/cellhive-workerd`，固定 `cellhive-v1.20260916.1-3`。CellHive 主仓不内联 patch workerd；fork 负责上游跟踪和 CellHive 扩展。
- **镜像**：fork 二进制依赖 glibc ≥2.38，runtime 阶段改用 Ubuntu 24.04；Go 二进制仍在 bookworm 构建，向前兼容。`deploy/Dockerfile` 通过命名构建上下文 `workerd-fork` 复制 `deploy/workerd-fork/workerd`；`make docker-build` / Compose 会先调用 `deploy/build-workerd-fork.sh`。
- **兼容性**：`internal/workerdcompat` 的 manifest 仍绑定上游 revision `1.20260916.1`；fork 必须保持上游协议/兼容行为，新增限额只通过 CellHive 明确配置启用。
- **验证**：fork 二进制 `workerd 2026-09-16`；workflow e2e、local Compose demo、managed MySQL Hyperdrive 均通过；默认镜像已切换。
- **边界**：CI 的 Docker 构建需要先产出 fork 二进制；未验证 fork 的 release/LTO 构建；fork 的逐调用限额目前只在 fork 支持范围内启用。

## ADR-263 Hyperdrive 生成式客户端凭据（managed users）✅

- **背景**：直接下发 origin user/password 会让 worker 看到源库凭据，也无法解决多资源同名用户冲突。
- **决策**：`CELLHIVE_HYPERDRIVE_MANAGED_USERS=1` 时，对每个 `ns/resource` 派生稳定身份：
  - user `hd_<20 hex>`；
  - password `HMAC-SHA256(scopeSecret, "hyperdrive-client\0ns/resource")`；
  - 在 origin 创建/更新该角色并授予 database/schema 权限；
  - worker connectionString 只含生成凭据；
  - ProxySQL 的 `mysql_users`/`pgsql_users` 也使用生成凭据；
  - delete 时删除 ProxySQL 条目并 DROP 该角色。
- **验证**：MySQL 8 + ProxySQL 3、PostgreSQL 17 + ProxySQL 3：
  - worker 查询成功；
  - ProxySQL user 与 origin role 均为 `hd_...`，不含 origin user；
  - resource delete 清理 ProxySQL；MySQL 角色删除。
- **边界**：origin URL 必须是可 `CREATE USER`/`GRANT` 的管理连接；角色/密码由 scope secret 确定性派生，暂不支持单独轮换版本；PostgreSQL 默认授予 public schema 的 DML，生产需按最小权限调整。
- **安全**：scope secret 泄露等同生成凭据可重算；origin 管理凭据仍只存在加密 control 配置。

## ADR-262 ProxySQL 自动配置同步（create/delete）✅

- **触发**：`CELLHIVE_PROXYSQL_ADMIN` 非空时，Hyperdrive 资源 create/delete 调 ProxySQL admin SQL：
  - MySQL：`mysql_servers` + `mysql_users`；
  - PostgreSQL：`pgsql_servers` + `pgsql_users`；
  - hostgroup 用 `ns/name` 的稳定 hash；
  - 执行 `LOAD ... TO RUNTIME`；可选 `SAVE ... TO DISK`；
  - `CELLHIVE_PROXYSQL_ADMIN` 支持逗号分隔多个 admin endpoint，逐个 fanout；
  - 启动时及每 30s 由 control owner reconcile 所有已注册 Hyperdrive 资源，覆盖重启/漏掉的 hook。
- **验证**：MySQL 8.0 + ProxySQL 3.0.11，只通过 `cellhive resource create` 触发：
  - ProxySQL runtime 出现 backend `127.0.0.1:13306` 与 user `app`；
  - worker 查询返回 `{"ok":1,"db":"app"}`；
  - PostgreSQL 17 + ProxySQL 3.0.11：resource create 自动生成 `pgsql_servers`，worker 查询返回 `{"rows":[{"ok":1,"db":"postgres"}]}`；
  - `resource delete` 后 runtime servers/users 清空；
  - PostgreSQL static generation：warm hot set 后 static 查询同样返回 `{"rows":[{"ok":1,"db":"postgres"}]}`。
- **边界**：已覆盖多 admin fanout 和 30s reconcile；任一 admin 不可达不会阻止其他 endpoint 收敛，但 admin 集合本身需要外部配置管理。没有 ProxySQL Cluster 自动成员同步、用户名冲突合并、同步失败回滚；失败的 endpoint 会在下一轮 reconcile 重试。真实数据面 HA 仍需要外部 LB/Service 指向多副本 ProxySQL。仓库 e2e：`make e2e-mysql`（Docker + npm）。
- **安全**：admin DSN 含 admin 凭据，应走 Secret/环境变量，不能进 ConfigMap/仓库。

## ADR-261 Hyperdrive MySQL 支持（direct + ProxySQL proxy）✅

- **direct**：`mysql://` origin 原样下发；tenant 用 `mysql2`，需要 `nodejs_compat`、`disableEval: true`（workerd 禁止 `new Function`）和 Node builtin require shim。
- **proxy**：只使用一个 `CELLHIVE_HYPERDRIVE_PROXY`；裸 `host:port` 表示 PostgreSQL（兼容旧配置），带 scheme 的逗号列表可同时表达两种协议（`postgres://proxysql:6133,mysql://proxysql:6033`）。MySQL 改写 host/port 到 ProxySQL/MaxScale；`HyperdriveDBMode=binding` 只用于 PostgreSQL，MySQL 保留原 schema。
- **验证**：MySQL 8.0 + ProxySQL 3.0.11：
  - direct：`CREATE TABLE`/`SELECT` 经 Hyperdrive binding 返回 `{"ok":1,"db":"app"}`；
  - proxy：origin 故意写成不可达端口 `13307`，binding 改写至 ProxySQL `6033`，仍返回 `{"ok":1,"db":"app"}`；ProxySQL `stats_mysql_connection_pool` 显示 backend `127.0.0.1:13306`、`Queries` 增长。
- **边界**：单节点本地；ProxySQL 的 PG 路径未验证；MySQL 缓存/池语义不等于 CF Hyperdrive；部署侧只加了配置项，未内置 ProxySQL 模板。

## ADR-260 Queue 并发消费 smoke（e2e）✅

- **场景**：100 条消息，`max_batch_size=10`、`max_concurrency=4`；worker 用 D1 主键去重并记录每条消息 handler 的起止时间。
- **结果**：`count=100`，`missing_end=0`，最大重叠 handler 数 `40`（4 个 batch × 10 条），与配置一致；没有重复/丢失。
- **生产者并发修复**：`Promise.all(20 × QUEUE.send)` 现在 32ms 完成；e2e 先并发发 20 条、再顺序发 80 条，最终 100 条全部消费。
- **根因/修复**：
  1. `cellstore` 的请求路径 `invalidateStaleLocal` 调用阻塞 `Forget`，后者等待 busy 请求，而 busy 请求又需要 `openMu`/`Cell`，形成死锁；新增非阻塞 `TryForget`，请求路径只清理 idle cell，busy 时下次再试；同时 `Forget` 不再持 `openMu` 等待 busy。
  2. 并发首次发送同时 claim queue owner，输掉条件写的请求返回 503 `claim_race`；现在若解析到 owner 是本节点且同一 session，直接继续执行，不再 503。
- **边界**：单节点、本地 D1/FS bucket；未覆盖多节点并发消费、租约冲突、真实网络。

## ADR-259 Queue 多节点 retry/DLQ 与 R2 metadata 路径（e2e）✅

- **Queue 多节点**：两个 cell-agent 共享 FS bucket，queue q1 + DLQ q1-dlq；5 条正常消息被消费（`consumed=5`），1 条 `retry` 消息进入 DLQ（`dlq=1`）；强杀 n1 后等待 lease，n2 接管继续消费 3 条（`consumed=8`）。
- **R2 writeHttpMetadata**：queue handler 和 workflow `WorkflowEntrypoint` 的 env 都重新应用 per-call R2 facade；queue 返回 `text/x-queue`，workflow 返回 `text/x-workflow`。
- **修复**：workflow-wrapper 之前用 `globalThis.__cellhivePlatform` 判断 R2 binding，而该常量是模块作用域，导致 R2 未包裹；改为模块常量后通过。
- **边界**：多节点 e2e 使用本地 FS bucket/双进程，不覆盖真实对象存储跨 AZ；Queue 次数统计用单并发避免 KV 计数竞态，不是平台事务保证。

## ADR-257 Workflow 长时间等待/超时/durable retry e2e（实验）🚧

- **验证**：真实 cell-agent + user-runtime + workflow engine：
  1. `step.sleep('nap','3 seconds')`：状态 `waiting` → timer 重新派发 → `complete`，output `{"slept":true}`；
  2. `step.waitForEvent('never',{timeout:'2 seconds'})`：`waiting` → 超时后 `errored`，error 为 `workflow waitForEvent timed out`；
  3. `step.do('flaky',{retries:{limit:5,delay:'1 second'}}, ...)`：前两次抛错（KV 计次），第 3 次成功，状态 `complete`，output `{"attempts":3}`。
- **结论**：长时间 sleep、事件超时、durable retry/backoff 的 timer 派发链路可用；retry 必须用 `step.do` 的 `retries` 配置，直接在 `run()` 里抛错不会被 step 重试。
- **边界**：① e2e 用单节点本地 harness；② 未覆盖崩溃中途恢复、pause/resume/terminate、事件超时后的补偿；③ 重试次数/KV 计数是测试 worker 逻辑，不是平台状态。
- **脚本**：`/tmp/ch-bench/wtest.sh`；日志 `/tmp/ch-bench/wtest2.log`。

## ADR-256 Hyperdrive 代理模式（ProxySQL）🚧

- **背景**：默认直连源库；需要共享池/统一入口时，由部署方提供协议感知 pooler。
- **决策**：`CELLHIVE_HYPERDRIVE_MODE=direct|proxy`（默认 `direct`）和单变量 `CELLHIVE_HYPERDRIVE_PROXY`：
  - 裸 `host:port` 按 PostgreSQL 兼容；
  - 带 scheme 的逗号列表同时表达两种协议：`postgres://proxysql:6133,mysql://proxysql:6033`；
  - `proxy` 仅改 URL host/port，保留 database/user/password/query；
  - 未配置某协议 entry 时该协议 fail closed；
  - `CELLHIVE_HYPERDRIVE_DB_MODE=binding` 只影响 PostgreSQL，MySQL 保留原 schema。
- **部署**：ProxySQL/MaxScale 由运维部署；Chart/Compose 不内置池化器模板。ProxySQL 配置、凭据、backend 映射由运维负责。
- **验证**：MySQL 8.0 + ProxySQL 3.0.11 的 direct/proxy、PostgreSQL + ProxySQL 3.0.11 的 auto create/worker query e2e 均通过（ADR-261/262）。
- **边界**：CellHive 不自动写 ProxySQL 配置；PostgreSQL 的 ProxySQL 事务/prepared statement 语义需继续压测。

## ADR-255 Hyperdrive 驱动兼容：nodejs_compat + postgres.js/pg（实验）🚧

- **决策**：Hyperdrive 保持 CF 语义中的 `connectionString` 数据面，不做边缘代理/全球加速/全局连接池（按用户决定）。真实驱动兼容通过：
  1. 版本带 `nodejs_compat`；
  2. 推荐 `postgres`（`workerd` 条件导出 + `cloudflare:sockets`）；
  3. `pg` 用 `pg-cloudflare` 的 `workerd` 导出，并加一个把 CJS `require` 映射到 `node:*`/`pg-cloudflare` 的 shim，esbuild 用 `--conditions=workerd --main-fields=main,module` 并 external 化 Node builtins。
- **验证**：真实 Postgres 17，`select 1 as ok, current_database() as db` → `1|hyper`；postgres.js 与 pg(+shim) 均通过。
- **边界**：池是 per-isolate，不是 CF 全局 Hyperdrive 池；没有全球加速/边缘代理；租户需自行管理 TLS/认证/最大连接数；CellHive 不自动注入 require shim（由租户 bundler/示例提供）。
- **文档**：`docs/bindings.md`、`docs/en/bindings.md`。

## ADR-254 双节点 DO/Vectorize e2e：在线与故障切换（实验）🚧

- **拓扑**：两个 cell-agent（n1/n2）共享同一 bucket，各配一个 do-runtime（18788/18789）和一个 user-runtime（18281/18282）；两者前面放一个稳定 TCP 代理（17001），tenant 的 `CELL_URL` 指向代理而不是单节点。
- **在线**：`/do` 在 n1 返回 `do-1`、n2 返回 `do-2`（同一 DO id，跨节点计数）；`/vec` 两个节点读到同一 Vectorize 结果。
- **故障切换**：kill n1 + do1 后，n2 `/do` 返回 `do-3`（DO 存储/owner 恢复）；Vectorize 在等待 control owner lease 过期（默认 10s）后由 n2 正常返回。
- **关键配置**：
  1. tenant `CELL_URL` 必须是稳定入口（代理/Service），不能固定到某个 agent 的 Pod 地址；否则节点死亡后 tenant 仍调用死节点；
  2. `CELLHIVE_DO_RUNTIMES` 同时列两个 do-runtime；
  3. 控制面 owner 故障检测受 `CELLHIVE_LEASE_TTL`（默认 10s）约束，切换有该量级的延迟。
- **边界**：① 本地 FS bucket 共享用于测试，生产必须用支持条件写的 S3；② 未覆盖多节点 ingress/static 表同步；③ 未覆盖 do-runtime 数据迁移/多节点 DO 同时写入冲突；④ 代理是测试用 TCP 转发，不是生产 LB。
- **验证**：`/tmp/ch-bench/multinode.sh`；日志 `multinode4.log`；n1 do-1 → n2 do-2 → failover n2 do-3；Vectorize failover 成功。

## ADR-253 静态代重建：不重启入口，但 workerd service 集合不能原地热替换（实验）🚧

- **事实**：静态 worker 以 capnp `services` 声明，workerd 在进程启动时固定 service/module 集合；stock workerd 没有 HUP/热加载 service 的能力。因此“重建 static service”必然要启动新的 workerd 进程，不能在原进程内替换。
- **可以做到的**：入口/user-runtime 不重启——新 generation 先预热 socket，发布新路由表原子切换，旧 generation 保持 `DrainGrace`（默认 3s）再退出；已经 pin 在旧连接上的 keep-alive 请求可在 grace 内完成。hybrid 在 Plan 完全相同时跳过 Apply，避免无意义重建。
- **路由级更新可复用进程**：如果 Plan 的 services/networks/sockets 完全相同、只有 host routes 变化（典型是热集增删 host 但版本未变），staticgen 直接把新表发布到现有 socket，**不启动新 workerd**；只有 service/version 变化才重建 generation。
- **不能做到的**：只换掉“变化的那一个 service”而不重启同代其他 service。当前 generation 是整代 workerd 配置；任一 host 版本变化会重建整代。
- **要更细粒度只能换架构**：① 一个 service/分片一个 workerd 进程，只重启受影响进程（内存/端口成本上升）；② 对变化 host 临时走动态 loader（workerLoader 可运行期加载新版本），不重启进程但该 host 回到动态性能（~3k）。
- **边界**：DrainGrace 只保证旧代进程在表切换后仍存活，不是 socket 级连接排空；客户端 keep-alive 连接在 grace 后仍可能被切断。若需要严格零丢请求，需要在 ingress 侧做连接 draining/迁移。
- **验证**：staticgen 单测（含 route-only 复用同一 workerd PID）；功能 e2e 32/32（含 generation 切换、空 Plan、DropHosts）。

## ADR-252 全 binding 静态/动态 e2e 与修复（实验）🚧

- **范围**：真实 cell-agent + user-runtime + ingress + staticgen + do-runtime，测试 worker 覆盖 KV、D1（原生 prepare/bind 与 Drizzle ORM）、R2、Queue producer、Service binding、AI、DO、Workflow、Vectorize、Hyperdrive；动态阶段与热集提升后的静态阶段各跑一遍。
- **结果**：32/32 检查通过（含 Queue consumer、Workflow 完成态、DO 存储跨 do-runtime 重启、Hyperdrive 真实 Postgres SQL、静态路径）。
- **本轮修复**：
  1. 静态/动态 R2 `writeHttpMetadata`：静态 env 的 binding 属性可能不可配置，模块加载期 patch 会静默失败；`queue-wrapper.js` 增加 `withR2Metadata(env)` 的 per-call env Proxy，保证 R2 metadata facade 在租户 isolate 执行；
  2. binding patch 逐个 try/catch，避免一个不可配置属性中断后续 binding；
  3. Hyperdrive 静态渲染改为 JSON binding（连接串是数据，不是 RPC entrypoint）；
  4. `FSBucket.ListPage` 支持任意 prefix（此前只支持目录前缀，R2 `meta.` 列表为空）；
  5. 静态平台服务 `globalOutbound = cap-egress` 且 `cap-egress` 允许 `local`（AI_URL 指向 127.0.0.1 的本地 e2e）；
  6. service binding 静态 HTTP 路径要求 cell-agent 配置 `CELLHIVE_DISPATCH_URL`（否则 503 no_dispatch）；
  7. 静态 tenant 出网列表接 `CELLHIVE_TENANT_OUTBOUND`（Hyperdrive/私有 DB 场景需要 `private`）；
  8. plangen 渲染 binding 前按名字排序，避免 Go map 随机顺序导致每次 refresh 生成不同 Plan、静态代被反复重建；
  9. queue binding 的生产者使用 **binding ID（实际队列名）** 而非 env 名（`loader.js`/`bindingSpecFor`），消费者按队列资源名投递；
  10. e2e 的 Hyperdrive 用最小 PostgreSQL v3 协议客户端（`cloudflare:sockets`）完成真实 `select 1/current_database()`。
- **边界**：① DO 已验证单节点存储跨 do-runtime 重启，未覆盖跨节点放置；② Workflow 已验证 create→complete，未覆盖长时间等待/事件；③ Vectorize 本地单节点；④ Queue consumer、并发批量、retry→DLQ 已通过；⑤ Hyperdrive 用最小协议客户端验证真实查询/并发连接，未覆盖租户驱动/连接池；⑤ Service binding 静态仍走 cell-agent HTTP（非动态 native serviceLoader）；⑥ R2 metadata 的 per-call Proxy 仅在 fetch 路径应用，queue/scheduled 路径仍依赖模块加载期 patch。
- **验证**：`internal/plangen`、`internal/bucket` 单测；完整 `make test`；binding e2e 28/28（脚本 `/tmp/ch-bench/bindings-e2e.sh`）。

## ADR-251 静态 wrapper 的 plain-fetch 入口（去掉每请求 CellHiveHost 构造）🚧

- **背景**：ADR-249 的 minimal 入口证明 wrapper 是静态性能瓶颈：完整 wrapper ~146µs/请求、~7.1k RPS，而直接 bundle ~72µs、~14k。但 minimal 会丢 D1 prepare/bind、R2 writeHttpMetadata、DO facade 与 subrequest 配额，不能作为默认。
- **决策**：
  1. `queue-wrapper.js` 新增 `export async function handleFetch(req, env, ctx)`：复用模块加载时已完成的 facade patches，执行与 `CellHiveHost.fetch` 相同的 tenant fetch 路径（trace context、request id、quota runInvocation），但**不构造 WorkerEntrypoint 实例**；
  2. staticgen 的静态入口 `main.js` 改为 `import { handleFetch }`，由 default fetch 直接调用；动态 loader 仍使用 `CellHiveHost`（service binding 的 handleQueue/handleScheduled 路径不变）；
  3. 因此完整 wrapper（含 D1/R2/DO facade 与配额）也回到接近 minimal 的性能，`CELLHIVE_STATIC_MINIMAL` 保留为 KV-only 等场景的额外优化。
- **边界**：① `handleFetch` 不处理 `x-cellhive-entrypoint`（该寻址只走动态 service binding）；② queue/scheduled/DO 行为仍由动态 wrapper 承担；③ facade patches 仍按 binding kind 在模块加载时执行。
- **验证**：直接启动 wrapper 静态代实测 c=16/64/128：RPS 9,742 / 9,602 / 12,388，CPU 0.90–1.03 cores，83–102µs/请求（此前 ~146µs / ~7.1k）；功能 e2e（`CELLHIVE_STATIC_MINIMAL=0`）21/21；完整 `make test` 通过。

## ADR-250 Tail 不挂静态快路径：有订阅时回落动态（取代 ADR-247 的静态 Tail）🚧

- **背景**：ADR-247 给静态代挂 Tail designator。实测这让每个静态请求都支付原生 Tail 事件成本（静态 ~14k → tail-on ~9k，订阅常开时更低），而 Tail 是调试态功能，不应给生产快路径持续加税。
- **决策**：
  1. plangen 不再给静态 service 挂 `tails`，也不再渲染 `cellhive-tail` service；静态代始终是 Tail-free；
  2. 构建 Plan 时读取 `/v1/internal/log-capture`：若某 worker 有活跃 tail 订阅（或 `OTLP_LOGS=all`），该 host **不进入静态集合**，由 ingress 回落动态 loader（动态路径已有 ring/Tail 实现）；订阅过期后下一轮 refresh 自动回到静态；
  3. 静态快速路径的 Tail 语义 = “想 tail 时走动态，tail 结束回静态”，而不是“静态代内联 tail”。
- **边界**：① tail 期间该 host 的 RPS 回到动态水平（~3k），只影响正在调试的 worker；② `OTLP_LOGS=all` 会让所有 host 保持动态（静态被禁用）；③ staticgen 的 Tail 能力保留为通用能力，但当前 plangen 不使用；④ Tail 订阅刷新窗口由 `CELLHIVE_PLAN_REFRESH_SEC`/路由轮询决定（默认 3–30s）。
- **验证**：`internal/plangen` 单测（capture active 时跳过、inactive 时正常渲染）；功能 e2e 21/21：订阅后 host 移回动态且动态 Tail 有新事件，过期后静态恢复；性能：无 Tail 时 ingress 静态 **12,565** / 静态直连 13,581 / 动态 2,841 RPS。

## ADR-249 静态 worker 的最小入口（auto minimal entry，实验）🚧

- **背景**：静态代统一使用 trusted wrapper（CellHiveHost + invocation + quota + facades）时，实测 `/ping` 路径约 146µs CPU/请求，单 isolate 上限 ~7k；直接把 tenant bundle 作为入口模块可到 ~72µs/请求、14k+（接近裸 workerd）。wrapper 的价值是 D1 `prepare/bind`、R2 `writeHttpMetadata`、DO namespace facade、子请求配额和队列/定时调度；fetch-only 且 binding 集合不需要这些语义时可直接运行 bundle。
- **决策**：
  1. plangen 增加 `CELLHIVE_STATIC_MINIMAL=auto|1|0`（默认 `auto`）：
     - `auto`：当 worker 的 binding kind 不含 `d1`/`r2`/`do`，且版本无 `limits.subrequests` 时，静态 service 直接使用 tenant bundle 作为入口模块（env 仍是平台 service binding stub）；
     - `1`：强制最小入口（跳过 wrapper/quota/facade，风险自负）；
     - `0`：始终使用完整 wrapper（原行为）；
  2. 其余路径（queue/scheduled/async 派发、DO facets）仍走动态 loader 的 wrapper，不受影响；
  3. 最小入口的静态 worker 仍可挂 Tail designator（原生 Tail 事件不依赖 wrapper）。
- **边界**：① 最小入口不提供 wrapper 的本地 facade（D1 prepared statement、R2 metadata 写回、DO namespace facade、KV micro-batching）；② 不执行 `limits.subrequests`（auto 因此排除有该限制的版本）；③ 强制 `1` 用于诊断/特殊场景；④ fetch 与动态派发可能在不同 isolate（无共享内存契约）。
- **验证**：`internal/plangen` 单测覆盖 auto/on/off 与 kind/limit 判定；真实 workerd 静态 bound worker e2e；diag 实测 minimal 14,162–14,295 RPS / 72µs CPU（wrapper 7,133–7,161 RPS / 146µs）；功能 e2e 18/18（含 Tail 订阅、静态回落）。

## ADR-248 静态 service binding 与子请求配额（实验）🚧

- **背景**：ADR-245 把 worker 间 service binding 排除在静态代之外；但 `bindings.js` 的 `ServiceBinding` 在未注册 `serviceLoader`（静态平台服务即如此）时会走 cell-agent 的 `/v1/service/fetch` 与 `/v1/service/run` HTTP 传输，语义可用（较慢，适合非热路径）。
- **决策**：
  1. plangen 将 `kind=service` 映射为平台 `ServiceBinding` entrypoint；静态 worker 的跨 worker 调用通过 cell-agent HTTP 传输执行，不再强制该 host 走动态；
  2. 静态 wrapper 的 `__cellhive-quota.js` 完整移植 `quotaSource`：读取版本 `limits.subrequests`，在租户 isolate 内代理 fetch/D1/DO/Workflow/R2 方法并计数，超限抛 `subrequest_limit_exceeded`；
  3. 跨 worker 调用**不走**同实例 native `serviceLoader` 路径（静态代没有该 callback），因此没有 pinned-version 的同进程直达优化；版本/租约由 cell-agent 现有 service 路由保证。
- **边界**：① service binding 的静态调用是 HTTP 路径（延迟更高）；② 不支持 `setServiceLoader` 的 RpcTarget/流式直连语义；③ quota 只覆盖 wrapper 能包装的调用；④ 配额为 isolate 级计数，与动态路径一致。
- **验证**：`internal/plangen` 单测覆盖 `service` kind 渲染为 `ServiceBinding`（不再跳过 host）、quota 模块包含 limit 与 kind 映射；真实 workerd bound worker e2e 仍通过；`go build`/`vet`/相关测试通过。

## ADR-247 静态代 Tail 采集与注册（实验，已被 ADR-250 取代）🚧

- **背景**：动态 loader 的 Tail ring 在 loader isolate；静态 generation 是独立 workerd 进程，无法复用该 ring。静态 worker 需要自己的 tail service，并让 cell-agent 能拉到事件（Tail 查询与 OTLP）。
- **决策**：
  1. staticgen `Service` 支持 `tails = [(service, entrypoint, props(json))]`，并提供 `ServiceAddr`/`TailURL` 查询当前代的 tail socket；
  2. plangen 为每个静态 Plan 追加 `cellhive-tail` service（`log-tail.js` + 一个 HTTP 入口模块，暴露 `/v1/internal/logs/events`，binding `LOG_TOKEN`），并给每个静态 worker 挂 `TenantTail` designator（props 含 namespace/worker/version）；
  3. user-runtime 的 runtimelog 注册改为**动态 URL 列表**（新增 `RegisterLoopFunc`）：在原有 runtime public/internal URL 之外追加当前代的 `TailURL(advertise)`；generation 切换后 tail socket 变化，下一次 5s 注册周期自动更新；
  4. cell-agent 按既有 runtime log pull 协议读取该 socket 并导出 OTLP / 提供 Tail 查询。
- **边界**：① 静态代 tail 总是挂载（未按订阅门控；静态代 Tail 成本固定）；② ring 在 generation isolate，代切换后旧代 ring 随进程消失；③ 需要 `CELLHIVE_LOG_REGISTER_URLS`/cellURL 可达；④ 事件不带动态 dispatch 的 tailKey 语义（fetch 场景无 queue/cron 派发）。
- **验证**：`internal/staticgen` 渲染 tails designator；`internal/plangen` 真实 workerd e2e：请求静态 bound worker 后，从 `ServiceAddr("cellhive-tail")` 查询 `/v1/internal/logs/events?ns=acme&worker=bound` 得到事件；`internal/runtimelog` 覆盖动态 URL 注册；`go build`/`vet`/相关测试通过。

## ADR-246 发布摘表与 ingress 运维端点（实验）🚧

- **背景**：静态代在版本变化时需要先停止服务旧版本；如果等新代渲染完成再切表，整个渲染窗口内 host 会继续命中旧静态服务。另需给边缘/运维提供 ingress 健康与指标。
- **决策**：
  1. staticgen 新增 `DropHosts(hosts)`：只从当前已发布的 routing table 删除这些 host，**不停止当前代**；随后 Apply 新 Plan 再切到新代/新表；被摘除 host 在新表生效前由 ingress 回落动态 loader（新 active version 立即可用）；
  2. hybrid coordinator 在重建 Plan 时比较 host→service（service 名含版本），发现版本变化先 `DropHosts(changed)` 再 `Apply`；
  3. user-runtime 新增可选 `CELLHIVE_INGRESS_ADMIN_PORT`：`/ready`（drain 时 503）与 `/metrics`（requests/dynamic/errors/static_routes），供 Traefik/监控使用；
  4. 仍以 refresh tick（默认 30s）发现版本变化；更细粒度的 deploy 事件后续接入。
- **边界**：① DropHosts 不终止旧代，旧代在后续 Apply drain 时退出；② 没有 socket 级 drain，旧代退出可能切断尚未完成的请求；③ 管理端口只读，无鉴权（部署在私网/仅运维可达）。
- **验证**：staticgen `TestDropHostsFallsBackBeforeRewrite`（摘表后旧 socket 仍存活、表为空、重新 Apply 后切新代）；hybrid 单测验证版本变化先 `DropHosts(changed)` 再 `Apply`；`go build`/`vet`/相关测试通过。

## ADR-245 静态平台 binding 渲染（实验）🚧

- **背景**：ADR-243 只支持 binding-free worker；真实 worker 常用 KV/D1/R2/Queue/AI/DO 等绑定。动态路径通过 `ctx.exports` 把平台 entrypoint stub 注入租户 env；静态 generation 没有共享 `ctx.exports`，需要 capnp service binding 等价物。
- **决策**：
  1. staticgen `Binding` 支持 `service = (name, entrypoint, props(json))`，并新增 `Networks` 与 service 的 `globalOutbound`；
  2. plangen 对有平台 binding 的 worker 生成：
     - `cellhive-platform` service（bindings.js/facades.js/rpc-codec.js），bindings=`CELL_URL`/`CELL_TOKEN`/`PLATFORM`(network `cap-egress`)/AI 配置；
     - 租户 service 的 binding：`service=(cellhive-platform, entrypoint=<kind 映射>, props=<cell-agent spec JSON>)`，token 已由 cell-agent 签好；
     - 入口模块 `main.js` 委托 `CellHiveHost`（wrapper），wrapper 前缀包含 kind 列表；模块含 tenant bundle、facades、rpc-codec、quota（当前为 no-op）、invocation（与 lifecycle.js 一致）；
     - networks `public-network`/`cap-egress`，tenant/plat 的 `globalOutbound = public-network`；
  3. kind→entrypoint：kv→KV、d1→D1Database、r2→R2Bucket、queue→QueueProducer、ai→AI、do→DurableObjectNamespace、workflow→WorkflowBinding、vectorize→Vectorize、hyperdrive→Hyperdrive、assets→Assets；`service` binding 暂不支持（需要动态 service loader），对应 host 保持动态。
- **边界**：① service binding 仍走动态；② `__cellhive-quota.js` 为 no-op（子请求配额未在静态代执行）；③ Tail/OTLP 未挂到静态代；④ 每代一个 workerd 承载所有静态 worker；⑤ assets/path 路由不处理。
- **验证**：`internal/staticgen` 服务 binding/network 渲染单测；`internal/plangen` 单测覆盖 bound worker 的 plat service、wrapper 模块、props/entrypoint、globalOutbound；真实 workerd 集成：带 KV binding 的静态 worker 启动后 `env.KV` 存在并返回正确响应（`TestBoundWorkerRunsAsStaticGeneration`）。

## ADR-244 每 pod 热集自动接线（实验）🚧

- **背景**：ADR-241 定义了热集策略，ADR-242/243 提供了渲染与 Plan builder；需要把“ingress 计数 → 热集 → Plan → 静态代”串起来，且不依赖跨 pod 协调。
- **决策**：
  1. ingress 记录 normalized host 累计计数；`internal/hybrid` 负责“本次快照 - 上次快照”的增量入桶、按窗口聚合并调用 `hotset.Select`；
  2. 每个热集评估周期（默认 60s）只在 `Render=true` 时重新构建该 pod 的静态集合；
  3. 额外每 `CELLHIVE_PLAN_REFRESH_SEC`（默认 30s）用当前静态集合重建 Plan，**Plan 变化才切代**，以此覆盖 deploy/升级；不做“先摘表”事件路径（版本切换窗口内静态入口失败由 ingress 回落动态兜底）；
  4. 静态集合清空时发布空表并 drain 静态代（ingress 全部回落动态）；
  5. 全流程本地：计数、策略、Plan、代际都在本 pod，无跨节点表同步。
- **边界**：① 部署到静态生效最坏约 30s（refresh tick），期间可能短暂继续旧版本静态服务；② Tail/OTLP 未挂到静态代；③ 有 binding/assets/path 的 host 被 plangen 跳过，保持动态；④ 计数为进程内累计，重启后窗口重新累积。
- **验证**：`internal/hybrid` 单测（窗口聚合/容忍不渲染/dominant 替换/refresh 去重/窗口过期发布空表）、`internal/hotset`、`internal/ingress`（HostSnapshot）、`internal/staticgen`（空 Plan drain）均通过。

## ADR-243 静态 Plan builder（binding-free 子集，实验）🚧

- **背景**：ADR-242 的 staticgen 只接受渲染好的 Plan；从 cell-agent 投影/bundle/env 生成 Plan 是静态化的最后一块。完整渲染需要平台 binding facade 与 secret/props 映射；先落地无平台 binding 的 worker（direct-fetch 形态：bundle 直接作为 static worker 模块，env 只有 vars/secrets）。
- **决策**：
  1. 新增 `internal/plangen`：对每个 host 拉 `/v1/control/host`，要求单一非 path 路由、无 assets；再拉 `/v1/internal/worker/bindings`，仅当 `bindings` 为空时生成 static service；
  2. service 模块 = 该版本 bundle 源码；bindings = vars+secrets 的 text 排序注入；compat date/flags 沿用版本；
  3. 同一 `ns/worker/version` 去重为一个 service，多 host 共用；不支持 path 前缀/多路由/assets 的 host，保持动态；
  4. user-runtime 通过 `CELLHIVE_STATIC_HOSTS`（逗号分隔）每 30s 重建 Plan，变化才 apply（新代 + 切表 + drain）；`CELLHIVE_INGRESS_TABLE` 为发布目标。
- **边界**：① 有 bindings（KV/D1/R2/Queue/DO/AI/service/hyperdrive 等）的 worker 暂不静态化，走动态；② assets、path-mounted route 不处理；③ Tail/OTLP 采集在静态代里尚未挂载；④ 30s 轮询而非部署事件，版本切换窗口内靠 ingress 静态失败回落动态兜底；⑤ 相对路径 strip/mount 语义未实现。
- **验证**：`internal/plangen` 单测（可选 host/跳过 bindings/assets/path/多路由/unknown、同一版本去重、vars 排序、bundle/compat 透传）；`internal/staticgen` 真实 workerd gen1→gen2 切代表/热重载已覆盖。

## ADR-242 静态 generation 渲染与切换（实验）🚧

- **背景**：ADR-240 的 ingress 需要一张 host→静态 socket 的路由表；静态 service 必须由平台渲染，并随热集/版本变化按代切换。Go 侧只做“渲染 + 进程代际 + 发布表”，不把渲染细节塞进入口。
- **决策**：
  1. 新增 `internal/staticgen`：输入 JSON `Plan`（services/modules/bindings/sockets/routes），输出一个 workerd 静态 config 目录；模块支持内联 `source` 或文件；
  2. 每代分配独立 loopback 端口段（`CELLHIVE_STATIC_PORT_BASE`，默认 19000），避免新旧代抢同一端口；
  3. 启动新代 workerd → 等待所有 socket ready → **原子写** ingress 路由表（tmp+rename，带 `version`）→ 再 drain 旧代（SIGINT + grace + kill）；
  4. 失败回滚：新代未 ready/表写失败则杀掉新代，旧代与旧表继续服务；
  5. user-runtime 通过 `CELLHIVE_STATIC_PLAN`（JSON 路径）启用；文件变化自动重新 Apply；`CELLHIVE_INGRESS_TABLE` 是发布目标。
- **边界**：① 本层只接受已渲染好的 Plan；从 cell-agent 的 bundle/env/bindings 生成 Plan（含 tenant wrapper/facades、secret、platform binding）是下一步；② 热集策略（ADR-241）尚未接到这里（目前由外部写入 Plan）；③ 旧代 drain 依赖 workerd 对 SIGINT/SIGTERM 的响应，在途请求的 socket 级 drain 仍待补；④ 一个进程承载整代静态 worker，重启影响该代全部 worker。
- **验证**：`internal/staticgen` 单测含真实 workerd 集成：gen1 Apply → 表指向新端口并返回预期响应 → gen2 Apply → 表切到另一端口、旧代在 grace 内退出；Plan 文件变化自动重载；渲染快照/非法 Plan/端口分配检查。

## ADR-241 每 pod 本地热集：滞回选择与发布渲染（设计）🚧

- **背景**：静态 workerd service 要按 worker 渲染、按 host 路由；多副本下若共享一张全局表会引入跨节点同步。每个 user-runtime 副本都有动态 loader 兜底，因此静态化可以退化为**每 pod 本地优化**：A/B 副本各自按自己观察到的流量选择静态集合，互不协调。
- **决策**：
  1. 入口 = 每 pod 的 Go ingress（ADR-240），静态集合只是该 pod 的本地路由表；未命中的 host 走本 pod 动态 loader；
  2. 热集由 `internal/hotset` 选择：5 分钟窗口、按请求率排序、最低 QPS 门槛、deploy 后稳定期（默认 5m）内不静态化；
  3. **滞回**：集合大小一致且成员重叠 ≥ `K - max(1,10%K)` 时视为噪声不切换；替换必须 challenger ≥ `ReplaceFactor`(默认 2)×incumbent，且每轮最多替换 `max(1,10%K)` 个；
  4. **节奏**：每 60s 只评估；实际渲染最小间隔 5m；部署/回滚事件优先但 debounce 5–10s 合并；
  5. **发布路径**：active version 变化的 host 先从路由表摘除 → 请求走动态 loader（新版本立即可用）→ 批量渲染新代 workerd config → ready 后原子切表 → 旧代 drain；渲染失败保留旧表/旧代，不阻塞 deploy；
  6. 不跨 pod 同步表，不要求全局 hotness 一致。
- **边界**：① 静态命中率取决于流量分布与本地收敛，需指标；② 版本 skew 与现有动态 route cache 语义一致（最终一致）；③ 渲染器/代际管理仍未实现（本 ADR 只定策略）；④ 每 pod 内存 × 副本数是静态化的固有成本。
- **验证（已完成部分）**：`internal/ingress` 单测（路由/回落/热加载/splice/升级）与 `internal/hotset` 单测（top-K、容忍、dominant swap、swap ratio、deploy 稳定期、关闭）。

## ADR-240 可选 Go ingress：Host 路由 + 字节 splice + 动静态混合（实验）🚧

- **背景**：动态 loader 每请求跨 isolate（JSRPC）约 +200µs，单实例 ~3k RPS；静态 workerd service 原型 10–13k。但 Traefik 是运维静态配置（ADR-132 平台不下发边缘配置），无法跟随每 worker 一个 loopback socket 的动态端口。实测纯 Go 反向代理（`httputil.ReverseProxy`）会掉 20%+，调优/手写后接近直连，而“只读请求头再字节 splice”的 L1 代理额外成本最低（~0.8 core/9k RPS，RPS 接近直连）。
- **决策**：
  1. 新增 `internal/ingress`：Traefik 仍静态转发到**一个** ingress 端口；ingress 按 Host 查路由表，命中静态后端则把连接 splice 到该 worker 的 loopback workerd socket，否则回落动态 loader；
  2. 路由表是 JSON 契约（`{"routes":{"host":"127.0.0.1:19001"},"default":"127.0.0.1:8081","version":"..."}`），由后续静态渲染器生成，支持文件热加载（tmp+rename 原子替换）；
  3. HTTP/1.1 只解析请求头，之后双向字节 splice（keep-alive/SSE/流式/WebSocket 101 原样通过）；**连接按首个请求的 Host 固定**；
  4. user-runtime 通过 `CELLHIVE_INGRESS_PORT`（0=关闭）、`CELLHIVE_INGRESS_TABLE`、`CELLHIVE_INGRESS_UPSTREAM` 可选启用；Traefik 只需把公网 host 指到 ingress 端口。
- **边界**：① 仅 HTTP/1.1（Traefik→ingress 默认即 HTTP/1.1；TLS 仍在 Traefik）；② 同一连接上 Host 变化不会重路由（新连接才能换后端）；③ 原始客户端 IP 暂未透传；④ 静态渲染器（把热 worker 写入 workerd config + 路由表 + 代际切换）仍是后续工作，本 ADR 只落地入口与路由契约；⑤ 实验特性，默认关闭。
- **验证**：`internal/ingress` 单测覆盖静态路由/动态回退/请求体与 Host 透传/keep-alive/101 升级/连接固定/表热加载/非法表/超大请求头；原型 splice 对比直连 RPS 在噪声范围内（见 `docs/archive/bench/static-hosting-prototype-2026-10-20.md` 与后续记录）。

## ADR-239 调用记录改为节点级全局开关，移除版本级 log_policy（2026-10-20）

- **背景**：ADR-238 删除了版本级 `log_policy.console`，但 `log_policy.invocation` 仍把“是否写 Queue/Cron/Workflow 调用记录”绑定在 worker 版本上。调用记录是平台级可观测能力（本地 SQLite + `GET /v1/control/invocations` + OTLP），不应由单个 worker 的部署元数据控制，且目前节点侧的 `CH_INVOCATION_LOGS` 在 `cmd/user-runtime` 里硬编码为 true，没有真正可用的全局开关。
- **2026-11-20 修订（下线持久表）**：Queue/Cron/Workflow 与 HTTP fetch 的调用记录**不再写** `__invocations__` cell，`GET /v1/control/invocations`、`POST /v1/internal/invocations` 与 `internal/invocation` 包一并删除。有日志卷轴时完成记录先进卷轴，再由 runtime 编成 OTLP；没有卷轴才由 user-runtime 直接 POST。只在尝试结束时发一条 `cellhive.invocation=true`，没有 running 行。console 不进 Queue/Cron/Workflow 完成记录，只跟 Tail。未配 `CELLHIVE_OTLP_ENDPOINT` 则卷轴只留在本地，可丢。`CELLHIVE_INVOCATION_LOGS` 同时控制这四类导出。字段见 `docs/operations.md`「OTLP 日志格式」。
- **决策**：
  1. 删除 `log_policy` 版本元数据（`LogPolicy` 类型、`Version.LogPolicy`、`DeploySpec.LogPolicy`、部署 API/Cloudflare 元数据字段）；旧版本 JSON 里的 `log_policy` 被忽略，versions 表保留 `log_policy` 列以兼容旧库但不再读写。
  2. 调用记录改为**节点级**开关：`CELLHIVE_INVOCATION_LOGS=on|off`（默认 `on`），渲染为 `CH_INVOCATION_LOGS`；关闭时不导出 Queue/Cron/Workflow 完成记录和 HTTP fetch 摘要，handler 执行与 Queue ack/retry 不变。
  3. Native Tail 采集仍由 ADR-238 的订阅驱动（`CH_LOG_CAPTURE` + 实时订阅），不引入新的版本级开关。
- **边界**：① 不再支持按 worker 关闭调用记录（只保留节点级与未来的全局配置）；② 旧版本记录不迁移；③ 已经写进桶里的 `__invocations__` cell 不删除，只是不再写入；④ `CELLHIVE_OTLP_LOGS` 只控制 cell-agent 从 Tail ring 补导出，不控制完成记录和 fetch 摘要。那两条看 `CELLHIVE_INVOCATION_LOGS` 与 `CELLHIVE_OTLP_ENDPOINT`。
- **验证**：2026-10-20 删除字段后的 `make build` / `make js-test` 记录仍有效。2026-11-20 起持久表断言已删除，替代为 `workerd/user-runtime/invocation-otlp.test.mjs` 与 `TestWorkflowStepsStubIsScoped` 的完成记录 OTLP 断言。不要再跑已删除的 `TestQueueCronInvocationLogsAreDurableAndIsolated`。

## ADR-238 user-runtime 按订阅动态挂载原生 Tail（2026-10-20）

- **背景**：ADR-236 的本地 ring 只去掉了逐调用 HTTP 投递和查询时转换；worker 加载时是否挂 `tails` 仍只看节点 `CH_LOG_CAPTURE`，与“现在是否有人在看”无关。实测无订阅时每次调用仍支付原生 Tail 事件投递约 30µs + ring 记账约 20µs：动态 loader 路径 2.7–2.8k（关掉后 3.4–3.5k），静态托管 7.9–8.3k（关掉后 13k）。
- **决策**：
  1. cell-agent 新增内部端点 `GET /v1/internal/log-capture`，返回 `{mode: telemetry.LogsMode(), workers: 活跃订阅 (ns/worker)}`；订阅态复用 ADR-172/173 的 `telemetry.Subscribe` + peer fan-out。
  2. user-runtime 的 `loader.js` / `internal.js` 与 do-runtime 的 `host.js` 每约 1s 轮询该端点；低频 dispatch 在加载前强制刷新。原生 Tail 的挂载条件改为：`CH_LOG_CAPTURE !== "0"` &&（`mode === "all"` 或该 worker 在活跃订阅集合中）。端点不可用/404 时保持旧行为（全挂），保证兼容与故障安全。
  3. 由于 workerd 的 `tails` 只在 worker 加载时固定：fetch 路径维护 **tail / no-tail 两个 resident 变体**并复用现有 retirement 切换；internal dispatch 的 loader id 增加变体后缀；DO facet 只在冷启动时按当前状态选择，**不强行 abort 已驻留 facet**。
- **版本级 console 策略移除（2026-10-20 产品决策）**：`log_policy.console` 已删除；旧版本 JSON 里的 `console` 字段被忽略。采集不再有“某版本永久拒绝被观测”的语义，只由节点硬上限 + 实时订阅决定；`log_policy` 整体移除；Queue/Cron/Workflow 完成记录和 HTTP fetch 摘要由节点级 `CELLHIVE_INVOCATION_LOGS` 控制（ADR-239，2026-11-20 起不再写 cell）。
- **边界**：① 停止延迟由订阅 TTL 决定——Wrangler tail 每 500ms 续期 60s，关闭后最多约 60s 停止采集（后续可用短 TTL capture 订阅收紧）；② 跨节点依赖现有 fan-out（25s 节流），跨节点启动延迟相应放宽；③ `OTLP_LOGS=all` 仍要求全量采集；④ 静态托管需在渲染期使用同一判定（或混合路由），不在本 ADR 内实现。
- **验证**：`TestLogCaptureEndpoint`、`TestUserRuntimeDynamicTailGate`（真实 workerd：无订阅→0 Tail 事件；订阅→捕获；过期→停止并切回 no-tail 变体）；`make js-test` 与 `internal/server`、`internal/telemetry` 包测试通过。本机 e2e（单 cell-agent + 单动态 user-runtime，`wrk -t4 -c64 -d15s`，load≈2.5–3.8）：无订阅 **3,060/3,215 RPS**，订阅后 **2,586 RPS（p99 1.76s）**，订阅过期后 **3,038 RPS**；端点实时反映 workers 变化，切换期间无 5xx。

## ADR-237 user-runtime 小响应缓冲降低响应流生命周期开销（2026-10-20）

- **背景**：公共 fetch 的租户响应必须由子 wrapper 追踪 body 的 EOF/cancel/error，否则版本退休可能中断仍在流的响应（ADR-195）。`Lifetime.response` 把每个响应包成 JS `ReadableStream`；真实 workerd 同会话 A/B 显示该包装约占单核 CPU 的 25%–30%（`/ping`、c=64，2,250→3,100 RPS）。小响应（JSON/text）在 API 场景占多数，却为生命周期保护支付同样的每 chunk JS 流成本。
- **决策**：`Lifetime.response` 对 `application/json`、`*+json`、`text/plain` 做有界预读：最多 128KiB 或读到 EOF；读完的响应以内存 body 返回（不再经过 JS 流），可立即释放生命周期引用；超过上限、chunk 不是字节或其它 content-type（SSE、octet-stream 等）仍走原有逐 chunk 包装，语义不变。预读在子 isolate 内完成，loader 不做第二层包装。
- **边界**：这是延迟/吞吐权衡。`text/plain` 流式响应的首字节会推迟到 128KiB 或 EOF；需要逐块可见的流应使用 `text/event-stream`（不受影响）或其它 content-type。缓冲上限按响应计，64 并发最坏约 8MiB。
- **验证**：本机 e2e（`wrk -t4 -c64 -d25s`、Host 路由、每轮重启预热、A/B 交替并含反向顺序）`/ping` 中位 1,944→2,341 RPS（+20%，5/5 轮更快），p50 4.7→3.4ms；`/json` +8%；`text/event-stream` 仍逐块返回，256KiB `text/plain` 超限后回退为受跟踪流，204/500/content-type 不变；`lifecycle.test.mjs` 9 项与 `make js-test`（含 real workerd userruntime/doruntime 集成测试）通过。p99 1s 级尖峰为改动前既有现象，未宣称消除。

## ADR-236 user-runtime Tail 事件有界合批（2026-10-20）

stock workerd 的原生 Tail 每次调用都会产生事件，即使租户没有 console 输出。可信 Tail host 只把原生事件放入所在 workerd service 的本地内存 ring，不逐调用向 cell-agent 发 HTTP；完整 CF 事件在查询时转换。ring 按 `(namespace,worker)` 最多保留 1000 条及 1MiB，最多保留 200 个 worker；超大单条事件跳过。受 log-role token 保护的 `/v1/internal/logs/events` 按游标查询，每页最多 128 条及约 512KiB。user-runtime 的 public/internal service 和 do-runtime 各有独立 ring；supervisor 定期向所有 cell-agent 登记各实例的直接地址，cell-agent 在 CLI/Wrangler Tail 活跃时按来源和会话游标拉取；Wrangler 跨 agent 聚合按 runtime 会话与序号去重。`OTLP_LOGS=all` 时 agent 后台拉取全部来源，`tail` 模式按有效订阅拉取；同一日志只由首个配置的 cell-agent 导出，以免多节点重复。关闭或重启 runtime 时未被拉取的事件可能丢失；ring 溢出、来源短暂失联和故障切换也维持 best-effort 语义。轻量本地入队仍占用 workerd JS 线程；本方案只移除逐调用网络投递和完整事件转换，不声称消除 Tail 的全部 CPU 成本。

## ADR-235 KV/Queue 资源栅栏请求准入去重（2026-10-20）

资源删除的即时拒绝与本地 incarnation marker 仍按 ADR-205 执行；不得以短 TTL 缓存代替权威桶点查。常态数据请求先点查一次完整 fence 快照，在本地 marker 已匹配时只做本地比较；仅当 marker 需要改变时，在世代锁内重新点查权威 generation，防止旧快照回滚新一代文件。获得本地请求 gate 后再次点查 fence，若删除或世代变化则拒绝并释放 gate。这样常态请求是两次可并发的点查，不再在单 cell 的世代锁内等待对象存储；删除/重建仍须通过请求准入和捕获写入栅栏验证。跨节点转发在目标节点重新准入，不信任转发节点的快照。

本项只减少同一请求的重复权威查询及锁内 I/O，不宣称 Worker HTTP 吞吐等同于直连 `kvbench`，也不弱化 MinIO 等对象存储的条件删除启动检查。

## ADR-234 R2 从启用后记录估算用量（2026-10-19）

R2 每个虚拟 bucket 在 `r2usage/` 保留独立的估算总数与按对象键哈希定位的已跟踪大小。只在最终对象的 `put`、`delete`、multipart `complete` 成功后更新；part/staging 不计入正式对象。未发生后续变更的既有对象不回填、不计入；首次覆盖旧对象按新对象计入，删除未跟踪对象不扣数。对象标记与总数通过点查、条件创建和 CAS 写入，热路径禁止 List；前台对象操作成功后，用量记录失败不得将成功伪装为失败，记录错误供运维排查，因此估算值可因故障或并发产生偏差，不用于计费、配额或持久性判断。

`GET /v1/r2/stats` 默认返回持久估算的 `objects`/`bytes`、`estimated:true`、`baseline:"from_first_tracked_write"`，不扫描桶。`?scan=1`（或指定 `prefix`/`limit`）保留原有有界 List 诊断语义及 `truncated`/`cursor`。用量账本使用保留前缀 `r2usage/`（R2 属主，`objectstore.NewOwned`）；不得把用户对象或 metadata sidecar 与账本混放。重新计量旧对象、定期全量校准及计费级原子记账不在本项范围。

## ADR-233 Queue 生产者上下文按消息持久化，消费批次用 OTel links 关联（2026-10-19）

一个 Queue 批次可能包含来自不同请求、不同 trace 的消息，不能把整个消费调用指定为其中一个生产者的子 span。入队时从可信绑定调用的当前请求上下文读取 `x-request-id` 和 W3C `traceparent`，随每条消息持久化；批量入队、重试、DLQ 转移保留各自原始上下文，同一幂等键返回原消息及其原上下文。每次消费尝试继续生成独立 `invocation_id=request_id` 和 traceparent；调用记录保存按消息 ID 对应的生产者 links，OTLP 调用日志带可查询的 links 属性，user-runtime 在消费尝试结束时导出根 span `queue.consume`，与本次调用日志使用相同的 trace ID 和 span ID。runtime spool 和内部 span 接口都保留标准 OTel links，逐条指向有效的生产者 span context。未带合法 traceparent 的消息不产生 trace link；跨消息批次不臆造单一父调用。外部 Queue API 的请求头可提供自己的上下文，租户的 CF 形状 Queue binding 不暴露平台密钥或额外参数。

## ADR-232 捕获快照失败须拒绝写入，失败实例须重新建立证明（2026-10-19）

权威 cell 的首次捕获快照是后续 LTX 链的恢复基线。快照提交失败时，`cellcapture.Ensure` 必须返回错误，不得启动以未证明的本地 txid 为基线的捕获循环。运行中的捕获若因提交失败终止，下一次 `Ensure` 不得复用已停止的实例；启用 `AutoSnapshot` 的生产路径重新创建实例并提交当前完整快照后才能继续写入和给出持久确认。未启用快照的测试/特殊配置须保持失败关闭，避免跳过失败的 LTX 尾部。重新建链可能把先前本地已提交但未获确认的写入一并持久化；调用方仍须通过幂等键和版本读回对账，不得把前一次错误当作确定回滚。真实 COS 持久确认失败及跨 AZ 恢复仍须独立验收。

## ADR-231 发布前资源读取失败不得伪装为资源未注册（2026-10-19）

`cell-agent` 被强杀后，`/readyz` 可先于 control cell 的认领和恢复变为就绪。CLI 的 `registeredResources` 曾忽略资源列表 HTTP/JSON 错误，拿空集合做 Wrangler 兼容检查，误报 KV、Queue、Workflow 均未注册。发布前读取失败现在明确返回错误，只有成功读到的资源列表才用于本地检查；服务端仍独立做权威检查。运行时基线在强杀恢复后等待资源读回，再发布 v4，不把监听器就绪当成控制状态已恢复。现有资源保持原样，故障期间不得自动创建替代资源。

## ADR-230 Queue/Cron Tail 载荷由可信派发包装层补齐（2026-10-19）

stock workerd 对动态 RPC entrypoint 只报告 `rpcMethod`。Queue/Cron 派发包装层在调用租户处理器前，把实际 `queue`、批次大小或 `cron`、计划时间写为一次调用的内部诊断 console 记录；每个已加载 Worker 的包装模块与 Tail props 共享随机密钥，租户 env 不含密钥。Tail 仅在对应 `rpcMethod` 的同一原生 Trace 中接受密钥匹配的首条内部记录，并从公开日志移除；无可信记录时保留 `{rpcMethod}`，不推测载荷。由此保持 workerd 原生 outcome、异常和普通日志，同时在 TailItem 中提供 CF 形状的 `event.queue` / `event.cron`。密钥按加载实例生成，不跨版本复用；仅日志捕获开启时产生内部记录。stock workerd 仍会把这条诊断记录写到进程 stdout/stderr，每次 Queue/Cron 调用增加一条底层日志，需按实际异步调用量评估容器日志成本。验收须由原版 Wrangler 和原始 WebSocket 分别读取实际 Queue/Cron 载荷，验证并发调用互不串值、租户伪造记录不能污染事件。

## ADR-229 control 接管与读取不得沿用旧节点本地 SQLite（2026-10-19）

隔离双节点故障验收：A 发布的 v4–v6 在 A 停止前由 B 读回；A 停止后 B 接管 control owner，却从自己的旧 SQLite 只返回 v1–v3。`ResourceCleanupPass` 会在 owner 过期后直接 `Claim`，但未丢弃非 owner 时打开的旧本地副本；普通 `forwardRead` 对过期 owner 也会退回本地读。接管前必须恢复旧 session 已确认但未落桶的尾部，丢弃外节点遗留的本地 control 副本，再从权威链打开；读取过期/unowned scope 需认领并完成恢复后才读，不准直接使用本地副本。接管后核对发布版本集合、active 指针和 Cron fired 状态。清理本地副本须发生在 `BeginRequest` 之前，否则 `Store.Forget` 会等待当前请求自身，导致 Workflow 创建自锁。隔离双节点 E2E 已验证接管前后的版本集合无缺失；生产 COS 与跨 AZ 故障仍须独立验收。

## ADR-228 user-runtime 版本配置必须从 control owner 读取（2026-10-19）

原版 Wrangler 从非 owner 节点发布新版本后，user-runtime 通过另一节点的 `/v1/internal/worker/bindings?version=N` 查询版本环境。该端点若直接读取接入节点的旧 control SQLite，查不到 N 时不伪造版本环境；调用记录由节点级开关决定（ADR-239），Tail 采集由订阅态决定（ADR-238），均不再读版本策略。此端点按 control scope 先转发到当前 owner，再读取不可变版本及 Secret；owner 不可达时返回错误，不把本地旧版本当作授权或日志策略。双节点回归和真实 Wrangler 发布后异步 Tail/调用记录是验收门禁。

## ADR-227 Wrangler 重部署保留异步触发配置（2026-10-19）

真实双节点验收发现：同一 `wrangler.jsonc` 第二次 deploy 的 multipart 元数据未带 `triggers.crons`，compat 上传却把空切片当作显式删除，生成不带 Cron 的新 active 版本；Queue consumer 也在上传版本中短暂消失，后续 Wrangler 的 consumer API 才重新添加。按 API 语义，上传代码省略触发配置时继承当前 active 版本的 Cron 与 Queue consumer；显式提供 `triggers.crons: []` 才清除 Cron。专用 schedules PUT 与 Queue consumer API 负责显式变更，须经 control owner 转发并等待捕获证明。验收要核对原版 Wrangler 重部署后的 active 版本、随后每分钟的 Cron 调用、旧 owner 崩溃后的版本与 fired 恢复；不得只看发布 HTTP 200。

## ADR-226 Cron/timer 后台写入遵守 cell owner 与捕获门禁（2026-10-19）

真实双 cell-agent 验收发现：同一 Cron UTC slot 在无故障时有两个 `success` invocation，`logical_id` 相同、相隔约 0.85 秒。根因是 Cron Scheduler 与本地 Timer Runner 直接打开各自节点的 SQLite 副本，未先判定 cell owner，也未让 timer upsert/fired 写入等待捕获证明。`token` 只能在同一权威 SQLite 内去重，无法让两个本地副本互斥。

- Scheduler 对 `__cron__` 与 Workflow schedule 的所属 cell 先点查/认领 owner；活跃 peer 持有时跳过。只有本节点当前 session 可物化 slot，写入走捕获证明。认领过期 owner 前丢弃外节点遗留的本地副本并从权威链恢复。
- 本地 Timer Runner 每次派发前确认 scope 仍属于本节点当前 session，成功派发后的 fired/retry 记账走捕获证明。单 fleet waker 接管 dead scope 后使用同一 owner 与捕获门禁。Timer Runner 不直接派发 peer 的本地副本。
- 保留至少一次边界：业务 handler 成功后、fired 持久确认前进程崩溃仍可按同一 occurrence 重投；业务外部副作用须幂等。不能把无故障双节点重复派发归入这一允许边界。
- 验收要覆盖同 slot 双节点竞争、owner 停止后的分钟窗口、新 owner 从权威链恢复、fired 持久读回和旧 owner 返回后的不重发。对象存储只用点查/条件写，不在热路径 List。

## ADR-225 原版 Wrangler 的异步 Tail 和 WebSocket 心跳（2026-10-19）

当前异步处理经 stock workerd 的动态 RPC entrypoint 执行，因此原生 Tail 的 `event` 是 `{rpcMethod:"handleQueue"}` / `{rpcMethod:"handleScheduled"}`，不含原生 Queue 名或 Cron 表达式。`event_type` 可由可信 entrypoint 名稳定映射为 `queue` / `scheduled`，Queue/Cron 载荷补齐见 ADR-230。Wrangler 4.133.0 在 Tail 握手后明确发送 `mask:false` 的 debug 帧，标准 Gorilla reader 会拒绝 `bad MASK`；故识别 `wrangler/*` 且 `trace-v1` 的连接为只写，并定期发送合法的、载荷为 `wrangler tail ping` 的 Pong 以回应其固定心跳。其他 WebSocket 客户端仍使用标准 reader/control-frame 路径。Wrangler 的十秒心跳如无 Pong 会断线重连并重复回放有界 ring。

## ADR-224 Workflow 每次运行尝试的关联记录（2026-10-19）

Workflow 实例 ID 是业务身份；每次领取运行 lease（首次、sleep/event 唤醒、故障恢复）产生新的 `invocation_id`、`request_id` 和 W3C traceparent，完成时随 OTLP 日志导出（2026-11-20 起不再写入调用记录 cell，也不导出 running）。WorkflowBridgeTarget 的 step 回调沿用该 traceparent。一次尝试的 `logical_id` 固定关联 namespace、worker、workflow 名和实例 ID，重跑保留业务身份但不复用 trace。导出由节点级 `CELLHIVE_INVOCATION_LOGS` 控制（ADR-239）。stock workerd 的 Workflow 原生 Tail 是 RPC 事件，没有 HTTP 请求头，TailItem 不伪造 requestId；关联查询以完成时的 OTLP 日志为准。创建请求的 HTTP trace 不自动成为异步尝试的父级，除非后续给 Workflow cell 增加持久父链协议。

## ADR-223 Queue/Cron 异步尝试关联（2026-10-19）

Queue 每次领取批次、Cron 每次 timer 派发都生成新的 `invocation_id` 和 W3C traceparent；`request_id` 默认等于该尝试的 `invocation_id`。二者随 user-runtime 派发进入租户 handler 与其 binding 调用，并在完成后写入 OTLP 调用日志（2026-11-20 起不再写调用记录 cell）。重试保留业务 `logical_id`，但有新的尝试 ID 与 trace，避免把两次执行合并成一次。外部入站 HTTP 的 request ID 和 traceparent 不自动冒充后台尝试的 ID；Queue 生产者上下文的持久关联由 ADR-233 补齐，消息行仍保存生产者 request/trace。stock workerd 原生 Queue/Cron Tail 事件没有 HTTP request headers，公共 Tail 不能凭空声称包含该尝试的 `requestId`；异步尝试的关联查询面是完成时的 OTLP 日志。

## ADR-222 OTLP 日志关联 ID 的后端检索（2026-10-19）

stock workerd 的 Tail 事件已含 `traceparent`，`TenantTail` 将它作为内部字段上报；接收端必须解码保留，不能因为公共 TailItem 的 JSON 不展示该字段而丢失。OTLP LogRecord 保留原生 trace_id/span_id。cell-agent 导出在有效 ID 时再写字符串属性 `cellhive.trace_id` / `cellhive.span_id`，供不索引 LogRecord 顶层 trace 字段的后端查询。2026-11-20 起 runtime 日志卷轴和 user-runtime 直接 POST 只填 LogRecord 的 trace_id/span_id，不复制这两个属性。公共 Wrangler Tail 消息不新增顶层 `traceparent`。不得从 request ID 推导 trace ID，也不得为空或无效 traceparent 制造虚假的关联。OpenObserve 实测以 `cellhive_trace_id` 查询到与 trace pipeline 同一 ID，验证端到端关联。

## ADR-221 Wrangler 上传跨节点控制写入（2026-10-19）

Wrangler 上传先将 bundle 写入共享对象存储，再通过原生 `/v1/control/app`、`/v1/control/resource`、`/v1/control/deploy` 内部请求完成 namespace、Workflow 预留和版本发布。每个控制请求使用原生路径和 JSON body，由现有 owner 转发、捕获与 fsync 门禁处理；不能复用 Cloudflare 上传 URL 转发至内部端口，也不能在接入节点直接修改本地控制 SQLite。上传成功后从 control owner 的发布事件和 active 指针读回对账。跨节点原版 Wrangler 发布及 Tail 分别作为验收门禁。

## ADR-220 发布重试与回滚幂等（2026-10-19）

`Deploy` 的幂等键同时保存不可变部署参数的 SHA-256 指纹；同键同参数返回原版本，同键异参数拒绝，防止发布客户端在未知结果重试时静默接受别的内容。升级前无指纹的旧记录按旧行为读回。`Promote` 指向已 active 的版本是无操作，不重复写部署事件或交换 previous。`Rollback` 的无键形式保留旧的“切换到 previous”语义；自动重试必须传 `idempotency_key`，第一次在控制 cell 事务内保存 resulting active/previous，后续同键直接读回原结果，不再次切换。调用方在未知结果后用相同键重试，再读 `deployments` 与 active 指针核对；不能把新键的再次 rollback 当作同一操作。删除 Worker 时清理其幂等记录。

## ADR-219 HTTP 请求关联 ID（2026-10-19）

user-runtime 入口保留客户端提供的 `x-request-id`；缺失时为当前 HTTP 调用生成 UUID 并转发给租户 Worker。stock workerd Tail 事件读取实际传给租户的 Request headers，因此同一 `requestId` 可出现在 TailItem 与可选 OTLP logs 中。此规则只覆盖 HTTP fetch；Queue/Cron/Workflow 的异步关联规则还需单独定义和验证，不把 HTTP 入站 ID 假称为所有后台尝试的 ID。

## ADR-218 多节点 Wrangler Tail 读取（2026-10-19）

Wrangler 的单条 WebSocket 订阅由接入的 cell-agent 同时读取本机及 lease 发现的其他活跃 cell-agent 的有界 Tail 事件 ring。内部读取端点只对 peer 角色开放，按 namespace/worker 点查、按节点 session + ring seq 维护游标；节点重启 session 变化后从新 ring 的起点读取。每次请求与返回量有界，peer 暂时不可达时保留其游标并重试；ring 被挤出或节点长期不可达仍是实时 Tail 的 best-effort 边界。lease 发现使用已有缓存，不在每条事件上 List 桶。WebSocket 只输出 CF TailItem，内部 seq/session 不暴露给 Wrangler。跨节点事件没有全局严格顺序。

## ADR-217 按 Worker 版本控制日志采集（2026-10-19）

日志策略不再随版本保存（`log_policy` 于 2026-10-20 整体移除，ADR-238/239）：Queue/Cron/Workflow 完成记录和 HTTP fetch 摘要由节点 `CELLHIVE_INVOCATION_LOGS=on|off`（默认 on，渲染为 `CH_INVOCATION_LOGS`）控制，2026-11-20 起只导出 OTLP、不写 cell；Tail/console 采集由节点 `CH_LOG_CAPTURE` 与实时 tail 订阅决定。关闭该开关不改变业务执行与 Queue ack。

## ADR-216 Queue 消费等待与重试配置（2026-10-19）

Queue consumer 的 `max_batch_timeout_seconds` 从最早可领取消息的可见时间起算：达到 `max_batch_size` 立即领取，不足一批则到超时后领取；显式 0 时立即领取。Wrangler 配置与 Cloudflare API 省略该字段时默认 5 秒，合法范围 0–60 秒；原生旧版本已存储的 0 继续即时派发。等待状态由消息自身的持久 `visible_at_ms` 推导，不增加节点本地计时器。`retry_delay` 为每 consumer 的秒数，失败自动重试使用该值；消息显式 `retry({delaySeconds})` 优先。省略 `max_retries` 采用默认 3 次重试（首次投递加 3 次，最多 4 次尝试），兼容 API 显式 0 无效；旧版已存储的 0 也按默认 3 次重试解释，不再无限重试。每次 `Claim` 增加 attempts，超过重试上限后进入 DLQ；未配置 DLQ 时确认并记录丢弃。已领取的批次在本次进程内派发继续使用领取时的 worker 版本与配置；发布新版不会中途替换正在运行的 handler。消息行只持久化 lease/attempts，不持久化领取时的 Worker 版本。cell-agent 在领取后崩溃或派发失败后，消息到期重新领取视为**新投递**，按当时的 active Worker 版本和 consumer 配置运行；因此同一消息的后续尝试可跨版本，旧版 handler 的外部副作用必须可与新版幂等兼容。移除 consumer 后未确认消息保留在队列，直到重新配置 consumer；需要保持旧版处理时应延后发布或暂停消费并排空。Queue 仍是至少一次投递，消费者须为外部副作用做幂等。

## ADR-215 调用事件与结构化 OTLP 日志（2026-10-19）

2026-10-24 补充：持久调用完成日志透传正值 `StartedMs` / `FinishedMs` 为整数属性 `cellhive.started_ms` / `cellhive.finished_ms`（Unix 毫秒）；两者有效且结束不早于开始时导出整数 `cellhive.duration_ms`，允许 0，缺失/倒序不生成 duration。成功与失败使用相同规则，OTLP 时间戳仍取 `FinishedMs`，request ID 不变；无时间数据的 console/Tail 不补造区间。调用记录无可信单一父 span（parent invocation IDs 不是 span IDs，Queue 可有多个 producer links），本次不增加 `parent_span_id`。

stock workerd Tail 事件入站后，cell-agent 保留有界 Tail 事件。`CELLHIVE_OTLP_LOGS=tail|all` 且该事件尚未由日志卷轴导出时，cell-agent 再导出一条调用摘要和逐条 console。属性包含 `cellhive.event_type`、`cellhive.script_version`（原始 JSON）、`cellhive.request_id`、`cellhive.outcome`、`cellhive.exceptions`（原始 JSON）；console 另含 `cellhive.message_args`。**2026-11-20 修订**：普通 HTTP fetch 的调用摘要改由 user-runtime 发出，cell-agent 不再为它重复导出；cell-agent 也不再为每个异常另发一条 OTLP，异常只留在摘要的 `cellhive.exceptions`。日志卷轴路径仍会为每个异常另发一条 `{name}: {message}`。本地 `logbuf.Entry` 仍保留事件类型、结果、版本和异常。导出是异步、best-effort，不能替代权威业务写入。

原版 Wrangler 4.133.0 的 Tail WebSocket 使用 `trace-v1` 子协议；服务端只在客户端请求该协议时回传它。无子协议的普通 WebSocket 客户端仍可使用。流中仅发送 TailItem，不发送 Wrangler 无法解析的自定义连接提示；Queue 事件以 `event.queue` 字符串和 `event.batchSize` 数字输出。`TestCloudflareTailWebSocket` 验证握手协商；原版客户端渲染需另做真实服务验收。

## ADR-214 Wrangler Tail 使用限定范围的短期流凭据（2026-10-19）

> 历史记录：会话签名域与父授权契约现由 ADR-304 无状态修订替代；用途 key 隔离，绑定父 pattern/namespace/exp，Tail 每500ms检查到期，无 issuer 记录查询。下文保留当时实现说明。

Tail session 创建仍用管理员鉴权；返回的 WebSocket URL 仅包含 10 分钟有效、按 namespace/worker/session 限定的 HMAC 凭据，不再包含 AdminToken。凭据用共享 `ScopeSecret` 派生独立 issuer key，内含搜索条件，因此任一 cell-agent 均可校验，不依赖创建节点的内存 session 表；过期、错 namespace/worker/session 拒绝。DELETE 是幂等的客户端生命周期结束信号，已签发凭据在到期前不会跨节点即时吊销。Tail 日志 ring 仍在各 cell-agent 本地，跨节点凭据校验不等于全节点日志聚合。

## Adaptive user-runtime 共享进程故障隔离（2026-12-25，本地修订）

- MaxSlots 至少为 3 且预算允许时预热两个共享 workerd。每个进程的内存峰值只参与其存活期间的容量估算。缩容时按 cgroup 实际使用量和预留量判断能否保留已驻留的两个共享进程。首次探测失败后优先选择健康进程，连续失败仍按原阈值排空，已派发请求继续持有原进程，禁止切换后重放。只有共享进程可用时才报告通用就绪。
- 共享进程在探测失败期间只有同一不可变版本在执行时，在接下来一分钟内优先给该版本分配独立进程，受原有进程数和内存预算约束。多版本混跑或缺少归属时不猜测责任。只影响本机调度，不修改插件、路由或用户配置。
- Adaptive 模式向动态 Worker 传递已有的正整数 cpuMs。只有支持该能力的 workerd 才会执行限额，未设置时不新增默认值。保护共享进程不能依赖单一租户的 CPU 配置。

## ADR-213 Worker CPU 参数先兼容、执行限额后置（2026-10-19）

`WorkerLimits.cpuMs`（Wrangler 配置与 Cloudflare 上传元数据使用 `limits.cpu_ms`）在部署时要求正整数，保存在不可变版本并在原生版本环境与 Cloudflare 版本查询中读回。`subrequests` 保持现有执行语义。当前固定的 stock workerd 未执行逐调用 CPU 限额：`cpuMs` 不传给 workerd，不产生 `exceededCpu` 保证；后续验证可强制的 workerd 能力时再单独验收。配置接受不代表限额生效，兼容矩阵必须显式标为 Partial。

## ADR-212 DO 与普通 cell 共用 follower 确认语义（2026-10-19，本地实现与 k3d 故障验收通过）

DO 的 workerd SQLite 仍由 do-runtime 持有，supervisor 把每个文件的 LTX 交给 cell-agent；带有效 DO owner scope/node/epoch 的输出门写入，先建立 node-log 和该捕获 scope 的持久恢复指针，再允许 follower fsync 确认，COS 后台上传。恢复指针单调按 DO owner epoch 更新，且在 cell-agent 释放捕获 scope owner 记录后仍保留。缺少 DO owner 身份的运维全目录捕获继续等 bucket 确认。DO 接管先 claim 新 shard epoch，然后在新 workerd 打开本地库之前，逐个恢复 host manifest 所列的捕获 scope：若原 cell-agent 节点已死，先走整节点 node-log seal/recovery；若该节点仍活着，对其 follower session 取固定尾部水位并只补传该 scope 的片段，不封存混有其他活跃 cell 的进程级 session。任何 follower 缺失、尾部缺口、上传失败均阻断冷恢复；新 owner 只读补齐后的持久链。单节点或 follower 不可用时仍以 COS 确认兜底。当前 `make test/js-test/vet/build` 已通过，协议测试覆盖 owner record 释放后的恢复、其他 cell 可继续写和 A→B→A 指针单调；单 agent 与双 agent 独立 k3d 的真实 workerd A→B→A 均返回 `1→2→3`，滚动写入最终 `124`；双 agent 还验证恢复指针与 follower spool 均非空。双 agent k3d 以共享 FS bucket 的 LTX 目录只读注入“follower 已确认、COS 尚未上传”窗口，确认桶内 LTX 数量未增加后强杀 A；B 接管返回 `5`，随后 120 次滚动请求和最终读取返回 `126`，脚本 `CELLHIVE_K3D_FLEET=1 CELLHIVE_K3D_FLEET_FAULT=1 bash scripts/k3d-runtime-e2e.sh` 退出 0。活 session 的按 scope 尾部、follower 重启游标和封存尾部均流式读取，避免把约 20Gi 的共享日志一次载入内存；大日志冷接管耗时仍需在 SG/USW 测量。另以三副本 do-runtime 验证 A→B→C：在 B 写入 `3` 已获 follower 确认但桶内 LTX 未增加时强杀 B，首次接管的 C 返回 `4`；`CELLHIVE_K3D_FLEET=1 CELLHIVE_K3D_ABC=1 bash scripts/k3d-runtime-e2e.sh` 退出 0。生产部署尚未切换，真实 COS 故障窗口也尚未验证。

## ADR-211 失败 cron 的持久化重试退避（2026-10-18）

派发失败不能标记 fired；旧版每轮（约 1 秒）立即重试，租户 cron 持续报错时会放大调用记录、对象存储写入和日志。cron token 增加随 cell SQLite 同步复制的 retry 状态，首次失败等待 5 秒，后续指数退避至 5 分钟上限；其他 timer 类型的重试语义不变。原 `due_ms` 和 occurrence 不变，故 `scheduledTime` 仍是原 slot；同 token 重新物化不重置退避。`Due`、`NextDue` 和 wake index 按 retry 时间唤醒；成功 fired、移除 occurrence 时清除 retry 状态。存储失败时仍不确认派发，避免丢任务。租户 handler 的配置或代码错误仍须在租户端修正。

## ADR-210 同一 owner session 覆盖多个 cell epoch（2026-10-18）

一个 cell-agent 进程会同时持有多个 cell，各 cell 的 owner epoch 独立递增。`node-log` 的 v2 session 是进程级 follower 恢复坐标；它必须固定 follower 集合，但记录中的 `epoch` 仅表示首次开启时的 cell epoch，不能作为后续所有 fragment 的共同 epoch。follower 的 `fragments.log` 为每条 fragment 保存 scope 和 epoch，恢复逐条按该 epoch 上传。重新打开同一 session 时只校验 node、session、协议版本和 follower 集合；服务端缓存也只校验 follower 集合。follower 集合变化仍退回 bucket 确认，不能在原 session 下向未记录的 follower 取得 fleet ACK。修复前多 cell epoch 写入会持续退回 bucket 并逐次打印 `fleet recovery ensemble unavailable`。

## ADR-209 多 cell-agent 的绑定授权读取（2026-10-18）

内部 scoped token 的绑定声明必须从 control cell 当前 owner 读取；非 owner 的本地 control SQLite 可能停留在旧版本，即使 `/v1/control/worker` 已正确转发。绑定缓存只缓存 owner 读取结果，owner 不可达时拒绝请求，不把本地旧副本当作授权依据。内部只读绑定查询通过原有 control owner 转发路径；每次缓存失效后重新解析 owner，防止接管后的旧 owner 返回过期否定结果。双节点回归覆盖非 owner 旧副本和 owner 切换；SG、USW 各自的临时 Worker→DO 写入返回 `1→2` 且 HTTP 200。

## ADR-208 DO 接管后的 LTX 水位与不可变段（2026-10-18）

- **故障**：DO shard owner epoch 随 A→B→A 递增，supervisor 的捕获 scope epoch 却固定为 1；每次新进程把文件序号从 0 开始。B 返回写入 `2` 后，持久链冷恢复可能仍为 `1`；等待 30 秒不能修复编号冲突。
- **决策**：新 supervisor 对每个 SQLite 文件首次捕获前，从 cell-agent 的该 scope/epoch 持久链冷读取并校验完整性，以最大 txid 的下一号建立 baseline snapshot；后续 WAL delta 连续推进。该读取只发生在首次捕获。请求输出门携带当前 host 身份，仅捕获其 host actor/facet/sidecar；旧 PVC 上已迁走 shard 的文件不能由其他 shard 的请求再次发布。DO shard owner epoch 与捕获 scope epoch 是两个独立概念。读取、校验或 host 绑定失败时输出门拒绝确认。
- **防覆盖**：LTX 段对象使用条件创建；同键同字节重放幂等成功，同键不同字节拒绝。COS/OSS ProviderBucket 的普通 PutObject 不支持该条件，因此 LTX 新段由原生 AppendObject(position=0) 原子创建；旧普通对象存在时拒绝覆盖。可变的 compaction manifest/index 仍按原协议更新。历史版本已覆盖的段不能由此恢复原字节，升级前需验收现有恢复值。
- **DO 证明源（由 ADR-212 修订）**：原实现要求每次等待 bucket，以免接管时从落后的持久链恢复。ADR-212 增加按捕获 scope 的 follower 尾部补传后，本地新代码允许 DO 用 fleet fsync 证明；未带 DO owner 身份的提交仍等 bucket。生产镜像尚未切换，仍保持旧行为。
- **验证**：`TestCaptureTakeoverRoundTripKeepsDurableHead` 模拟保留 A 旧盘的 A→B→A，检查旧 snapshot 不变和最终冷恢复值；`TestHostGateDoesNotPublishStaleOtherShard` 防止旧 PVC 上迁走的 shard 被其他请求重发；`TestAppendDoesNotOverwriteAcknowledgedSegment` 检查冲突拒绝与同字节重放；`TestCommitBinaryBucketProofForDO` 在 follower 可用时仍要求 bucket ack。2026-10-18 独立单节点 k3d 双 Pod/每 Pod PVC、真实 workerd 验收：指定 A→B→A，计数 `1→2→3`，A PVC volumeName 不变；滚动期间再做 120 次逻辑写，最终 `124`，脚本 `scripts/k3d-runtime-e2e.sh` 退出 0。该环境使用 FS bucket；SG、USW 真实 COS 桶的原子 LTX 新建和冲突拒绝探针通过，两区线上临时 Worker→DO 写入各自返回 `1→2`、HTTP 200。跨主机 COS A→B→A 接管仍未在生产集群触发。

## 2026-10-15 原生 KV / Queue 合同补充

原生 KV 支持正整数秒 TTL（包括 1–59），Cloudflare 管理兼容入口保留 60 秒下限；`incr` 增加稳定的十进制字符串 `value_i64`，旧数字字段兼容保留。Queue 生产者幂等按首次发送起 24h 存独立 ledger，消费/清空消息不清除凭证；body/type/规范化 metadata 定义逻辑身份，delay 属于投递参数、不参与指纹。DLQ/重放保留 metadata 与业务键，通过源消息 ID 的独立转移 receipt 去重，跨 owner 用内部鉴权端点。旧活消息的键在迁移时回填，已消费的历史消息无法追溯回填。见 `superpowers/specs/2026-10-15-kv-queue-native-semantics.md`。max_batch_timeout 和逐 Worker CPU/内存硬隔离仍另定合同。

本文件是 CellHive 设计过程中已锁定决策的**当前版本**。设计过程中多条 ADR 被修订（见文末"修订记录"）；此处保留编号、更新内容以保持文档一致。

状态图例：✅ 已定 · ⏳ 待 P0 实测确认 · 🕓 待定（尚未收口）。

---

## ADR-001 计算层使用 stock workerd，不修改 workerd（已被 ADR-264 取代）

- **决策**：计算层使用 Cloudflare 官方未修改的 workerd，仅通过 `workerLoader`、bindings、capnp 配置、进程开关（`--experimental`）使用它。
- **理由**：可跟上游修复；避免维护分叉。
- **代价**：DO 同步 SQL 无法落到进程外存储（见 ADR-006）；部分能力受 workerd 暴露面限制。

## ADR-002 状态模型：一切皆 cell，SQLite + 对象存储为权威 ✅

- **决策**：每个状态单元是一个有名字的 SQLite cell；对象存储（S3 兼容）为长期权威；不依赖 Valkey/kvrocks/NATS/etcd。
- **理由**：满足"数据全进 SQLite/S3"、去中心、可自托管。
- **代价**：写延迟受持久化证明约束；bucket 必须支持条件写。

## ADR-003 owner 解析 = Go 库 + 本地端点（不是独立服务） ✅

- **决策**：owner 解析（`scope → owner 地址 + epoch`：读取/条件写 owner 记录、节点发现、缓存）做成 **Go 库**，内嵌在 `cell-agent` 与 `do-runtime`；由 `cell-agent` 暴露内部解析端点供 workerd host adapter 调用。
- **理由**：解析无状态、逻辑轻；避免独立 `cell-router` 组件与一跳；workerd 无法内嵌 Go，故用端点。
- **代价**：`cell-agent` 多一个内部端点；调用方需按 owner 提示转发。

## ADR-004 自研 cell 服务，不复用/改造外部实现 ✅

- **决策**：自研 Go cell 服务；不 fork、不改造外部实现。
- **理由**：把执行引擎与状态层耦合在一起的一体化实现，与"workerd 计算 + 独立 cell 层"不匹配。
- **代价**：复制协议需自研并严格测试（最大工程风险）。

## ADR-005 统一语言 Go；打包调用外部 esbuild 二进制（无 Node） ✅

- **决策**：全栈 Go（cell-agent/supervisor/CLI/计时派发/控制逻辑）；CLI **调用外部 esbuild 二进制**（`exec`，见 `internal/bundler`）打包，不依赖 Node/不引入 esbuild Go SDK 依赖。打包时生成内容寻址 bundle（SHA-256）并上传到对象存储 `bundles/<sha256>`；部署记录只保存 bundle 哈希。
- **理由**：单工具链、单二进制；esbuild 本身是 Go；FUSE/复制有 LiteFS 先例。
- **代价**：打包需长期对齐 Wrangler **语义**（见 ADR-014）；外部 esbuild 版本与 Wrangler 的包装可能有细微差异，需测试覆盖；部署环境需提供 `esbuild` 可执行文件。

## ADR-006 DO = 原生 workerd facet + 每对象 lease + WAL→cell-agent + 输出门 ✅

- **决策**：DO 使用 workerd 原生 Durable Object facet（保留同步 SQL）；每对象一 owner/lease；**owner 记录指向 do-runtime 节点**，由 cell-agent 协调写入；SQLite 是 do-runtime 本地**工作副本**，其 WAL 段由 supervisor 捕获后**上报给 cell-agent**，由 cell-agent 执行复制与持久化证明；host adapter 输出门保证 RPO=0。
- **理由**：`ctx.storage.sql.exec()` 同步，跨进程存储不可行；原生 facet 保留 DO 语义；cell-agent 作为唯一持久化端点保证安全边界。
- **代价**：cell 侧只能观察 WAL（机制弱一档）；跨节点上报在写 ack 路径上（P0 验证）。

## ADR-007 接受 DO "结果等价、机制弱一档" ✅

- **决策**：DO 与 KV 在用户可见结果上等价（对象存储权威、可接管、RPO=0），但机制不同（workerd 拥有工作副本 vs cell-agent 拥有 SQLite）。
- **理由**：保留"stock workerd + 不改 workerd + DO 同步 SQL"三条约束的必然结果。
- **代价**：DO 复制比 KV 更脆弱，依赖 WAL/checkpoint 对齐与跨节点上报。

## ADR-008 FUSE 非默认；默认 WAL 捕获 → cell-agent ✅

- **决策**：默认由 do-runtime supervisor 捕获 WAL 并上报 cell-agent（可移植，适配托管/受限 K8s）；FUSE 卷作为自管环境的可选加速，不在 P0 关键路径。
- **理由**：FUSE 需 `/dev/fuse` + `SYS_ADMIN`，托管集群常禁用；workerd on FUSE 无先例。
- **代价**：需解析 WAL 与处理 checkpoint 截断；跨节点上报。

## ADR-009 定时器：各自 cell + 本地 due + 单 waker；无独立 scheduler ✅

- **决策**：DO alarm / cron / queue 延迟重试 / workflow sleep 统一为 timer；due 存各自 cell 的 SQLite；每节点本地 due 派发；单 fleet waker 兜底 owner 已死项；删除独立 `scheduler` 服务。派发到 `user-runtime` 用**逻辑服务名**（任一健康副本），重复派发靠 queue cell 的 claim/租约避免。
- **理由**：与去中心 cell 一致；避免全局扫描与中心派发点；bucket 零扫描。
- **代价**：`cell-agent` 变重（计时/派发/重试/DLQ），需清晰模块边界与指标；计时器 cell 需 resident/pinned。

## ADR-010 无 d1-runtime / kv-runtime；仅 do-runtime 需自研 PID1 supervisor ✅

- **决策**：D1/KV/Queue/Workflows/Cron 由 `cell-agent`（单 Go 进程，自处理 drain）承载，无独立 runtime；只有 `do-runtime` 需要自研 PID1 supervisor（workerd 拥有工作 SQLite，需保证"先 drain/flush 后停 workerd"）。WAL 捕获模块**并入 supervisor，不单独起 sidecar 程序**。
- **理由**：D1/KV 的 Worker API 是异步的，可走 cell-agent；只有 DO 的同步 SQL 需要 workerd 进程内。
- **代价**：无。

> **修订（ADR-140）**：单 cell-agent 不能提供 follower ensemble，但默认 `BucketWait=true` 可用权威桶证明 A 类写；DO 使用 `do-runtime-gated` 时也可由 bucket 证明通过输出门。单节点是高延迟/无 HA 的开发与验证形态，不再是“DO 不可用”。

## ADR-011 部署：同集群；最小 2 个 cell-agent；S3 不在 ack 路径 ✅

- **决策**：各服务同一集群的不同工作负载；`cell-agent` 固定集群、**≥2 节点**（稳定身份）；`do-runtime` 弹性、**本地盘可临时**（可用 Deployment）；`user-runtime` Deployment + HPA；稳态写确认走 fleet ensemble（follower fsync），对象存储上传异步。
- **理由**：双节点把写延迟从 ~90ms 降到 ~25ms 并提供 RPO=0；单节点无法做 ensemble。
- **代价**：单节点降级模式下 DO 不可用（仅非交互式负载）。

## ADR-012 控制面并入 cell-agent（分监听/分鉴权） ✅

- **决策**：控制面（应用/版本/路由/身份/密钥/绑定元数据/发布回滚/审计）并入 `cell-agent` 单二进制；与数据面**分监听**（:8082 admin vs :7000 gRPC / :7001 REST 内部）、**分鉴权**；控制面元数据按 app 分片存 control cell；密钥模块隔离。
- **理由**：减少组件；控制面状态本就是 cell；与"cell-agent 唯一桶凭据"一致。
- **代价**：控制面与数据面同进程，爆炸半径变大，必须靠监听/鉴权隔离与模块边界压。

## ADR-013 持久化对外 API：内部 REST 先行，对外分类型 REST 后置 ✅

- **决策**：P0 只做内部 REST/JSON（binding ↔ cell-agent）；对外/租户的分类型 REST（D1=SQL、KV、Queue、Workflow）后置；**不提供**租户级"任意 scope 任意 SQL"入口（通用 SQL 仅管理员）；gRPC 后续可选。
- **理由**：核心风险在复制/租约/RPO，不在 API；过早对外会引入鉴权/配额/审计等非核心工作。
- **代价**：对外接口延后；内部接口需按"对外就绪"设计（scope 寻址、版本化、幂等 operation id）。

## ADR-014 Wrangler 兼容策略 ✅

- **决策**：jsonc + toml；严格拒绝未知/不支持字段；`workers_dev` 映射命名空间路径、自定义域/routes 可选映射到 Traefik host 路由、`preview_urls` 拒绝；DO 仅支持 `exports`(created/sqlite) 与 `migrations`(new_classes/new_sqlite_classes)，拒绝 rename/delete/transfer/script_name；**本期补齐完整 assets 管道**；打包用 Go+esbuild（ADR-005）；绝不调用 Cloudflare。
- **理由**：兼顾存量项目与可控实现；避免静默忽略导致运行时失败。
- **代价**：需长期跟随 Wrangler 语义并维护兼容矩阵/契约测试。

## ADR-015 不引入第二套 JS 引擎；SSR 依赖 workerd 生态 ✅

- **决策**：不引入第二套 JS 引擎；SSR 通过 stock workerd 的原生 Workers/Node 兼容实现，平台需开启 `nodejs_compat` 并补齐资产管道。
- **理由**：workerd 是 CF 生态的参考运行时，SSR 框架适配器均以其为目标。
- **代价**：平台需补 `nodejs_compat` 与静态资产能力；对 Python/Cache 等明确不支持（**Vectorize 已由 ADR-158 支持**）。

## ADR-016 复制参照 LiteFS + superfly/ltx；许可合规 ✅

- **决策**：Go 侧复制实现参照 LiteFS 与 `superfly/ltx`；借鉴/复用 Apache-2.0 代码时保留 LICENSE/NOTICE 与署名。
- **理由**：LiteFS 是 Go 的 FUSE+SQLite 复制生产先例，降低风险。
- **代价**：需自行实现或适配，不能直接搬现成的 Rust `ltx` 实现。

## ADR-017 不设独立 gateway；入口 = Traefik + user-runtime ✅

- **决策**：去掉独立 `gateway` 组件。TLS 与 host 分流（租户 vs admin）由运维 **Traefik** 承担；Worker 的 **host/path 路由、版本解析、可信头净化、request-id、保留命名空间拦截、WebSocket 代理**由 `user-runtime` 的 loader（平台代码，先于租户模块执行）承担。`cell-agent` 的内部接口（:7000 gRPC / :7001 REST）**不对外**，仅私网。
- **理由**：减少组件；HA 成本与保留 gateway 相当；DO 本就不对外可寻址，无需在入口解析 DO owner。
- **代价**：入口与租户执行同服务，信任边界变薄；每个 user-runtime 副本维护路由投影缓存。

## ADR-018 cell-agent 固定集群 + do-runtime 分布式弹性（可跨节点） ✅

- **决策**：`cell-agent` 是固定、有身份的集群（≥2，自注册 `nodes/*` lease）；`do-runtime` 是分布式弹性执行层，节点可增删、**本地盘可临时**；两者**可不同节点**，靠内网低延迟连接（同区/同 AZ）。do-runtime 的 DO 工作副本在本地，持久化经 cell-agent。
- **理由**：状态层需稳定身份与持久权威；执行层需弹性。
- **代价**：DO 写 ack 多一跳（捕获→cell-agent）；cell-agent 是所有持久化的汇聚点，需容量规划；临时盘导致冷激活需恢复。

## ADR-019 cell-agent = 状态 fleet，不执行用户代码 ✅

- **决策**：`cell-agent` 只做状态/cell/复制/租约/控制/派发，**不执行租户代码**；执行由 workerd（user-runtime / do-runtime）承担。
- **理由**：与"执行+状态一体"的实现区分；安全与职责分离。
- **代价**：多一层跨进程协调（相对一体化实现）。

## ADR-020 数据落位 ✅

- **决策**：Worker bundle 放**对象存储、内容寻址（SHA-256）+ 版本指针**（cell 只存引用）；secrets 存 control cell 的**信封密文**，**根密钥在 cell 之外**（环境/KMS）；控制元数据存 control cell 并**按 app 分片**；业务数据存 data cell；DO 数据为 do-runtime 本地工作副本 + 经 cell-agent 复制。
- **理由**：blob 不适合 SQLite；密钥必须信封加密；元数据小而结构化适合 cell。
- **代价**：需内容寻址与生命周期管理；密钥需 KMS/根密钥运维；控制 cell 分片。

## ADR-021 user-runtime 双端口 = 安全边界 ✅

- **决策**：`:8081` 对外（经 Traefik）承载普通 fetch；`:8088` **仅私网**承载平台特权派发（scheduled/queue/workflow run/notify）。端口/套接字隔离，公网流量永远到不了特权路径。
- **理由**：特权派发不能被公网触达（租户 Worker 可能定义同名路径）。
- **代价**：需两个监听与相应网络策略。

## ADR-022 对象存储角色化 ✅

- **决策**：默认**单个 bucket + 保留前缀**（`cells/ nodes/ fleet/ bundles/ deploy/ assets/ r2/`）；允许按角色覆盖为独立 bucket/凭据/生命周期：`state` / `code` / `assets` / `r2` / `backup`。
- **理由**：默认简单；按角色拆桶可获隔离、独立生命周期、CDN、独立凭据。
- **代价**：单桶默认下前缀**不是安全边界**，隔离靠鉴权层。

## ADR-023 cell-agent = 唯一长期桶凭据持有者 + 唯一持久化数据端点 ✅

- **决策**：只有 `cell-agent` 持长期对象存储凭据；`do-runtime`/`user-runtime` 不持。**DO 复制经 cell-agent**（do-runtime 上报 WAL，cell-agent 落盘与证明），字节不经 sidecar 直连。
- **理由**：安全边界最干净、协议唯一执行者；与"control 并入 cell-agent"一致。
- **代价**：cell-agent 成为所有持久化（含 DO WAL）的汇聚点与写 ack 一跳；需容量规划。

## ADR-024 ownership = 持有"工作 SQLite"的节点 ✅

- **决策**：owner 记录指向持有该 cell 工作 SQLite 的节点：A 类 = `cell-agent` 节点；B 类（DO）= `do-runtime` 节点。DO 的 owner 记录由 `cell-agent` 协调写入（含执行地址 + epoch）。
- **理由**："谁执行"（do-runtime）与"谁持久化"（cell-agent）分离，但归属唯一。
- **代价**：两套 owner 角色，协议需区分。

> **实现说明（2026-09-25）**：`CELLHIVE_DO_RUNTIMES` 表示一个或多个任意入口，不是 owner 名单。K8s 清单将其设为 ClusterIP Service `do-runtime:8788`，Service 在 ready Pod 间负载均衡且 Endpoints 自动随 Pod 扩缩；Pod 以 `CELLHIVE_DO_ADVERTISE=$(POD_IP):8788` 写入 owner 记录。请求先落任意 Pod，若已有 owner 则按 owner record 点对点转发。因此 K8s 部署不需要额外的 do-runtime 注册/心跳或 catalog adapter；owner lease 续约仍决定已激活对象能否被接管。

## ADR-025 do-runtime 无心跳；存活靠复制活动，候选靠平台发现 ✅

- **决策**：do-runtime 不写 bucket、不发专门心跳；其存活由**复制活动隐式判定**（持续上报 WAL/续约 owner 即存活）；owner 死后**接管候选**走**平台服务发现**（K8s Endpoints / mesh）或按需探测。
- **理由**：正常路由只认 owner 记录，不需要节点表；心跳是多余的。
- **代价**：依赖平台服务发现能力；idle 节点的存活判定需额外约定。

## ADR-026 内部协议：Go↔Go 用 gRPC，workerd JS / 对外用 REST/JSON ✅

> **修订注记（ADR-136）**：Go↔Go 的 gRPC 部分**未实现且已取消**；内部全部走 HTTP（LTX 为长度前缀二进制帧 + HTTP 101 持久流，ADR-042）。本条保留为历史记录。

- **决策**：`cell-agent` ↔ `cell-agent` 与 supervisor → `cell-agent` 用 **gRPC**（HTTP/2 + protobuf，bidi streaming）；**LTX append/tail 热路径**用 gRPC bidi 流承载**长度前缀的原始字节帧**（若 protobuf/流控成为瓶颈，底层可降为原始 TCP 帧，接口不变）；`user-runtime`（workerd JS）→ `cell-agent` 的 bindings 用 **REST/JSON**；对外/租户 API 用 REST/JSON（gRPC 后续可选，见 ADR-013）。
- **理由**：Go↔Go 适合强类型、多路复用、流式、易上 mTLS；workerd JS 不便使用 gRPC；对外保持 REST 兼容性。
- **代价**：内部存在两套协议面；LTX 大段需注意 HTTP/2 流控与分帧，避免队头阻塞。

## ADR-027 发现不绑定 K8s（bucket + 可替换服务发现） ✅

- **决策**：核心发现**不依赖 K8s，也不引入第三方注册中心（etcd/Consul 非必需）**——cell-agent peer 用 **bucket `nodes/*` lease**，owner 用 bucket owner 记录，DO 存活用**复制活动**。**默认用可配置的 service name（可多个）+ 平台内置 DNS** 作为 cell-agent 入口：K8s 用 Service（推荐 headless 返回 pod IP），Docker Compose 用 service 名（返回所有副本 A 记录）；客户端 round-robin / 失败重试，DO 协调按 **scope 哈希**选 cell-agent 以保证同一 DO 的 WAL 由同一 cell-agent 协调。裸机/VM 用**种子列表**或本地 DNS。Consul/Nomad 仅作为可选增强。
  - **do-runtime → cell-agent 入口**：同上 service name / 种子列表；do-runtime **不持桶凭据、不能自发现**。
  - do-runtime 接管候选：平台发现（K8s Endpoints / 可选 Consul / Nomad）；无平台发现时回退为 do-runtime 注册/心跳到 cell-agent，或配置列表。
  入口用独立 **Traefik**（或 HAProxy/nginx）；节点身份用静态主机名/IP + `advertise`。
- **理由**：只用 K8s/Compose 内置 DNS 即可跨两种环境；唯一第三方依赖是对象存储；可移植到 Docker Compose / systemd / Nomad / 裸机。
- **代价**：DNS 无健康检查，客户端须重试/多端点；do-runtime 需配置入口（或最小只读凭据/注册通道）。

## ADR-028 端口划分 ✅

> **修订注记（ADR-136）**：`:7000` gRPC 平面已取消；内部只有 `:7001`（含 Go↔Go）与 `:8082` admin。

- **决策**：`cell-agent` 分端口——`:7000` 内部 **gRPC**（Go↔Go：peer LTX、DO WAL/claim/restore）、`:7001` 内部 **REST/JSON**（workerd bindings）、`:8082` **admin**（经 Traefik）。`user-runtime`：`:8081` 公开 loader、`:8088` 内部特权派发。
- **理由**：协议、网络策略、TLS 边界清晰，避免同端口混协议。
- **代价**：多一个监听端口。

## ADR-029 租户隔离与 binding 鉴权 ✅

- **决策**：① 租户 loaded worker 的 `globalOutbound` = **公网 only**（不含 RFC1918/cell-agent）；② internal token **只存在于 host adapter，绝不进租户 env**；③ cell-agent 校验 host adapter 注入的 **scope 声明（ns + binding 类型/id）**，越权即拒。不引入 per-load token（可后续加强）。
- **理由**：网络隔离 + facade 隔离为主防线，避免共享 token 被滥用。
- **代价**：依赖 workerd capnp 的 outbound 配置正确；scope 声明需随绑定元数据一起冻结。

## ADR-030 bundle/assets 读取路径 ✅

- **决策**：cell-agent 按 `(ns, worker, version)` 签发**短期只读凭据/presigned URL**，`user-runtime` **直连对象存储**拉取 bundle；assets 由对象存储/CDN 直接服务。ADR-023 的"唯一持久化端点"仅约束**数据写路径**，不约束代码/资产读路径。
- **理由**：避免 cell-agent 成为代码/资产分发瓶颈。
- **代价**：需 bucket 支持 presigned URL；凭据签发与版本绑定需实现。

## ADR-031 路由投影下发（纯拉取 + 短 TTL） ✅

- **决策**：`user-runtime` **定期拉取**控制面路由投影，**TTL 默认 5–10s**（可配）；**不做 push**。promote/rollback 生效 ≤ TTL；期间个别副本可能仍服务**旧（不可变）版本**，可正常完成。
- **理由**：实现最简；不可变版本下陈旧窗口无正确性问题；push 仅缩短窗口，作为后续可选优化。
- **代价**：promote 生效有 ≤ TTL 延迟；若要近实时可后续增加 push 失效通知。

## ADR-032 DO alarm 与 WebSocket ✅

- **决策**：alarm——supervisor 只读 workerd alarm 表提取 due 并上报 cell-agent，cell-agent 在 waker cell 建 due 索引；waker 对"owner 死 + 到期"项**定向 takeover** 后派发；带 alarm 的 DO 优先常驻。**WS——CF 兼容**：部署/promote/迁移都**重启 DO**，旧 owner 以 **1012** 关闭，**客户端重连**，新 owner 重新构造、`webSocketOpen` 重新触发；**不做 resume**，会话状态须落存储。
- **理由**：与 Cloudflare 行为一致；实现简单。
- **代价**：alarm 依赖从 workerd 表提取（P0 验证 schema）；跨重启会话由应用自行持久化。

## ADR-037 DO claim 与恢复策略 ✅

- **决策**：① **owner claim 由 cell-agent 驱动**（resolve miss 时 cell-agent 选候选 do-runtime 并 `activate(scope)`，do-runtime 再 `claim`；自 claim 仅回退）；② 冷激活/接管采用**分页懒加载**（只恢复被访问的页，大库冷启动快）；③ node-log/recovery **完整实现**（fleet 模式崩溃后从 follower 收齐未上传段，保证 RPO=0）。
- **理由**：控制集中在固定集群；大库恢复体验好；RPO=0 是核心。
- **代价**：paging 与 node-log 实现复杂度较高。

## ADR-033 Timer 去重 ✅

- **决策**：去重在 **cell 侧**——timer 带 `token = hash(scope, kind, dueAt, occurrence)`，cell SQLite 记 `fired:<token>`（TTL）；已 fired 跳过；cron 按 slot 唯一键单次；DO alarm 以 actor SQLite 行为准，派发成功后原子推进/删除 due 索引。user-runtime 不去重。
- **理由**：无状态执行层不承担去重；cell 是权威。
- **代价**：cell SQLite 多一张 dedup 记录（有 TTL）。

## ADR-034 协议版本化 ✅

- **决策**：owner 记录含 `proto_version`；LTX 段头带版本字节；升级 **reader-before-writer**；**回滚安全：读写版本差 ≤1**；跨 ≥2 版本走显式迁移。
- **理由**：支持滚动升级与安全回滚。
- **代价**：每次不兼容变更需 reader/writer 两阶段发布。

## ADR-035 限流 / 配额 / Admission（P1） ✅

- **决策**：per-namespace 写速率限制；cell-agent 过载返回 `503 overloaded`；单 DO WAL 大小上限；worker `limits`（cpu/mem）；消费 `pressured`/`shed_cells` 做 backpressure；queue DLQ 上限。
- **理由**：防止单租户拖垮全体，尤其阻塞其他租户的 RPO 证明。
- **代价**：P1 工作量；MVP 可信单租户可暂缓。

## ADR-036 管理后台模型：不区分管理员与租户 ✅

- **决策**：平台提供**单一管理后台**（control plane），由受信操作方使用；**不提供租户账号 / 会话 / 权限体系**。租户身份（namespace / app）由调用方**作为请求参数传入**，平台据此执行操作。管理后台鉴权为**单一运维凭据**（bootstrap/admin token；可后续接 OIDC 做单点登录）。
- **理由**：简化身份模型；平台按"运营方代租户操作"模式运行。
- **代价**：无租户自助登录 / SSO / 细粒度权限；如未来需要多租户自助门户，需另行设计（非当前目标）。
- **安全约束**：管理后台**绝不暴露给租户或公网**（仅 admin host + 私网可达）；运行时的 **binding/namespace 隔离（ADR-029）与此独立，仍必须保持**，防止租户 Worker 越权访问数据。

## ADR-038 Go 技术栈与框架 ✅

- **决策**：
  - **HTTP**：内部/管理面用 **stdlib `net/http`**；不用 fasthttp/fiber。
  - **热路径（Go↔Go）**：**gRPC**（`google.golang.org/grpc`）+ **buf** 生成 protobuf（替代 protoc）。
  - **SQLite**：~~默认 `modernc.org/sqlite`（纯 Go，无 CGO）；需要自定义 VFS/性能瓶颈时切 `mattn/go-sqlite3`（CGO）~~ **已由 ADR-159 切换为 `mattn/go-sqlite3`（CGO + vec1 ANN）**；`internal/cellstore` 仍然隔离驱动（换回/再换只改一个包）。
  - **CLI**：**cobra**（由 ADR-265 落地：P1 已接入，逐域迁移中）；**Metrics**：**`prometheus/client_golang`**；**日志**：stdlib **`log/slog`**；**测试**：stdlib **`testing`**。
- **理由**：内部 HTTP 非瓶颈（瓶颈是持久化证明与复制 I/O）；热路径用 gRPC/二进制帧；纯 Go SQLite 便于单二进制与交叉编译；依赖尽量少。
- **代价**：P0 的 peer 传输先为 HTTP（粗边），后续按 ADR-026 换 gRPC+buf；若需自定义 VFS 需引入 CGO。
- **备注**：`modernc` 与 `mattn` 的 **WAL 均可用**，但**自定义 VFS 不等价**（modernc 是 C→Go 转译）；**读 WAL 文件与驱动无关**。

---

## ADR-039 持久性姿态命名：`fleet` / `bucket` ✅

- **决策**：写确认姿态命名采用 **`fleet` | `bucket`**，配置为 `CELLHIVE_DURABILITY`（`auto`|`fleet`|`bucket`，默认 `auto`）+ `CELLHIVE_BUCKET_WAIT`（默认 `true`）。
  - `auto`：有 live follower 走 fleet，否则 bucket。
  - `bucket`：只用对象存储，不尝试 peer。
  - `fleet`：**RPO=0 要求**；有 peer 走 follower fsync，**无 peer 退化为"等 bucket"并告警**，不静默 ack。`fleet` + `BUCKET_WAIT=false` 启动即拒绝。
  - `CELLHIVE_BUCKET_WAIT=false`（等价旧 `CELLHIVE_COMMIT_MODE=async`）= 入队即 ack、后台块提交（RPO>0）。
- **理由**：此前用 `bucket` 指姿态、`batch/async` 指 ack 时机，把"姿态"与"是否等待"混在一个 `COMMIT_MODE` 里语义不清；拆成两个正交配置更清晰。
- **代价**：与原 `solo` 命名方案分叉（尚未落地，无迁移成本）；`fleet` 的 ack 语义是 **quorum-1**（≥1 follower fsync，非全 follower 持有），文档需显式标注。
- **备注**：`CELLHIVE_COMMIT_MODE` 保留为兼容别名（`async` → `BUCKET_WAIT=false`），显式 `CELLHIVE_BUCKET_WAIT` 优先。

---

## ADR-040 follower spool 用单 append-log + group commit fsync ✅

- **决策**：follower 的复制段不再"每段一个文件 + 文件/目录各一次 fsync"，改为**每 `(scope,epoch)` 一个 append-log `segments.log`**，段以 `[u32 len][bytes]` 分帧追加，**整批一次 fsync**；目录 fsync 仅在该 log 首次创建时一次。owner→follower 的 append 由 follower 侧复用 `internal/upload` 合批器合并（`handlePeerAppend` → `EnqueueWait`，**ack 等该批 fsync 完成**，保持 RPO=0 语义）。
- **理由**：初版 `Spool.Append` 每段 2 次 fsync（文件 + 目录）且全程持锁，fleet ack 吞吐被串行化**封顶 ~1.1k RPS**（并发无效）；append-log 把 fsync 降为 O(1)/批。
- **代价**：spool 布局由"每段一文件"改为"每 `(scope,epoch)` 一 log"；`Held()`/读取按帧解析，**尾部撕裂记录按 best-effort 截断**（崩溃安全）；P0 无旧数据，无迁移负担。
- **结果**：2 节点 fleet **~1.1k → ~13.8k RPS（~12x）**，`failures=0`；c≥128 饱和于 owner↔follower 的**每笔一次 HTTP 往返**，后续按 ADR-026 换 gRPC + 单请求多段。

---

## ADR-041 fleet 传输层 group commit：帧化批量 + 单批在途 ✅

- **决策**：owner→follower 不再"每笔一次 HTTP POST"，改为**按 follower set 合批**：`peer.ShipBatcher`（1ms 窗口、≤256 段/批）把并发 commit 合并成一帧多段（`[u32 len][bytes]`，`peer.EncodeFrames`），一次 POST 到新端点 `POST /v1/peer/append_batch`；follower 侧 `Spool.AppendBatch` **一次 fsync 整批**；仍为 **quorum-1**（首个 ack，非全 follower 持有，属有意取舍）。
- **理由**：ADR-040 后瓶颈是 owner 每笔一次 HTTP 往返（封顶 ~13.8k）；合批把 N 笔摊到 **1 次往返 + 1 次 fsync**；长连接持久流、在途多轮、1ms 群提交是既定方向。
- **代价**：引入 1ms 合批窗口（c=1 延迟略升 1.17ms）；批内任一段校验失败会使**整批失败**（回调退化为 bucket，方向安全）；**尚未实现** 持久流（HTTP 101）、在途多轮、hedge。**修订（ADR-164）**：持久流/在途多轮/自适应 hedge 均已实现。
- **结果**：2 节点 fleet **~13.8k → ~45k RPS（再 3.3x；累计 ~1.1k → ~45k，~40x）**，`failures=0`；c≥1024 饱和；已与同机单节点 `bucket async`（~44.9k）持平。
- **后续**：持久流 / 在途 4 轮已由 ADR-042 实现；hedge 仍待做；gRPC（ADR-026）替代 HTTP 粗边。

---

## ADR-042 fleet peer 使用 HTTP 101 持久二进制流与有序 lane ✅

- **决策**：实现 `POST /v1/peer/stream`，鉴权后 HTTP **101 Upgrade** 为自定义双向二进制流（不是 SSE）；stream 与 node-log 均使用 `v2` session recovery，session-bound HTTP append 还必须返回 `X-Cellhive-Session-Protocol: v2` 证明。升级前空版本/`v1` node-log 继续走 legacy `Held()`，旧 follower 拒绝 v2 或不返回证明时退化 bucket，禁止 legacy append 构成不可恢复的 fleet ACK。follower 用显式 1 MiB reader 只 drain 已完整缓冲的连续帧（≤64 / 1 MiB），一次写 session log + fsync 后逐帧 ACK；每 follower 4 条 scope-hashed lane、每 lane最多 4 批在途。seal 后 tail 按 ≤256 fragments / 48 MiB 原始数据分页，recovery 用 `after` 连续推进到 `final`。
- **配套**：`Spool` 全局锁改为 per-directory mutex，不同 `(scope,epoch)` 可并行，同一 log 仍串行；`realbench` txid 改全局原子递增，消除并发 worker 重用 txid 的假冲突。
- **理由**：采用 signed peer HTTP POST + 101 升级为自定义二进制流、每 lane 多批在途；避免每批 HTTP header 往返并改善多 cell 尾延迟。
- **结果**：同等总 c=1024/n=102,400：单 scope **45.0k→47.1k RPS（+4.5%）**，p99 65.0→62.7ms；8 scope 吞吐 44.6k，但 p99 降到 **48–52ms**。持久流主要改善 tail，数量级吞吐收益来自 ADR-040/041 的两级 group commit。
- **代价**：当前仅支持内部 `http://` peer URL；升级失败会安全回退普通 batch HTTP；**修订（ADR-164）**：自适应 hedge 已实现（`CELLHIVE_PEER_HEDGE_MS`，默认自适应）。真实跨主机同 AZ / NVMe 仍需复测。

---

## ADR-043 SQL durability benchmark 使用原子 txid + WAL1 page payload + output barrier ✅

- **决策**：`Cell.PutTx` 将 UPSERT 与 `cell_meta.txid` 增量放在同一 SQLite transaction；`wal.Cursor` 按 `DBSize != 0` commit frame 输出 transaction boundaries；LTX delta payload 使用 `WAL1`（page size、transaction/frame count、page no、DB size、真实 page bytes）；`sqlcapture.Capture` 在 fleet ack 后才推进 durable txid 并释放 SQL waiter。
- **配置**：cellstore 设置 `wal_autocheckpoint=0`，测量中 checkpoint/salt rotation 明确失败，不静默跳帧。`cmd/sqlbench` 必须得到 `mode=fleet`，bucket fallback 算失败。
- **理由**：原 `realbench` 直接生成 payload=`"real"`，只能说明复制证明层性能，不能代表 SQL TPS；真实链路必须包含 SQL 单写者、WAL capture/page copy、LTX encoding 和 output gate。
- **结果**：2 节点、64-byte hot-row UPSERT（`synchronous=NORMAL`）：c=1/8/32/64/128 为 **308/1,399/2,280/2,537/3,314 TPS**；c=256/512/1024 为 3,321/3,451/**3,673 TPS**，但 c=1024 p50 达 270ms。甜点为 c=64–128（p50 23–37ms）。每事务约 2 WAL frames；高并发瓶颈为全量 WAL reread + JSON/base64 大批次。
- **协议修正**：`/v1/internal/commit` 原 1MiB JSON 上限会截断约 97 个事务的 base64 LTX；该受鉴权端点现按 64MiB LTX 的 base64 大小设专用上限，其他 JSON 仍为 1MiB。
- **边界**：这是 Go SQLite SQL→fleet benchmark，不包含 workerd/V8、actor-file supervisor 或 checkpoint snapshot/link apply；不得称 workerd DO TPS。
- **后续修订**：ADR-044 将 hot-path txid 改为内存 durability ticket；本 ADR 的 `PutTx` 保留为兼容 API，不再用于性能路径。

---

## ADR-044 SQL capture：增量 WAL、binary commit、内存 ticket ✅

- **决策**：`wal.Cursor` 持有 WAL fd 并以 `ReadAt` 只读未消费 tail，暴露 bytes-read；SQL capture 使用 raw LTX `/v1/internal/commit_binary`；每段最多 128 transactions / 1MiB WAL1 payload，2ms group-commit wait。
- **ticket**：应用事务不再更新 `cell_meta.txid`；`sqlcapture.Writer` 在串行 SQL commit 顺序内分配内存 durability ticket，capture 依 WAL transaction 顺序生成 LTX txid，fleet ack 后推进 barrier。持久 txid 来源是 LTX chain，而非应用数据库额外 page。旧 `Cell.PutTx` 留作兼容。
- **理由**：held WAL handle + exact offset tail reads、dirty notify、durability tickets 和 binary peer frames 是把逐事务开销压下来的关键；本机对照显示 raw single-page UPSERT 约 54.5k TPS，而每事务更新 meta txid 的 `PutTx` 仅约 15.2k TPS。
- **结果**：c=32/64/128/256 为 **6.34k/7.97k/12.23k/15.78k TPS**；c=128 p99 18.4ms、c=256 p99 28.2ms，达到 ≥10k TPS / p99<100ms。WAL 从 2 frames/~8.25KB 每事务降为 1 frame/~4.12KB。c=512 进入过载区（9.85k、p99 439ms）。
- **边界**：autocheckpoint 仍关闭；长期 read-lock + controlled checkpoint/truncate 需等 CellHive snapshot/link apply 完成后再引入。workerd supervisor 仍未接。

---

## ADR-045 SQL capture 采用 WAL2 page-map 去重 ✅

- **决策**：一个 capture chunk 内按 **page number 只保留最后一次写入**，编码为 `WAL2` payload（magic、page_size、commit、tx_count、page_count、`page_no + page bytes` 升序唯一）；不再逐事务传输全部 WAL frame。txid range 仍覆盖该 chunk 的应用事务数，barrier 与 RPO=0 语义不变。
- **理由**：对一个 chunk 的 page number 建 map、每页只取最终版本再编码，可消除冗余；hot-row 场景下同一 4KiB 页被几十个事务重写，逐 frame 传输造成约 50x 冗余。
- **结果**：`ltx_binary_bytes` 在 25,600 事务下从约 105MB 降至约 2MB（~50x）；c=64 14.7k TPS/p99 7.7ms，c=128 **20.4k TPS / p99 10.8ms**，c=256 19.2k/18.6ms。相对 ADR-043 基线（3.3k/87.8ms）为 ~6.2x TPS、~8x p99。`pages_per_transaction ≈ 0.02`。
- **代价**：payload 不再保留中间事务的页面版本，只能重建 chunk 末态（page image 复制本就不提供逻辑回放）；`WAL1` 保留用于需要 transaction 边界的场景。
- **后续**：受控 checkpoint/truncate 仍待 snapshot/link apply；多 cell 分片与 workerd 接入是下一步验证方向。

---

## ADR-046 SQL 写路径 prepared statement + peer 网络延迟注入基准 ✅

- **决策**：`sqlcapture.Writer` 持有一个 `*sql.Stmt`（UPSERT），事务内用 `tx.StmtContext` 复用，避免每次 `ExecContext` 重新 prepare。新增 `CELLHIVE_PEER_LATENCY_MS`（单向），`peer.LatencyTransport` 在每次 replication 请求与 ack 各注入该延迟（总 RTT≈2×），用于单机模拟同 AZ/跨区网络。
- **理由**：隔离 benchmark 显示 prepared 把单事务 16.2µs 降到 **9.4µs（~62k → ~107k TPS）**；端到端 loopback c=128 从 20.4k 升到 **24.8k TPS**。网络曲线需要可控 RTT 才能在单机复现，否则只能测 loopback。
- **网络实测**（2 节点 c=128，failures=0）：one-way 0/1/5/20ms 对应 **24,785 / 14,769 / 5,617 / 1,799 TPS**，端到端 p50 4.9/8.3/25.7/86.1ms。延迟升高后 gate 被 RTT 主导。
- **根因**：每个 hot scope 只有 1 条 lane 且同一时刻只有 1 个批次在途，每批都要等一个完整 RTT；应允许每 lane 多帧在途。
- **代价/边界**：延迟注入是每批发送前后 sleep 的近似，不是内核级 netem；不改变 RPO=0 与同 scope 顺序。
- **后续**：实现单 lane 多批在途（pipelining）以在高 RTT 下接近 K×；受控 checkpoint 仍待 snapshot/link apply。

---

## ADR-047 fleet 有序 pipelining：lane 内多批在途 ✅（SQL 路径待补）

- **决策**：`ShipBatcher` 拆分「累加器 + 有序发送器」；发送器对每个 shard 最多 **K 批在途**（`CELLHIVE_PEER_PIPELINE`，默认 4）。新增 `peer.AsyncTransport`，`rawStream.sendAsync` 在 `writeMu` 下**同步写出帧**（保证 lane 内顺序），ack 异步回收；`StreamTransport`/`LatencyTransport` 实现 `AppendBatchAsync`。
- **理由**：允许每 lane 多帧在途即可把 RTT 重叠；此前每批等完整 RTT，高延迟下吞吐 = batch/RTT。follower 是 lane 的单读者、按到达顺序 apply，因此只要**发送顺序**保持，流水线 acks 是安全的。
- **结果**：synthetic LTX 路径（`Ship` 合批器）c=128：one-way 5ms 时 pipeline=1 **153 rps / p50 833ms** → pipeline=8 **334 rps / p50 384ms（2.2x）**；loopback 2105→2226。
- **未覆盖**：SQL→fleet 单 scope 无改善（5ms 5773→5759；20ms 1798→1749）。原因是 capture 走 `ShipNow` 且**一次只允许 1 个 LTX 在途**，在 `Commit` 上等 ack 才继续 poll；瓶颈在 capture→owner 这一跳。
- **同批安全杠杆**：`maxCaptureTransactions` 128 → **512**（WAL2 page-map 后 chunk 仍小，1MiB 上限仍在）。单批在途时吞吐 ≈ chunk/RTT：20ms 单向 c=1024 从 2,765 → **8,576 TPS（3.1x）**；loopback c=512 从 19,194 → **28,532（1.49x）**。代价是 chunk 覆盖更多事务、延迟上升。
- **下一步设计（未实现，durability 关键路径，需先测）**：`sqlcapture.CommitAsync` 按 txid 顺序连续发出 chunk；owner 对 scope 做 **reorder/handoff（按 `start_txid`）**：只写下一个期望 txid，其余缓冲，帧写完后在锁外等 ack；barrier 仅在**连续** ack 时推进。必须补 reorder 单测与 kill 恢复验证。
  - **修订（ADR-048）**：该设计已实现（`CommitAsync`、owner `orderedDispatcher`、`LatencyTransport`、粘性自适应 pipeline），并有 reorder/gap/超时测试。**修订（ADR-170）**：补齐 `orderedDispatcher.sweep` 的生产调用与 DO/workerd（`dosupervisor`）跨文件并发提交。

---

## ADR-048 capture 级有序 pipelining ✅

- **决策**：
  1. `sqlcapture` 用 `CommitAsync` 按 txid 顺序连续发出多个 chunk（不逐个等 ack），barrier 仅在**连续** ack 时推进（`drain`），乱序 ack 不越过未证明的 chunk。
  2. owner 新增 `commit_binary?pipelined=1&base=<txid>`：`orderedDispatcher` 按 `start_txid` 有序交接——只写下一个期望 txid 的帧，其余缓冲；**帧写持 scope 锁、ack 等待在锁外**，因此写序严格而 RTT 重叠。
  3. `LatencyTransport.AppendBatchAsync` 改为「立即写帧、只在 ack 上注入 RTT」，否则 dispatcher 持锁调用会把发送串行化（这是首轮 pipelining 无效的真正原因）。
  4. capture 采用**粘性自适应**：先串行，首个提交 ≥8ms 才一次性切到 `capturePipeline=4`，并用该 chunk 的 `start_txid` 作 `base`；loopback 保持零开销快路径，且避免串行/流水线混用导致基线失配。
- **理由**：允许每 lane 多帧在途即可重叠 RTT；capture→owner 这一跳此前同步，吞吐 ≈ chunk/RTT。
- **结果**（2 节点 hot-row UPSERT，`failures=0`）：loopback c=128/512 与串行持平（26,409 / 28,922 TPS）；5ms 单向 c=1024 **23,994 → 29,289（+22%）**；20ms 单向 c=1024 **8,576 → 13,287（+55%）**。
- **测试**：`TestDrainAdvancesOnlyContiguousAcks`、`TestDrainPropagatesChunkError`、`TestOrderedDispatcherDispatchesInTxidOrder`、`TestOrderedDispatcherFailsScopeOnGapTimeout`、`TestCommitBinaryPipelinedFleet`；全量 `go test ./...` 与关键包 `-race` 通过。
- **修复的真实缺陷**：① orderer 用首个到达 chunk 初始化基线 → 改为显式 `base`；② capture `poll` 无新事务时提前返回跳过 `drain` → ack 搁置死锁 → 改为 poll 开头先 drain。
- **边界/后续**：仍未做受控 checkpoint/truncate（需 snapshot/link apply）；`orderedDispatcher` 对永久缺口只让调用方超时，未做 scope 淘汰（生产需补）；跨主机真实 RTT 与 workerd 接入待测。
  - **修订（ADR-049）**：受控 checkpoint + KindSnapshot + 恢复 apply 已实现。
  - **修订（ADR-170）**：`orderedDispatcher.sweep` 已在 `Do` 入口调用（空闲 scope 主动淘汰）；`dosupervisor.SyncAll` 改为跨文件有界并发提交（DO/workerd 接入），跨主机真实 RTT 仍是环境残余。

---

## ADR-049 受控 checkpoint + KindSnapshot + 恢复 apply ✅

- **决策**：
  1. `cellstore.Cell.SnapshotPages` 用 `VACUUM INTO` 产生一致全页镜像，作为 `KindSnapshot` 来源；
  2. capture 在 `wal.Cursor` 报告 checkpoint/截断时，先 `drain` 在途 chunk，再发一个全页 `KindSnapshot`（复用 WAL2 page-map），随后以新 WAL 世代继续 delta；快照不占 txid，barrier 语义不变；
  3. 受控 checkpoint 用显式 `Capture.Checkpoint(ctx)`（在静默期调用）：`cellstore.CheckpointTruncate` 释放读锁 → `wal_checkpoint(TRUNCATE)` → 重获读锁；capture 下一次 poll 观测到 salt 轮换并发快照。**不做自动截断**（见下）。
  4. `internal/restore.ApplyFile` 将「最后 snapshot + 其后 delta 按 txid」逐页写入真实 SQLite 文件并 `fsync`，要求 snapshot 覆盖全部页否则报错。
- **理由**：此前 checkpoint 被视为 fatal、WAL 无界增长、且没有真正的 apply → 恢复不可用。这是恢复正确性的最后一块。
- **结果**：端到端测试 capture→(deltas+snapshot+deltas)→`ApplyFile`→真实 SQLite，`integrity_check=ok`、数据完整；`TestApplyFile*`、`TestCaptureEmitsSnapshotOnCheckpoint`、`TestCaptureChainRestores`、`TestContinuousWritesWithCheckpointRestore` 通过（含 `-race`）。loopback c=128 压测无回退（25,331 TPS / p50 4.9ms / p99 8.6ms）。
- **关键修正**：快照最初用 `VACUUM INTO`，会**重排页号**，使其后的 WAL delta 套错页 → 恢复出 malformed DB。改为 checkpoint 回填后**直接读 DB 文件**（页号稳定，与 delta 一致）。
- **数据准确性校验**：2 节点 `sqlbench -unique` 写 5,000 唯一 key（`fail=0`，源库 integrity ok）；从 follower 复制链（108 段）用 `cmd/restoreverify` + `restore.ApplyFile` 恢复 → **5000/5000 行、0 缺失、0 错值、integrity_check=ok**。
- **代价/边界**：**自动截断未完成**。`Capture.Snapshot`/`Checkpoint` 需在**静默期**调用：尝试「暂停 writer + TRUNCATE + 水位」自动截断时，遇到 `database/sql` 连接池与 writer 锁的交互死锁（长期读锁占 1 连接，`Put` 持 `w.mu` 等连接）。已去掉长期读锁（避免饥饿），但连续写入下的安全截断仍需完整接管时序 + 更谨慎的连接管理；在此之前 WAL 随写入增长。`KindLink`/paged 未用。
- **后续**：两连接 read-lock 接管、跨主机真实 RTT、workerd DO 接入。

---

## ADR-050 连续写入下的安全 WAL checkpoint 接管 ✅

- **决策**：capture 在 WAL 超过阈值且无在途 chunk 时，通过 `SetCheckpointer` 钩子执行安全截断：
  1. `writer.WithPaused` 阻塞新的 `Put`（串行写者，paused 期间 committed 水位稳定）；
  2. `CheckpointTruncate`：短 `busy_timeout=500ms`、独立连接执行 `wal_checkpoint(TRUNCATE)`，**不长期持读锁**；
  3. 在 pause 内读取 `watermark = writer.Committed()`（TRUNCATE 已回填全部帧，DB 文件即当前态）；
  4. 恢复 writer；读取（截断后稳定的）DB 文件得到全页快照；
  5. 发 `KindSnapshot`（`StartTxID=EndTxID=watermark`）→ `cursor.Reset()` → `nextTxID=watermark` → barrier 推进到 watermark。
  pause 后新提交进入新 WAL，成为 txid > watermark 的 delta，因此**没有任何 ticket 在持久证明前被释放**。
- **连接/锁管理**：`MaxOpenConns=3`（writer + 读锁 + checkpoint/Conn 余量）；**不长期持有 SQLite 读锁**（早期在 `Capture.New` 里长期 `AcquireReadLock` 导致 `Put` 持 `w.mu` 等连接、读锁占另一连接 → 连接饥饿死锁，sqlbench 全挂）。
- **理由**：WAL 接管思路（回填 + 受控截断）能保证快照与 delta 对齐，同时要避免长期持读锁在 `database/sql` 池下的饥饿问题——用「pause + 短 TRUNCATE + 文件快照」达到同等正确性。
- **结果**（2 节点，`failures=0`，源库 `integrity=ok`）：
  - 持续写入 + 自动 checkpoint（512KiB）写 5000 唯一 key → 从 follower 复制链（154 段）恢复 **5000/5000 行、0 缺失、0 错值、integrity_check=ok**；
  - loopback c=128 无 checkpoint **29,602 TPS / p50 4.19ms / p99 9.06ms**；ckpt=4MiB 22,237 TPS（耗时 +约 25%）；
  - loopback c=512 ckpt=4MiB 26,196 TPS；20ms 单向 c=1024 ckpt=4MiB **16,274 TPS / p99 98.7ms**。
- **测试**：`TestContinuousWritesWithAutoCheckpointRestore`（持续写入 + 自动截断 + 链恢复逐 key 校验）、`TestContinuousWritesWithCheckpointRestore`、`TestCaptureChainRestores`、`TestApplyFile*`；全量 `go test ./...` 与关键包 `-race` 通过。
- **orderedDispatcher 缺口淘汰**：按 scope 记录 `lastUsed`，惰性清扫（TTL=1min）淘汰空闲 scope 并让被缓冲的请求以错误返回（`TestOrderedDispatcherEvictsIdleScope`），避免永久卡住与 map 无限增长。
- **边界**：checkpoint 期间 writer 短暂停顿（阈值越大越少）；跨主机真实 RTT 与 workerd DO 接入待测。

---

## ADR-051 workerd DO → WAL → LTX → cell-agent output gate 接入（不改 workerd）✅

> 状态：**设计 + 最小 spike 已实现并端到端验证**。不改 workerd（ADR-001）。

- **背景**：stock workerd 原生 DO + SQLite 已跑通（P0.7），actor `-wal` 可被外部只读解析（A1 实测）。缺的是"**响应的输出门**"——DO 的 `fetch()` 返回前，其 SQL 提交必须已被 cell-agent 证明持久（fleet follower fsync 或 bucket），否则调用方可能基于"可能丢失"的值行动。
- **约束**：不能改 workerd；不能用 FUSE 以外的方式拦截其 write/fsync（FUSE 方案见 durable-objects.md，代价大）。
- **方案对比**：
  1. **host binding `sync()`（推荐）**：由 `workerLoader`/`user-runtime` 注入一个 host 服务（如 `env.CELL_SYNC`），租户 DO 在执行写后、返回前调用 `await env.CELL_SYNC(scope, seq)`；host adapter 收到后：
     - supervisor 捕获 actor `-wal` 的已提交事务（`internal/wal`，salt 轮换即重定基并触发快照，A1 已验证）；
     - 生成 LTX（WAL2 page-map）并 `POST /v1/internal/commit_binary`（已有）；
     - `sync()` 在 **fleet/bucket 证明**后才 resolve → DO 响应才返回（输出门）。
     - 本质是把 `docs/durable-objects.md` 的 "host adapter 返回前调用 cell-agent.sync" 落地为 **binding 调用**，无需改 workerd。
  2. **FUSE 拦截**：workerd `localDisk` 放到 FUSE 卷，由 FUSE 层在 `fsync` 返回前完成本地落盘 + 复制（LiteFS 模式）；**免显式 sync**，但引入内核依赖与写放大，且 workerd checkpoint/salt 轮换需在 FUSE 层对齐（A1 实测 1000 页一次）。
- **验收标准**：真实 workerd DO + host binding；每个 DO 请求在 SQL 提交后调用 `sync()`，`sync()` 返回前 cell-agent 已完成 fleet 证明；测出**真实 DO SQL→fleet 端到端 p50/p99 与 TPS**；`kill -9` 后 RPO=0。
- **与"在引擎内做输出门"的差异**：我们不改 workerd，因此用 host binding 显式 `sync()`（或在 DO 内 `state.waitUntil` + binding）。这是 ADR-001 的必然代价。
- **代价/风险**：租户代码必须调用 `sync()`（或框架层自动注入）；`sync()` 增加一次跨进程往返；stock workerd 的 1000 页 autocheckpoint 使 actor 每 ~1000 写产生快照边界，需在 supervisor 侧正确处理（ADR-049）。
- **已实现 spike**（`cmd/cell-supervisor` + `workerd/spikes/p0/gate/`）：
  - workerd DO worker：`sql.exec(写)` → `await env.GATE.fetch("http://gate/sync")`（`GATE` 为 external service 绑定）→ 收到 `proof=fleet` 后才返回；
  - `cell-supervisor`：`/sync` 用 `internal/wal.Cursor` 捕获 actor `-wal`（salt 轮换→发全页 `KindSnapshot`，否则发 WAL2 page-map delta），经 `sqlcapture.HTTPCommitter` 提交 cell-agent `/v1/internal/commit_binary`，**证明返回后**才响应 200。
- **结果（真实 workerd 2026-06-15，双 cell-agent，`failures=0`；`cmd/gatebench` Go keep-alive 客户端，`-d 4s` warm 300）**：
  - 输出门生效：DO 响应含 `proof=fleet`；
  - **单 actor 服务端上限**：门路径 c=1 **301 req/s**（p50 3.16ms）→ 饱和 c=64 **526 req/s**（p50 132.74ms）；对照裸 workerd DO（`plain.js`，无门）c=1 **860 req/s**（p50 1.11ms）→ c=4 **988 req/s**。即输出门在关键路径增加 ~2ms/req（supervisor WAL 捕获 + owner→follower fleet 证明）。
  - TPS 不随并发增长（workerd DO 单线程 + supervisor 每 actor 串行），p50 随 c 线性上升；延迟优先 c=1–4（p99 5–13ms），吞吐优先 c≥16。早前逐请求 `curl` 的 280/88/14 是**客户端受限**，已修正。
  - **数据准确性**：从 follower 复制链（502 段）恢复 actor DB → `t.n=520`（20 预热+500）与源完全一致，`integrity_check=ok`。
- **多 DO 实测（单 workerd，`GET /aN`，`-actor-dir` 多 actor supervisor，c=32×N）**：输出门 TPS 553/738/752/790（N=1/2/4/8），裸 DO 对照 855/849/811/794。**裸 workerd DO 在 1→8 actor 间完全不平移** → 瓶颈是**单个 workerd 进程的提交路径（每写 fsync）**，非 actor 串行/门/cell-agent；门开销 N=1 时 ~35%，N≥4 被 workerd 上限掩盖。**"多 actor 分片近线性"假设被否定（单进程内）**：需更多 workerd 进程或降低每请求 fsync。
- **批量化验证（框架层组提交，`workerd/spikes/p0/gate/batch.js`）**：一个请求内做 k 次写（workerd 自动合并为 1 次提交），**对该批只做一次门证明**。c=8：门 writes/s 随 k 线性：k=1→531、16→7,360、64→29,824、256→**110,080**（对比"1 写/请求"的 531，~207×）；无门对照 924/14k/51k/151k。数据准确性：gated 400 写后从 follower 链（7021 段）恢复 `t.n` 完全一致、integrity ok → **批量化不破坏 RPO=0 门语义**。结论：绕开 ~900 提交/s 墙靠**提高每请求写数**（请求边界/API 形态），非 SQL 写法；门成本被批量摊销。
- **平台侧组提交 wrapper（`workerd/wrapper/groupcommit.js`）**：租户只声明 `apply(op)`；wrapper 缓冲并发 `submit(op)`，一个事件内应用整批 + **一次门证明**。实测 1 op/请求、gated、`windowMs=3`：req/s 160/936/2501/3196/**3637**（c=1/8/32/64/128），同一负载不攒批 ~530 → **~6.9×**；`avg_batch≈23`。数据准确性：200 次顺序 op 从 follower 链（2500 段）恢复 `t.n` 精确一致。权衡：c=1 单请求等 `windowMs`（→ 生产用自适应窗口）；每批一次门 RTT 在关键路径。见 `workerd/wrapper/README.md`。
- **结论/边界**：证明"**不改 workerd 也能做出真实 DO SQL→fleet 输出门**"；上限为 **workerd 进程级**（~850–990 提交/s，fsync 约束，**按事件合并写**）；批量化后 writes/s ∝ 每请求写数（已验证 110k）；非 DO 的 Go 组提交/流水线路径（ADR-044/048）可达 29k TPS；`cell-supervisor` 每 actor 串行；生产应把 capture 放进 cell-agent 进程内或用持久流（ADR-047）。

---

## ADR-052 cellstore per-scope cell 缓存（cell-agent SQLite 接口）✅

> 状态：**已实现并实测**。

- **背景**：cell-agent 的 KV 接口（`/v1/kv/put|get`）此前每请求 `Store.Open`：`sql.Open` 新建连接池 + `migrate`（4 条 DDL）+ `Close`，**无缓存**。实测 PUT c=1 仅 274 rps、c=32 ~3k rps——瓶颈是连接池/DDL 抖动而非 SQLite 写入。
- **决策**：`cellstore.Store` 增加按 scope（DB 路径）缓存的**长生命周期 `*Cell`**，经 `Store.Cell(ctx, sc)` 获取；`Open` 保留为一次性、调用方自持并 `Close` 的路径；新增 `Store.Close()` 统一关闭缓存。KV 处理器改用 `Store.Cell` 且不再 `Close`；cell-agent 退出时 `store.Close()`。`*sql.DB`/`Cell` 并发安全；`MaxOpenConns=3` 不变（1 写者 + 读锁 + headroom）。补 `TestCellCachesAndReopensAfterClose`、`TestCellConcurrentOpenAndPut`（含 `-race`）。
- **结果（`cmd/kvbench`，同一 owner，`failures=0`）**：

  | 操作 | c | before | after |
  |---|---|---|---|
  | PUT | 1 | 274 rps (p50 3.53ms) | **3,050 rps (p50 0.30ms)** |
  | PUT | 32 | 2,978 rps (p50 2.86ms, p99 106ms) | **5,442 rps (p50 4.09ms, p99 26ms)** |
  | GET | 32 | 6,291 rps (p50 2.80ms, p99 37ms) | **12,864 rps (p50 1.41ms, p99 15ms)** |

  - c=1 PUT 提升 **11×**；GET c=32 ~2×；p99 大幅下降（PUT 106→26ms，GET 37→15ms）；PUT 上限 ~5.2k、GET ~12k rps。
- **边界**：缓存以 scope 为键、**进程内**有效（owner 唯一即 OK）；海量不同 scope 的 KV 用法会让缓存无界——当前受租户 ns 数约束，如需要再加 LRU/上限。

---

## ADR-053 do-runtime host-actor + facets 与 supervisor 生命周期 ✅实现

> 状态：**设计已定；实现属 P3**（P0 已证 workerd WAL 可观察；本 ADR 固化调研结论，供 P3 直接落地）。

- **背景**：P3 交付 do-runtime（原生 facet + supervisor），需要一套 stock workerd 下的宿主 actor / supervisor 工程方案。
- **已实测（我们的 pinned workerd 2026-06-15）**：
  - ✅ `ctx.facets` **存在**（DO facet API 可用）；facet 的 `class` 必须是 `DurableObjectClass`（裸类/普通 namespace 绑定会报 TypeError），即必须来自 `workerLoader.getDurableObjectClass()`。
  - ✅ capnp `durableObjectNamespaces[...].preventEviction = true` **可解析并启动**。
- **决策**：
  1. **host actor + facets**：do-runtime 用一个 host DO 托管大量租户 facet（`ctx.facets.get(name, () => ({class, id}))`，`class` 来自 `workerLoader.getDurableObjectClass(className,{props})`）——一个稳定存储 shard / 一套原生 actor 栈；租户代码不改（`class` 由 loader 解析）。
  2. **`preventEviction` 两变体**：resident（`preventEviction=true`，避免空闲后重建 native actor/facet/SQLite 栈）与 evictable（省略），**共享同一 worker 定义，仅 namespace 选项分叉**；用编译期开关选变体。
  3. **每 class 固定 shard 数**（如 16）：`shard = hash(objectName) % N`，owner scope 含 shard → 把 DO 负载摊到多个 host actor，同时保持 owner 唯一。
  4. **supervisor 生命周期（Go 实现）**：PID1 spawn `workerd serve <config>`；并行 renew 任务，**renew 失败即 fail-closed 终止 child**；`SIGTERM/SIGINT` → 停 renew → drain（**只走 `127.0.0.1`**）成功则对 DO **SIGKILL**（避免 workerd post-SIGTERM 半死 listener 造成接管 504），失败则 SIGTERM 并保留 lease；watchdog 超时 SIGKILL；**时序自校验** drain < owner_ttl、shutdown > drain + buffer。
  5. **D1 read cache 思路**（后置）：单条 `SELECT`/`WITH` + 无写关键字 + 无 volatile 函数才缓存；**写即 `mutationVersion++` 全清**；TTL/条目/字节三重上限；token 防"读发起后被写"落旧值。
- **边界**：只借"进程/actor 层"的工程手法；owner/lease 用 CellHive 自己的 **bucket 条件写 + epoch fence + RPO=0 复制**（无共享盘），不依赖外部租约存储。

---

## ADR-054 快照分页（大 cell 快照拆段）✅

> 状态：**已实现并测试**（roadmap P1「快照/paging」）。

- **背景**：快照 = 整库全页镜像，此前编码为**单个** `KindSnapshot` 段。库大于 `maxSegmentBytes`（64 MiB，`internal/server`）时根本无法快照——P1 的硬缺口。
- **决策**：`ltx.EncodeSnapshotParts` 把一个快照拆成多个 `KindSnapshot` 段（共享 txid watermark、相同 `commit`、页范围不重叠且按页号升序），分片信息放 **LTX header `flags`**（bit15=分页、bit0..14=part index），段名 `<txid>.p<part>.snapshot`；放得下时仍写单段未分页形式（`flags=0`，向后兼容）。`restore.ApplyFile` 取最大 watermark 快照、合并其所有分片，再按 txid 套用 delta。预算 `ltx.DefaultSnapshotPartBytes`=8 MiB（< `maxSegmentBytes` 64 MiB，单段即单请求）。
- **落点**：`internal/sqlcapture` 的 `snapshotNow`、`cmd/cell-supervisor` 的 actor 快照均改用分页编码。
- **验收**：`internal/ltx/snapshot_parts_test.go`（单段未分页 / 分片预算·命名·页并集 / 预算过小 / 页不连续）；`internal/restore` 的 `TestApplyFilePagedSnapshotAndDelta`（分片快照 + delta → 行与 `integrity_check=ok`）。全量 `gofmt/build/vet/test` + `-race`（ltx/restore/sqlcapture）绿。
- **compaction 折叠原语（本次一并实现）**：`restore.Compact(chain, maxPartBytes)` 把一条 chain（snapshot + deltas）折叠为**单个**（必要时分页）快照，覆盖链中最高 txid，丢弃被覆盖的旧页版本；`restore` 抽出 `mergeChain` 供 `ApplyFile`/`Compact` 复用。测试 `TestCompactFoldsChain`（段数减少、watermark 正确、还原行与 integrity）。这是 L0→L1 的**折叠内核**。
- **compaction 编排（本次一并实现）**：新增 `internal/compaction.Compact`——按阈值（`MinSegments`/`MinBytes`，环境变量 `CELLHIVE_COMPACTION_MIN_SEGMENTS`(64)/`_MIN_BYTES`(64 MiB)）折叠当前 L1 基线 + 更新的 L0 delta 为新的 L1 快照，写 `cells/<scope>/ltx/e<epoch>/L1/` 对象与 `L1/manifest.json`（`min_txid`/`max_txid`/`objects`/`commit`/`page_size`）。`replica.Restore` **优先读 L1**：有 manifest 时只读其 `objects` + `txid > max_txid` 的 L0 delta，否则读整条 L0 链；`ListL0Segments` 排除 L1。cell-agent 起后台循环（`CELLHIVE_COMPACTION_INTERVAL`，默认 30s），对 `owner.Manager.OwnedScopes()` 逐个折叠，写前用 `Verify` 复核 node+epoch（失去租约则不写 manifest）。**未做**：L0/L1 旧对象的 GC（`Bucket` 接口暂无 Delete，由 manifest 指针取代）；**稀疏文件按需 paging**（冷启动不整库下载）。
- **真实 E2E（双 cell-agent，`CELLHIVE_COMPACTION_INTERVAL=1s`、`MIN_SEGMENTS=1`）**：`sqlbench` 写 5000 事务（`failures=0`、`integrity_check=ok`）后，后台把 **159 个 L0 段折叠为 1 个 L1 对象**（`5000.snapshot`）+ manifest（`min_txid=32`、`max_txid=5000`、`commit=5`）→ 接管只需读 1 个对象（目标 ≤ ~50，达成方向）。日志：`compacted scope=cpt/__kv__/main inputs=159 parts=1`。
- **连续性校验（正确性）**：`restore` 现要求 delta 自快照 watermark 起 **txid 连续**；有间隙（如已 ack 但对象未上传完）→ fail closed，避免折叠/还原出"静默过期"的库（`TestApplyFileRejectsTxIDGap`）。

---

## ADR-055 按需分页原语（页索引 + 稀疏 materialize）与 snapshot watermark 一致性修复 ✅

> 状态：**已实现并测试**。

- **背景**：roadmap P1「paging」要求「大 cell 采用稀疏文件 + 按需分页，冷启动不必整库下载」。此前 restore 只能整库 materialize（`ApplyFile` 把全部页读进内存再写整文件）。
- **决策（按需分页原语）**：
  - `ltx.PageMapNumbers` / `ltx.PageMapLookup`：只扫页号 / 只取单页，不整段解码拷贝。
  - `restore.IndexChain(segments)` → `PageIndex`：记录每页最终版本所在的 part（不物化页数据），套用与 `mergeChain` 相同的排序与 txid 连续性规则。
  - `PageIndex.Page(pgno)` 按需取单页；`PageIndex.Ranges()` 返回已定义页的连续区间；`PageIndex.SparseFile(dest, ranges)` 写出满长度、只填指定区间的**稀疏文件**（其余为 hole），内存有界。全区间填充与 `ApplyFile` **字节级一致**。
  - CLI：`restoreverify -pages "1-5,10"`（稀疏恢复）、`-list`（打印链头 kind/start/end/crc，用于诊断）。
- **正确性修复（snapshot watermark 必须与镜像一致）**：`poll` 检测到 checkpoint 时调用 `snapshotNow` 却**没有先 checkpoint 回填**，会把「writer 已 committed 到 N、但 DB 文件仍是旧镜像」的页标成 watermark N；随后 delta 从 N+1 续，导致 `1..N` 的事务被**静默丢失**（真实 E2E 复现：两个快照 payload 逐字节相同却分别标 watermark 0/16，full restore `integrity` 失败、`keys=0`）。修复：新增 `rebaseline`——经 `checkpointer`（暂停写者 + TRUNCATE 回填 + 读 W0）后再读页，保证 watermark 与镜像一致；`Snapshot()` 与 `maybeAutoCheckpoint` 复用统一的 `emitSnapshot`。
- **验收**：`internal/restore` 的 `TestPageIndexAndSparseFile` / `TestPageIndexRejectsGap` / `TestPageMapNumbersAndLookupRoundTrip`；`internal/sqlcapture` 的 `TestRebaselineSnapshotReflectsCommittedWrites`；真实 E2E（sqlbench 2000 事务）full restore `integrity=ok`，`restoreverify -pages "1-2"` → `filled=2`、满长度、hole 正确。全量 `gofmt/build/vet/test` + `-race` 绿；不改 workerd、无新依赖。
- **未做**：把 `PageIndex` 接到 **SQLite VFS / 冷启动按需拉取**消费者（真正实现"不整库下载"）；页索引对象（免于为建索引下载全部 part）。

---

## ADR-056 冷启动按需拉取（L1 页索引对象 + ranged-get PageFetcher）✅

> 状态：**已实现并测试**。

- **背景**：ADR-055 的 `PageIndex` 仍需把整条链的 payload 读进内存才能建索引；"冷启动不必整库下载"需要一个**持久化页索引** + **单页 ranged 读**。
- **决策**：
  - 新增 `replica.PageIndex`（对象 `L1/index.bin`，magic `CIDX`）：每个 L1 对象的 key + `page_size` + `commit` + **升序页号表**；由 `compaction.Compact` 在写完 L1 对象后写入（`manifest.json` 仍是提交点）。
  - `replica.NewPageFetcher(ctx, scope, epoch)`：读索引 + 读取更新的 L0 delta（未折叠、按构造很小，整段读）；`Page(ctx, pgno)`——L0 命中优先，否则按页号表二分算出该页在 L1 对象内的字节偏移（`ltx.HeaderSize + ltx.PageEntryOffset`），用 `Bucket.RangedGet` 取 `4+pageSize` 字节并校验页号；`Materialize(ctx, dest, ranges)` 复用 `restore.SparseFileFunc` 按需填充（未填为 hole），**内存只保留一页 + 小型 L0 集合**。
  - CLI：`restoreverify -bucket <dir> -scope .. -epoch .. [-pages ..]`。
- **实测（双 cell-agent + 后台 compaction，sqlbench 3000 事务）**：桶内出现 `L1/{3000.snapshot, index.bin, manifest.json}`；`-bucket` 全量按需恢复 → `filled=5, integrity=ok, keys=1`；`-pages "1-2"` → `filled=2`、满长度、尾部 hole。单测 `TestPageFetcherOnDemandFromL1Index`（L1 ranged-get + 更新 L0 覆盖 + 全量 == `ApplyFile` + 稀疏 hole）。
- **旧对象 GC（本次一并实现）**：`compaction.Options.GC` 在新 manifest 提交后删除被取代的对象——不再被 manifest 引用的旧 L1 对象，以及所有 segment 都已折叠（`EndTxID ≤ 新 watermark`）的 L0 对象（`replica.DeleteObject`）。cell-agent 后台默认 `GC: true`。测试 `TestCompactGarbageCollectsSupersededObjects`；真实 E2E（sqlbench 2000 事务、折叠 127 输入）后 `ltx/e1/` 下**只剩 `L1/{snapshot,index.bin,manifest.json}`（L0 计数 0）**，按需恢复仍 `integrity=ok`。
- **边界（未做）**：SQLite **运行期**懒读仍需 VFS（本 ADR 交付的是"按需取页 + 稀疏物化"，不是运行期 VFS）；页索引对象未做增量更新（每次 compaction 重写）。
- **消费方边界（重要）**：`PageIndex`/`PageFetcher`/`SparseFile` 的**消费方是 do-supervisor（DO facet/host 文件）与 `cmd/restoreverify`**；**cell-agent 自己的 cell（KV/D1/Queue/Workflow/Vectorize/control）打开路径不走它** —— `cmd/cell-agent` 的 `store.Hydrate` 是 `rep.LatestEpoch` → `replica.Restore`（整读 manifest 列出的 L1 对象 + 未折叠 L0 段）→ `restore.ApplyFile` **一次性写出整库**。即：KV/D1 冷恢复是"整 cell 物化（少量 L1 + L0 尾巴）"，不是"只拉工作集页"；逐页 ranged 传输目前只发生在 DO 侧（`Materialize(dest, nil)` 仍填满整库，只是按页取、内存有界）。

---

## ADR-057 drain token + 优雅 handoff + node-log/recovery 完整化 ✅

> 状态：**已实现并测试**（P1 第二项）。

- **背景**：cell-protocol §7 的 drain token（M-07）与优雅 handoff 未实现；node-log/recovery 是 P0 最小实现（ADR-037 C/D/E 要求完整化）。
- **决策**：
  - `internal/drain`：bucket `fleet/drain-token.json`（条件创建抢占、CAS 续期/过期抢占、TTL 30s、`Release` 删除、`Wait` 退避重试）；`Now` 可注入便于测试。
  - **优雅 handoff**（`cmd/cell-agent` + `server.SetDraining`）：收到 SIGTERM/SIGINT **立即置 draining**（`/v1/internal/claim` 返回 503 `draining`，停止接受新 cell）；HTTP 静默后 `performHandoff`——抢 drain token（串行化并发关停）→ seal 本节点 node-log（给下一个 owner 走 recovery fast path）→ 释放所有 owned scope 的 owner 记录 → 释放 token。
  - `recovery.RecoverNode`：列出死节点所有 open/recovering session（sealed 走 fast path），逐个 recovery（CAS recovering → 从 followers 收齐 Held 段 → 上传 bucket → sealed）。新增 CLI `cmd/recoververify`。
- **正确性修复（recovery 暴露的真实 bug）**：recovery 把 follower 的**单段**追加回桶，而 owner 之前是**成批**上传 → 同一逻辑段以两种粒度存在 → restore 报「duplicate page」/重复 delta（`mergeChain` 报 snapshot has duplicate page）。修复：`ltx.Header.ID()`（`epoch:kind:start:end:CRC`）作为段身份；`replica.Restore`、`compaction.Compact`、`PageFetcher` 按 ID 去重，保留一份逻辑副本。
- **验收（单测）**：drain token 独占/续期/TTL 抢占/非持有者 release no-op/`Wait` 重试；`server` draining 拒新 claim；`RecoverNode` 列节点 + sealed fast path + 二次 no-op；restore 去重（batch+单段同存）。全绿。
- **验收（真实 E2E）**：
  • 优雅 SIGTERM：node-log `open` → `sealed`；owner 记录释放（absent）；drain token 释放（absent）。
  • kill -9：node-log `open`、仅 25 个 L0 对象已上传；`recoververify` 从 follower 收齐 **128 段**（**时延 0.04s**，远低于接管 ≤5s 目标）并 sealed；从桶恢复 → `integrity=ok, keys=1000`（sqlbench 1000 个 unique key 全部恢复 = **RPO=0**）。
- **边界（未做）**：接管时**自动**触发 `RecoverNode` 的编排（当前是可调用完整路径 + CLI）；§7 步骤 2 的「逐批迁移 + peer dormant 领取」协调；do-runtime 侧 takeover。

---

## ADR-058 统一定时器抽象 + 本地派发 + 单 fleet waker ✅

> 状态：**已实现并测试**（P1 第三项；对照 docs/timers-and-dispatch.md、ADR-009/ADR-033）。

- **背景**：统一定时器/本地派发/单 fleet waker 此前不存在（无独立 scheduler 服务，ADR-009）。
- **决策**：
  - `internal/timer`：`Timer{DueAtMs,Kind,Scope,Occurrence,Token}`，`Kind ∈ {do-alarm,cron,queue-delay,queue-retry,workflow-sleep,workflow-timeout}`；`TokenFor = sha256(scope|kind|dueAt|occurrence)`（ADR-033 去重键）；`Store` 落在**所属 cell 的 SQLite**（复用 cellstore 缓存 cell）：`timers(due_ms 索引)` + `fired(TTL)`；`Upsert/Due/MarkFired/IsFired/Prune`；`Registry` 记录持有 timer 的 scope。
  - **本地 due 派发**：`timer.Runner` 轮询 registry 内 scope 的 `Due`（bounded batch），`DispatchDue` 成功后才 `MarkFired`，失败保留重试（**at-least-once**）；`Dispatcher` 接口 + `NoopDispatcher`；HTTP 实现 `internal/dispatch.HTTPDispatcher` POST 到 `user-runtime` 逻辑服务名（**无节点表**）。
  - **单 fleet waker**：`internal/waker`——bucket `fleet/waker.json` 条件创建/CAS + TTL 选举（同一时刻至多一个 leader）；leader 只对 **owner 过期** 的 timer scope（`owner.Manager.DeadScopes(class)`，冷路径 List，**不建 bucket 计时索引**）兜底派发；非 leader 不派发。
  - **接线**：server 加 `POST /v1/internal/timer/upsert`（写入所属 cell + 注册 scope）；cell-agent 按 `CELLHIVE_TIMER_INTERVAL` / `CELLHIVE_DISPATCH_URL` / `CELLHIVE_WAKER_INTERVAL` / `CELLHIVE_WAKER_TTL` 启动 runner 与 waker。
- **验收（单测）**：store（due 排序、去重 token、fired TTL、非法 kind、per-cell 隔离）；runner（恰好一次、失败重试、批量上限）；waker（唯一 leader、TTL 抢占、非 leader 不派发、failover）；`owner.DeadScopes`；server timer upsert；dispatch HTTP。
- **验收（真实 E2E）**：本地 runner 对 2 个到期 timer **恰好各派发 1 次**（sink 记录 2 条），同一身份 re-upsert 后仍为 2（fired 去重）；waker 唯一 leader=node-b，`kill -9` 后 TTL(2s) 内 **node-a 接管**。
- **边界（未做，留后续）**：cron 分数/时区、queue claim/ack/DLQ 具体语义、workflow sleep/timeout 与状态机对接、do-alarm 从 supervisor 提取 due（A2 表结构已有，派发接线留 P3）、timer cell 的 resident/pinned 策略、waker 退避参数细化。

---

## ADR-059 owner 解析库 + 端点 + 非 owner 转发 ✅

> 状态：**已实现并测试**（P1 第四项；ADR-003、docs/cell-protocol.md §4/§4.1）。

- **背景**：ADR-003 把 owner 解析定为 **Go 库 + 本地端点**；此前只有 `owner.Resolve*` 与 `GET /v1/internal/resolve`，缺**调用方库**与**非 owner 转发**（"任何副本可接受请求"）。
- **决策**：
  - `internal/ownerclient`：`Client{Seeds,Token,HTTP,TTL}`；`Resolve(scope)` 调 `GET /v1/internal/resolve`，返回 `Hint{Node,Role,Address,Epoch,Expiry}`；按 scope 做 TTL 缓存（stale 滞后 ≤TTL，写者仍靠 epoch 自 fence）；`OwnerURL`/`Invalidate`；`Forward` 把请求转发到 owner（内部 token + `x-cellhive-forwarded` 环防护），owner 返回 409 时失效缓存并**重试一次**。~~种子来自 `CELLHIVE_CELL_AGENTS`~~ —— **该 env 已删（ADR-136）**：`Client` 的种子构造无调用者，服务端只用 `Hint`/`OwnerURL`/`ForwardedHeader`，peer 列表改由 `nodes/*` lease 的 `PeerURL` 提供。
  - 服务端：`/v1/internal/resolve` 已返回 owner 地址/epoch；`requireOwnerEpoch` 增加"**本地须为 owner**"校验（否则 `owner.ErrNotOwner` → 409 `not_owner`）；`POST /v1/internal/commit`、`/v1/internal/commit_binary`（及 `/v1/internal/append`）在「本地非 owner、owner 未过期且含 Address」时**原样转发**给 owner（方法/路径/查询/body/内部 token）；已带环防护 header 的请求**不再转发**（fail closed）。
- **验收（单测）**：ownerclient（缓存命中/失效、无 owner、转发到 owner、409 失效重试一次）；server 转发（owner+非 owner 共享桶：向非 owner 提交 → 转发 → owner 落桶 200；环防护请求 → 409）。全绿。
- **验收（真实 E2E）**：双 cell-agent；claim 在 node-a；从 node-b `resolve` 返回 `owner.address=127.0.0.1:7001, epoch=1, expired=false`；`realbench -owner http://<node-b>`（**非 owner**）200 个提交 → **`mode=fleet, failures=0, p50 6.57ms, p99 10.25ms, rps≈1163`**（经转发由 owner 完成 fleet 证明）；带 `x-cellhive-forwarded` 的请求 → **409 not_owner**。
- **边界（未做）**：do-runtime/user-runtime 侧库接入（库已就绪）；WATCH 式解析快照（当前点查 + TTL 缓存）；转发大 body 的缓冲上限细化。

---

## ADR-060 控制面骨架（应用/版本/路由/密钥，按 app 分片）✅

> 状态：**已实现并测试**（P1 第五项；docs/control-plane.md、routing.md、security.md；ADR-012/029/030/031/036）。

- **背景**：控制面此前无实现（roadmap P1「控制面骨架 + routing/security 落地」）。
- **决策**：
  - `internal/control`：对象模型（App / Worker / **不可变 Version** / Route / Binding / Resource / Secret / Audit）存于**按 app 分片的 control cell**（`<ns>/__control__/main`，复用 cellstore SQLite；全局 app 注册在 `__platform__/__control__/main`）。`Deploy` 分配不可变版本号并**在同一 DB 事务内**写版本 + 切 active 指针；`Promote/Rollback` 切指针（记录 previous）；`CreateApp/CreateResource/PutRoute/DeleteRoute/Audit`。
  - **信封加密**（security.md）：随机 DEK（AES-GCM）加密值，根密钥（`CELLHIVE_SECRET_KEY`，base64/hex 32B，存于 cell 之外）包裹 DEK；只落 wrapped DEK + 密文；根密钥缺失 → secrets **fail closed**（`ErrNoEnvelope`）。
  - **路由投影**（ADR-031 纯拉取）：`Projection()` 汇总全部 app 的 routes + 每个 worker 的 active version；ETag 对**稳定内容**取哈希（排除 `at_ms`），无变化 → **304**。
  - **独立 admin 监听** `:8082`（`CELLHIVE_ADMIN_TOKEN`）：控制面**写端点只挂 admin mux**；数据面 `:7001` 仅暴露 `GET /v1/control/routes`（内部 token）供 user-runtime 拉取 → 控制写在数据面 **404**（security.md 分监听/分鉴权）。
  - CLI `cmd/cellhive`：`app create` / `resource create` / `deploy` / `promote` / `rollback` / `route add|rm` / `secret put|get` / `routes` / `audit`。
- **验收（单测）**：`internal/control`（信封往返/错误根钥、app+资源+保留 ns、deploy 不可变 + promote/rollback、投影 + ETag 随 promote 变化、secret 往返 + 无信封 fail-closed、audit）；`internal/server`（admin 无/错 token → 401、数据面控制写 → 404、投影 200 + `if-none-match` 304、deploy/secret 往返）。
- **验收（真实 E2E）**：单 cell-agent（admin :8082）→ CLI 建 app/资源 → deploy v1（带 route）/v2 → promote v2 → `routes` 投影显示 v2 → rollback → 投影变 v1（`sha1`）；`secret put`/`get` 往返 `hunter2`；无 token admin 写 **401**；`:7001` 控制写 **404**；条件拉取 **304**；audit **8 条**（首条 `app.create`）。
- **边界（未做）**：bundle/assets 上传与内容寻址存储（ADR-030 的 presign 读取已定）；Traefik provider 下发；审计日志持久化格式与保留；OIDC。

---

## ADR-061 binding 鉴权纵深防御：scope 声明 + per-load scoped token（ADR-029 第 3/4 层）✅

> 状态：**已实现并测试**（P1 第六项；ADR-029、docs/security.md、known-issues I-01）。

- **背景**：数据面此前仅「网络隔离 + 单一共享 internal token」——持有它的人可带任意 `ns` 读写任意租户 cell（**横向越权**，爆炸半径为全局）。
- **决策**：
  - `internal/scopedtoken`：HMAC-SHA256 的 scope token，claims `{ns, kind, name, exp_ms}`（`base64url(payload).base64url(sig)`）；`Mint`/`Verify`（拒绝篡改/过期/缺字段/错密钥）。
  - `control.HasBinding(ns, kind, name)`：ns 下存在 `Resource{kind,name}`，或某 worker 版本声明了该 binding —— 授权依据来自控制面冻结的绑定元数据。
  - 服务端 `scopeAuth` 中间件，仅作用于**租户 binding 数据端点** `/v1/kv/put|get`：有 `x-cellhive-scope-token` → `Verify`；无 token 且 `RequireScope` → 403 `scope_required`；校验 `kind=kv`、query `ns` 与 claims 一致、`HasBinding` 为真；解析出的 ns 传给 handler（**不再信任 query**）。**注：`RequireScope` 开关与 legacy query 分支已由 ADR-074/075 破坏性移除。**
  - `POST /v1/internal/scope-token`（内部 token）在加载期签发 token，供 host adapter 的 binding facade 使用（**不进租户 env**）。
  - 配置 `ScopeSecret`（`CELLHIVE_SCOPE_SECRET`，**必需**）。**注：`InternalToken`/`RequireScope` 已由 ADR-074/075 破坏性移除。**
- **验收（单测）**：`scopedtoken`（往返/篡改/过期/错钥/缺字段）；`control.HasBinding`（资源 / 版本绑定 / 未知 / 保留 ns）；`server` scopeAuth（无 token 403、有 token 200、错 ns 403、篡改 403、未注册 403、错 kind 403、legacy 关闭时 200）。
- **验收（真实 E2E）**：`REQUIRE_SCOPE=true` 的 cell-agent → app+资源 → mint token → 带 token KV put/get **200**（读回 `v`）；无 token / 错 ns / 篡改 / 未注册 binding → **403**；`REQUIRE_SCOPE=false` 的 agent → legacy query ns **200**。
- **边界（未做）**：scope 校验目前只覆盖 **KV**；D1/R2/Queue 等 binding 落地时套同一中间件；binding→cell 的精确映射（当前校验 binding 已声明，实际 cell 仍由 ns 派生）；token 撤销/轮换（靠短 TTL）；`workerd/spikes/p0/host.js` spike 里 token 仍置于 loaded env（生产应由 host adapter facade 附加）。

---

## ADR-062 bundle/assets 内容寻址 + Traefik 下发 + 审计保留 + OIDC/JWT admin（P1 收尾）✅

> 状态：**已实现并测试**（对照 ADR-030/031/036、storage-and-s3.md、routing.md、control-plane.md）。

- **bundle/assets 内容寻址（ADR-030）**：`internal/artifacts`——`PutBundle`（SHA-256 → `bundles/sha256/<aa>/<sha>`，`ConditionalCreate` 去重；重复上传 no-op）、`GetBundle`/`PresignBundle`；`PutAsset`（token=内容 SHA → `assets/<ns>/<worker>/<token>/<path>`）、`GetAsset`/`PresignAsset`；路径安全校验（拒绝 `..`/绝对/空）。端点：admin `POST /v1/control/bundle`、`POST /v1/control/asset`；internal `GET /v1/internal/bundle|bundle-url|asset|asset-url`（presign 走 `Bucket.PresignGet`；不支持则 501）。租户读路径用短期 presign，不经数据面（ADR-030）。
- **Traefik HTTP provider（routing.md）**：~~`GET /v1/internal/traefik` …~~ **已移除（ADR-132）**：平台不再下发边缘配置；边缘（反代/云 LB）由运维静态配置。
- **审计保留/格式（control-plane.md 待细化）**：`control.AuditQuery(ns, limit, sinceMs)`（取最近 limit 条、按 `since_ms` 过滤）、`control.PruneAudit(ns, beforeMs)`、`control.Apps()`；端点 `GET /v1/control/audit?namespace&limit&since_ms`；`CELLHIVE_AUDIT_RETENTION`（默认 720h）由 cell-agent **每小时**后台 prune。审计 JSON 即持久化格式（键 `audit/<016d-ts>-<target>`）。
- **OIDC/JWT admin 鉴权（ADR-036 后续）**：`internal/auth`——`Authenticator` 接口、`StaticToken`（默认，头 `x-cellhive-admin-token`）、`JWTBearer`（`Authorization: Bearer`；RS256 via JWKS 或 HS256；校验签名/`exp`/`iss`/`aud`）、`JWKS`（按 TTL 缓存、刷新失败回退 stale）、`Any`（JWT 或静态 token 任一通过）。`adminAuth` 改走 `Authenticator`（`server.Deps.AdminAuth`，nil 时用 Cfg.AdminToken）。配置 `CELLHIVE_OIDC_JWKS_URL`/`_ISSUER`/`_AUDIENCE`；未配置回落 StaticToken。
- **CLI**：`cellhive bundle put <file>`、`cellhive asset put <ns> <worker> <path> <file>`、`cellhive deploy --bundle <file>`（本地 SHA-256 + 上传 + deploy）。
- **验收（单测）**：artifacts（内容寻址/去重/资产地址/路径安全/stdlib SHA）、auth（StaticToken、RS256 JWT 通过 + 错 aud/过期/篡改/错 iss/伪造签名拒绝、`Any` 回退）、server（bundle/asset 上传+读取+路径安全、traefik 生成、scope/control 既有）。全量 `gofmt/build/vet/test`（**24 包**）+ `-race` 绿。
- **验收（真实 E2E）**：`cellhive bundle put` → sha 与本地一致、桶内 `bundles/sha256/72/<sha>` 存在、`GET /v1/internal/bundle` 字节一致；asset put → `assets/acme/api/<sha>/index.html`、internal 读回 `<html>index</html>`；`deploy --bundle --route` → version 1、sha 一致；`audit?limit=1` → 1 条；配置不可达 JWKS 时 **static token 200、garbage bearer 401**。（当时的 `GET /v1/internal/traefik` 断言已随 ADR-132 移除。）
- **边界（未做）**：assets 构建管道（wrangler/esbuild 产物枚举）；Traefik provider 的部署清单接线；OIDC key 轮换/撤销；scope 校验扩展到 D1/R2/Queue（binding 落地时套同一中间件）。

---

## ADR-063 binding facade + cell-agent API（KV/D1/R2/Queue）✅

> 状态：**已实现并测试**（P2 第一项；docs/bindings.md、ADR-029）。

- **D1**（`internal/d1`，cell `<ns>/__d1__/<db>`）：`Query`（单语句→Columns/Rows 或 affected）、`Exec`（affected）、`Batch`（多语句**单事务**、失败整体回滚）；`?` 参数绑定，JSON 数字整数值规范化为 int64；端点 `POST /v1/d1/query|exec|batch?ns&db`，scope kind=`d1`。
- **R2**（`internal/r2`，键 `r2/<ns>/<bucket>/<key>`）：`Put`/`Get`/`GetRange`/`Delete`/`List`（返回 key/size/etag，limit 有界）；端点 `PUT|GET|DELETE /v1/r2/object`（GET 支持 `Range`→206）、`GET /v1/r2/list`；scope kind=`r2`；键安全校验。
- **Queue**（`internal/queue`，cell `<ns>/__queue__/<name>`，表 `messages`）：`Send`（delay + **幂等键去重**）、`Claim`（可见性 + 租约 + attempts）、`Ack`、`Retry`（退避重入队）、`Depth`；端点 `POST /v1/queue/send|claim|ack|retry`；scope kind=`queue`。`send` body 超过 1 MiB 返回 413，禁止截断入队（`TestQueueSendRejectsOversizedBodyWithoutTruncation`）。
- **KV 补全**：`DELETE /v1/kv/delete` 与 `GET /v1/kv/list`（`cellstore.Cell.List` 有界游标：prefix + after + limit）。
- **scope 鉴权泛化**：`scopeAuth(kind)` 工厂（kv/d1/r2/queue 复用同一中间件；校验 kind、ns、`HasBinding`）。
- **binding facade（host adapter，workerd JS）**：`workerd/platform/facades.js`——`makeKV/makeD1/makeR2/makeQueue/buildBindings`，把 CF 形态 API（KV get/put/delete/list；D1 prepare/bind/all/first/run/batch/exec；R2 put/get(range)/delete/list；Queue send）映射到上述端点，**闭包持有 scoped token**。
  - **关键约束（实测）**：`workerLoader` 的 env 必须可结构化克隆 → **不能把函数放进 env**（`DataCloneError`）。改为**平台注入 wrapper 模块**（`workerd/spikes/p0/host.js`）：loader 的 `modules` 传**源码字符串**（`worker.js`/`tenant.js`/`facades.js`，模块名须以 `.js` 结尾）与**纯文本 bindings**；`worker.js` wrapper 在 loaded worker 内 `buildBindings` 构造 facade，只把 facade 交给租户 → 租户 env 不含 internal token。
- **验收（单测）**：`d1`（create/insert/query、int64 规范化、batch 原子回滚、错误）、`r2`（put/get/range/delete/list、键安全）、`queue`（send/claim/lease/ack、retry+delay、幂等、depth）、`server`（KV/D1/R2/Queue 经 scope token 的集成 + 跨 kind token 403）；全量 `gofmt/build/vet/test`（**27 包**）+ `-race` 绿。
- **验收（真实 E2E）**：真实 workerd（`workerLoader`）+ cell-agent（RequireScope=true，注册 kv/d1/r2/queue 资源）→ 租户经 facade：KV `put`/`get` 往返、D1 `exec`+`prepare/bind/run/first` 往返 `{"d1":"dv"}`、R2 `put`/`get` 往返 + 桶内 `r2/p0/files/o.txt`、Queue `send` 返回 id。
- **边界（当时未做）**：Workflows/Cron binding；Queue 消费者派发；R2 multipart/presign；D1 migrations/sessions；service binding 版本冻结/ACL；facade wrapper 尚未通用化（当时在 P0 spike 内联）。
  - **修订（2026-09-19）**：除 D1 sessions（**显式拒绝**）外均已落地——Workflows（ADR-086）、Cron（ADR-070/076）、Queue 消费者派发（ADR-112/119）、R2 multipart/presign（ADR-113）、service binding 版本冻结/ACL（ADR-104/144）、通用 wrapper（ADR-090）。

---

## ADR-064 `cellhive dev` 本地开发模式 ✅实现

> 状态：**已实现（M1/M2）**（完整设计见 [`dev-mode.md`](./dev-mode.md)；实现与验证见 `known-issues.md` M-08 与 `release-notes.md`）。

- **决策**：
  1. **真实组件、只差拓扑**：dev = 单节点 `cell-agent`（**bucket 持久性**，本机 FS，RPO=0）+ 真实 workerd（`workerLoader`）+ 文件系统 bucket + 真实控制面/复制路径；**不做内存假实现**，避免"本地能跑线上崩"。
  2. **一个 `cellhive dev` 进程编排**：进程内跑 cell-agent（复用组装，控制面调用为本地调用），workerd user-runtime/do-runtime 为**子进程**（workerd 不可内嵌），加 watcher + dev front + 打包器。
  3. **控制面 seeding 是 dev-only 例外**：自动登记 wrangler 声明的资源（生产**拒绝**自动 provisioning，ADR-014）；重复启动幂等、不自动删资源。
  4. **热重载 = 重新打包 + 新不可变版本 + Promote**：复用生产 promote 语义；workerd 侧因加载 id 含版本号 → 新版本即**冷加载**，无需热替换 isolate；编译失败保留上一版继续服务。
  5. **binding 经 scope token + wrapper 模块注入**（ADR-029/ADR-063）：dev host 在加载期铸造 scoped token，loader `modules` 传源码字符串 + 纯文本 bindings，wrapper 在 loaded worker 内构造 facade（**internal token 不进租户 env**；env 不可含函数，ADR-063 实测）。
  6. **本机入口**：dev front `:8787` 做 host/path 路由（`<worker>.<ns>.localhost` 与 `/<ns>/<worker>/`），保留命名空间拦截/清头/request-id；不引入 Traefik。
  7. **数据目录** `./.cellhive-dev/`（bucket/cells/do/logs/dev.json；dev 专用随机 secret 根密钥，非生产），`--clean` 重建、`state.lock` 单实例。
  8. **明确差异横幅**：单节点、自动 provisioning/promote、无 Traefik/OIDC、DO 本地磁盘等，启动时打印。
- **理由**：DX 与"真实性"兼顾：免 Docker/云依赖快速起，但走与生产相同的接口与语义，才能让 dev 暴露真实问题（含 scope/复制路径）。
- **代价**：需抽出 `internal/agent.Run`（供进程内启动）、通用 wrapper 生成、esbuild 打包器（P2）；dev 与生产的差异需长期显式维护，避免"看起来一样实际不同"。

---

## ADR-065 `cellhive dev` = Bun CLI + Miniflare；deploy 服务端功能/兼容性拦截 ✅实现

> 状态：**M1 + M2 已实现并验证（2026-09-15）**（完整设计见 [`dev-mode.md`](./dev-mode.md)）。修订 ADR-005（"无 Node/JS"边界）与 ADR-064（原"真实 Go 栈 dev"方案）。
> 验证结论：`cli/` 的 `cellhive dev`（Bun + Miniflare）起真实 workerd，KV/D1/R2/`vars` 经 HTTP 全通；preflight 正确拒绝 `compat_date_too_new`/`unknown_flag` 并对 `images`/`ai` 等给出 `unsupported_binding` 警告。
> **重要修正（历史旧 pin 的原 spike 结论有误）**：不能把 Miniflare 的 `workerd` 任意 override 到更旧版本——当时 Miniflare 4.20260714.0 的 control worker 硬编码 `2026-07-08`，旧 pinned workerd `1.20260615.1`（上限 `2026-06-22`）会拒绝启动。现行精确组合见决策 3 与 ADR-186。

- **决策**：
  1. **dev 运行时 = Bun CLI + Miniflare**：`cellhive dev` 用 Bun 写，内部用 Miniflare 起真实 workerd + 本地模拟绑定；**dev 机器上不跑任何 Go 后端进程**（不 require/spawn cell-agent）。生产 = Go workerd + cell-agent（**不变**）。
  2. **修订 ADR-005**：平台**服务**仍全 Go、单二进制；**dev 工具**允许 Bun/JS 承载（Miniflare；必要时 `@cloudflare/vite-plugin`）。生产产物不引入 JS 运行时。
  3. **版本 pin（2026-09-22 更新）**：**Miniflare 版本必须与平台 pinned workerd 同期对齐；不能把 Miniflare 的 `workerd` 依赖 override 到跨期版本**。当前精确组合为 **`miniflare@5.20260916.0-alpha` + `workerd@1.20260916.1`**，lockfile/安装版本测试与 module/KV/D1/R2 真实 smoke 已通过。历史 `4.20260714.0` → 旧 pin 的失败仍证明了该规则。
  4. **契约对拍（Miniflare 作为 CF oracle）**：固定 golden 请求/响应在 Miniflare 与平台 cell-agent 上 diff，差异要么修我们（偏离 CF=bug），要么记入"有意差异"（RPO=0 延迟/scope/quota）。沿用 ADR-014 的 pinned 基线思路。
  5. **dev 不覆盖平台特性**：versions/routes/secrets/deploy/scope/RPO=0 不在 dev → 走真实平台（`cellhive deploy` 是 HTTP 客户端）。
  6. **deploy 服务端功能/兼容性拦截（权威）**：`POST /v1/control/deploy` 服务端校验 bundle 存在、`compatibility_date` ≤ manifest 上限（当前 `2026-09-23`）、`compatibility_flags` 已知且非 experimental、绑定在支持矩阵内（**拒绝 `images/browser-rendering/send_email/ai_search/dispatch_namespaces/secrets_store/containers/...`**；`vectorize`/`hyperdrive` 已支持，见 ADR-158/129）、资源已登记、DO 生命周期合法、未知字段显式拒绝；CLI/dev **preflight 复用同一生成清单**提前警告。理由：Miniflare 的绑定"认识面"远宽于平台（实测其插件含 images/ai/browser/vectorize/hyperdrive…），若只在 CLI 拦截会被绕过。
  7. **用户代码兼容是平台责任**：补齐 facade 字段缺口（KV list metadata/expiration、R2 `R2Object` 字段、D1 `meta.last_row_id`、错误形状），使用户代码在 CF/Miniflare/我们 dev/我们 prod 间可移植。
  8. **工具层选择**：`cellhive dev` **直接嵌 Miniflare**（= wrangler 内部同一引擎），不使用 `wrangler dev` CLI（重、语义旁落），也不使用**已废弃**的 `unstable_startWorker`/`unstable_dev`。若日后自研 wrangler 配置翻译/打包的保真成本不可接受，**回退首选 `@cloudflare/vite-plugin`**（CF 官方推荐的 programmatic dev server；配 Vite `createServer()`，底层仍是 Miniflare/workerd），而非 wrangler 的废弃 API。测试场景可用 `createTestHarness()`（wraps Miniflare，可直接读 wrangler 配置）复用配置解析。
- **理由**：用户明确"dev 不该管后端存储实现"；Miniflare 已提供成熟 DX（热重载/inspector/persist/绑定面），自造 dev 栈收益低。且 **Miniflare 即是 wrangler 的引擎**（`wrangler` 依赖 `miniflare`+`workerd`，同属 workers-sdk），"Miniflare 过时"是误解（过时的是 v2 独立 CLI；v3/v4 是库）。代价用"pin 版本 + 契约对拍 + 服务端拦截"兜住。
- **代价/风险**：引入 Bun + Miniflare（+其 workerd）为 dev 依赖（不进生产）；Bun 跑 Miniflare **已 spike 验证**（Bun 1.4.0 完整启动 Miniflare 并 spawn workerd，KV/D1/R2 通过，~150ms）；两套绑定实现需长期对齐（对拍闭环）；dev 与生产存在有意差异，需横幅/文档明示；**工作量重心是 wrangler 配置翻译 + 打包，而非引擎**。

---

## ADR-066 节点死亡自动 recovery 编排（leader-only / 幂等 / lease 判活）✅实现

> 状态：**已实现并验证（2026-09-15）**。补齐 roadmap P1「node-log + recovery 完整实现」的最后缺口（ADR-057 原本只有 `RecoverNode` 可调用路径，无自动触发）。

- **决策**：由 fleet waker（ADR-058 的单 leader 选举）在**每轮 leader pass 顺带执行** dead-node recovery；不再依赖人工 `cmd/recoververify`。
- **判活**：以 node lease（`nodes/<node>.json`，TTL）为准——**lease 存活则绝不恢复**；lease 缺失或过期 → 视为死亡；lease **读取出错 → 跳过**（fail-safe：宁可漏恢复，不误恢复存活节点）。
- **幂等**：`RecoverNode` 跳过 `sealed` 会话（优雅 handoff 已上传的快速路径），仅对 `open/recovering` 执行 fence→collect→seal；重复 pass 无副作用。
- **枚举**：新增 `nodelog.Nodes(ctx)`（Bucket `List("node-logs/")` 前缀），**冷路径**，仅 recovery/运维使用；热路径仍禁止 List（约束不变）。
- **集成**：`waker.Waker.RecoverNodes` 钩子在取得 leader 后调用（与 timer 派发同一 leader，**无需第二套选举**）；`cmd/cell-agent` 复用同一 `nodeLog`/`lease`/`replica`/`peer` 实例。
- **理由**：节点丢失后，已 ack（follower fsync）但未上传的段必须由新 owner 收齐再 seal，否则恢复可能"静默丢失已确认写"（RPO=0 的前提）。
- **代价/风险**：依赖 follower 可达（不可达则本轮跳过、下轮重试）；leader 承担冷路径 List（低频）；误恢复风险用"lease 判活 + 读取失败即跳过"兜住。

---

## ADR-067 Queue 消费者派发（cell-agent 轮询控制面 + user-runtime 内部派发）✅实现

> 状态：**已实现并验证（2026-09-15）**。补齐 P2「Queues 消费者派发」缺口。

- **决策（端到端）**：
  1. **消费者登记在控制面**：`Deploy` 接受 `consumers []string`（该 worker 消费的队列名），存于不可变 `Version.Consumers`；投影（ADR-031）随之暴露。CLI：`cellhive deploy ... --consumer <queue>`。
  2. **cell-agent**：`queue.Runner` 轮询集来自 `control.ResourcesByKind("queue")`（冷路径）；用 `Projection.QueueTargets()` 把队列解析到 **(worker, 活跃 bundle_sha)**；对每个队列 `Claim` → `Dispatch` → 成功 `Ack`、失败整批 `Retry`（**at-least-once**）。**worker 解析在 cell-agent（控制面数据在手）**，不留给 user-runtime。
  3. **user-runtime（新组件，`cmd/user-runtime` + `workerd/user-runtime/`）**：workerd 进程，公开 loader `:8081` + **内部特权派发 `:8088`**。`POST /v1/queues/dispatch`（body 含 `namespace/worker/bundle_sha/queue/messages`）从 cell-agent 取不可变 bundle（`/v1/internal/bundle?sha=`），经 **workerLoader** 加载租户模块，并用平台 wrapper（`WorkerEntrypoint` 子类 `CellHiveHost`）暴露 **`handleQueue` RPC**，从而调用租户的 `queue()` handler（workerLoader 默认只暴露 `fetch`）。租户只见到 facade（`facades.js`），看不到内部 token。
- **配置**：`CELLHIVE_QUEUE_INTERVAL`（默认 1s，0 关）；`CELLHIVE_DISPATCH_URL`（与 timer 共用）；`cmd/user-runtime` 用 `CELLHIVE_CELL_URL`/`CELLHIVE_TOKEN_INTERNAL`/`CELLHIVE_TOKEN_DISPATCH`/`CELLHIVE_SCOPE_SECRET`/`CELLHIVE_USER_RUNTIME_{PORT,INTERNAL_PORT,DATA,JS}`。
- **理由**：消费者是 Queues binding 的组成；复用既有 timer/dispatch 同构基础；workerLoader 不暴露非 fetch handler，故用平台 wrapper + RPC 桥接（已对 pinned workerd 2026-06-15 实测）。
- **验证**：`internal/userruntime` 端到端测试对**真实 workerd** 跑通——队列派发 → workerLoader 加载 bundle → 调用租户 `queue()` → 返回 `handled:1:hello`；cell-agent 侧 `queue.Runner`/`HTTPDispatcher`、`control` consumers→`QueueTargets` 均有单测。
- **代价/风险**：at-least-once（可能重复投递，消费者需幂等）；公开 loader 已由 **ADR-068** 实现；重试上限/死信（DLQ）属 M-10/P4；workerd 需 `--experimental`（workerLoader）。

---

## ADR-068 user-runtime 公开 loader（路由投影拉取 + 版本加载 + facade env）✅实现

> 状态：**已实现并验证（2026-09-15）**。补齐 user-runtime 公开入口（`:8081`），使 user-runtime 成为完整入口。

- **决策**：loader（workerd `:8081`）处理公网 fetch：
  1. **纯拉取**路由投影 `GET /v1/control/routes`（TTL 5s；请求失败时回退陈旧投影，符合 ADR-031）；
  2. 以 **Host** 匹配 route（host 精确 + 最长 `path` 前缀）→ worker；
  3. 取该 worker 活跃 version 的 `bundle_sha`，从 cell-agent `GET /v1/internal/bundle?sha=` 取**不可变 bundle**（按 sha 缓存）；
  4. 为 version 的 `kv/d1/r2/queue` bindings 用 `POST /v1/internal/scope-token` **mint scope token**（TTL 300s，按 `ns/kind/name` 缓存）拼 `SCOPE_SPEC`；`vars` 走 `VARS_JSON` 合并进租户 env；
  5. workerLoader 加载平台 wrapper（`CellHiveHost`），调用租户 `fetch`；**剥离 `x-cellhive-*` 平台头**；租户 `globalOutbound` = **public-only**（隔离，I-09）。
- **错误语义**：无 route → 404；投影不可用 → 503；bundle 失败 → 502；handler 异常 → 500。
- **理由**：入口无独立 gateway（Traefik 只做 TLS/host 分流），loader 必须在 workerd 内完成版本解析 + 加载执行，且与 dispatch 路径共用同一 wrapper/facade 机制。
- **验证**：`internal/userruntime` 对**真实 workerd** e2e——stub cell-agent 提供投影与 bundle，`Host: app.test` 命中路由加载租户，校验 `vars` 注入、平台头被剥离、未知 host 404；`queue` 派发 e2e（ADR-067）同套件。
- **代价/风险**：投影最多 ~5s 陈旧（ADR-031 有意）；scope token 缓存 300s；未做自定义域/路径改写/清头的完整白名单；**assets 尚未接入**（worker-first/assets 属后续）；多 worker/service binding 未做。

---

## ADR-069 user-runtime 资产管道（loaders 侧：index/type/ETag/_headers/_redirects/fallback）✅实现

> 状态：**已实现并验证（2026-09-15）**（对真实 workerd）。补齐 roadmap P2「完整资产管道」的读取/服务侧。

- **决策**：loader 解析出 worker 活跃 version 后，若 `assets_sha` 非空（资产版本 token），**静态资产优先于 worker**：
  1. **`_redirects`**：解析 `from to [status]`（默认 302），支持 `*` splat；`301/302` 返回带 `location` 的响应，`200` 为内部重写；
  2. 路径候选：`/`→`index.html`；无扩展名再试 `.html` 与 `/index.html`；
  3. **content-type** 按扩展名推断（html/js/css/json/svg/png/woff2/wasm…，未知→octet-stream）；
  4. **ETag**（对字节做 FNV-1a + 长度）与 **`If-None-Match`→304**；
  5. **`_headers`**：按路径块（`/*`、`/x/*`、精确）叠加响应头；
  6. 资产未命中 → **回退 worker fetch**；资产端点异常不拖垮动态路由（catch + 继续）。
- **读取路径**：经 cell-agent 内部 `GET /v1/internal/asset?ns=&worker=&token=&path=` 取字节（**不直连桶**，租户仍 public-only）；资产与 `_headers`/`_redirects` 按 `(ns,worker,token,path)` 缓存。
- **理由**：入口无独立 gateway，资产必须由 loader 服务；与版本化 bundle 同源（cell-agent 内部端点）。
- **验证**：`internal/userruntime` 对真实 workerd e2e——index+content-type、304、`_headers`（全局+路径）、`_redirects`(301)、未命中回退 worker。
- **非目标/后续**：`not_found_handling`（SPA/404 页）与 `run_worker_first` 的 **deploy 配置管线**未做；资产上传/版本化未改；CDN 直连未做；`_headers` 语义为子集（未做 `!` 移除/合并去重细节）。

---

## ADR-070 scheduled/timer 派发接入 user-runtime（cron → scheduled()）✅实现

> 状态：**已实现并验证（2026-09-15）**。与 ADR-067（queue→queue()）对称，补齐 timer→scheduled()。

- **决策**：
  1. **登记**：`Version.Crons []string`（worker 处理的 cron 表达式）；CLI `cellhive deploy ... --cron <expr>`；投影暴露，`Projection.CronTargets()` 提供 (ns,worker,cron,bundle)。
  2. **解析**：`KindCron` 定时器的 cell scope 约定为 `<ns>/__cron__/<worker>`；cell-agent 在派发前用 `cronEnricher`（投影缓存 5s）把 **worker + 活跃 bundle_sha** 填进 `timer.Timer`。
  3. **派发**：`dispatch.HTTPDispatcher` payload 增 `worker`/`bundle_sha`/`scheduled_time_ms`。
  4. **执行**：user-runtime internal `POST /v1/timers/dispatch` → workerLoader 加载 → wrapper `handleScheduled(event)` → 租户 `scheduled(event, env, ctx)`（event `{scheduledTime, cron}`）。
- **DO alarm / 其他 kind**：不填 worker → 不路由到 user-runtime（保持现状，DO alarm 属 do-runtime，P3）。
- **验证**：`internal/userruntime` 对真实 workerd e2e（scheduled() 被调用并返回 `scheduled:<cron>:<time>`）；`internal/dispatch` payload 单测；`internal/control` CronTargets 单测。
- **非目标/后续**：cron 的**创建/调度评估**（谁生成定时器）不属本 ADR；DO alarm 派发到 do-runtime 不属本 ADR。

---

## ADR-071 资产路由配置（run_worker_first / not_found_handling）✅实现

> 状态：**已实现并验证（2026-09-15，真实 workerd）**。补齐 ADR-069 的未做项。

- **数据模型**：`control.Version.Assets *AssetsConfig{ NotFoundHandling, RunWorkerFirst, RunWorkerFirstPaths }`；`DeploySpec.Assets` 随不可变版本存储；投影（Projection/Version）暴露。
- **取值**：`NotFoundHandling ∈ {"", "none", "404-page", "single-page-application"}`（空=`none`）；`RunWorkerFirst` bool；`RunWorkerFirstPaths []string`（支持 `*` 后缀前缀匹配）。
- **loader 语义**（GET/HEAD 且 `assets_sha` 非空）：
  - `run_worker_first`=true（或路径命中）→ **先 worker**；worker 返回 404 才回退资产；
  - 否则**先资产**（`_redirects` → 路径候选 → `_headers`/ETag）；
  - 资产未命中：`404-page`→服务 `/404.html`（**状态 404**）；`single-page-application`→回退 `/index.html`（200）；`none`→回退 worker。
- **管线**：`POST /v1/control/deploy` 接收 `assets`；CLI `cellhive deploy --assets-not-found ... --run-worker-first --run-worker-first-path <p>`。
- **验证**：`internal/userruntime` 对真实 workerd 4 个子用例（SPA / 404-page / worker-first / worker-first-paths）全 PASS。
- **代价/风险**：SPA 回退对**所有**非资产 GET 生效（含 404 资源请求，符合 CF SPA 语义）；`_headers` 仍为子集；`not_found_handling` 与 `_redirects` 的优先级按"redirects 先于资产、SPA 最后"实现。

---

## ADR-072 队列消费者配置 + 死信（DLQ）✅实现

> 状态：**已实现并验证（2026-09-15）**。升级 ADR-067 的消费者模型。

- **数据模型**：`Version.Consumers` 由 `[]string` 升级为 `[]Consumer{ Queue, MaxRetries, DeadLetterQueue, MaxBatchSize, MaxBatchTimeoutSeconds }`；`Projection.QueueTargets()` 携带 `Consumer`。
- **runner 语义**（`internal/queue.Runner`）：按消费者 `MaxBatchSize`（0→默认）`Claim`；派发失败时：
  - `MaxRetries > 0 && Attempts >= MaxRetries` → 若配置 `DeadLetterQueue` 则 `Send` 到同 ns 的 DLQ 并 `Ack` 原消息（日志 `queue message dead-lettered`）；否则 `Ack` 丢弃并告警（`queue message dropped ... no dead-letter queue`）；
  - 未达上限 → `Retry`（延迟）。
- **管线**：CLI `cellhive deploy --consumer <queue>[:maxRetries[:deadLetterQueue]]`（可重复）。
- **验证**：单测——达上限入 DLQ（原队列 depth 0 / DLQ depth 1）、无 DLQ 丢弃（depth 0）、未达上限保留重试（depth 1）；`control` consumer 配置投影单测。
- **兼容性**：`Version.Consumers` 结构变更；旧 JSON 中的字符串数组**不再兼容**（尚无生产数据，测试与 CLI 已同步；如需可加自定义 Unmarshal）。
- **非目标**：`MaxBatchTimeoutSeconds` 当前只透传不驱动 batching 窗口（轮询周期决定）；DLQ 本身不消费（可再登记为消费者）。

---

## ADR-073 租户 binding facade 经平台 service binding 出网 ✅实现

> 状态：**已实现并验证（2026-09-15，真实 workerd）**。补 I-09/ADR-029 的落地细节。

- **问题（本次测试暴露）**：租户 loaded worker 的 `globalOutbound` 必须 **public-only**（I-09 隔离），但 binding facade 在**租户 worker 内**执行、需访问内网 cell-agent；用全局 `fetch` 会被 `connect() blocked by restrictPeers()` 拒绝 → facade 实际不可用。
- **决策**：loader/internal 服务各提供一个指向 `private-outbound` 网络的 **service binding `PLATFORM`**，随 workerLoader 的 `env` 注入 loaded worker；wrapper 把 `fetcher: this.env.PLATFORM` 传入 `buildBindings`；`facades.js` 的 `pfetch(platform,url,opts)` **优先 `platform.fetcher.fetch`**，否则退回全局 `fetch`（兼容 p0 loader 的 private-outbound 场景）。
- **效果**：租户代码仍只有 public 出网；**仅平台 facade** 能经 PLATFORM 触达 cell-agent；内部 token 仍不进租户 env。
- **验证**：`TestUserRuntimePublicLoaderBuildsBindingFacades` 对真实 workerd 通过——loader mint scope token → 租户 `env.KV.get` → cell-agent KV 端点收到 `x-cellhive-scope-token` 与 `x-cellhive-internal-token`。
- **代价/风险**：capnp 多一个 binding；facades 必须走 `pfetch`（不要直接用全局 fetch）；network service 作为 binding 需用 `.fetch()`（不可当作函数调用）。

---

## ADR-074 内部绑定鉴权简化：本地 HMAC、无过期、资源绑定 ✅实现

> **修订注记（ADR-137）**：`SCOPE_SECRET` 不再单独配置，由 `CELLHIVE_ROOT_KEY` 派生（label `token/scope`）。

> 状态：**已实现并验证（2026-09-15，真实 workerd）**。修订 ADR-061（scoped token 的 mint/过期部分）与 ADR-029 第 4 层的落地细节。

- **背景**：原设计 = `internal token` + **cell-agent mint 的过期 scoped token** + `/v1/internal/scope-token`。三个问题：① token 在加载期固化进已缓存的 loaded worker，**300s 后 facade 403 且无法刷新**；② 广权限 `internal token` 被放进 loaded worker env；③ mint 端点不查 `HasBinding`，可越权签发。
- **决策**：
  1. **平台本地计算**：loader 用共享 `SCOPE_SECRET` 在加载期本地算 `token = base64url(canonicalJSON{ns,kind,name}) . base64url(HMAC-SHA256)`，**删除 `/v1/internal/scope-token` 与 mint 往返**。
  2. **无过期**：`Claims.ExpiresMs==0` 表示不过期（`Verify` 跳过过期判定）；**撤销改由** `HasBinding`（每请求点查，移除绑定即失效）+ **secret 轮换**（全量作废）。
  3. **绑定端点只认 scoped token**：kv/d1/r2/queue 端点去掉 `s.auth`，仅 `scopeAuth(kind)`（**恒强制**，缺失/非法即 403；`RequireScope` 开关已删除）；**非绑定内部端点（peer/dispatch/admin/control、`/v1/internal/*`）继续要求 internal token**。
  4. **internal token 不进 loaded worker**：`facades.js` 不再发 `x-cellhive-internal-token`；只有**算好的 per-binding token** 进 `SCOPE_SPEC`；secret 仅存 loader 与 cell-agent。
- **规范 JSON 契约**：签名字节 = 紧凑 JSON、字段序 `ns,kind,name,exp_ms`、**关闭 HTML 转义**（`SetEscapeHTML(false)`）；`ns/kind/name` 为标识符（无引号/控制字符）。平台 JS 端按同一规则拼装，**跨语言由 e2e 校验**：workerd 里 JS 本地算出的 token 被 Go `scopedtoken.Verify` 接受（`TestUserRuntimePublicLoaderBuildsBindingFacades`）。
- **效率**：热路径 = **1 次网络请求 + 1×HMAC + 1×`HasBinding` 点查**；mint 归零、无刷新、无惊群。
- **代价/风险**：① **放弃时间盒**（泄漏即长期有效，靠资源范围 + HasBinding + 轮换兜）；② **JS/Go 规范 JSON 强耦合**（有格式单测 + 跨语言 e2e 锁）；③ secret 分布在 loader 与 cell-agent（轮换需同版本部署）；④ 绑定端点不再有 internal token 兜底（依赖私网 + scoped token）。
- **非目标（当时）**：Tier-1 的 role-scoped internal token（后由 **ADR-075** 完成）；外部 Data API/API key（另立）。

---

## ADR-075 平台内部 Tier-1：按角色的平台令牌（+ 补 dispatch 入站鉴权）✅实现

> **修订注记（ADR-137）**：各角色令牌不再各自用环境变量配置，统一由 `CELLHIVE_ROOT_KEY` HKDF 派生（域分离）；`CELLHIVE_ADMIN_TOKEN` 可选覆盖。

> 状态：**已实现并验证（2026-09-15）**。ADR-074 只简化了绑定路径；本 ADR 收敛平台↔平台的共享凭据。
> **破坏性（无兼容，2026-09-15 修订）**：已删除 `CELLHIVE_INTERNAL_TOKEN` 与 `CELLHIVE_REQUIRE_SCOPE`；角色令牌为**唯一必需**凭据，无任何回退；绑定端点 `scopeAuth` 恒强制。

- **背景**：原先所有内部端点共用一个 `CELLHIVE_INTERNAL_TOKEN`（peer 复制、内部 API、派发、转发），任一进程被攻陷即拥有全部内部权限；且 user-runtime 的 `/v1/queues|timers/dispatch` **完全没有入站鉴权**。
- **决策**：
  1. **角色令牌（唯一凭据，无回退）**：`CELLHIVE_TOKEN_PEER` / `CELLHIVE_TOKEN_INTERNAL` / `CELLHIVE_TOKEN_DISPATCH` 各自独立，dev 默认 `dev-peer-token` / `dev-internal-token` / `dev-dispatch-token`；**任一角为空即该角全部 401**（不再有共享 `CELLHIVE_INTERNAL_TOKEN` 兜底）。
  2. **服务端**：`roleAuth(role)` + **常量时间比较**、fail-closed；`/v1/peer/*` → `peer`；`/v1/internal/*` + `/v1/control/routes` + `/v1/diagnose` → `internal`；绑定端点保持 `scopeAuth`（ADR-074）；admin 监听独立不变。
  3. **客户端按角色发 token**：peer 传输 → peer；timer/queue 派发 → dispatch；owner 转发/内部调用 → internal（转发头用 `Cfg.TokenInternal`）。
  4. **user-runtime 入站鉴权**：`internal.js` 对两个 dispatch 端点校验 `x-cellhive-internal-token == DISPATCH_TOKEN`（常量时间），否则 401；capnp internal 服务新增 `DISPATCH_TOKEN` 绑定。
- **诚实边界（重要）**：在没有 PKI/CA/mTLS 的前提下，**角色隔离 = 不同 secret**，不是密码学身份——被攻陷的进程若只拿到自己角色的 secret，就无法伪造其它角色；但平台无法证明"调用者确实是某角色的那个进程"（无 attestation）。**mTLS/内部 CA 是更强的后续步骤**（每实例证书 + SAN 角色）。
- **验证**：`TestRoleTokenIsolation`（peer↔internal 交叉调用 401，各自正确 token 通过）；`internal/userruntime` e2e（真实 workerd：无 token→401、正确 dispatch token→200，queue 与 timer 各一）；`TestRoleTokensRequired`（角色 token 为空/错误 → 401 fail-closed）；既有全部测试在断开回退后仍通过。
- **代价/风险**：配置面新增 3 个 token + `ScopeSecret`（**无回退**，生产必须显式配置；dev 有默认值）；轮换需同版本部署对应角色；破坏性移除 `CELLHIVE_INTERNAL_TOKEN`/`CELLHIVE_REQUIRE_SCOPE`（本项目未上线，无需迁移）。

---

## ADR-076 cron 调度器（生成 slot 定时器）✅实现

**2026-10-15 修订**：新 Cron occurrence 为 JSON `{slot,cron}`，不同表达式在同分钟独立触发；派发直接读取已持久化表达式，不受后续配置变化影响。旧分钟 occurrence 保留读取兼容。Timer upsert 不复活仍在 fired 表的 token。scheduled controller 在租户 wrapper 内构造，`noRetry` 通过普通数据返回，不能依赖跨 isolate 的闭包。回归与 Docker 验收见 `timers-and-dispatch.md`。

> 状态：**已实现并验证（2026-09-15）**。补齐 ADR-070 的前半段：`Version.Crons` → `scheduled()` 全链路闭环。

- **决策**：新增 `internal/cron`：
  1. **解析**：自研标准 **5 字段** cron（`min hour dom month dow`），支持 `*`/`a`/`a-b`/`a,b`/`*/n`/`a-b/n`；范围 min 0-59、hour 0-23、dom 1-31、month 1-12、dow 0-7（7=周日）；**UTC**；`dom` 与 `dow` 同时受限时按 vixie 取 **OR**。
  2. **物化**：`Scheduler.Pass` 把当前分钟（截断）与每个 `Projection.CronTargets()` 匹配，命中则向 `<ns>/__cron__/<worker>` cell `Upsert` 一条 `KindCron` 定时器：`dueAt`=slot 起始、`occurrence`=slot（unix 分钟）、scope 约定 `<ns>/__cron__/<worker>`；并 `Register(scope)` 让 timer runner 轮询。表达式解析**带缓存**，非法表达式仅告警跳过。
  3. **语义（ADR-226 修订）**：各节点可以计算同一 UTC slot，但仅当前 cell owner 的 session 物化和派发，写入经捕获确认；token 只负责同一权威 cell 内去重。**best-effort 不补跑**（错过的 slot 不回溯）。
- **配置**：`CELLHIVE_CRON_INTERVAL`（默认 30s，0 关闭）。`cmd/cell-agent` 在控制面就绪后启动。
- **验证**：`internal/cron` 单测——解析/匹配（`*/5`、范围/列表/步长、dow 7=0、dom/dow OR、UTC）、非法表达式、**物化+去重**（同分钟重复 Pass 后 `Count==1`）、**handoff**（`Scheduler` 物化 → `timer.Runner` 派发到 fake dispatcher，scope/kind 正确）；`cmd/cell-agent` 编译通过、全量 32 包全绿。
- **边界**：UTC（不做 per-app 时区）；不做秒级/6 字段；不补跑；DO alarm→do-runtime 不在此列。

---

## ADR-077 do-runtime host-actor 骨架（原生 DO：facets + localDisk）✅实现

> 状态：**已实现并验证（2026-09-15，真实 workerd）**。P3（DO 完整）的第一块地基。

- **机制（实测）**：host actor（`class Host extends DurableObject`）用 `this.ctx.facets.get(actorId, () => ({ class, id }))` 运行租户 DO；`class` 来自 **`env.LOADER.get(id,getCode).getDurableObjectClass("<Class>")`**（注意 `getDurableObjectClass` 是 **WorkerStub** 的方法，不在 loader 上；`getEntrypoint` 同）。存储用 workerd **localDisk**：`durableObjectStorage = (localDisk = "<disk-service>")`，disk 服务 `disk = (path=…, writable=true)`，每类生成 `<uniqueKey>/<hash>.sqlite`(+wal/shm) 与 `metadata.sqlite`（与 P0.7 观察一致）。
- **实现**：
  - `workerd/do-runtime/host.js`：`POST /v1/do/invoke {namespace,worker,bundle_sha,class,id,request?}`（**internal 角色令牌**鉴权，常量时间）→ 按 `(ns,worker,class)` 取 host DO → host actor 拉取租户不可变 bundle（cell-agent `/v1/internal/bundle`）→ facet 调租户 DO 并回传响应；`/healthz`。租户 loaded worker `globalOutbound` = **public-only**（I-09），平台 fetchBundle 走 host 的 private outbound。
  - `internal/doruntime`：`Render`（capnp：`durableObjectNamespaces=[Host]`、`durableObjectStorage=(localDisk="do-disk")`、disk/public-network/private-outbound 服务、`HOST`/`LOADER`/`CELL_URL`/`CELL_TOKEN`/`OUTBOUND` 绑定）+ `Run`；`internal/workerdbin` 抽出 `FindWorkerd`（userruntime 共用）。
  - `cmd/do-runtime`：`CELLHIVE_CELL_URL`/`CELLHIVE_TOKEN_INTERNAL`/`CELLHIVE_DO_ADDR`(默认 `:8788`)/`CELLHIVE_DO_DISK`；Makefile 出 `bin/do-runtime`。
- **验证**：`internal/doruntime` 真实 workerd e2e——从 bundle 加载租户 DO 类并作为 facet 运行，**两次 invoke 返回 `tenant-do:1`/`tenant-do:2`（跨调用 SQLite 持久）**，无 token→401，磁盘生成 `.sqlite`。
- **边界（P3 后续，未做）**：Go supervisor / WAL 捕获与**输出门**（ADR-051）、DO **claim/冷激活与分页懒加载**、**alarm** 提取→waker、**WebSocket**、in-flight 迁移、跨节点复制/路由。本 ADR 只到"能原生跑租户 DO 且存储持久"；专用 `do` 角色令牌亦留后续（当前用 internal 角色）。

---

## ADR-078 DO 归属/栅栏/排空/驻留 ✅实现

> 状态：**已实现并验证（2026-09-15，真实 workerd）**。在 ADR-077 骨架上加单写者归属与稳定机制，用 **owner record + bucket 条件写**做 owner/lease。

- **设计取舍**：
  | 对照做法 | CellHive |
  |---|---|
  | 外部存储 owner lease + **monotonic generation** | `owner.Manager`（bucket 条件写）+ **`owner-gen` 单调计数器**（新增 `ClaimAs/RenewAs/ReleaseAs`）|
  | class 分 N 个 host actor shard；scope=storageId:class:shardN | 同：`hostId = ns/worker/class/shardN`、`shard = fnv1a(ns/worker/class/objectName) % 16`；scope=`<ns>/__do__/<worker>~<class>~shardN` |
  | pre-dispatch 校验 task/generation/lease + guard，必要时同 epoch renew，否则 fail-closed | 同：本地缓存 epoch/expiry，剩余 < `GUARD_MS(3s)` 先 renew，失败删本地并 `owner_unavailable` |
  | 本地 `127.0.0.1` drain/renew；**drain 后直接 kill workerd** | `cmd/do-runtime` 每 10s 本地 `/v1/do/renew`；SIGTERM → `/v1/do/drain` → 退出（kill workerd，不依赖 graceful window） |
  | `DO_PREVENT_EVICTION` 切 resident/evictable 两份配置，非法值启动失败 | `CELLHIVE_DO_PREVENT_EVICTION`（仅 `true`/`false`，默认 true；其它值 `Render` 报错）→ capnp `preventEviction` 有无 |
  | `getDurableObjectClass(name, { props })`；`facets.abort()` 绝不 delete | 同：传固定 `props{namespace,worker,class,shard}`（`facets.abort()` 备用） |
- **实现**：`internal/owner/as.go`（`ClaimAs/RenewAs/ReleaseAs` + `owner-gen` 单调栅栏）；`internal/server/do_owner.go` + 路由 `POST /v1/internal/do/{claim,renew,release}`（internal 角色令牌；claim 返回 epoch/expiry，`owner_live`→409、epoch 不符→409 `owner_epoch`）；`workerd/do-runtime/host.js`（shard、claim/guard/renew、`/v1/do/drain`、`/v1/do/renew`、props）；`internal/doruntime`（`NODE_ID`/`ADVERTISE` 绑定 + residency 模板）；`cmd/do-runtime`（renew 循环 + drain-on-shutdown + 环境校验）。
- **验证**：`internal/owner` 单测（epoch 递增、**释放后 epoch 不复用=2**、过期可抢占=3、错 epoch 拒绝）、`internal/server` DO owner 端点（claim/owner_live/renew epoch/release/错令牌 401）、`internal/doruntime` 真实 workerd e2e（首调 claim→`tenant-do:1`、复用 lease 再调→`:2` 且不重复 claim、外来 owner→409 `owner_unavailable`、drain→释放+后续 503、无令牌 401、resident/evictable capnp 选择正确）。
- **实测发现（重要）**：pinned workerd 2026-06-15 上 facet 的 `ctx.storage.setAlarm()` **抛** `alarms are not yet implemented for SQLite-backed Durable Objects` → **alarm 必须 shim**，单列 **P3.3**：shim `setAlarm/getAlarm/deleteAlarm` 写 DO SQLite + 上报现有统一 timer(`KindDOAlarm`)，waker 派发 alarm 到 do-runtime。
- **边界（未做，P3 后续）**：alarm shim（P3.3）；WebSocket/connect；in-flight 迁移 `result_unknown`；跨节点 owner forwarding/hint 缓存；专用 `do` 角色令牌（仍用 internal）；`owner-gen` 与 owner 写入非同一原子操作（并发抢占可能跳号，但**单调不复用**，安全）。

---

## ADR-079 DO alarm shim（facet 原生 alarm 不可用→平台 shim；统一 timer 派发）✅实现

**2026-10-15 修订（取代下述历史 best-effort 上报和无消费行为）**：`setAlarm` 在 `blockConcurrencyWhile` 内先通过对象身份绑定的 `AlarmScheduler` entrypoint capability 确认 cell-agent timer 持久化，再原子写入时间与随机 alarm ID。准备失败不写对象状态；准备成功后崩溃只允许留下可跳过的陈旧 timer。新 generation timer 追加，不能在 DO 提交前删除旧 generation；派发传 `alarm_id/alarm_due_ms`。执行前原子迁移 active→pending，使 `getAlarm()` 返回 null；成功删 pending，失败保留 pending 和 retryCount；新设 active alarm 不受旧 pending 消费影响。相同 generation 运行中拒绝重入；陈旧/取消/已消费 generation 不调用 handler。原有数字键仍可读取并按 due 校验。重试仍使用统一 runner（非 CF 原生指数退避/次数上限）；外部副作用仍为至少一次，`transactionSync` 内设置 alarm 不支持。

> 状态：**已实现并验证（2026-09-15，真实 workerd）**。alarm 需要 shim；复用 CellHive 统一 timer + waker，**不引入外部工作流/租约存储**。

- **实测依据**：pinned workerd **2026-06-15** 报 `alarms are not yet implemented for SQLite-backed Durable Objects`；最新 **2026-09-15** 报 `Facets currently cannot set alarms` → **facet 原生 alarm 在任何版本都不可用**（我们因 ADR-053 必须用 facet 动态加载租户类）→ 必须平台 shim。
- **决策/实现**：
  1. **平台基类** `workerd/do-runtime/cellhive-do.js`：`class DurableObject extends <native>`，构造时把 `ctx.storage.setAlarm/getAlarm/deleteAlarm` shim 为写/读/删该 DO **自身 storage 的保留键 `__cellhive_alarm`**（KV 语义、随对象持久、单 alarm/对象、`setAlarm` 覆盖）； `Number.isFinite` 校验。暴露平台 RPC `__chAlarmState()`（`{dueMs|null}`）与 `__chRunAlarm()`（调租户 `alarm()`）。
  2. **注入方式**：do-runtime host 加载租户 bundle 时把说明符 `"cloudflare:workers"`/`'cloudflare:workers'` **改写为 `"cellhive-do.js"`**，并把该模块注入 workerLoader modules（其余经 `export *` 透传）。
  3. **上报**：host 在每次普通 invoke 与 `kind:"alarm"` invoke 之后读 `__chAlarmState()` 并 POST cell-agent `/v1/internal/do/alarm/upsert`（`due_ms<=0` = 清除；best-effort，下次再报）。
  4. **调度**：cell-agent 把 alarm 记为统一 `KindDOAlarm` 定时器（scope `ns/__timer__/do`、occurrence=`<worker>|<class>|<shard>|<id>`；先 `RemoveByOccurrence` 再 upsert 保证"单 alarm"），注册 scope 给 timer runner。`timer.Store.RemoveByOccurrence` 新增。
  5. **派发**：`internal/dispatch.DoAlarmDispatcher`（装饰器）对 `KindDOAlarm` 用 `owner.DOScope` resolve 出 do-runtime 的 `Address`，POST `<address>/v1/do/invoke {kind:"alarm"...}`（bundle 由 `Projection.ActiveBundle` 解析）；其它 kind 透传给 user-runtime dispatcher。`cmd/cell-agent` 接线；`cmd/do-runtime` 的 ADVERTISE 默认取本机地址。
- **语义**：**at-least-once**（timer 派发成功才标记 fired；上报 best-effort）。`getAlarm/deleteAlarm` 反映存储状态。
- **验证**：`internal/dispatch` 单测（DO alarm 路由到 do-runtime 且 body/token 正确；其它 kind 透传；resolve 失败报错）；`internal/server` 端点（upsert→timer 数 1；due_ms<=0→0；错令牌 401）；**真实 workerd e2e**（`TestDoRuntimeAlarmShim`）：`/arm`→上报正 due、`kind:"alarm"`→租户 `alarm()` 执行并在其中重排→上报更晚 due、`/disarm`→上报 0、`getAlarm()`→`null`。
- **CF 差异/已知边界（诚实）**：① 不实现 CF native alarm 的重试计数/指标；② **`transactionSync()` 内调用 setAlarm/deleteAlarm 不受支持**（sync 事务不能 flush 异步副作用）；③ 无 per-alarm lease 的重叠防护（依赖 timer 的 at-least-once 与派发成功才 fired）；④ shim 依赖"说明符改写"，对**非 bundle 化**的自定义模块加载形态未覆盖；⑤ `deleteAll()` 与 alarm 的交互未定义；⑥ WebSocket/in-flight/跨节点 forwarding 仍未做。

---

## ADR-080 DO 协议端到端：客户端绑定、放置/激活、owner 转发/hint、result_unknown、WebSocket ✅实现

> 状态：**已实现并验证（2026-09-15，真实 workerd）**。使租户代码能通过绑定真正调用 DO，并补齐跨节点归属/结果未知/WebSocket（CF 兼容重启）。

- **1. 客户端绑定 + 放置/激活（C-01）**
  - `cell.DOShard`：Go 侧 FNV-1a（`Math.imul` 等价）与 do-runtime JS **字节一致**，`shard = fnv1a(ns/worker/class/objectName) % 16`；有**跨语言向量单测**。
  - cell-agent `POST /v1/do/invoke`（**tenant-facing，`scopeAuth("do")`**）：按 shard 从 `CELLHIVE_DO_RUNTIMES` 确定性选一个 do-runtime 并转发（失败轮换下一个，全失败 503）。
  - 客户端：`facades.js` 增 `makeDO`（`env.DO.get(env.DO.idFromName(n)).fetch(...)`，文本 body）；`loader.bindingSpec` 支持 `do`（kind=do、class=`Binding.ID`、worker/`bundle_sha` 平台固定、token = 本地 HMAC `kind="do"`）。
  - 真实 workerd e2e：租户 `env.ROOM.get(...).fetch(...)` → 代理（断言 class/worker/bundle/id/body 与 `do` scope-token 验签）。
- **2. 跨节点 owner 转发 / hint**：`do/claim` 的 409 `owner_live` 带 **owner `address``**；do-runtime 冲突时**最多转发一次**（预派发安全，幂等/非幂等皆可）并缓存 **hint**（TTL 30s，命中不再 claim）。单测/真实 e2e：转发目标收到请求、hint 命中时 `claims==0`。
- **3. `result_unknown`**：**预派发**冲突 → `owner_unavailable`（安全可重试）；**转发 transport 失败**或**派发后失去归属** → **409 `result_unknown`**（结果未知，不得盲目重放）。e2e：owner address 不可达 → 409 `result_unknown`。
- **4. WebSocket（CF 兼容）**：`GET /v1/do/connect`（Upgrade）→ host actor facet 原样 `fetch`（101 保留）；hibernation API（`ctx.acceptWebSocket`）；`POST /v1/do/abort`（及 drain/重启路径）先 `__chCloseAll(1012)` 再 `facets.abort()` → 客户端收到 **1012**，`facets.delete()` 绝不使用（保 SQLite）。**真实 e2e（bun WS 客户端）**：echo 成功 → abort → `CLOSE:1012`。
- **验证**：`go test ./...` **34 包全绿**；`internal/userruntime`（DO binding）、`internal/doruntime`（转发/result_unknown/WS 1012）、`internal/server`（代理）、`internal/cell`（shard 跨语言向量）全 PASS；`make build` OK。
- **CF 差异/边界**：WS **跨节点转发未做**（owner_elsewhere → 503，文档）；`env.DO` 仅 `fetch`（无 RPC 方法）；DO 请求体为文本（非任意 structured clone）；`deleteAll()` 交互未定义。

---

## ADR-081 DO 存储生命周期：版本惰性重启、migrations 校验、显式 doStorageId ✅实现

> 状态：**已实现并验证（2026-09-15，真实 workerd）**。回答"class 代码变了怎么办 / 要不要 migration"。

- **1. 版本变更的 facet 级惰性重启**
  - `host.js`：bundle 缓存改 **per-version**（`Map<loaderId, source>`）；host actor 记 `facetVersion: Map<facetId, bundle_sha>`（facet id = `<class>/<objectName>`）。
  - dispatch（fetch/alarm/connect）时若**已构建版本 ≠ 当前 `bundle_sha`** → 仅对该 facet `facets.abort()`（**绝不 `facets.delete()`**，SQLite 保留）→ 下次 `get()` 用当前 bundle 重建。**未访问的对象不受影响**；其他类/租户/进程不受影响（facet 级）。
  - 语义澄清：DO 的"重启" = **丢弃内存实例、下次请求按当前代码重建**，storage 不动；不是"给运行中的对象切 bundle"。因为 live 实例的 class 无法热替换，部署要让新代码生效**必须**重启实例（CF 亦然）。
  - **真实 e2e** `TestDoRuntimeVersionRestart`：同一对象先 `sha1`→`v1:1`，再 `sha2`→**`v2:2`**（代码切换且**计数延续**），再 `sha1`→`v1:3`（storage 持续）。
- **2. DO migrations 校验（deploy 服务端，权威）**
  - `wranglercompat.ValidateMigrations`：**允许** `tag`/`new_classes`/`new_sqlite_classes`；**拒绝** `renamed_classes`/`deleted_classes`/`transferred_classes`（`unsupported_migration`，它们改变存储身份）；未知字段 → `unknown_migration_field`。
  - `deployReq.migrations` 在 deploy 时校验，失败 → 400 `deploy_rejected` + findings；CLI `cellhive deploy --migrations '<json>'`。
  - 单测：允许/拒绝/未知字段；server：带 `renamed_classes` 的 deploy 被拒且码正确。
- **3. 显式 `doStorageId`（稳定存储身份）**
  - `control.Store.DOStorageID(ns, worker)`：在 app cell 的 `do-storage/<worker>` **首次分配并冻结**（随机 `ds_…`，cell 事务内读改写），随 `Version.StorageID` 进入投影。
  - loader `do` binding spec 带 `storage_id`；facade 传到代理；`host.js` 的 hostId 改为 **`<storage_id>/shardN`**（不再含 worker/class），facet id = `<class>/<objectName>`。
  - 效果：**重部署（新 bundle）→ 存储身份不变、状态延续**；为将来 rename/transfer 迁移预留了显式 identity。
  - 单测：`DOStorageID` 幂等/唯一/跨版本稳定（v1/v2 同 id）；e2e（userruntime）：`do` 调用体带 `storage_id`。
- **验证**：`go test ./...` **34 包全绿**；`internal/doruntime`（含版本重启 + WS 1012）、`internal/control`、`internal/wranglercompat`、`internal/server`、`internal/userruntime` 全 PASS；`make build` OK。
- **边界（P3.6）**：Go supervisor/WAL 捕获与**输出门**（ADR-051）、**冷激活分页懒加载**（ADR-037/055/056）；class **rename/transfer 迁移仍拒绝**（故改名 = 新存储身份，不保数据）；do-runtime **进程级**事件（drain/崩溃）仍影响该节点全部对象。

---

## ADR-082 DO migrations v2：对象注册表、rename（别名保数据）、delete（标记+物理回收）、主动重启 ✅实现

> 状态：**已实现并验证（2026-09-15，真实 workerd）**。修订 ADR-081 的 migrations 矩阵（rename/delete 由拒绝改为支持；transfer 仍拒绝）。

- **背景（侦察）**：facet 存储是 `<hosthash>.<n>.sqlite` + `<hosthash>.facets`（facet 名→编号）+ `metadata.sqlite` → **枚举对象必须靠注册表**，它同时是 delete、主动重启、以及后续 supervisor/输出门与分页的前提。
- **1. 对象注册表**：do-runtime 主 worker 在每次 dispatch 时登记已见对象；`GET /v1/do/objects`（internal）返回；cell-agent `GET /v1/internal/do/objects` **扇出聚合**所有 do-runtime（冷路径，不新增持久化）。
- **2. rename（`renamed_classes`）**：控制面在 app cell 存**冻结别名 `codeClass → storageClass`**（`do-class/<worker>/<class>`；目标已存在则拒绝；源别名删除→名字复用从新存储开始）。投影暴露 `class_storage`；loader 的 `do` spec 带 `storage_class`；facade/代理透传；**host 用 `<storage_class>/<objectName>` 作为 facet 存储键，且 shard 也按 storage_class 计算** → 改名**不迁文件、数据保留**。e2e：class `A`→计数 1，改名 `A→B` 后 class `B` 仍为 **2**（延续），真正新类 `C` 从 **1** 开始。
- **3. delete（`deleted_classes`）**：控制面标记 `do-deleted/<worker>/<class>`；投影 `deleted_classes`；loader 标记绑定为删除态，facade 使用时报错；do-runtime `POST /v1/do/delete` → host `facets.delete(facetId)` **物理回收**（`facets.delete` 仅用于删除路径；正常重启仍只用 `abort`）。测试：delete 后再调用回到计数 **1**（存储已清）。
- **4. 主动重启**：do-runtime `POST /v1/do/restart {storage_id}` 对注册表内该 storage id 的对象 `facets.abort()`；cell-agent 在 deploy 成功后按 `CELLHIVE_DO_EAGER_RESTART`（默认 **false**=惰性）调用各 do-runtime。默认仍是 ADR-081 的按需惰性重启。
- **验证**：`go test ./...` **34 包全绿**；`internal/control`（别名/删除/投影）、`internal/doruntime`（rename 保数据、注册表+delete+restart）、`internal/server`（migrations 拦截、objects 聚合）、`internal/wranglercompat`（矩阵）全 PASS；`make build` OK。
- **migrations 矩阵（更新）**：`tag`/`new_classes`/`new_sqlite_classes`/`renamed_classes`/`deleted_classes` = ✅；`transferred_classes` = ❌ `unsupported_migration`；未知字段 = ❌ `unknown_migration_field`；形状错误 = ❌ `invalid_migration`。
- **边界（P3.7）**：注册表为**进程本地**（do-runtime 重启后重建；cell-agent 侧为扇出聚合、非持久化）；`transferred_classes` 仍拒绝；Go supervisor/WAL **输出门**（ADR-051）与**冷激活分页懒加载**（依赖本注册表 + facet 多文件布局）；进程级接管恢复、WS 跨节点转发。

---

## ADR-083 do-supervisor：facet 存储捕获 + 输出门（RPO=0 第一步）✅实现（部分）

> 状态：**已实现并验证（2026-09-15，真实 workerd）**：shard 粒度的存储捕获 + 输出门。**per-object 粒度、跨节点冷激活/分页、进程级接管仍属 P3.8（未做）**。

- **关键发现（决定做法）**：facet 的映射文件 `<hosthash>.facets` 是 workerd **内部二进制格式**（魔数 `57efb0c5…` + uint16 长度 + 名字），**未文档化且随版本可变** → **不解析它**。
- **决策**：以 **host actor（shard）目录为捕获/恢复/门控单位**，同步其下**所有 `*.sqlite`**（host actor + 各 facet + metadata）；scope 由相对路径派生。好处：避开内部格式，且与既有 owner/shard 归属对齐。代价：比 per-object 粗。
- **实现**：
  - `internal/dosupervisor`：遍历 data dir 的 `*.sqlite`，逐文件 `wal.Cursor` 轮询 + `cellstore.ReadDBPages` 全页快照 + `ltx` WAL2 分页增量，经 `sqlcapture.HTTPCommitter`（fleet/bucket proof）提交；`POST /sync-all`（每文件**基线快照** + 后续增量；**失败返回 500，门不得放行**）、`GET /status`。
  - `cmd/do-supervisor`（`-dir/-listen/-owner/-follower/-token/-scope-prefix`）。
  - **输出门**：`internal/doruntime` 增 `GateURL`（capnp `GATE_URL`）；`host.js` 在 facet 操作后、返回前 `await /sync-all`；失败/异常 → **409 `result_unknown`**（不静默 ack）。
- **验证**：`internal/dosupervisor` 单测（两个 `*.sqlite` 均被捕获：2 claims、≥2 commits；二次幂等）；**真实 workerd e2e `TestDoRuntimeOutputGate`**：门正常 → invoke 200 且 captured commits>0；门 500 → **409 `result_unknown`**。
- **边界（P3.8）**：~~**per-object 粒度**~~、~~**跨节点冷激活 + 分页懒加载**~~、~~**进程级接管恢复**~~、~~**DO 兼容套件**~~ —— **以上已由 ADR-084（19 项兼容套件）与 ADR-056/079/080 完成**；本 ADR 的 shard 粒度门控与捕获仍是基础。

---

## ADR-084 跨节点冷激活 + 对象寻址 + 按需分页 + 接管 ✅

> 状态：**已实现并验证（2026-09-15，真实 workerd；含按对象冷启动 e2e）**。

- **关键发现（解锁对象键）**：workerd host-actor 的文件名 `<hosthash>` **可从 DO 内部确定得到**——`this.ctx.id.toString()` 就是该 64-hex 前缀，`this.ctx.id.name` 就是传给 `idFromName()` 的 hostId（`<storage_id || ns/worker>/shardN`，含 storage_id）。实测 `/tmp/opencode/bind-probe`：actor 返回 `id=b6d269a5…`，磁盘即 `b6d269a5….sqlite` / `b6d269a5….1.sqlite` / `b6d269a5….facets`。因此 `{storage_id, class, objectName} ↔ <hosthash>.<n>.sqlite` **可推导，无需目录 diff、无竞态**。
- **绑定上报**：`host.js` 两类上报（join on `host_id`，best-effort，仅冷路径一次）——顶层 router 报 `{host_id, storage_id, class}`；`Host` actor 在 `fetch` 首行报 `{host_id, host_hash}`（`ctx.id`）。supervisor 新增 `POST /internal/do/bind` 合并。
- **对象键（A 已解）**：facet 文件 `<hosthash>.<n>.sqlite` 的复制 scope 改为 **对象寻址** `workerd/<class>/<base64url(storage_id/class/objectName)>`；host actor / metadata / sidecar 仍按可逆 relpath scope。manifest v2 记 `hosts`（host_id→binding）与 `objects`（`{rel, host_hash, n, name, storage_id, class, scope}`）。对象名来自 `.facets`（n↔name）。
- **按对象恢复（B 已解）**：`Supervisor.RestoreObject(ctx, outDir, storage_id, class, name)` 只恢复该对象的 facet 文件 + 同 host 的 host-actor sqlite + `.facets`（保证 workerd 以原编号重新附着），读页 `PageFetcher.Materialize`（每页 ranged 读）。`RestoreAll` 仍可用；`cmd/do-supervisor -restore-object storage_id/class/name`。
- **按需分页**：`CompactAll` 折叠出 page index；bucket 路径（`NewPageFetcher.Materialize`）与 agent 路径（`/v1/internal/segment` 支持 `Range` 206 + `HTTPStore.PageFetcher`）均逐页读。
- **无桶凭据恢复**：`HTTPStore` 经 cell-agent `/segments`+`/segment`(Range)+`/blob`；cell-agent 持唯一桶凭据。
- **统一对象存储原语**：新增 `objectstore.Objects`（`internal/objectstore`）——**带前缀白名单的复用型 bucket 视图**（`Get/Put/Delete/PresignGet/List`，key 必须在前缀下、拒绝穿越/绝对/反斜杠）。supervisor blob 句柄与其 handler 走它；bundle/asset（`internal/artifacts`）的读写/presign 也已改走它。
- **保留前缀注册表 + 属主守卫**：顶层前缀 `cells/`(replica)、`nodes/`(node-log)、`fleet/`(waker)、`bundles/`+`assets/`(artifacts)、`dosupervisor/`(do-supervisor) 由 `objectstore` 集中登记，各属一个子系统。保留前缀必须 `NewOwned(b, prefix, owner)` 由属主打开，泛用 `NewObjects` 直接拒绝（错误对象使所有操作失败）。**机制是白名单（默认拒绝）**：blob 只认 `dosupervisor/`，段端点只认 `cells/`（`replica.ValidateKey`），互不越界。测试：`TestReservedPrefixGuard`、`TestReservedPrefixesDisjointAndOwned`、`TestInternalBlobRoundTrip`（`cells/evil`→400）、`TestObjectsPrefixScopeAndSafety`。
- **跨节点冷激活/接管**：host 文件名跨进程确定性 → 恢复到原路径即重新附着；`cmd/do-supervisor [-workerd/-config]` 作 PID 1 spawn/监督 workerd；崩溃= `exec.CommandContext` SIGKILL workerd，owner 过期 → 新节点 claim + 恢复。
- **验证**：
  - 单测：`TestParseFacets`、`TestCaptureRestoreRoundTrip`、`TestPagedRestoreUsesRangedReads`、`TestObjectScopesAndRestoreObject`（对象 scope + 按对象恢复）、`TestRestoreViaAgentNoBucketCreds`、`TestAgentPagedRestoreUsesRangedReads`。
  - 真实 workerd：`TestDoRuntimeCrossNodeColdActivation`、`TestDoRuntimePerObjectColdStart`（A 计数 1 → 只恢复该对象到 B → 计数 2）、`TestDoRuntimeTakeoverAfterCrash`、`TestDOCompatSuite`（12 子测试）。
  - cell-agent：`TestInternalBlobRoundTrip`、`TestReadSegmentRange`。
- **WS 跨节点转发**：`proxyConnect` 把升级 socket 代理到 owner do-runtime（`WebSocketPair` 双向透传；1012 透传，不 resume）；`TestDoRuntimeWebSocketCrossNodeForward`。
- **边界**：hosthash 依赖 runtime 的 `uniqueKey` + pinned workerd 版本（当前固定 `cellhive-do-host` / 2026-06-15）；`.facets` 解析是 best-effort，失败回退 relpath scope。`transferred_classes` 未做；运行期 VFS 懒读在 **do-runtime（workerd）侧**不可行（ADR-085），在 **cell-agent 侧**已由 ADR-160 实现（`internal/pagedvfs`）。

---

## ADR-085 运行期 SQLite VFS 懒读：不可行边界与替代 ✅（边界定稿）

> 状态：**记录边界（不可实现于 stock workerd）**，非功能缺口。

- **需求**：DO 运行中按需 fault 页，而非冷启动整文件 materialize。
- **为什么不可行（**仅 DO/workerd 侧**）**：workerd 用**自己的 VFS 同步读**本地 SQLite 文件，而**同步 fault 在 DO 事件循环里不可控**（不能在 isolate 线程里阻塞等网络回源）。要"按需 fault"必须满足其一：
  1. 在 do-runtime 磁盘前挂一层**懒加载文件系统**（FUSE），页缺失时同步回源 —— 需引入 FUSE 库（违反"不新增外部依赖"），且同步 fault 在 DO 事件循环里不可控；
  2. workerd 暴露 VFS/懒读钩子 —— 违反"不改 stock workerd"。
  两者都被约束排除。半实现（稀疏文件 + 空洞零填充）会**静默损坏数据**（SQLite 读到 0 页），不可接受。
  > 注意：**"同步"本身不是 cell-agent 侧的障碍**——cell-agent 是普通 Go 进程（每 cell 单写者、可阻塞 I/O），同步回源不会卡事件循环；它的问题是实现与 p99/成本（见下方修订）。
- **已交付的替代（等价收益的降级）**：
  - **冷启动按对象 + 按页 materialize**：`RestoreObject` 只取该对象的 SQLite；`replica.PageFetcher.Materialize` **每页一次 ranged 读**（bucket 直连或经 cell-agent `/segment` Range），不整取 L1 对象、不整 shard、不整库。
  - 运行期读写落在本地盘（workerd 直接读写），**写**经 WAL 捕获复制、**读**本地无网络。
  - 因此网络成本集中在**冷启动一次**，且已按对象/页最小化；稳态运行无远程读。
- **后续可选（未做，需架构决策）**：若必须进一步降低超大对象的冷启动延迟，可评估 FUSE 懒读作为**可选部署组件**（显式引入依赖 + 独立 ADR），或在放置时优先把热对象常驻（`DO_PREVENT_EVICTION`，ADR-078）。
- **修订（ADR-159）**：SQLite 换成 CGo（mattn）后，**cell-agent 侧**的 cell 理论上可以用自定义 C VFS（`sqlite3_vfs_register`）做运行期懒读——不再是"驱动不可能"，而是**当时未实现——已由 ADR-160 实现**（`internal/pagedvfs`）；且无 DO 的同步/事件循环约束，阻塞回源是允许的。设计前提（供追溯）：
  1. **捕获/快照必须一起走 VFS**：`internal/wal` 与 `cellstore.ReadDBPages` 用 `os.ReadFile` 直接读文件，页未真正物化时会读到零页 → 把静默损坏写进 LTX；必须在 checkpoint/快照前强制物化，或让它们也用同一 VFS。
  2. **p99 成本**：写事务缺页会同步阻塞一次远端 ranged GET（点查，不违反禁 List），单写者下延迟直接进写路径；因此"懒读"适合**冷启动/工作集**，稳态仍应把页留在本地（cellstore LRU/驱逐）。
  3. **不完整实现 = 损坏**：任何"稀疏文件 + 补零"的取巧都不可接受（同 DO 侧）。
  **DO/workerd 侧不变**（同步 + 事件循环 → 仍需 FUSE 或改 workerd）。**cell-agent 侧已由 ADR-160 实现运行期 VFS 懒读**（按页冷启动）。
- **参照技术（paged VFS 模型）**：用 `sqlite3_vfs` 包装 base VFS——主库是**按 pinned cut 尺寸的稀疏文件**，`xOpen` 定尺寸、`xRead` 缺页时从 bucket 取该页 **run** 写入本地、`xWrite`/`xTruncate` 维护 **hydration set**、fault 同步在调用线程、失败→`SQLITE_IOERR_READ`；页图由 LTX 段页索引构建，读的是"one replica object 的 ranged read"（对应我们的 `replica.PageFetcher` + `L1/index.bin`）。门槛：链 ≥ 256MiB 才分页，小链整克隆；paged 文件**只当缓存**（不做 eviction/handoff 快照），paged epoch 用 marker 对象接续链，混合版本需 gate 保护；激活后按 16 MB/s 后台补齐。教训：run 必须有**解码后字节上限**（否则一个"run"可拉完整库）、内部分支页单独取（避免 overflow 链，`count(*)` 曾 fault 700MB）、连续扫描才窗口预取、关键 `IOERR/FULL/NOMEM/INTERRUPT` 销毁事务时**poison actor**（fail closed）。

---

## ADR-086 Workflows 自研引擎（Partial）✅

**2026-10-15 修订**：create/batch、事件、resume/restart 与 `workflow-run` outbox timer 同 SQLite 事务提交；run claim 同事务建立 lease-expiry 恢复 timer。wake 索引先保守发布，提交后注册本地 runner。并发限制只计持有效租约的 running attempt；临时 claim 拒绝返回可重试错误，终态/缺失实例和已 park 的 run-recovery timer 才可消费。wait/sleep 的 park、释放 run token、deadline timer 同事务；wait park 检查竞态到达的匹配事件，有则排队，原截止时间不得被无关事件延长。新 run wake 不能提前唤醒 sleeping attempt；sleep/deadline 使用原 KindWorkflowSleep。客户端 sleeping 仍映射 waiting。验证见 `timers-and-dispatch.md`。

> 状态：**已实现并验证（真实 workerd e2e）**。支持子集见 `compatibility-matrix.md`（Partial）。

- **关键实测**：pinned workerd **导出** `WorkflowEntrypoint`，但**无法在其引擎外构造**（`new W(ctx,env)` 报 `constructor parameter 1 is not of type 'ExecutionContext'`，用真实 `WorkerEntrypoint.ctx` 亦然）→ 不能用原生 Workflows。
- **做法（shim）**：user-runtime 加载租户 bundle 做 workflow run 时把 `cloudflare:workers` 重写到 `cellhive-workflow.js`（提供可构造的 `WorkflowEntrypoint` base，其余 re-export），平台 wrapper 自行 `new cls(ctx, env)` 并调 `run(event, step)`——与 DO alarm/deleteAll shim 同法。
- **存储**：`internal/workflow`（`__workflow__` cell）：instances（status/output/error）、steps（按 `(instance, name)` **记忆化**）、events。
- **step API**：`step.do`（记忆化，result 经 JSON+base64 存 cell）、`step.sleep/sleepUntil`（写 wake_at → 复用统一 timer `KindWorkflowSleep` → 到点由 `WorkflowDispatcher` 重新派发；早于 wake 再次 `SleepSignal` 停住）。
- **cell-agent API**：租户 `POST /v1/workflow/create|event`、`GET /v1/workflow/get`（scopeAuth `workflow`）；内部 `GET/PUT /v1/internal/workflow/step`、`POST /v1/internal/workflow/sleep|finish`。**回调经 `PLATFORM` service binding**（不放宽租户 `globalOutbound`）。
- **控制面**：`cellhive workflow create <ns> <name>`（kind=workflow 资源）；`wranglercompat` 要求 workflow 绑定带 `class_name`（否则 `invalid_binding`）；`Projection.WorkflowTargets()` 解析 worker+class+bundle。
- **验证**：`internal/workflow` 单测；`internal/server TestWorkflowEndpoints`；`internal/dispatch TestWorkflowDispatcherRunAndSleepTimer`；**真实 workerd `TestUserRuntimeRunsWorkflow`**（`step.do` 记忆化 → 输出 `A:p:B`；`sleep` 首跑 parked → 重派发后 complete）；`wranglercompat TestWorkflowBindingRequiresClassName`。
- **Partial 边界**：`pause/resume/terminate/restart`、实例列举 **✅ 已实现**（`internal/workflow` status 迁移；`Restart` 清该实例的 steps/attempts/waits/events，再清 output/error/run lease 并重新排队，避免上一 execution generation 的事件或等待泄漏；cell-agent `/v1/workflow/{pause,resume,terminate,restart,list}`；facade `env.WF.get(id)` 返回 CF 形态实例对象 `status()/pause()/resume()/terminate()/restart()/sendEvent()`，另 `list()`）。验证：`TestLifecycleAndRestart`、`TestWorkflowEndpoints`、`TestUserRuntimeWorkflowLifecycleFacade`。
- **`waitForEvent` ✅**：`step.waitForEvent(name,{type,timeout})`——`events` 增加 `consumed` 列 + `waits` 表；内部 `/v1/internal/workflow/event/consume` 与 `/wait`(GET/POST/DELETE)；事件到达经 `sendEvent`→重派发恢复，超时经 sleep timer 恢复并返回 `undefined`；验证 `TestUserRuntimeWorkflowWaitForEvent`（park→投递事件→`got:E`）。
- **租户状态/输出兼容修正**：`instance.status()` 将内部 `sleeping` 映射为 Cloudflare 形态 `waiting`；base64 JSON 输出按 UTF-8 解码，避免非 ASCII 输出乱码。`TestUserRuntimeWorkflowLifecycleFacade` 在真实 workerd 中覆盖两项。
- **生产级补齐（本次）**：
  - **run lease/generation（并发安全）**：实例增 `run_token/lease_until_ms/generation`；派发前 `ClaimRun`（有活租约/已暂停/终态 → 跳过）；所有 run 回调带 `run` 令牌并被 **fence**（陈旧 409）+ 顺带续租；parked/finish/pause/terminate 释放租约。验证 `TestRunLeaseAndFencing`、`TestWorkflowRunLeasePreventsDoubleDispatch`。
  - **协作式 pause/terminate**：每个 step 边界前查 `/v1/internal/workflow/state`——被 fence（409）或 `paused/terminated/complete` → `StopSignal` 停止推进（不 finish）。验证 `TestUserRuntimeWorkflowCooperativePause`（paused → `stopped`，steps/finished=0）。
  - **持久重试（跨崩溃）**：`step_attempts` 表存 `attempts/last_error`；失败不 inline sleep，而是记 attempt + 排 timer 重派发（park→wake 续跑同 attempt/backoff）；超 `limit` → errored。验证 `TestUserRuntimeWorkflowStepRetries`（跨重派发到 `ok:3`）。
  - **retention/TTL**：`CELLHIVE_WORKFLOW_RETENTION`（0=关）；cell-agent 周期 `Prune` 终态旧实例并级联 steps/attempts/events/waits。验证 `TestPruneTerminalOlderThanRetention`。
  - **NonRetryableError**：`cellhive-workflow.js` 导出；重写 `cloudflare:workflows` 导入；`step.do` 遇该错**不重试**。验证 `TestUserRuntimeWorkflowNonRetryable`（`errored`）。
- **当前 Partial 边界**：`locationHint`（接受但忽略；`TestUserRuntimeWorkflowLifecycleFacade` 真实 workerd 验证）、跨 worker、step 历史列举/progress 回调（跨 worker 有意不做）；duration 字符串、Date/time sleepUntil、wait 超时错误、step.do timeout、创建时 worker/bundle/version pin 已支持；`sensitive`、`restart({from})`、`terminate(options)` 仍未生效。`createBatch(items)` 已接 `/v1/workflow/create-batch`（1..100 个实例），create/createBatch 请求总 payload 上限 1 MiB；`delete()` 已实现为幂等实例删除 API。

---

## ADR-087 P4：发布日志 + 幂等部署 + Admission + Autoscaler ✅

- **发布日志**：`control.Store.Releases(ns, worker)` 列出该 worker 全部版本（newest first，含 `active`）；`GET /v1/control/releases`（admin）；CLI `cellhive releases`。
- **幂等部署**：`DeploySpec.IdempotencyKey`（`POST /v1/control/deploy` 的 `idempotency_key`）——同 key 重复部署返回首次创建的版本（`deploy-idem/<worker>/<key>`），不新分配；CLI `--idempotency-key`。测试 `TestDeployIdempotencyAndReleases`。
- **Admission（ADR-035 落地）**：`internal/admission` 每命名空间 token bucket（`CELLHIVE_NS_RPS`/`CELLHIVE_NS_BURST`，0=关）；`admit` 中间件包住**所有租户写端点**（kv put/delete、d1 query/exec/batch、r2 put/delete、queue send/claim/ack/retry、workflow create/event、do invoke），超额 → **429 `rate_limited`**；`Shed/Allowed` 计数供诊断。测试 `TestLimiterBurstAndRefill`、`TestDisabledLimiter`、`TestAdmissionRateLimit`。
- **Autoscaler（信号，非编排）**：`internal/autoscaler.Advisor` 读节点 lease（`lease.Sample` → 每节点 `Load{OwnedCells,Pressured,ShedCells}`），按 `CELLHIVE_CELLS_PER_NODE` 计算 `desired = ceil(owned/target)`，pressure/shed 至少 +1，`[MIN,MAX]` 夹取；输出 `{action: scale-up|scale-down|hold, reason}`。cell-agent 现在**真实上报** `OwnedCells/ResidentCells`（来自 `owner.Manager.OwnedScopes`）。`GET /v1/control/capacity`（admin）+ CLI `cellhive capacity`。测试 `TestAdvisorScalesUpForLoadAndPressure`。
  - **"驱动"落地**：`autoscaler.Actuator` 接口 + `Advisor.Run(interval, actuator)` 循环——`action != hold` 时调用 actuator。默认 `LogActuator` 只记日志；真实部署在 `cmd/cell-agent` 注入自己的 orchestrator（云 SDK 不进核心）。测试 `TestAdvisorRunAppliesPlan`。
  - **边界**：真正的增删节点属外部编排（本仓库无云驱动）；核心只提供信号 + 可插拔 actuator，不引入外部依赖。真实扩缩容验证需环境（C 类）。
- **CLI/admin**：CLI 增补 `status`/`capacity`/`releases`/`workflow create`，命令面覆盖全部 admin 端点；**admin 后台 = `GET /admin` 单页控制台**（stdlib 内联 HTML，调用 admin JSON API；ADR-036 单一控制面、无租户门户）——不引入前端依赖。

---

## ADR-088 P5：协议版本化（reader-before-writer）+ 诊断增强 + 回归守卫 ✅

- **协议版本**：`cell.ProtoVersion = "v1"` + `SupportedProtoVersions` / `SupportedProtoVersion(v)`（`""`=v1）。**reader-before-writer**：新二进制先容忍旧版本（缺 `proto_version` 视为 v1）再发布新写者；未知版本 `claim` **fail-closed 409 `protocol_unsupported`**。测试 `TestSupportedProtoVersion`、`TestProtocolVersionHandshake`。
- **诊断增强**：`/v1/diagnose` 现返回 `proto_version`、requests/claims/commits/segments、`admission{enabled,allowed,shed}`、`capacity`（autoscaler plan）。
- **回归守卫（供应商矩阵）**：`wranglercompat TestVendorMatrixContract` 固定支持的 binding kind 与 migration key 集合，防 `compatibility-matrix.md` 静默漂移。
- **混沌/压测**：节点死亡恢复已有 `internal/recovery`/`nodelog` 测试（`TestRunnerRecoversDeadNodeSkipsLiveAndSelf`、`TestRecoverUnuploadedAck` 等，ADR-057/066）；压测工具 `cmd/cellbench`/`kvbench`/`sqlbench`/`gatebench`/`realbench`/`multiscopebench`。真实多主机混沌/云矩阵回归需环境（C 类）。

---

## ADR-089 DO 内 bindings（CF parity）✅

- **问题**：DO facet 由 workerd 构造，`env` 是 host worker 的 env（`LOADER/HOST/CELL_URL/...`），**没有租户 bindings** → DO 内 `env.KV`/`env.DB`/另一个 DO 都是 `undefined`（与 CF 不一致）。
- **关键实测**：`workerLoader.getDurableObjectClass()` 返回的是**不可 `extends` 的句柄**（`Class extends value #<DurableObjectClass> is not a constructor`），所以**不能子类化注入**。
- **做法（shim 注入 env）**：
  1. `host.js #facet` 冷路径拉取 `GET /v1/internal/do/bindings?ns=&worker=`（cell-agent 由投影生成 `SCOPE_SPEC` + `VARS_JSON`，含 scoped token；`doBindingSpec` 与 user-runtime `loader.js bindingSpec` 对齐）；
  2. 把 `CELL_URL/CELL_TOKEN/PLATFORM(service)/SCOPE_SPEC/VARS_JSON` 作为**可克隆 env** 传给 `LOADER.get`，并把 `facades.js` 注入 facet 模块图；
  3. `cellhive-do.js` 的 `DurableObject` 基类 `mergeBindings(env)` 用 `buildBindings` 构造 facades，`super(ctx, merged)` 并设 `this.env = merged` → 租户 DO 的 `this.env.KV` 等可用。
- **边界**：绑定通过 `this.env` 暴露；用**构造函数参数** `env` 的 DO 仍看到 host env（workerd 构造限制）。cellhive-do.js 已设 `this.env`。
- **验证**：真实 workerd `TestDoRuntimeBindingInsideDO`（DO 内 `env.KV.put/get` 往返 → `kv:v1`）；DO 兼容套件 16 子测试。
- **性能**：bindings 每次 facet 创建拉取一次（冷路径），非每请求。

---

## ADR-090 Bindings 迁移为 RPC entrypoint env ✅ Phase 0（KV）

- **动机/目标**：ADR-089 只把 bindings 合并进 `this.env`，构造函数形参 `env` 仍是 host env。改为：**平台 worker 导出 `WorkerEntrypoint` 能力类，用 `ctx.exports.X({props})` 生成 props 绑定的 RPC stub，放进"被加载租户 worker 的 env"** → 租户 fetch 与其 DO facet **原生**拿到完整 env（`this.env` 与形参 `env` 都可）。
- **关键实测**：pinned workerd 支持 `ctx.exports.KV({props})`，且把该 stub 作为 `LOADER.get({env})` 的值传入后，DO 构造函数的形参 `env.KV` 与 `this.env.KV` **都可用**（probe：`param:yes this:KV[demo]:k`）。
- **实现（Phase 0，KV 试点）**：
  - `workerd/platform/bindings.js`：`KV extends WorkerEntrypoint`（get/put/delete/list，从 `this.ctx.props` 取 `ns/token`，经 `PLATFORM` service binding 调 cell-agent，仅带 `x-cellhive-scope-token`）+ `bindingStub(ctx, spec)`。
  - **do-runtime**：host worker 模块含 `bindings.js` 且 `export { KV }`；`#facet` 用 `buildFacetEnv(this.ctx, spec)`（vars + `bindingStub`）构造 facet env；`cellhive-do.js` 删除 `mergeBindings`（env 已完整）。
  - **user-runtime loader**：`tenantEnv(env, ctx, spec, vars)` 混合——已迁移 kinds 走 stub，其余进 `CH_SCOPE_SPEC` 由 wrapper 继续用 HTTP facade（**增量迁移，不回归**）；`loader.js` 默认 `fetch(req, env, ctx)`。
  - capnp：do-runtime/loader/internal worker 加 `bindings.js` 模块；Render 复制。
- **验证**：真实 workerd `TestDoRuntimeBindingInsideDO`（DO 内 `this.env.KV` + **构造函数形参 env.KV** 均可，KV 往返 `kv:v1`）；`TestUserRuntimePublicLoaderBuildsBindingFacades`（fetch 路径现走 KV entrypoint，scope token 仍由 loader 本地 HMAC 生成并被 Go 验证、不泄漏 internal token）；`go test ./...` 39/39 ok；DO 兼容套件 ok。
- **Phase 1 ✅（D1/R2/Queue）**：`bindings.js` 增 `D1Database`（`prepare()` 返回 **`RpcTarget`** 语句，支持 bind/all/first/run；`batch` 经 `statement.spec()` 取回 sql/params）、`R2Bucket`（`get()` 返回 `RpcTarget` body：text/json/arrayBuffer）、`QueueProducer`（send）。**实测**：pinned workerd 支持入口点返回 `RpcTarget`（probe `d1:[{"sql":"SELECT 1","n":2}]`）。验证：真实 workerd `TestDoRuntimeD1R2QueueInsideDO`（DO 内 env.DB/R2/QUEUE）+ `TestUserRuntimePublicLoaderD1R2Queue`（fetch 路径）。
- **Phase 2 ✅（DO/Workflow）**：CF 的 `idFromName` 是**同步**的，无法跨 RPC → 采用 **env-patch 机制**：生成 loaded worker 入口 `bindings-wrapper.js`，顶部 `import { env } from "cloudflare:workers"`，从 `CH_FACADE_SPEC` 用 `buildBindings` 造 local facades（DO namespace / Workflow），`Object.defineProperty` 补进 env，再 `export * from "tenant.js"`。**关键实测**：workerd 把**同一个 env 对象**交给 fetch 与其 DO 构造 → patch 后 `this.env.ROOM` 与**构造函数形参 `env.ROOM`** 都可见且 `idFromName` 同步可用（probe `param:true id:id:a1`）。验证：`TestDoRuntimeDoInsideDO`（DO→DO：`env.ROOM.idFromName` + `.get().fetch()` → `do:inner`；形参式 `param-do:yes`）、`TestDoRuntimeWorkflowInsideDO`（`env.WF.create` → `wf:w1`）。
- **Phase 3 ✅（统一）**：两宿主统一为"**patch importable env**"——do-runtime 用 `bindings-wrapper.js`，user-runtime 在 `queue-wrapper.js`/`workflow-wrapper.js` 顶部做同样 patch（`CH_FACADE_SPEC` → local facades）；`#bindings()` 直接返回 `this.env`。已退役 `cellhive-do.js` 的 `mergeBindings`。do-runtime `/v1/internal/do/bindings` 保留（返回 spec，冷路径）。
- **Phase 4 ✅**：6 种 binding 在两宿主的真实 workerd e2e 全覆盖（DO 宿主：`TestDoRuntimeBindingInsideDO`/`TestDoRuntimeD1R2QueueInsideDO`/`TestDoRuntimeDoInsideDO`/`TestDoRuntimeWorkflowInsideDO`；fetch 宿主：`TestUserRuntimePublicLoaderBuildsBindingFacades`/`TestUserRuntimePublicLoaderD1R2Queue`/`TestUserRuntimeDurableObjectBinding`/`TestUserRuntimeRunsWorkflow`）；DO 兼容套件 19 子测试；`docs/bindings.md`/`durable-objects.md`/`compatibility-matrix.md` 更新。**边界**：`ServiceBinding` 未对租户暴露；`workerd/spikes/p0/host.js`（P0 spike，非生产）仍用旧 SCOPE_SPEC 模式。
- **ServiceBinding ✅（含 RPC）**：`bindings.js` 的 `ServiceBinding` 是 `WorkerEntrypoint`，构造函数返回 **Proxy**：未知方法 → RPC 转发到目标 worker 的命名 entrypoint；`fetch()` 走 `/v1/service/fetch`。cell-agent `POST /v1/service/{fetch,run}`（`scopeAuth("service")`，投影解析目标 active bundle）→ user-runtime `/v1/services/{fetch,run}` → wrapper `CellHiveHost.callMethod(entrypoint, method, args)`（类 entrypoint 以 `(ctx, env)` 构造）。`control.Binding.Entrypoint` + `loader.js`/`doBindingSpec` 透传。验证：`TestUserRuntimeServiceBinding`（fetch→`svc:from-B:hi`）、`TestUserRuntimeServiceBindingRPC`（`env.SVC.greet("bob")`→`rpc:hi-bob`）、`TestServiceFetchProxy`（scope/投影/dispatch）。边界：RPC 参数/返回值经 JSON（非结构化克隆）。CLI `deploy` 已有 `--service NAME=TARGET`（含 entrypoint 需直接构造 body 或用扩展字段）。

---

## ADR-091 CLI 资源命令 + assets 版本 token + tail ✅

- **assets 版本 token**：`artifacts.PutAssetAt(ns,worker,token,path,data)` 允许**调用方指定版本 token**；`POST /v1/control/asset?...&token=<T>` 用该 token 存储，使一个版本的所有文件共享 `version.assets_sha`（loader 读路径按其 token 取 `assets/<ns>/<worker>/<T>/<path>`）。CLI `deploy --assets-dir <dir>` 走 `assetsDirToken`（对排序后的 `rel\0contentHash\n` 求 sha256，确定性）+ 逐文件上传 + 设 `assets_sha`。验证：`TestAssetVersionTokenRoundTrip`（共享 token 下两文件均可经 `/v1/internal/asset` 读、错 token 404）、`TestAssetsDirTokenDeterministic`。
- **列举**：admin `GET /v1/control/apps`、`GET /v1/control/resources?namespace=&kind=`（`control.Store.Resources`）；CLI `app list`、`resource list`。
- **tail**：`cellhive tail <namespace>` 轮询 `GET /v1/control/audit` 打印新增控制面审计事件（poll 语义，非逐请求日志；per-request 日志流未实现）。

---

## ADR-092 backend-A 捕获接线（cellstore → LTX → fleet → bucket）✅

- **问题**：KV/D1/Queue/Workflow 的请求 handler 直接写 cellstore（本地 SQLite），**没有任何捕获**（全仓只有 `cmd/sqlbench` 构造 `sqlcapture.Capture`）→ 这些 cell 只落本地盘、未进复制链，与 `cell-protocol.md` 声称的"backend A 自己捕获"不符，RPO=0 未达成。
- **做法**：
  1. **抽出提交核心** `Server.commitSegmentCore(ctx, scope, epoch, seg, followers, prebatched) (commitResult, error)`；HTTP `commitSegment` 与捕获 committer 共用，行为不变（`fleet`/`bucket`/`bucket-batch`/`bucket-async`）。
  2. **`internal/cellcapture.Manager`**：对 cellstore cell 惰性启动 `sqlcapture.Capture`（owner 栅栏 + epoch；epoch 变更/失去归属即停止并重定基）；`Ensure(scope)`（首捕获时发 baseline snapshot）、`Wait(scope, txid)`（Notify + 等 durable barrier）。
  3. **committer 适配** `Server.CaptureCommitter()`：调 `commitSegmentCore`，**只接受 RPO=0 证明**（`fleet`/`bucket`/`bucket-batch`），拒绝 `bucket-async`。
  4. **写路径接线**：`capturedWrite`（Ensure → 写 → 读 txid → Wait）。已接 **KV（put/delete）、D1（query/exec/batch）、Queue（send/ack/retry）、Workflow（create/event/lifecycle/finish/step/sleep/consume/wait/attempt）**；`cmd/cell-agent` 构造 Manager（owner 来自 `owner.Manager.Resolve`，epoch 参与捕获）。
- **证明语义（已确认）**：**fleet（peer fsync）** 为 ack 证明；bucket 上传**异步批量**（`Uploader.Enqueue`）。无可用 peer 时按 `CELLHIVE_DURABILITY`/`BucketWait` 回退 bucket 等待（`fleet` 姿态）或 async（RPO>0，明确记录）。
- **测试**：`internal/cellcapture`（捕获+Wait、owner 丢失停止、非 owner 拒绝）；`internal/server TestKVCaptureReplicatesAndRestores`（KV 写 → 捕获 → `replica.Restore` → `restore.ApplyFile` → 读回同值）。
- **timer/control 已接**：`/v1/internal/timer/upsert` 按请求 scope 捕获；控制面写（app create/delete、resource、deploy、promote、rollback、route put/delete、secret put、worker delete）按 cell scope（`<ns>/__control__/main`、registry `__platform__/__control__/main`）捕获。
- **一致性/准确性测试**：`TestKVCaptureConsistencyN`（250 唯一 key，冷恢复逐字节一致、无缺失/重复、`integrity_check=ok`）、`TestD1CaptureConsistency`（100 行，同上）；live e2e：1000 个 acked KV 写 → `kill -9` owner → 空盘新节点 claim 接管 → 读回全部 1000 key（RPO=0）。
- **性能**：`kvbench` capture 开/关（FS bucket，c=1/4，见 `docs/benchmarks.md`）；capture 开（`durability=bucket`，RPO=0）KV ≈1157 rps @c=4、p50 3.55ms；关（本地）5542 rps、p50 0.34ms。`CELLHIVE_BUCKET_WAIT=false`（bucket-async）被捕获 committer **拒绝**（宁可失败也不给 RPO>0 的 ack）。
- **修复（本 ADR 实现中暴露）**：
  1. **D1 txid 未推进**：D1 直接 `DB.ExecContext`，`cell_meta.txid` 不前进 → `capturedWrite` 读到陈旧 txid、`Wait` 立即返回（ack 早于持久化，RPO 破洞）。新增 `cellstore.Cell.Tx`，D1 的 query(mutation)/exec/batch 与 KV 写一样在同一事务内推进 txid。
  2. **`Delete` 两次提交**：先删再 bump 是两次 SQLite 提交，与捕获"每个 WAL 事务一个 txid"错位 → 改为单事务 `Tx`。
  3. **owner 租约不续**：cell-agent 从不续约 per-scope owner，`LeaseTTL` 后 owner 过期 → 捕获停止、owner-gated 写 503。新增按 `OwnedScopes` 的续约循环（TTL/3）。
  4. **冷恢复缺失**：cell-agent 从不从桶恢复 cellstore cell（只有 do-supervisor 会）→ 新 owner 空盘起、`binding_not_registered`。新增 `cellstore.Store.Hydrate`（首次打开且本地文件不存在时从桶 `replica.Restore` + `restore.ApplyFile`）+ `replica.LatestEpoch`（跨 epoch 找最新可用副本）。
- **剩余边界**：owner 变更时未证明尾段以最后一次 durable proof 为准；`Hydrate` 在 `Store.Cell` 的互斥锁内做桶 I/O（冷启动一次性）。

---

## ADR-093 cell-agent 写路径优化（binding 缓存 / KV 批写 / capture 调参）✅

- **背景（实测）**：单 cell capture ON（RPO=0）写 ~5.7–6.3k/s；SQLite 裸 ~80k/s、`PutTx` ~17k/s、批 100/txn ~98k/s → 瓶颈不在 SQLite，而在"每写一次 HTTP + 一个 SQLite 事务 + 一次 capture 证明"。
- **改动**：
  1. **binding 缓存**（`scopeAuth`）：`Control.HasBinding` 结果按 `ns|kind|name` 缓存（含负结果），TTL `CELLHIVE_BINDING_CACHE_MS`（默认 1000，0 关）；控制面 resource/deploy/delete worker/delete app 后 `invalidateBindings(ns)` 立即失效；表大小有上限。**实测无增益**（A/B 在噪声内，binding 查询不是瓶颈），保留为正确性/防御性优化并记录。
  2. ~~**KV 批写**~~（**已移除**）：曾加 `PutManyTx` + `POST /v1/kv/put-batch`（bench 用）。但 `env.KV` 没有批量 API，且该场景几乎不存在，故删除——不作为平台能力。
  3. **capture 调参**：`Capture.GroupCommitWait` / `PipelineThreshold` 可配（`CELLHIVE_CAPTURE_GROUPCOMMIT_MS`=0→2ms、`CELLHIVE_CAPTURE_PIPELINE_MS`=0→8ms），默认行为不变。
- **结果（单机 FS bucket，capture ON，RPO=0，c=32）**：单键 6298 keys/s → 批 10 = 31097 → 批 50 = 56963 → **批 100 = 66778 keys/s（10.6x）**；c=128 批 100 约 67009。原始输出：`docs/archive/bench/optimization-2026.txt`。
- **结论**：提升单 cell 写吞吐应减少提交次数，不是加线程/缓存；单 cell 单写者与"每写一次证明"是固有成本。binding 缓存、capture 窗口旋钮保留；KV 批写端点按需求移除（见上）。

---

## ADR-094 单键写路径优化（per-cell 写串行化 + 窗口生效）✅

- **背景（实测）**：不做客户端批写时，单 cell 单键写 ~6k/s，且**加客户端反而更慢**（两客户端 3914 < 单客户端 5561），CPU 仅 ~1.9/8 核 → 不是 CPU，是 **SQLite 单写者争用**（多连接并发写 → `SQLITE_BUSY` 重试风暴）。另发现 capture 的固定 1ms ticker 会盖住 group-commit 窗口，使窗口旋钮失效。
- **改动**：
  1. **`cellstore.Cell.writeMu`**：在 Go 侧串行化写事务（`Cell.Tx` 持锁），消除 BUSY 重试；读仍走原连接池。
  2. **capture ticker 跟随窗口**：`interval = max(1ms, GroupCommitWait)`，使 `CELLHIVE_CAPTURE_GROUPCOMMIT_MS` 真正控制合并（否则 1ms ticker 先把 WAL 抽干）。
- **结果（capture OFF，单 cell 单键 put）**：c=16 **5561 → 9637 rps**（1.7x）、c=128 5722→9334，且两客户端 c=16 = 9124（不再塌）。**capture ON（RPO=0）**：~4.6–5.1k，两客户端 4681 → **证明路径（桶提交）是当前上限**，writeMu 帮不到它。
- **窗口生效验证**（capture ON，c=128）：窗口 2/5/10/20ms → 段内事务 **8.6/21.3/41.2/89.3**，但吞吐 ~5–6k 持平 → 对 capture OFF 合并不是瓶颈；对 capture ON 瓶颈是 commit 速率。
- **结论**：无批写时，①先修本地写争用（writeMu）拿到 ~1.7x；②capture ON 的下一步是 **fleet（两节点）证明**提高 commit 速率，而不是调窗口。
- 原始输出：`docs/archive/bench/optimization-single-key.txt`。

---

## ADR-095 写路径成本分解 + txid 内存镜像 ✅

- **背景（实测分层，单机）**：裸 autocommit UPSERT 12.3µs(~81k/s) → 显式事务+UPSERT 16.4µs(~61k/s) → `PutTx` **57.6µs(~17k/s)**；即 **txid 记账（`UPDATE cell_meta` + `SELECT` 回读）≈41µs，比数据写本身还贵**。再叠加 handler（验签+binding ~21µs+mux+JSON）与 HTTP → ~9.6k。capture ON 再叠证明 → ~5k。这也解释了为何 80k/30k 不可比：80k 是单语句无记账；30k(sqlbench) 是**每请求批事务**（tx/batch 61）。
- **改动**：`Cell` 增加 `txid` 内存镜像（`writeMu` 保护，open 时从 `cell_meta` 载入）。`Tx` 只 `UPDATE cell_meta SET v=next`（不再 `SELECT` 回读）；`TxID()` 走镜像（不再每写查库）。
- **安全性**（针对"两个节点是否可能同时写同一个 SQLite"）：cell 是**独占所有权**（bucket CAS + epoch 栅栏），每个节点写自己本地的那份文件，接管时从桶恢复；`writeMu` 又保证进程内写串行。因此镜像安全。新增 `TestTxIDMirrorContinuesAcrossReopen`（重开从 cell_meta 续号）与 `TestTxIDsUniqueUnderConcurrency`（512 并发写，txid 唯一且无空洞）。**不变式**：一个进程独占一个 cell 文件；不要让两个 cell-agent 共用同一 `CELLHIVE_DATA_DIR`。
- **结果**：`PutTx` 57.6→**40.4µs（-30%）**；进程内 handler 91→**74.6µs（-18%）**；真实 HTTP 单 cell capture OFF 峰值 c=32 **8679→9784（+13%）**，~9.8k。capture ON 仍 ~4.6k（受桶证明限制）。
  - 试过 `UPDATE ... RETURNING v` 合并 UPDATE+SELECT：**更慢**（67µs），已回退。
- 原始：`docs/archive/bench/write-cost-decomposition.txt`；bench 见 `internal/cellstore/puttx_bench_test.go`、`internal/server/kvput_bench_test.go`。

---

## ADR-096 cell 句柄 LRU + 空闲驱逐 ✅

- **问题**：`cellstore.Store` 缓存每个打开过的 cell（`cells map`），只在 `Store.Close()`/`DeleteNamespace` 释放，**无上限**；fd/内存随访问过的 cell 数增长（缺少 resident/idle eviction 与上限）。
- **改动**：
  1. `Store.MaxOpenCells` / `Store.IdleTTL` / `Store.Drop`（默认 0/0 = 不驱逐，行为不回归）。`Store.Cell` 命中即 touch LRU；`Sweep(ctx)` 按 LRU 逐出「空闲超 TTL」或「超上限」的 cell；`Start(ctx)` 起后台 sweeper。
  2. **安全门（per-cell）**：`Store.BeginRequest(key)` 在驱逐进行中阻塞、否则 key 在途 +1，返回 `end()`；驱逐只选「自身 key 无在途」的 cell。key 就是**该 binding 映射到的 cell scope**：KV 固定 `ns/__kv__/default`（一个 namespace 一个 KV 库）、D1 `ns/__d1__/<db>`、queue `ns/__queue__/<name>`、workflow `ns/__workflow__/<name>`；取不到 id 时回退 `ns:<ns>`。server 用 `bindingScope`/`gateKey` 复用各 binding 的 scope 构造函数（避免与 handler 漂移）在 `scopeAuth` 打点；`/v1/internal/workflow/*` 的 `pinNSMW` 与 `/v1/internal/timer/upsert` 同样按 cell scope pin。
  3. **关前停 capture**：`cellcapture.Manager.Drop(ctx, scope)`（cancel + 等 `sqlcapture.Capture.Done()` 退出），由 `Store.Drop` 钩子调用；之后才 `Close`。
  4. 配置：`CELLHIVE_MAX_OPEN_CELLS`（0=不限）、`CELLHIVE_CELL_IDLE_S`（0=不驱逐，生产建议 600）。
- **语义**：驱逐**只释放本地句柄**，不释放所有权（owner 记录不变）；下次请求 `Store.Cell` 重开并重载 txid 镜像（ADR-095）。cell-agent 仍是 owner，数据/复制不受影响。
- **测试**：`TestEvictIdleAndReopenContinuesTxID`（驱逐后重开 txid 续号）、`TestSweepSkipsBusyKey`（在途不驱逐）、`TestSweepPerCellGate`（同 ns 两 cell：只跳过忙的那个）、`TestSweepEnforcesMaxOpenLRU`（超上限逐 LRU）、`TestDropRunsBeforeClose`、`TestDeleteNamespaceClearsLRU`、`TestStatsCountsEvictions`。
- **可观测**：`Store.Stats()` → `/metrics` 暴露 `cellhive_cellstore_open_cells`（gauge）、`cellhive_cellstore_evicted_total`、`cellhive_cellstore_sweeps_total`；`/v1/diagnose` 增加 `cellstore` 块。端到端验证：`CELLHIVE_CELL_IDLE_S=1` 下写完 `open_cells=3` → 空闲后 `open_cells=0 / evicted_total=3` → 再写 500/500 成功（自动重开）。
- **不变式**：一个进程独占一个 cell 文件；不要让两个 cell-agent 共用同一 `CELLHIVE_DATA_DIR`。

---

## ADR-097 KV 库必须有 id（不再写死 default）✅

- **背景**：KV 的 cell 被写死成 `ns/__kv__/default`（`kvCell`），一个 namespace 只能有一个 KV 库；`Resource.Scope` 虽然被强制要求却被忽略（D1/queue/workflow 用请求里的名字定位，KV 不用）。目标是：**KV 也必须由 binding 声明一个 id**，一个 ns 可有多个相互隔离的 KV 库；app-ns 仍是隔离边界，**不支持跨 app 共享**。
- **改动**：
  1. **control**：`Store.Binding(ctx, ns, kind, name) (id string, ok bool, err error)` —— 先查 `resource/<kind>/<name>`（用其 `Scope`，即资源声明的 cell scope 或 id），再扫 worker 版本的 `Bindings`（用 `Binding.ID`）；都没有 → `ok=false`。`HasBinding` 委托它。
  2. **server**：scope token 的 `Name` 放进请求 ctx；binding 缓存条目扩展为 `{ok,id,exp}`（`bindingInfo`；`bindingAllowed`/`bindingID` 共用；控制面写仍失效）。`kvScopeFor(ctx, ns, name)` 解析 KV cell：
     - 声明的 ref 若能 `cell.ParseScope` 成完整 scope（如 `acme/__kv__/main`）→ 直接用它，并**要求 `scope.Namespace == ns`**（否则拒绝，防止越出 app 边界）；
     - 否则当**裸 id** → `{ns, "__kv__", ref}`；
     - **id 必填**：缺失 → 400 `kv_id_required`；绑定未注册 → 403；**无 `default` 回退**。
     - 四个 KV handler（put/get/delete/list）改用 `kvScope`。
  3. **驱逐门**：`gateKey` 对 KV 用解析后的真实 cell（每个 KV 库一个门），D1/queue/workflow 仍按名字，取不到回退 `ns:<ns>`。
- **语义**：一个 binding 声明 = 一个 KV 库（cell）；同一 ns 内不同 KV 库互不影响（数据、owner、capture、驱逐都按 cell）。
- **破坏性变更**：不再有 `default` 回退。迁移方式：把该 KV 资源/绑定的 `scope` 设为 `default`（或它原本的 cell scope）即可复位到旧位置；否则数据会落到新 id 的库。
- **测试**：`TestBindingResolvesResourceScope`、`TestBindingFromWorkerVersion`（含"声明了但 id 为空"）、`TestKVScopeUsesBindingID`（裸 id / 完整 scope / 跨 ns 拒绝）；live 冒烟：`scope=sessions` → `cells/<ns>/__kv__/sessions.db`，`scope=<ns>/__kv__/other` → `other.db`，未注册 → 403。
- **后续（未做）**：按 key 哈希把**一个 KV 库分到 N 个 cell**（`<id>#<i>`），点操作 `hash(key)%N`，`list` 跨分片归并。

---

> 注：ADR-267 已把本 ADR 的 `wake/<scope>.json` 单索引替换为 `wake/due/<minute>/<scope>.json` + `wake/ptr/<scope>.json`；本 ADR 的“索引非权威、可修复”语义不变。

## ADR-098 KV TTL 与 metadata（过期清理复用 timer/waker 激活）✅

- **背景**：KV 没有 TTL/metadata：`kv` 表无过期列，端点和绑定都不支持 `expiration`/`expirationTtl`/`metadata`（`put(key,value)` 静默忽略选项）。
- **改动**：
  1. **cellstore**：`kv` 增加 `expires_ms INTEGER NOT NULL DEFAULT 0`（对已有库 `PRAGMA table_info` 检查后 `ALTER TABLE` 迁移 + 部分索引）；`PutOpts/PutTxOpts(...,expiresMs)`；`Get`/`List` 过滤 `expires_ms=0 OR >now`；`ListMeta` 返回 key/meta/expires；`NextExpiry`；`DeleteExpired(now)`（单事务删到期行，返回数量 + 下一个最小到期；无到期则不写）。
  2. **server**：KV put 解析 `expiration`(绝对秒)/`expiration_ttl`(相对秒)/`metadata`(base64)；写后 **arm** 该 cell 的 kv-expire timer（`OpenTimer` + `RemoveByOccurrence("kv-expire")` + `Upsert` + `Timers.Add`）；`GET /v1/kv/get` 返回 `x-cellhive-kv-metadata`；`GET /v1/kv/list?with_metadata=1` 返回 `{name,metadata,expiration}`；新增内部端点 `POST /v1/internal/kv/expire?scope=`：`capturedWrite` 里 `DeleteExpired` → 有下一个到期则重武装，否则删 timer 行 + `Timers.Remove`（防止把 cell 永久钉住、破坏 LRU 驱逐）。
  3. **timer/dispatch**：新增 `KindKVExpire`；`dispatch.KVExpireDispatcher`（解析 owner → POST 其 `/v1/internal/kv/expire`；非本 kind 透传 `Next`），在 cell-agent 接入链中。本地 `timer.Runner` 按注册表派发，owner 宕机由 fleet **waker** 用同一 Dispatcher 派发。
  4. **绑定**：`bindings.js`/`facades.js` 的 KV：`put(key,value,{expiration|expirationTtl,metadata})` 透传 query；`getWithMetadata(key)` 返回 `{value,metadata}`；`list({includeMetadata})` 返回带 metadata/expiration 的 key 对象。
- **语义拆分（关键）**：**读过滤保证正确性**（不依赖 timer：owner 宕机期间也不会读到过期值）；**timer 只负责回收存储**。删除是普通写 → 走 capture，RPO=0、副本一致。不设 TTL 永不过期。
- **验证**：`TestKVTTLAndMetadata`（cellstore）、`TestKVTTLAndMetadataE2E`（server：metadata 往返、过期读 404、内部端点删除）、`TestKVExpireDispatcherRoutesToOwner`（派发路径 + 透传）、**`TestUserRuntimeKVTTLAndMetadata`（真 workerd 走 facades.js：`put({expirationTtl,metadata})` / `getWithMetadata` / `list({includeMetadata})`，并断言请求带 `expiration_ttl=60` 与 base64 metadata）**；live：`CELLHIVE_TIMER_INTERVAL=200ms`，put ttl=1s → arm（next>0）→ 3s 后清理已由定时器完成（`deleted=0,next=0`，0 派发失败）。
- **注意**：过期派发需要 owner 记录里的 `Address` 可达 → `CELLHIVE_ADVERTISE` 必须指向内部 REST 监听。**默认已修为 `127.0.0.1:7001`**（原 `:7000` 无监听者，ADR-136）。`CELLHIVE_TIMER_INTERVAL=0`（关定时器）时 TTL 仍由读过滤保证正确，只是不回收。

---

## ADR-099 timer/waker 规模化：bucket 唤醒索引 + 到期才扫（修 alarm 失效）✅

- **问题（实测）**：
  1. **waker 每轮扫全 bucket**：`DeadScopes` → `owner.DeadScopes` 做 `B.List("cells/")` + 每个 owner.json 一次 `Resolve(Get)` → **O(全部 cell)** 的桶操作（10k cell = 每 5s ~10k List 结果 + ~10k Get）。
  2. **class 过滤 bug**：它过滤 `class == "__timers__"`，但 timer 实际存在 `__timer__`(DO alarm)/`__workflow__`/`__kv__` 等 cell → **永远匹配不到，dead-owner 的 timer/alarm 从不派发**。
  3. **本地 runner O(注册 scope)/秒**：`Runner.Pass` 每轮 `Open` 所有注册 scope（打开+查询）且 `Registry.Remove` 从不调用 → 常驻、并把 cell 钉住（破坏 LRU 驱逐）。
- **改动**：
  1. **唤醒索引** `internal/wake`：`wake/<scope>.json` 记录「有 pending timer 的 scope + 最早 due」（objectstore 注册 `wake/` 前缀，owner=waker）。`timer.Store.Index` 钩子在 `Upsert`/`RemoveByOccurrence`/`MarkFired` 后按 `NextDue` 同步（best-effort）。
  2. **waker 改读索引**：`DeadScopes` = `wake.Due(now)`（O(有 timer 的 scope)）→ 对每个 due scope `Resolve` 校验 owner 失效。删除无用且 O(N) 的 `owner.DeadScopes`。
  3. **runner 到期才扫**：`timer.Registry` 记录每个 scope 的 next due（`Arm`/`Due`）；`Runner.Pass` 只处理 `due<=now`，派发后按 `Store.NextDue` 重武装或 `Remove`（无 timer 的 scope 注销）。DO alarm/cron/workflow/queue 的 arm 点保持 `Add`（due=0 首轮检查），KV 用 `Arm(scope,next)`。
  4. **接管/重启后重新注册**：`handleClaim` 成功后 `registerPendingTimers`（读该 cell 的 `NextDue` 并 `Arm`）；cell-agent 启动时按 wake 索引 + `owner==self` 重新注册。
- **验证**：单测 `TestWakeIndexPutDueDelete`、`TestStoreSyncsWakeIndex`、`TestRegistryDueFiltersByTime`、`TestRunnerSkipsFarFutureScope`；live 双节点：A 写 `ttl=1s` → 生成 `wake/capA/__kv__/sessions.json`；`kill -9 A`；B `claim` 接管 → B 的定时器路径完成清理（`expire` 返回 `deleted=0,next=0`）。
- **复杂度**：waker 由 **O(全部 cell)** → **O(有 pending timer 的 scope)**；runner 由 **O(全部注册)** → **O(到期)**。
- **边界（如实）**：waker 派发仍以 owner 记录为准；owner 真死时，执行发生在**接管（claim）之后**（已由 claim 钩子重新注册）。期间读仍正确（KV 过期靠读过滤），只是回收延后。分片未做。

---

## ADR-100 D1 只读语句跳过捕获 ✅

- **背景**：`/v1/d1/query` 无差别地走 `capturedWrite`（Ensure=owner 解析 → 执行 → Wait），SELECT 这类只读语句白付一次捕获路径开销。
- **改动**：`d1.IsReadOnly(sql)`（保守：仅 `SELECT`/`EXPLAIN`/`VALUES` 视为只读；`WITH`/`PRAGMA` 可能写，仍捕获）。server 的 D1 query 对只读直接执行，**不**走 `capturedWrite`；写仍捕获（RPO=0）。请求仍由 `scopeAuth` 的驱逐门 pin 住，安全不变。
- **测试**：`TestIsReadOnly`（含 `WITH ... INSERT`、`PRAGMA journal_mode=WAL` 判为写）；`TestD1ReadSkipsCapture`（mutation 触发 Ensure，read 不触发）。
- **结果（如实）**：修后复测 D1 query（capture ON）c=64/128 = **26045/26524 rps**，与修前（26006/26652）**无差异** → ON/OFF 的差距不是每请求证明开销，而是捕获/上传的**环境争用**。改动保留（少一次 owner 解析、语义更干净）。

---

## ADR-101 resident 上限 + 所有权 rebalance（雏形）+ RPO=0 故障注入测试 ✅

两个方向（hibernation/placement 与故障注入验证）：

- **#4 RPO=0 故障注入**（`scripts/rpo-zero-fault.sh`，`make rpo-test`）：节点 A 顺序写唯一 key/value，每个 200 后记录 key；写到第 K 个 **SIGKILL A**；**删除 A 的本地数据目录**（本地库彻底丢失）；节点 B（同桶）claim 接管，对**每个 acked key** GET 校验值精确一致，并用 `restoreverify` 验 `integrity=ok`。实测：`N=1500, KILL_AT=900` → acked=900、`missing=0 wrong=0`、`{"mode":"l0","integrity":"ok","keys":900}` → **PASS**。证明"acked ⇒ durable"，恢复只能来自桶。
- **#2 hibernation/placement 雏形**：
  1. `CELLHIVE_MAX_OPEN_CELLS`（0=不限，原 `MAX_RESIDENT_CELLS` 已移除）→ `cellstore.Store.MaxOpenCells`：缓存句柄上限，超限由现有 LRU/空闲 sweep 驱逐（与 `CELLHIVE_CELL_IDLE_S` 配合）。"hibernation" 即**句柄关闭但保留所有权/epoch**，下次请求重开。
  2. `internal/rebalance.Plan`（**纯函数**）：按 `Weight` 比例算目标份额，只在本节点**超份额**且某 peer **低于其目标（留 2% 余量）**时，选出最多 `maxMove` 个**空闲**（句柄未打开）owned cell（按 scope 排序，确定性）。
  3. cell-agent 循环（`CELLHIVE_REBALANCE_INTERVAL`，默认 **0=关**；`CELLHIVE_REBALANCE_MAX_MOVE`=32）：采样 lease（`lease.Load` 新增 `placement_weight`）→ Plan → 对选中 scope `om.Release`（并 `timers.Remove`）；**对端按需 claim**（无主动 push）。`cellstore.Store.IsOpen` 用于判定空闲。
  4. **测试**：planner 单测（低于份额不动/按权重/尊重 maxMove 与 2% 余量/只动空闲/确定性顺序）；**live 双节点**：A 拥有 6 个空闲 cell、B 为 0 → A 发布 `placement_weight=NumCPU` 后按轮次共释放 **4** 个，B `claim` 已释放的 `capA/__kv__/c1` 返回 **200**。
- **边界（雏形）**：只搬**空闲（hibernated）**cell；不做迁移中的请求重路由、不做实时/主动 push、不做 drain 集成（`performHandoff` 已有）；默认关闭，行为不回归。

---

## ADR-102 service binding 走同实例原生 JSRPC ✅

- **背景**：`env.SVC.method(...)` 过去是 **cell-agent HTTP/JSON 两跳**（`bindings.js` → `/v1/service/run` → cell-agent → user-runtime → `callMethod`），参数被 `JSON.stringify`，丢掉结构化克隆/RpcTarget/流。而 user-runtime 是**一个 workerd 实例 + workerLoader 按需加载**，目标 worker（无状态）完全可以**就地加载**（`extends WorkerEntrypoint` + `LOADER.get().getEntrypoint()`）。
- **改动**：
  1. `bindings.js`：`ServiceBinding` 支持注入式 `serviceLoader`（`setServiceLoader`）。方法调用**优先**走：注入的 loader 在**本实例**加载 pinned 目标 → `stub.getEntrypoint("CellHiveHost").callMethod(entrypoint, method, args)`（**原生 JSRPC**，参数按结构化克隆，RpcTarget/流都保留）；未注入或无 `version` 时**回退**原 HTTP/JSON 路径（安全增量）。
  2. `loader.js`：抽出 `workerStub(...)` 供 `runWorker` 与 service loader 共用；模块初始化时 `setServiceLoader(...)`：从 routing projection 解析目标 → `bundle` + `bindingSpec` → `workerStub`（同一实例）。`bindingSpec` 为 service binding 增加 `version`（目标 active `bundle_sha`）。
  3. `callMethod` 已按 JS 值直调租户命名 entrypoint（`new Entry(ctx, env)[method](...args)`），所以本地调用即原生语义。
- **修了一个真 bug**：service loader 里把 `entry.deleted_classes` 传成 `|| {}` 而后处用 `|| []` → `new Set({})` 抛 "object is not iterable"；改为 `|| []`。
- **验证**：`TestUserRuntimeServiceBindingNativeRPC`（真 workerd）：caller `await env.SVC.greet("bob")` + `await env.SVC.unbox(new Box(41))`（`Box extends RpcTarget`），target 返回 `box.get()+1`；断言响应 `rpc:hi-bob-old:42`，版本更新后变为 `rpc:hi-bob-new:42`，且 `/v1/service/run` 调用次数为 0（证明同实例、无 cell-agent、非 JSON）。原有 `TestUserRuntimeServiceBinding` / `...RPC` 也走新路径通过。
- **边界（如实）**：
  - 目标版本**部署时 pin（ADR-104）**：`control.Binding.Version` 记录部署时目标的 active `bundle_sha`，目标重部署不影响已部署调用方；缺失（旧部署/目标无 active）时回退"渲染时解析"。
  - **DO 的 `env.DO.get(id).method()` 仍然是 owner 路由 + JSON-RPC**（状态亲和性，不能就地加载；见 ADR-084/101）。
  - `env.SVC.fetch(...)` 仍走 HTTP（本次未改）。
  - 就地加载会让**调用方实例**多驻留一个目标 worker isolate（内存；无 sibling eviction）。

---

## ADR-103 DO owner-hint（cell-agent 侧）省一跳 ✅

- **背景**：DO 调用路径是 tenant → **cell-agent（按 shard 哈希选 do-runtime）** → do-runtime →（内部 owner hint 转发）→ owner。do-runtime 侧早有 owner hint（`host.js:31`，ADR-080），但**上游**不知道 owner，于是"选到的 runtime 不是 owner"时多一跳。改为把 hint 放在**调用方**（owner-hint-cache）。
- **改动（安全等价版，不动令牌边界）**：
  1. `host.js`：本运行时**作为 owner 就地服务** invoke 时，响应加 `x-cellhive-do-owner: <ADVERTISE>`；`forward()` 把 owner 响应的该头**透传**。
  2. `cell-agent`（`do_proxy.go`）：按 `ns|worker|storage_class|shard` 缓存 owner 地址（TTL 30s）。命中时**直连 owner**；仅"证明未开始执行"的失败（传输错误 / 503 draining / `owner_unavailable`）清 hint 并回退 shard 轮转；**`result_unknown`/`ownership_lost_after_dispatch`（409）不重放**，原样返回（守 ADR-080 的 fence 语义）。owner 头透传给客户端（便于以后客户端缓存）；`postDO` 对 `host:port` 归一化补 `http://`。
- **测试**：`TestDOOwnerHintSkipsShardingRouter`——首调走轮转并从响应学到 owner；次调**直连 owner**（轮转源不再被调用）；`409 result_unknown` **不被重放**；owner 不可达（连接失败）时清 hint 回退轮转成功。
- **未做（需新令牌）**：真正的**调用方 1 跳直连**要求 tenant 侧 facade 能直连 owner，而它按 **ADR-029/I-09 故意不持 internal token**。要做需新增窄令牌 `CELLHIVE_TOKEN_DO`（**只授权 `POST /v1/do/invoke`**，同 `CELLHIVE_TOKEN_LOG` 的模式），把爆炸半径限制在该端点；本次不改变令牌边界。

---

## ADR-104 service 目标版本在部署时 pin ✅

- **背景**：ADR-102 的 service binding 目标版本是在**渲染时**从 routing projection 解析（取目标**当前** active），于是目标一重部署，已部署的调用方就跟着漂移——与 CF"调用方部署时固定目标版本"的语义不同。
- **改动**：
  1. `control.Binding` 增加 `Version`（目标 bundle_sha）。
  2. `control.Store.Deploy` 在事务内 `pinServiceBindings`：对每个 `type=service` 且未带 `Version` 的 binding，把目标 worker 的**当前 active 版本**写入该版本记录（自绑定也 pin 到当时的 active；目标无 active 则留空）。调用方**重新部署**时才按当时 active re-pin。
  3. `loader.bindingSpec` 优先用 `b.version`（pin），缺失才回退"渲染时解析 active"（向后兼容旧部署）。
- **测试**：`TestDeployPinsServiceBindingVersion`——部署 b(v1) 后部署 a 带 service binding → `a.Version.Bindings[0].Version == shaB1`；**重部署 b(v2)** 后 a 的 pin **仍为 shaB1**；**重部署 a** 才 re-pin 到 shaB2。
- **边界**：若 pinned 版本对应的 bundle 被删除，调用失败（内容寻址、当前无 GC，风险低）；未做"目标版本缺失时告警/回退"（可后续）。

---

## ADR-105 service fetch 本地化 + DO 调用方 1 跳（按 shard 签名的 owner ticket）✅

- **(b) service `fetch` 本地化**：`ServiceBinding.fetch` 在注入 loader 且有 pinned version 时，改为**同实例原生**（`serviceLoader(...)` → 剥掉 `x-cellhive-*` 平台头 → `entrypoint ? callMethod(entrypoint,"fetch",[req]) : host.fetch(req)`）；错误直接抛出（**不**在 dispatch 后回退，避免重复副作用）；未注入则回退 HTTP。测试断言 `/v1/service/fetch` 调用次数为 **0**。
- **(a) DO 调用方 1 跳**：新增窄能力 **owner ticket**——
  1. `internal/doticket`：`base64url(JSON{ns,worker,storage_class,shard,exp}).base64url(HMAC-SHA256)`，TTL 30s（复用 `doOwnerHintTTL`）。
  2. 配置 `CELLHIVE_DO_TICKET_SECRET`（cell-agent 与 do-runtime 共用；空则回退 `SCOPE_SECRET`）；do-runtime 渲染 `DO_TICKET_SECRET`。
  3. cell-agent `handleDOProxy` 在返回 owner hint 时**同时**返回 `x-cellhive-do-owner-ticket` + `x-cellhive-do-owner-exp`。
  4. do-runtime `authorize`：**internal token = 全权**；**ticket = 仅授权 `POST /v1/do/invoke`**（其它 `connect/objects/abort/delete/restart/drain` 一律 403）；`invoke` 再校验 ticket 的 ns/worker/storage_class/shard 与该 spec 一致（纵深防御）。
  5. facade（`makeDO`）缓存 `{owner,ticket,exp}`；未过期**直连 owner**（带 `x-cellhive-do-ticket`，经 `private-outbound` 网络），过期/安全失败回退 cell-agent 重新学习；**409 result_unknown 永不重放**（ADR-080）。
- **安全**：ticket 是**按 shard 的窄能力**（只 invoke、30s），且只在 cell-agent 通过 `scopeAuth("do")`+binding ACL 之后签发 → **ACL 不绕过**；internal token 的既有边界不变。
- **测试**：`TestTicketMintVerify`（签名/过期/畸形）；`TestDOOwnerHintSkipsShardingRouter` 断言返回的 ticket 可验签；`TestUserRuntimeDOOwnerHintDirectCall`（真 workerd：router=1、直连带 ticket=1）；`TestUserRuntimeServiceBinding` 断言 `/v1/service/fetch` 为 0。
- **边界**：ticket TTL 30s（到期经 cell-agent 重新签）；owner 变迁时 hint 失效自动回退重学；`/v1/do/connect`（WS）仍只接受 internal token。

---

## ADR-106 快速路径开关 + A/B 延迟量化 ✅

- **开关（运维 kill-switch，默认开）**：`CELLHIVE_SERVICE_NATIVE=0` 关闭 service 同实例原生 RPC/本地 fetch（ADR-102/105）；`CELLHIVE_DO_DIRECT=0` 关闭 DO 调用方直连 owner（ADR-103/105）。都只影响快路径，关闭后回退到原 HTTP 路径（便于灰度/回滚/对照）。
- **量化测试**：`TestUserRuntimeFastPathLatency`（真 workerd，同一构建跑开关开/关）：worker 内用 `performance.now()` 量每次调用；stub 在"router/service 跳"上注入延迟以模拟一跳。下列历史数据使用 3ms；当前验收使用 20ms 减小共享测试机调度噪声的影响，并逐项断言实际经过的路由和服务跳数。
  - **关闭**：DO 首调/稳态 ≈ 4.00/3.00ms（每次都付跳），service RPC ≈ 4.00ms。
  - **开启**：DO 首调 4.00ms（首次经 router 学习）、**稳态 0.00ms**；service RPC **0.00ms**。
  - → 每次 DO 调用**省 ~3ms**、每次 service RPC **省 ~4ms**（= 注入的一跳 + 基线）。
- **说明（如实）**：这是 **loopback + 注入延迟** 的**机制验证**（证明"跳"确实被移除），绝对值不代表生产；生产的节省 = 真实 cell-agent/跨主机往返（loopback <1ms，跨主机为 RTT）。真实跨主机尺寸需第二台主机（C 类 blocker）。
- 配置入口：`cmd/user-runtime` 读取 `CELLHIVE_SERVICE_NATIVE`/`CELLHIVE_DO_DIRECT` → 渲染进 loader env（`CH_SERVICE_NATIVE`/`CH_DO_DIRECT`）。

---

## ADR-107 DO 会话策略 + 删除锁（对齐 CF）✅

- **背景**：我们的部署默认**惰性重启** DO（`CELLHIVE_DO_EAGER_RESTART=false`），没有显式"部署时保留/重启"语义；`DeleteWorker` 与 `Deploy` 并发时可能"删除中途被部署复活"。CF 有 session policy（preserve/restart）与 version delete lock。
- **改动**：
  1. **会话策略**：`control.DeploySpec.SessionPolicy` + `control.Version.SessionPolicy`（审计）；部署请求 `session_policy`；`server.deployRestartPolicy(eager, policy)`——`"restart"` **强制** eager abort（关 WS 1012 后按新代码重启）、`"preserve"` **禁止** abort（驻留对象保 WS，直到空闲驱逐/休眠后按新代码唤醒）、空则沿用 `CELLHIVE_DO_EAGER_RESTART`。
  2. **删除锁**：`control.AcquireDeleteLock(ns,worker,actor,ttl)` / `ReleaseDeleteLock`（控制 cell 行 `lock/delete/<worker>`，带 `actor/at_ms/exp_ms`）；`Deploy` 在**同一事务**内发现未过期锁即拒绝；`handleControlWorkerDelete` 先取锁（占用则 **409 `delete_in_progress`**）、`defer` 释放（都走 `capturedWrite`，RPO=0）。
- **测试**：`TestDeleteLockBlocksDeploy`（持有→部署失败；释放→成功；**过期锁不阻塞**）；`TestVersionRecordsSessionPolicy`；`TestDeployRestartPolicy`（默认惰性 / restart / preserve / 未知→默认）。
- **默认行为**：不指定 `session_policy` 时行为不变（惰性重启）。
- **边界（如实）**：app 级删除未加锁（按 worker 的锁不适用，删除 app 是 namespace 级）；锁 TTL 10min 防崩溃卡死；跨 worker `transferred_classes` 仍拒绝。

---

## ADR-108 owner epoch 单调 generation（修复 epoch 复用）✅

- **背景**：确定性仿真（2000 seed × 300 步，注入 CAS/传输失败）发现两个缺陷：
  1. `Claim` 对**同一节点**的活租约跳过 expiry 检查并 `cur.Epoch+1`——无谓推进 epoch，污染复制 lineage。
  2. `Claim` 不走持久 generation 计数器：冷 claim 固定 `epoch=1`、接管用 `cur.Epoch+1` → **release 后再 claim 复用 epoch 1**；与 `ClaimAs`（已用 `owner-gen`）两条路径互相错位。epoch 复用会与已释放 epoch 的复制 lineage（`cells/<scope>/ltx/e<epoch>/`）冲突，且 `replica.Restore(scope,1)` 可能拉到旧数据。旧测试 `TestClaimRenewRelease` 把 "reclaim epoch=1" 固化成期望。
- **改动**：`Claim` 两条路径统一走 `Manager.nextEpoch`（持久 `owner-gen`，从不删除，只跳不重用）；**活租约无论谁持有都 `ErrOwnerLive`**（同节点重 claim 不再 bump epoch；同 node id 重启也等旧 session 租约到期）；`nextEpoch` 重试 4→8 并返回哨兵 `owner.ErrGenContention`（可重试）。
- **测试**：`internal/owner/sim_test.go`（`fakeBucket` 注入 etag/CAS 失败；3 节点/3 scope/时钟偏移；断言跨节点 claim 仅在旧租约过期后成功、epoch 不回退、被取代 owner 不能 renew/release、resolve epoch 不回退）；`TestClaimRenewRelease` 改为断言单调（reclaim = old+1）。
- **影响**：epoch 单调递增，复制 lineage/恢复按 epoch 取最新代；`ErrGenContention` 调用方可重试。
- **边界（如实）**：仿真为**模型级**（确定性、单进程、内存 bucket），非真实跨主机时序；真实 RTT/网络分区仍属 C 类环境阻塞。

---

## ADR-109 DO 租约 TTL 可配 + 持久对象登记索引（可选）✅

- **背景**：常见实现的 DO owner TTL 较长且对象登记在持久的外部存储；我们 DO 租约 TTL 固定 30s（`host.js LEASE_TTL_S`），对象登记在 do-runtime **内存** `seen`（重启即丢，列表靠 fan-out 各 runtime 聚合）。
- **改动**：
  1. **租约 TTL 可配**：`host.js` 读 `DO_LEASE_S`（`CELLHIVE_DO_LEASE_S`，默认 30）用于 claim/renew 的 `ttl_seconds`；长 TTL 省续约 churn、容忍 cell-agent 抖动，短 TTL 故障切换更快。
  2. **持久对象索引（默认关）**：`CELLHIVE_DO_OBJECT_INDEX=1` 时，do-runtime 在**首见**对象时 `POST /v1/internal/do/objects`（best-effort、失败不影响调用）、`deleteFacet` 时 `DELETE`；cell-agent 写桶 `dosupervisor/do-objects/<ns>/<worker>/<class>/<shard>/<name>.json`（复用 `objectstore.NewOwned(PrefixSupervisor, OwnerSupervisor)`，无新前缀）；`GET /v1/internal/do/objects` 合并桶索引（`source:"index"`）与各 runtime fan-out，并按 `ns/worker/class/shard/name` 去重。
- **测试**：`TestDOObjectIndex`（默认关→404；开启→put、列出去重、删除；无 do-runtime 时仅索引）。
- **边界**：默认关（热路径零成本）；索引是"冷启动加速器"，运行期仍以各 runtime `seen` 为准（best-effort，非强一致）；`GET` 仍走 List，属诊断/冷路径，符合"热路径禁 List"。

---

## ADR-110 bundle GC（未被引用的 worker bundle 回收）✅

- **背景**：bundle 是内容寻址（`bundles/sha256/<aa>/<sha>`，同内容去重，ADR-062）；`DeleteWorker`/`DeleteApp` 会清 cell 数据，但**从不删 bundle** → 长期只增不减。
- **决策**：冷路径后台 GC，**两阶段标记 + 宽限期**（避免删掉"刚上传、还没被 deploy 引用"的 bundle，也避免 deploy 竞争）：
  1. **引用集** `control.Store.BundleRefs`：枚举所有 app 的 `worker/<name>/version/<n>`，收集每个版本的 `BundleSHA` **以及 service binding 里 pin 的目标 bundle**（ADR-104）。被引用的 SHA 永不删除（旧版本保留，回滚可用）。
  2. **标记**：未引用的 SHA 在全局 cell 记 `bundle-gc/<sha> = 首次发现时间`（`BundleGCMark/SetBundleGCMark/ClearBundleGCMark`；key 校验 hex，防前缀逃逸）。重新被引用则**清除标记**。超过 `BundleGCGrace`（默认 24h）仍未被引用才删除。
  3. **实现**：`internal/objgc.GC.Pass`（窄接口 `Items{List,Delete}`/`Refs{Referenced,Mark,SetMark,ClearMark}`，可测；ADR-111 泛化后 bundle 与 assets 共用）；`artifacts.Store.ListBundles`/`DeleteBundle`（`DeleteBundle` 要求完整 64 位小写 hex sha，删除面不超过单个 bundle）。
  4. **入口**：admin `POST /v1/control/gc/bundles`；CLI `cellhive gc bundles`；cell-agent 后台循环 `CELLHIVE_BUNDLE_GC_INTERVAL`（**默认 0=关**）+ `CELLHIVE_BUNDLE_GC_GRACE`（默认 24h）。
- **测试**：`internal/objgc`（标记→宽限期内不删→过期删除；被引用者清标记且不删）、`internal/artifacts`（List/Delete/幂等/坏 sha 拒绝）、`internal/control`（BundleRefs 含版本与 pin、标记往返、坏 sha 拒绝）、`internal/server`（`TestGCAdminEndpoints` 端到端）。
- **边界（如实）**：引用集来自控制面元数据，若控制面状态丢失则可能误删（bundle 可由源码重建，风险可接受）；`List` 为冷路径（符合"热路径禁 List"）。assets 回收见 **ADR-111**。

---

## ADR-111 assets GC（未被引用的 assets 版本回收）✅

- **背景**：assets 按 `assets/<ns>/<worker>/<token>/<path>` 存放（token = 版本内容哈希，ADR-062/069）。`DeleteWorker`/`DeleteApp` 清 cell 数据但不删 assets → 只增不减；ADR-110 只回收 bundle。
- **决策**：把 ADR-110 的 bundle GC **泛化为 `internal/objgc`**（`Items{List,Delete}` + `Refs{Referenced,Mark,SetMark,ClearMark}`），bundle 与 assets 共用同一"两阶段标记 + 宽限期"逻辑：
  1. **引用集** `control.AssetRefs`：枚举各 app 所有 `worker/<name>/version/<n>` 的 `AssetsSHA`，得到 `<ns>/<worker>/<token>`（**保留所有版本**，回滚仍有 assets）。
  2. **标记**：通用化为 `control.GCMark/SetGCMark/ClearGCMark(kind,id)`，key `asset-gc/<ns>/<worker>/<token>`（kind ∈ `bundle`|`asset`，id 校验防前缀逃逸）；被引用则清除标记。
  3. **实现**：`artifacts.Store.ListAssets`/`DeleteAsset`（`DeleteAsset` 要求 3 段安全组件，删除面 ≤ 单个版本）、适配器 `artifacts.BundleItems`/`AssetItems` 与 `control.GCRefs{Kind}`。
- **入口**：admin `POST /v1/control/gc/assets`；CLI `cellhive gc assets`；cell-agent 后台循环每轮跑 **bundle + asset** 两遍（`CELLHIVE_BUNDLE_GC_INTERVAL`/`CELLHIVE_BUNDLE_GC_GRACE`，默认关/24h）。
- **测试**：`internal/objgc`（标记→宽限期内不删→过期删；被引用清标记；新未引用只标记）、`internal/artifacts`（List/Delete 只删该版本、坏 id 拒绝）、`internal/control`（`AssetRefs` 含全部版本的 token、标记按 kind 隔离）、`internal/server`（`TestGCAdminEndpoints`：bundle 两遍删除且引用保留；assets 两遍删除）。
- **边界（如实）**：`DeleteAsset` 先 List 再逐个 Delete（非原子；部分失败留待下次）；assets token 若控制面状态丢失可能误删（可由源码重建）。

---

## ADR-112 Queue 消费者 `max_concurrency` ✅

- **背景**：wrangler 的 queue consumer 可配 `max_concurrency`；我们既不识别也不支持（`Consumers` 无该字段，deploy JSON 会被静默忽略），且 `queue.Runner` 对每个队列是**串行**的（每 Pass 每队列最多一批）。
- **决策**：
  1. `control.Consumer.MaxConcurrency`（0/1 = 串行，**默认**，行为不变）；`queue.Ref.MaxConcurrency`；cell-agent 从 `QueueTargets` 透传。
  2. `Runner.dispatchRef`：每个 Pass 对每个队列取**一波**最多 N 批，波内**并发**派发（`sync.WaitGroup` + 每批结果归并），波间由轮询间隔驱动 —— goroutine 数量有界（≤ N），不会无界堆积。**claim 仍串行**（保持消息可见性/去重语义），批内顺序不保证（与 at-least-once 契约一致）。
  3. 重试/死信逻辑抽成 `dispatchBatch`，每批独立；语义不变。
  4. CLI：`--consumer <queue>[:maxRetries[:deadLetterQueue[:maxConcurrency]]]`。
- **测试**：`internal/queue` `TestRunnerMaxConcurrency`（屏障 dispatcher 证明 3 批同时在飞；未设时仍是 **1 批/Pass** 不回归）、`cmd/cellhive` `TestConsumeSpecs`（含第 4 段解析）。
- **边界（如实）**：`max_concurrency` 只限"同时在飞的批次数"，不等同 CF 的并发实例数；`max_batch_timeout` 解析/存储但 runner 未消费；跨批不保证顺序；`max_retries=0` 与部分 DLQ 边界仍需对齐。Queue 已支持 sendBatch、v8 和入队 timestamp。真实 workerd 边界测试：`TestUserRuntimePublicLoaderD1R2Queue`。

---

## ADR-113 R2 multipart 上传 ✅

- **背景**：R2 之前只有 put/get(+Range)/delete/list/presign，**无 multipart**（此前记为"暂不做"）；大对象只能一次性 `put`。
- **决策**：在 **r2 store 层做服务端分片暂存 + 拼装**（不改 `bucket.Bucket` 契约，不引入流式 Put）：
  1. `CreateMultipart` 生成 32 位 hex upload id；分片存 `r2/.mpu/<ns>/<bucket>/<uploadID>/<part>`——**刻意不放在** `r2/<ns>/<bucket>/` 前缀下，故用户 `list` 永远看不到分片。
  2. `UploadPart` 写分片并返回其 etag；`CompleteMultipart` **按 partNumber 顺序**读分片、校验 etag（不符则 **fail-closed 且不写对象**）、拼装后 `Put` 最终对象，并尽力清理分片；`AbortMultipart` 幂等删除分片。
  3. 上限：`MaxMultipartParts=10000`、`MaxMultipartBytes=512MiB`（超出 → 413）。
  4. **端点**（`scopeAuth("r2")`+`admit`）：`POST /v1/r2/multipart/create`、`PUT /v1/r2/multipart/part`、`POST /v1/r2/multipart/complete`、`DELETE /v1/r2/multipart`（abort）。
  5. **facade**：`env.BUCKET.createMultipartUpload(key)` → `R2MultipartUpload{uploadId, uploadPart(n,value)->{partNumber,etag}, complete(parts), abort()}`；`resumeMultipartUpload(key, uploadId)`。
- **测试**：`internal/r2` `TestR2Multipart`（分片对 List 不可见、etag 不符 fail-closed、顺序拼装、abort、坏 upload id/part 0 拒绝）；`internal/userruntime` `TestUserRuntimePublicLoaderD1R2Queue`（**真实 workerd e2e**：tenant 调 `createMultipartUpload`/`uploadPart`/`complete`/`get`，读回 `part-a|part-b`）。
- **边界（如实）**：`complete` 为**内存拼装**（Bucket 契约无流式 Put）→ 512MiB 上限同时约束峰值内存；不强制 CF 的 5MiB 最小分片规则；`resumeMultipartUpload` 只按 (key, uploadId) 定位，不额外校验 upload 存在。

---

## ADR-114 dev CLI assets 与生产 loader 对齐（`_headers`/`_redirects`/`not_found_handling`/worker 回退）✅

- **背景**：`cellhive dev`（Bun + Miniflare）此前只把 `assets.directory` 交给 Miniflare，worker 与 assets 的交互未接线（打印 `assets_worker_interop ... pending`），`_headers`/`_redirects`/`not_found_handling` 未验证。
- **历史 Miniflare 4 决策**：原纯映射 `assetsOptions(assets, projectDir)` 曾把 wrangler `assets` 配置直接译为 Miniflare 资产路由配置：
  1. `routerConfig.has_user_worker=true` → 资产未命中**回退 worker**（生产："未命中回退 worker"）。
  2. `run_worker_first: true` → `invoke_user_worker_ahead_of_assets=true`（worker 先于资产）；`run_worker_first: [paths]` → `static_routing.user_worker=paths`（**只**这些路径走 worker；注意**不**设全局 invoke-ahead，否则所有路径都走 worker）。
  3. `assetConfig.not_found_handling` 透传（`404-page`/`single-page-application`/`none`）；`_headers`/`_redirects` 由 Miniflare 从资产目录读取。
  4. `cli/src/config.ts` 解析 `run_worker_first`（bool/数组）与 `not_found_handling`。
- **验证**：
  - 单测 `cli/test/assets.test.ts`（5 例：assets-only 保 worker 回退、paths→static_routing（且不设全局）、bool→invoke-ahead、binding/not_found_handling 透传、无配置→undefined）。
  - e2e `cli/test/dev-assets-e2e.test.ts`（真实 Miniflare/workerd）：`/`→index、`/asset.txt` 带 `_headers` 的 `x-custom`、`/old`→**302** `_redirects`（`redirect:"manual"`）、`/nope`→**404** + 404.html、`/api/hi`→worker。
  - CLI 冒烟（真实 `cellhive dev` + curl）：同一组行为逐条确认。
- **入口**：`make cli-test`（`cd cli && bun test`）；`make js-test` 不变。
- **历史边界（已由下述 Miniflare 5 修订解决）**：Miniflare 4 的路由在 worker 对现有路径返回 404 时可能偏离生产；新入口 router 已覆盖“worker 404 → 资产”真实测试。`html_handling` 仍未解析（保持 Miniflare 默认）。
- **Miniflare 5 修订（2026-09-22，已实现）**：`miniflare@5.20260916.0-alpha` 把“资产 miss 是否回退用户 worker”和“是否执行 `404-page`/SPA”同时耦合到 `has_user_worker`：`true` 会在 miss 时绕过 not-found handling，`false` 又拒绝 `run_worker_first` 的用户路由；`5.20260921.0-alpha` 仍是同一核心逻辑，无法只用原生 router config 同时满足 ADR-071。dev CLI 因此使用一个**仅开发态、同一 Miniflare 实例内**的入口 router worker，通过 service binding 分别调用原生 asset service 与用户 worker，并按 ADR-071 明确编排：匹配 `run_worker_first` 时先 worker、worker 404 再资产；否则先资产（含 `_headers`/`_redirects`/`404-page`/SPA），仅 `none` 的 miss 回退 worker。`assetsOptions` 现在只配置 `has_user_worker=false` 的原生 asset service。该适配不新增端口、进程、凭据或持久状态，不进入生产镜像，不改变生产 `user-runtime`，也不构成独立 gateway。module/KV/D1/R2、Text rules、全部 assets 语义、binding 与 hot reload 共 18 项 Bun 测试已通过。

---

## ADR-115 路由读取路径：per-host 指针 + 按版本 worker 详情 + 缓存治理 ✅

- **背景**：loader 原先是「每 5s 拉**全量投影**（含每个 worker 的完整 Version/bindings/vars）」。规模上升后问题叠加：载荷随 worker 数增长（MB 级）、服务端每次 GET 都全量扫描（无缓存）、ETag/304 从未被使用、任一改动令整个投影失效（失效被放大）、没有负缓存/单飞/退避（未知 host 与上游故障会放大请求），且非 owner 节点读本地 control cell 可能**无限期陈旧**。
- **决策**：
  1. **两段式读取**（控制面新增两个内部端点）：
     - `GET /v1/control/host?host=` → **指针视图**（小、易变）：`{host, routes:[{ns,path,worker}], workers:{"<ns>/<worker>":{active,version,bundle_sha,assets_sha}}}`；ETag **含版本号**（binding-only 部署版本号变、bundle_sha 可能不变）；无路由 → `404 + ETag`（负结果可缓存）；同名 host+path 多 ns → ns 升序 + `conflicts:true`；host 规范化（小写、去端口）。
     - `GET /v1/control/worker?ns=&worker=` → **不可变版本详情**（大）：`{version,bundle_sha,assets_sha,assets,bindings,vars,storage_id,class_storage,deleted_classes}`；**点查**实现（不建投影），带 ETag。
  2. **服务端投影缓存**：`control.Projection()` 结果按 revision 缓存；任何 control cell 的 `capturedWrite` 成功即 bump；另加 1s TTL 兜跨节点。`/v1/control/routes` 改为读缓存（保留兼容/诊断）。
  3. **loader 缓存治理**：`hostCache`（LRU 10k，TTL **10s ± 20% 抖动**，惰性过期）；**single-flight**（同 host 并发 miss 共享一次请求，含冷条目）；**stale-while-revalidate**（过期先回旧值，后台刷新经 `ctx.waitUntil` 绑定，附 5s 卡死兜底）；**ETag 重验证**（304 只刷新过期时间、不重解析）；**负缓存**（404+ETag）；**失败退避**（1s→2s→4s 封顶）+ **stale-on-error**；`envCache`（键 `ns/worker`，按指针 version 失效，无 TTL）；`bundleCache`/`assetCache`/`metaCache` 全部有界 LRU。
  4. **读新鲜性**：失去 control cell 所有权时 `cellstore.Forget` 丢弃本地 cell（capture 失所有权钩子），下次读从桶重新 hydrate —— 非 owner 不再无限期返回陈旧投影。
- **测试**：`internal/server` `TestControlHostAndWorkerEndpoints`（200/304/404、host 规范化、指针不含 bindings、revision 失效、binding-only 部署 ETag 变）；`internal/userruntime` `TestUserRuntimeHostCacheGovernance`（真实 workerd：负缓存只查一次、并发单飞只查一次、TTL 重验证带 If-None-Match、失败 stale + 退避、路由删除生效、新 host 生效）；原有 15 处测试 stub 迁移到新协议。
- **边界（如实）**：host 仍**精确匹配**（无通配符/header 路由）；`/v1/control/routes` 保留（全量投影，供诊断/兼容）。撤销窗口与 Host 扫描由 **ADR-116** 收敛；失所有权时的本地文件回收策略见 **ADR-122**。

---

## ADR-116 路由撤销加速 + 未知 host 查询节流 ✅

- **背景**：ADR-115 之后，撤销/换路由的生效窗口 = host 缓存 TTL（8–12s）；且每个**唯一未知 host** 都会打一次 cell-agent（缓存未命中）→ 恶意/异常 Host 扫描可放大成上游 QPS。
- **决策**：
  1. **变更轮询**：loader 直接轮询 `GET /v1/control/routes` 并带 `If-None-Match`（复用其内容 ETag；**不新增端点**）——稳态是 304（无 body），变更时（罕发）收到一次全量投影 body，loader **不解析、不保留**（`r.body.cancel()`），只取 ETag。
  2. loader **惰性轮询**（`REV_POLL_MS`，默认 2s，env 可调；同样的 `ctx.waitUntil` 约束）：ETag 变化 → 把所有 host 项 `expiresAt=0` → 下一次访问立即重验证（撤销窗口 ≈ 轮询间隔 + 一次请求），未变化的 host 不产生额外请求；轮询失败静默回退到 host TTL。
  3. **未知 host 节流**：冷 host 的上游查询限制为每秒 `HOST_LOOKUP_MAX_PER_SEC`（默认 100），超出直接 404 且**不写缓存**；已缓存（含负缓存）的 host 不受影响。
- **测试**：`internal/userruntime` `TestUserRuntimeRoutingScale`（真实 workerd）：40 个唯一未知 host 只产生 ≤8 次上游查询；在 **10s host TTL** 下删除路由后 <5s 内转 404（证明是变更轮询而非 TTL 生效），且 `/v1/control/routes` 确被轮询。
- **边界（如实）**：轮询每节点每 `REV_POLL_MS` 一次 `/routes`（稳态 304；变更时收到一次全量 body 但被丢弃），服务端重算由 `projectionCached` 的 1s TTL 兜住（≤1 次/秒/节点）；节流窗口内突发的大量**合法**冷 host 会短暂 404（可用 env 调大）；跨节点撤销仍受服务端缓存 TTL（~1s）约束。若日后“变更时下一次全量 body”成为负担，可在**单控制库**里放一行 `meta.rev` 计数器（控制写同事务 bump）改回 O(1) 信号。

---

## ADR-117 单控制库 + 关系表（取代 ADR-060 的按 app 分片）✅

2026-11-15 后台读取补充（已实现；2026-11-16 USW revision 125 发布，SG 未更新）：Queue/Cron、Workflow 调度/并发配置及相邻 retention 配置经 control owner 的认证只读通道读取；非 owner 保留的 SQLite 不是配置副本。reader 不 claim/reset，错误 receiver 拒绝，读取前后验证 node/session/epoch 与本地 fence；真正无主时仍由既有 resource cleanup bootstrap/正常控制入口完成接管。并发读取合并、失败有界退避；调度 projection 与本次 authority generation 配对，strict 不使用 TTL，Cron enrichment 不叠加第二层 TTL。维护写仍需相应数据 cell 的当前 owner、资源准入和 CaptureWrite，不能因为获取了远端配置就修改非 owner 的本地数据。具体范围和验收见 `known-issues.md`。

- **背景**：ADR-060 把控制面元数据**按 app 分片**存进 `<ns>/__control__/main`（+ 全局 `__platform__/__control__/main`），用 KV 文档（key 前缀）表达层次。查询形态变化后暴露问题：① 按 host 点查需先知道 ns，跨 ns 聚合/GC 引用必须遍历每个 app 的 cell；② 控制面写必须打到该 ns control cell 的 owner；③ schema 演进要在 N 个分片重复；④“前缀扫描 + Go 里过滤”替代了本该是 SQL 的查询（唯一约束/索引都拿不到）。
- **决策**：
  1. **单控制库**：所有控制面元数据进**一个** cell `__platform__/__control__/main`（`control.Scope()`；`ScopeFor(ns)`/`GlobalScope()` 保留为指向它的别名，ns 变成**列**而不是 scope）。
  2. **关系表**：`apps / workers / versions / version_bundle_refs / routes / resources / secrets / audit / do_classes / delete_locks / gc_marks / deploy_idempotency / meta`；版本的开放字段（`bindings/vars/consumers/crons/assets`）保持 **JSON 列**（避免过度规范化）。
  3. **路由**：`routes(host, path)` 复合主键（同 host 不同 path 可来自不同 ns；`host+path` 全局唯一 → 不再有跨 ns 歧义），`NormalizeHost` 后入库；host 点查可走主键索引。
  4. **revision**：每个控制写事务自增 `meta.rev`；服务端投影缓存按 `rev` 失效（**取代** ADR-115 里只在本地写的服务端计数器），保留 1s TTL 兜跨节点；`/v1/control/routes` 的 ETag 变为 `"r<rev>"`。
  5. **GC 引用**：`version_bundle_refs` 在 deploy 时写入（自身 sha + pin 的 service 目标），`BundleRefs` 退化为 `SELECT DISTINCT sha`。
- **收益**：建/删 app 单事务**原子**；跨 ns 聚合与 GC 引用是 SQL；不再需要 key 前缀/`%08d` 补零/前缀扫描；schema 只有一份。
- **代价（如实）**：控制面变**单写者**（该 owner 不可用时 admin 写停摆到租约过期；数据面不受影响）；admin 写**不做** owner 转发（多节点部署需打 owner 或单节点）；所有 app 元数据共用一条复制链（KB/版本级，compaction 折叠）；隔离降级为 `ns` 列（控制面对租户不可达，影响有限）；**破坏性变更，未提供迁移**（pre-production，旧数据需重建）。
- **测试**：`internal/control` 全绿（app/worker/version/route/binding/DO storage/delete lock/audit/projection/GC refs 语义保持）；`internal/server` 端点测试通过；全量 **45/45** 包。

---

## ADR-118 无主（透明认领/转发）的控制面与 D1/KV 写路径 ✅

- **背景**：backend-A（KV/D1/queue/workflow/控制面）的写路径要求“本节点是该 cell 的 owner”（`Capture.Ensure` → `ErrNotOwner`），但仓内**没有生产组件发起认领**（只有 `do-supervisor` 为 DO 认领、以及脚本/压测调 `/v1/internal/claim`）；控制面写还只能打到 owner（无转发），与 ADR-060 文档承诺的“非 owner 副本把写转发给 control cell owner”不符。
- **决策**（对外表现＝“无主”：任何节点都能接、都能完成；owner/epoch 仍是**内部**单写者栅栏）：
  1. **`forwardOrClaim`**（server 写路径统一入口）：写前解析 owner —— ① 别的节点持有**活租约** → 转发给它（复用 `forwardIfNonOwner`：内部 token + loop-guard 头 + owner 地址）；② **无主或租约过期** → 本节点 claim（条件创建/CAS；抢输则重解析并转发）；③ 自己就是 owner → 本地写。认领成功后注册该 scope 的待触发定时器。
  2. **控制面写端点也在内部监听提供**（internal token），使转发有落点；admin 监听仍是操作者入口（admin token/OIDC），复用同一 handler。`s.auth` 只认 internal token → 租户/外部 token 无法触达。
  3. **接线**：KV put/delete、D1 query(非只读)/exec/batch、Queue（send/claim/ack/retry）、Workflow（create/event/pause·resume·terminate·restart/delete + 内部 step/sleep/attempt/wait/event-consume/finish 的写方法）、控制面全部写（app/resource/deploy/promote/rollback/route/secret/app delete/worker delete/gc）。gate 必须在**读 body 之前**（否则转发出去是空 body）。
- **测试**：`TestControlWriteClaimsAndForwards`（A 持有→B 的写被转发且只在 A 落地；A 释放→新节点**隐式认领**并在本地落地；覆盖**控制面 deploy/route、D1 exec、Queue send、Workflow create** 四条路径，均只在 owner 落地）；`TestControlAdminAuthAndDataPlaneIsolation` 更新为“内部监听上的控制写需 internal token，否则 401”。
- **边界（如实）**：读路径见 **ADR-120**（已转发给 owner）；queue 消费者归属与写捕获见 **ADR-119**；控制面写依赖内部监听暴露（内网 + internal token，与 `/commit`、`/claim`、`/do/invoke` 同级别，不新增租户可达面）。

---

## ADR-119 Queue 消费者归属（只有一个 owner 消费）+ 写经捕获 ✅

- **背景**：queue 消费者 runner 在**每个** cell-agent 上运行，`Queues` 列出控制面里**所有** queue 资源 → N 个节点各自在自己的本地副本上 `Claim/Ack`（重复消费 + 副本分叉），而且 runner 直接调 store，写**不经过捕获**（无复制证明）。
- **决策**：
  1. **消费者归属**：新增 `queue.OwnerGate(om)`（作为 `Runner.Filter`）：只消费**本节点拥有**的队列 cell——无主/租约过期则认领（成为唯一消费者），被别的活节点持有则跳过（由它消费）；owner 解析有 1s 缓存，所以释放/死亡后 ≤1s 被对端接管。
  2. **写经捕获（RPO=0）**：`Runner.Commit` 钩子把 `Claim/Ack/Retry/死信 Send` 都包进 `Server.CaptureWrite(scope, fn)`（`Ensure` → 事务 → `Wait(txid)`）；cell-agent 里 runner 的启动移到**捕获接线之后**，保证钩子可用。
- **测试**：`internal/queue` `TestOwnerGate`（A 认领→B 跳过；A 释放→B 接管）、`TestRunnerFilterSkipsQueues`（被过滤的队列连 claim 都不做）、`TestRunnerCommitWrapsMutations`（claim+每消息 ack 都经钩子）。
- **边界（如实）**：每个节点仍会**列出**所有队列（冷路径 1s 一次），只是过滤后只处理自己的；**读路径**（KV get / D1 只读 / workflow get）仍不认领、不转发，非 owner 上可能读到陈旧本地副本（既有问题，未在本次范围）。

---

## ADR-120 读转发给 owner + 转发重试分类 ✅

- **背景**：非 owner 的读会陈旧——复制段只**持久化**不 apply（follower spool），本地 SQLite 只在**首次打开且文件缺失**时从桶 hydrate，而桶上传是**异步批量**；这与 compat 矩阵宣称的 KV“强一致”矛盾。做法是**一个 cell 同时只由一个节点服务，其余节点把读转发给 owner**，不发 follower 读。
- **决策**：
  1. **读转发**：新增 `forwardRead(w, r, sc, preRead)`，接入 KV `get/list`、D1 **只读** query、workflow `get/list/state/step-get/wait(GET)/attempt(GET)`、控制面读（`routes/host/worker/apps/resources/releases/audit/secret-get`）。无主/租约过期的 cell 仍**本地读**（首次打开从桶 hydrate）。
     - 已知取舍：D1 `query` 目前统一走 `forwardOrClaim`（因此**无主**时的只读查询会顺便认领该 cell）——留待后续细分。
  2. **重试分类**：`forwardIfNonOwner` 最多重试**一次**，且只在两类**可证明未执行**的失败上：
     - **NeverConnected**：dial 失败（`net.OpError.Op=="dial"` / `ECONNREFUSED`，请求字节未发出）→ `refreshOwner`（`Owner.Invalidate` + 重解析）后重发；
     - **NotOwner**：对端回 **409**（已不再是 owner，未执行）→ 同样 `refreshOwner` 后重发。
     其它失败（超时/截断/5xx —— **Ambiguous**）**原样返回、绝不重发**，保 at-most-once（与 DO 的 `result_unknown` 不重放一致）。
     已转发请求若在写入前的 `CaptureEnsure` 发现旧 owner 已失权，必须返回 **409 `not_owner`**；这属于未执行，入口节点才可按上述规则刷新并重试。写入开始后的失权、持久证明失败和未知结果仍返回原错误，绝不因 503 自动重放。
- **测试**：`TestReadForwardingAndRetry`：A 拥有 KV cell → B 的 `kv get` 被转发并返回正确值，且 **B 本地无该 key**；stale owner 持续回 409 → **恰好 2 次尝试**并把 409 透传给调用方；死地址（dial 失败）→ 502，不挂起不循环。
- **边界/取舍（如实）**：转发让一个 cell 的**读**汇聚到 owner → 读扩展性下降（多节点下 owner 成为该 cell 的读热点）；真正的扩展解法是 **follower 读副本**（把段 apply 到本地、追平（lag < 阈值）才读本地，否则转发）——独立大项，未做。另外：既然读统一转发，`Forget`（ADR-115）已改为**可选**并由磁盘预算的 LRU janitor 兜底（ADR-122）。

---

## ADR-121 写路径所有权审计：timer / kv-expire / DO alarm 补齐 gate 与捕获 ✅

- **背景**：对内部监听的全部端点做了一次“是否改 cell、是否已 gate/捕获”的审计，发现三处漏网：
  1. `POST /v1/internal/timer/upsert`：只走 `capturedWrite`（要求 owner）但**没有 gate** → 非 owner 直接 500；
  2. `POST /v1/internal/kv/expire`：同上（TTL 到期清理定时器派发过来时会失败）；
  3. `POST /v1/internal/do/alarm/upsert`：写 `{ns}/__timer__/do` 这个 timer cell，**既没有 gate 也没有捕获** → DO alarm 有 RPO 洞，且只能由碰巧的 owner 处理。
- **决策**：三者统一走写路径家族：**先在 body 里取 scope → `forwardOrClaim(scope, preRead)` → 再解码/执行**；`do/alarm/upsert` 的 remove+upsert 收进**同一个 `capturedWrite` 事务**（并用 `captureErr` 报错）。
- **审计豁免（明确不需要 gate，已确认）**：R2 全部端点（对象在桶，无 cell）、`/v1/peer/*`（复制通道，自带 epoch 栅栏）、`/v1/internal/blob`、`/v1/internal/logs`（桶/内存）、DO owner 记录读写（`owner.Manager`，不是 cell）、`/v1/service/fetch|run`（代理到 user-runtime，不写 cell）。
- **测试**：`TestTimerUpsertForwardsToOwner`：A 持有 timer scope → B 的 `timer/upsert` 被转发且**只在 A 的 timer store 落地**；无主 scope → B 隐式认领并在本地落地。
- **边界（如实）**：`/v1/internal/do/bindings`（读控制面）与 `/v1/internal/do/objects`（桶 + 各 runtime 聚合）未纳入读转发（冷路径，本轮未改）。

---

## ADR-122 本地磁盘：文件账本 + 字节预算 + LRU 驱逐（owned 文件永不被删）✅

- **背景**：本地磁盘此前只有一条回收路径——**失所有权即删（`Forget`，ADR-115）**。后果是：本节点**一直持有**的 cell 文件**没有界**（碰过的每个 cell 一个文件、只增不减）；而放宽 `Forget`（换取同节点再拥有时的本地重开、省一次 restore）又会让文件堆积。做法是把本地文件当**纯优化**，用“**字节预算 + LRU（按 mtime）**”删。
- **决策**（两层界）：
  1. **账本**：`cellstore.DiskFiles()` 遍历 `<DataDir>/cells/<ns>/<class>/<id>.db`（连同 `-wal`/`-shm` 汇总字节与最新 mtime）；`PlanDiskEviction(files, maxBytes)` 是纯函数：按 LRU 选要删的文件，**绝不选择 `Owned && !Safe` 的文件**。
  2. **janitor**（cell-agent，**可选**：仅当 `CELLHIVE_CELL_DISK_MAX` 或 `CELLHIVE_DISK_HIGH` 非 0 才启动）：`CELLHIVE_CELL_DISK_SWEEP`（默认 60s）。字节类配置**单位为字节**，并支持人类可读后缀（`envBytes`：`512MB`=5×10⁸，`2GiB`=2³¹，`1g`/`1k` 为二进制；`CELLHIVE_COMPACTION_MIN_BYTES` 同样改用该解析，纯数字仍兼容）。**两阶段**——阶段 1 只做一次廉价目录遍历统计总量（不打开 cell、不读桶）；**只有在超预算时**才进入阶段 2，按 LRU 从最旧开始选文件，并且**惰性**判定 Owned/Safe（`SelectDiskEvictions(files, max, eligible)`），所以昂贵的 manifest 检查只为真正被考虑的文件执行、且在未超预算时完全不执行。默认（预算=0）**不扫描**。
  3. **owned 文件永不删**：本节点持有的文件可能含**尚未上传到桶**的已 ack 写，删掉会破坏 RPO=0；`Safe` 字段为将来的“L1 manifest 覆盖本地 txid 即可删”预留（未实现）。
  4. **`Forget` 变为可选**：`CELLHIVE_FORGET_ON_LOSS`（默认 **true** = 现行为）。开启磁盘预算后建议设为 false → 失所有权**保留文件**，同节点再拥有时是本地重开而不是桶 restore（读正确性已由 ADR-120 的读转发保证）。四种组合：

     | `FORGET_ON_LOSS` | `CELL_DISK_MAX`/`DISK_HIGH` | 行为 |
     |---|---|---|
     | true（默认） | 0（默认） | 失所有权即删文件；**不扫描、无 503**（原行为） |
     | true | 已设 | 失所有权即删 + janitor 兜底（非 owned 残留 / owned 已有基线） |
     | false | 已设 | 保留文件；**超预算才**按 LRU 回收；未超预算什么都不删 |
     | false | 0 | 保留文件且无预算 → **磁盘无界**（启动打 warn，不推荐） |
  5. **可观测**：`/metrics` 增 `cellhive_cellstore_disk_files`、`cellhive_cellstore_disk_bytes`；`/v1/diagnose` 的 `cellstore` 块增 `disk_files`/`disk_bytes`。
- **测试**：`internal/cellstore` `TestPlanDiskEviction`（预算算术、LRU 顺序、owned 保护、budget=0 关闭、极小预算不失控）、`TestDiskFilesAndForget`（账本内容/字节/mtime、`Forget` 删文件且幂等）。
- **边界（如实）**：owned 文件的可回收性依赖 compaction 产出 L1 manifest（未折叠的大 cell 仍靠 resident cap/rebalance/WAL 截断）；owned 文件的安全删与高水位反压见 **ADR-123**；默认（预算=0 且高水位=0）行为与之前完全一致（仅新增指标）。

---

## ADR-123 磁盘：owned 文件的安全回收（Safe）+ 高水位反压 ✅

- **背景**：ADR-122 只允许回收**非 owned** 文件 → 本节点长期持有的 cell 文件（可能很大）永不回收；且磁盘逼近上限时没有任何前馈信号。
- **决策**：
  1. **owned 文件的安全回收（`Safe`）**：新增 `replica.Manager.Covers(ctx, sc, epoch, txid)`——当该 epoch 的 **L1 manifest `max_txid ≥ 本地 cell txid`** 时，说明桶里已有覆盖全部本地写的完整基线，文件可安全删除（按需再 hydrate）。janitor 对**空闲**（`!store.IsOpen`）的 owned cell 做该判定并置 `Safe`，使其进入 ADR-122 的 LRU 预算淘汰；`Forget` 仍走 eviction 门（等在途请求排空）。
     - 排除 **control cell**（体积小；其写路径不按 eviction 门），也排除正在被写的 cell。
  2. **磁盘高水位反压**：新增 `CELLHIVE_DISK_HIGH`（字节，0=关）。超阈值时 janitor 置 `diskPressure`，服务端 `Deps.Overloaded` 生效：
     - `/readyz` → 503 `overloaded`（编排/对端不再把新流量给它）；
     - `POST /v1/internal/claim` → 503 `overloaded`；
     - `forwardOrClaim` 的**认领**分支 → 503（**不再就地认领**，让别的节点接）——且**仅当存在有放置余量的活节点**（`lease.HasShedTarget`）时才拒绝；**单节点永不拒绝**（继续认领，靠 janitor 释放空间），避免自伤式停摆；
     - 同时每轮把最多 **8 个空闲 owned cell** 释放（`om.Release`，跳过 control cell），交给 fleet 重新放置。
- **测试**：`internal/replica` `TestCovers`（无 manifest→false；`max_txid` 边界）；`internal/server` `TestOverloadedRefusesClaims`（压力下 `/readyz` 与 claim 均 503、**KV 写不认领**；解除压力后同一写认领成功）。
- **边界（如实）**：压力是**本地**信号，不会主动通知对端——转发路径仍可能把写发给已满载的 owner（owner 能服务就不影响；要彻底解决需要网关/入口感知 capacity，属后续）；`Covers` 依赖 compaction 已产出 L1 manifest，未 compaction 的大 cell 仍不可回收（靠 resident cap + rebalance + WAL 截断约束）。

---

## ADR-124 `cellhive deploy --config`：直接吃 wrangler 配置 ✅

- **背景**：`cellhive dev`（Bun）能读 `wrangler.jsonc/json/toml`，但 **Go `cellhive deploy` 只接受显式 flags**（`--kv NAME=ID`、`--consumer`…）——wrangler 用户必须手工把配置翻译成参数，这是「wrangler 兼容」最实际的缺口。
- **决策**：新增 `internal/wrangler` + `cellhive deploy <namespace> [worker|-] --config <wrangler.jsonc|json> [--env <name>]`：
  1. **解析**：jsonc（自带注释剥离 + 尾逗号处理，不引依赖）+ `env.<name>` 叠加（wrangler 语义：**绑定不继承**，其余可覆盖）；`main` 相对配置文件解析。
  2. **映射**：`kv_namespaces/d1_databases/r2_buckets/queues(producers·consumers)/services/workflows/durable_objects.bindings/ai` → `control.Binding`/`Consumer`；`vars`、`triggers.crons`、`assets{directory,binding,not_found_handling,run_worker_first}`、`migrations`、`rules/minify/keep_names/define/no_bundle/nodejs_compat`（打包输入）；`site.bucket`（legacy）→ assets 目录。
  3. **本地预检**：复用 `internal/wranglercompat.Validate`（同一批码：`unknown_field`/`compat_date_too_new`/`unknown_flag`/`unsupported_binding`/`invalid_binding`）+ `ValidateMigrations`/`ValidateCrons`，并先拉 `GET /v1/control/resources` 传入 `IsRegistered` → 提前报 `binding_unregistered`（**服务端仍会权威复验**）。
  4. **打包/上传**：无 `--bundle[-sha]` 时用内嵌 esbuild 打包 `main`（`no_bundle` 则原样上传），`assets.directory` 自动上传为同一版本 token。
  5. `--config` 与显式 binding/bundle 参数**互斥**（避免歧义）。
- **顺带修复的不一致**：`cli/src/validate.ts` 把 **`ai`（BYO 已支持）和 `workflows`（自研引擎已支持）** 误列为不支持 → 移除；`internal/wranglercompat.RejectedBindingHints["ai"]`（"planned, not enabled"）过时 → 删除；`docs/wrangler-compat.md` 的「CLI 面」列表与实际命令面对齐。
- **测试**：`internal/wrangler`（jsonc 注释/尾逗号、完整映射、env 继承、toml 拒绝、被拒 section）；`cmd/cellhive` e2e 扩展为**同一测试里再用 `--config` 部署第二版**（断言 releases=2、租户仍返回 `kv:v1`、`vars` 进了活跃版本）。
- **边界（如实）**：**不解析 TOML**（无第三方依赖；dev 支持）；不注入 `tsconfig` 路径到 esbuild；不校验 `route(s)`/`custom_domain`/`preview_urls` 语义（路由仍用 `--route` 或控制面）；不自动 provisioning（与平台一致）。

---

## ADR-125 Hyperdrive 绑定（只给连接串；平台不做连接池）✅

- **背景**：wrangler 用户常配 `hyperdrive: [{binding, id}]`。此前平台**显式拒绝** hyperdrive（`wranglercompat`、`internal/wrangler`、dev preflight、compat 矩阵一致）。CF Hyperdrive 含三件事：① 给 worker `connectionString`；② 边缘**连接池**（worker 连 Hyperdrive 本地代理，代理复用源库连接）；③ 全球加速/查询缓存。
- **决策**：实现 **①**，明确**不做 ②③**：
  1. **服务端**：`hyperdrive` 加入 `SupportedBindingKinds` 与 `ResourceKinds`（必须引用已登记资源，无 auto-provisioning），从 `RejectedBindingHints` 移除。
  2. **facade**：`workerd/platform/bindings.js` 导出 `Hyperdrive(props)` → **普通数据对象** `{connectionString, host, port, user, password, database}`（URL 解析；**不能用 WorkerEntrypoint**，否则属性走 RPC 变成 `JsRpcProperty`）；`loader.js` 的 `bindingSpec` 把 binding 的 `id` 作为连接串传入；`loader.js`/`internal.js` 的 re-export 列表补 `Hyperdrive`。
  3. **配置/CLI**：Go `internal/wrangler` 映射 `hyperdrive[{binding,id}]`；`cellhive deploy --hyperdrive NAME=CONNSTR`；dev CLI 解析 `hyperdrive[{binding,id,localConnectionString}]` → Miniflare `hyperdrives`（dev 直连本地库，符合 CF 的 local 模式）。
- **测试**：`internal/wrangler` 映射（含 hyperdrive）；`internal/wranglercompat` 的 vendor-matrix 契约测试更新；**真实 workerd** e2e（`TestUserRuntimePublicLoaderD1R2Queue`）加 hyperdrive 绑定并断言租户读到 `host:port/database/user`。
- **边界（如实）**：
  - **平台不提供连接池**：worker 拿到的就是源库连接串。**isolate 内**的连接复用由驱动提供（`pg` 的模块级 `Pool` / `mysql2` pool，其空闲连接按 `idleTimeoutMillis`/`max` 自行淘汰）——这依赖 isolate 复用，跨 isolate/跨节点不共享。
  - **共享池必须做协议终止**（协议终止代理式），属独立项，未做（见下）。
  - **网络可达性**：租户 `globalOutbound` 仍是 **public-only**，所以公有云上的源库可直接连；RFC1918/本机地址连不上 → 私有库需要运维侧代理/池化器（或未来按绑定的出网白名单，未做）。
  - 连接串含口令，落在版本绑定元数据里（控制面 cell，随复制进桶）；建议**低权限库用户**，或运维侧用受控代理不落口令。

---

## ADR-126 loader 缓存 id 必须含版本号（否则 binding-only 部署不生效）✅

- **背景**：user-runtime 用 `env.LOADER.get(id, cb)` 缓存已加载的租户 worker（workerd 的 workerLoader 按 id 缓存 → 同一 id 复用同一个 isolate 及其模块级状态/连接池）。原 id 是 `<ns>/<worker>@<bundle_sha>`，**只编码代码、不编码 env**。于是「**只改 binding/vars、不改代码**」的部署（新版本号、同 `bundle_sha`）会命中旧 id → **复用旧 isolate 与旧 env**，新 binding/vars/secret 一直不生效，直到 isolate 被驱逐。这个问题是从“同一 isolate 什么含义”的讨论里发现的。
- **决策**：
  1. `loader.js` 的 `workerStub`：id 改为 `<ns>/<worker>@<version.number>-<bundle_sha>` —— **(代码, env) 都编码进 id**：同版本复用同一 isolate（保留模块缓存/池），新版本（哪怕 sha 相同）必然加载新的 isolate 与 env。
  2. `internal.js` 的 `loadWorker`/workflow 加载：若调用方提供 `version` 则同样把 `v<number>-` 编入 id（已支持，便于随后接线）。
- **测试**：`internal/userruntime` `TestUserRuntimeBindingOnlyRedeployTakesEffect`（真实 workerd）：v1 `MODE=v1` → 改版本号 2、**同 sha**、`MODE=v2` → 必须返回 `mode:v2`。**已用回退 id 的方式验证过该测试会失败**（旧行为返回 `mode:v1`），证明是有效回归测试。
- **边界/后续（如实）**：queue 消费者与 workflow 的**内部派发**（`internal.js`）body 当时不带 `version`（`QueueTargets`/`WorkflowTarget` 只有 `bundle_sha`）→ 已由 **ADR-127** 收口（审计时还发现 service/DO 派发有同类真 bug）。DO facet 的 env 由 session policy 决定是否重建（惰性重启），属既有语义。
- **顺带说明（回答“同一 isolate”的边界）**：同一 isolate ⇔ 同一 `(worker, version)` id 且未被驱逐；跨版本、跨部署、跨节点/实例、跨 DO 对象都不共享模块状态。

---

## ADR-127 版本号贯穿所有内部派发路径（isolate/facet 键 = worker+version+sha）✅

- **背景**：ADR-126 只修了公开入口（`loader.js workerStub`）的**读取侧**。逐条审计内部派发路径后发现两类问题：
  1. **真 bug（bindings/vars 已随版本取，但缓存键只有 sha）**：service invoke（`/v1/services/run`、`/v1/internal/invoke`）、DO invoke（`facades.js` → `/v1/do/invoke`）、DO alarm（`dispatch/doalarm.go`）。这些路径把**活跃版本的 bindings/vars** 注入 loaded env，却按 `<ns>/<worker>@<bundle_sha>` 缓存 isolate/facet → **同 sha、只改 binding/vars 的部署复用旧 env**（与 ADR-126 同类）。此外 `internal.js` 的 `dispatchServiceFetch`/`dispatchServiceRun` 连 body 里的 `version` 都没转发给 `loadWorker`。
  2. **功能缺口（version 修不了）**：queue dispatch、cron/scheduled、workflow run 的 body **完全不传 bindings/vars** → 这些 handler 的 `env` 里没有 bindings（`queue(batch, env)` 的 `env.KV` 为 undefined）。**只加 version 不产生任何可观察变化**，故本 ADR 不做该缺口（如实记录在“边界”）。
- **决策**：
  1. **凡携带 `bundle_sha` 的派发 body 都携带 `version`**：queue（`queue.Ref.Version`）、cron/scheduled（`timer.Timer.Version` + `cronEnricher`）、workflow（`WorkflowTarget.Version`）、service（`tw.Version.Number`）、DO invoke（`do` binding spec + `facades.js` payload）、DO alarm（`DoAlarmDispatcher` 一并解析 sha+version）。
  2. **读取侧统一键 `<ns>/<worker>@<version>-<bundle_sha>`**（与 ADR-126 的 `loader.js` 一致；workflow 用 `~wf` 后缀）：`internal.js` 的 `loadWorker`（含 service 两处）与 `do-runtime/host.js` 的 facet `buildKey`；**代码仍按 `bundle_sha` 缓存**（同 sha 不重复下载 bundle），但 facet/isolate 重建判断比较 **(version, sha)** → 同 sha 改 binding 会 abort 该 facet 并以新 env 重建（SQLite 保留，ADR-081/082 语义不变）。缺 `version` 时保持旧格式（兼容旧调用方）。
  3. 新增 `Projection.ActiveVersion`（返回 number+sha）；DO alarm 改用它。
- **测试（真实 workerd；两条均已用“回退修复”验证会失败）**：
  - `internal/userruntime TestUserRuntimeServiceDispatchVersionRefreshesEnv`：同 `bundle_sha`、version 1→2、vars 变 → 内部 `/v1/services/run` 必须返回新值（未修时返回旧值）。
  - `internal/doruntime TestDoRuntimeSameShaRedeployRefreshesFacet`：同上，DO facet env 必须刷新（未修时 facet 不重建）。
  - Go：`TestHTTPDispatcherPayload` / `TestHTTPDispatcherPostsTimer` 断言 body 带 `version`。
- **边界/后续（如实）**：① queue/cron/workflow 的 env 当时仍无 bindings（派发不传 spec）——已由 **ADR-128** 补齐（按版本解析 spec 注入）；② workflow run 仍按每次派发的活跃版本解析，**不按启动版本 pin**（ADR-084 语义不变）；③ DO facet 的 version 来自调用方 spec，旧调用方不传则退回 sha-only；④ `/v1/do/connect`（DO WS，目前仅测试使用）已接受 `version` 查询参数，待正式接线。

---

## ADR-128 queue/scheduled/workflow 派发注入 bindings（按版本解析 spec）✅

- **背景**：ADR-127 审计发现这三条内部派发路径的 body **不带 bindings/vars**，因此 `queue(batch, env)` / `scheduled(event, env)` / workflow `run()` 的 `env` 里没有 bindings（`env.KV` 为 undefined），与 CF 行为不同（CF 三种 handler 都拿到完整 env）。另外顺带发现：`internal.js` 每次派发都会 `await fetchBundle(...)`（在 `LOADER.get` 之外）→ 队列 1s 轮询会**每条消息重复下载 bundle**。
- **决策（照搬 DO 的成熟形态：运行时按需取 spec）**：
  1. **控制面端点泛化**：`GET /v1/internal/worker/bindings?ns=&worker=[&version=]`（`handleInternalBindings`，internal token）。`version` 缺省/0 = 活跃版本；给定则用新增的 `control.Store.VersionEnv(ns, worker, number)` **点查该版本的不可变 env**（bindings/vars/class_storage/deleted_classes）。`/v1/internal/do/bindings` 保留为同一 handler 的别名（do-runtime 继续用）。spec 构造抽成 `bindingSpecFor`（原 `doBindingSpec` 变为 version=0 的包装）。
  2. **user-runtime 在加载时补 env**：`internal.js` 的 `loadWorker`/`loadWorkflowWorker` 在 body **没有** `bindings` 键时，按 `(ns, worker, version)` 拉一次 spec 并注入 `tenantEnv`（`body.bindings !== undefined` 时以调用方为准 → service 派发继续用 cell-agent 已解析的 spec）。**失败开放**：spec 拉取失败（非 2xx/网络）就以空 bindings 加载，不让 cell-agent 抖动卡死派发。
  3. **冷路径缓存**：`internal.js` 增加有界 FIFO 缓存——bundle 按 `sha`、spec 按 `ns/worker@version`——因为 `LOADER.get` 命中时不会重跑 getter；顺带修掉“每次派发重复下载 bundle”。
  4. **id 格式统一**：内部路径的 loader id 改为与 `loader.js workerStub` 相同的 `<ns>/<worker>@<version>-<bundle_sha>`（去掉此前的 `v` 前缀）。**更正（2026-09-17 核对）**：id 字符串统一了，但 public loader 与 internal dispatch 是两个不同的 worker service，各自持有**不同的 `workerLoader` 绑定 id**（`cellhive-user-runtime-loader` vs `cellhive-user-runtime`）→ **isolate 缓存并不共享**（同一版本仍可能两份 isolate）。真正的共享需要把两条路径合并进同一个 worker service（未做）。
- **语义**：env 与 code 同版本（版本由派发方按活跃版本解析）→ 不再有“code=v2 而 env=v1”的漂移；workflow 仍**不按启动版本 pin**（每次派发解析活跃版本，ADR-084 语义不变）。
- **测试（真实 workerd，已用“回退修复”验证会失败）**：
  - `internal/userruntime TestUserRuntimeDispatchInjectsBindings`：queue/scheduled 派发不带 bindings → handler 里 `env.KV.get` 可用且 `env.MY_VAR` 正确；断言 bindings 请求带 `version=3`；spec 端点 500 时仍能派发（fail open）。
  - `internal/server TestInternalBindingsVersionPin`：`version=1` 取到 v1 的 env（不含 active 的 v2）、缺省取活跃、未知版本 200+空 spec、非法参数 400；`/do/bindings` 别名同 handler。
- **边界/后续（如实）**：① spec 每次冷加载一次（isolate 存活期间复用），版本变更会产生新的 isolate 与新 spec；② spec 缓存按 `ns/worker@version` 无 TTL、有界（64）；③ 队列/定时的 env 仍按**派发时活跃版本**解析（不做按资源 pin）；④ DO 的 facet spec 拉取现在也会带 version（去掉竞态）。

---

## ADR-129 Hyperdrive 作为注册资源（origin URL 信封加密、按名解析）✅

- **背景**：ADR-125 只做了绑定的「形状」（facade 返回 `connectionString` + host/port/user/password/database；CLI `--hyperdrive NAME=URL`；dev 走 Miniflare）。平台侧缺 CF 的 “Hyperdrive config”，导致三个问题：① `wranglercompat.ResourceKinds` 要求 hyperdrive 绑定必须引用**已注册资源**，但 `resources` 表只有 `scope`、**没有地方放 origin URL** → 连接串只能塞进 `Binding.ID`，凭据进入版本元数据/投影；② `--config` 的 `hyperdrive[{binding,id}]` 因此不可用（id 不是 URL）；③ ADR-128 的 spec 构造当时没有 hyperdrive 分支 → queue/scheduled/workflow/DO 的 `env.HYDR` 缺失。
- **决策**：
  1. **资源可携带密封配置**：`resources` 增加 `cfg_dek/cfg_nonce/cfg_ct`；新增 `CreateResourceWithConfig` + `ResourceConfig`，复用既有 envelope（随机 DEK + root key 包裹），**明文永不落库**；无 root key 时返回 `ErrNoEnvelope`，不降级明文。
  2. **API/CLI**：`POST /v1/control/resource` 接受 `connection_string`（仅 `kind=hyperdrive`，且必须 `postgres://`/`postgresql://`/`mysql://`）；`cellhive resource create <ns> hyperdrive <NAME> --connection-string <url>`。
  3. **按名解析**：`GET /v1/internal/hyperdrive?ns=&name=` 返回解密后的 origin URL（internal token，冷路径）。绑定解析规则：`Binding.ID` 含 `://` → 内联（向后兼容 `--hyperdrive NAME=URL`）；否则按资源名解析（先 `id`、再绑定名）。
  4. **两条读取路径都接线**：公开 loader（`loader.js bindingSpec`，冷路径缓存；解析失败**省略绑定**，不注入空凭据）与内部 spec（`bindingSpecFor` 新增 hyperdrive 分支，ADR-128 的 queue/scheduled/workflow/DO 路径同样生效）。
  5. **dev CLI**：`localConnectionString` 优先；否则 id 为 URL 时用它；资源名在离线 dev 无法解析 → 告警并跳过绑定（与生产的「解析失败即省略」一致）。
- **测试**：`TestResourceConfigSealed`（密文不含明文、无 key 拒绝）、`TestHyperdriveResourceAndBinding`（注册→兼容门通过、未注册仍被拒、内联兼容、internal 端点、spec 注入）、`TestUserRuntimeHyperdriveResolvesFromPlatform`（真实 workerd：env 取到解析后的 URL 而非 id；解析失败则无绑定；已用「回退修复」验证会失败）、CLI e2e 增补资源注册 + `--hyperdrive NAME=NAME`。
- **边界/后续（如实）**：① 平台仍**不做连接池**（ADR-125 边界不变：isolate 内由驱动池化，共享池需协议终止代理）；② `resources` 新增列不被 `CREATE TABLE IF NOT EXISTS` 迁移——pre-production 按 ADR-117 直接重建 control cell；③ origin URL 的轮换在**加载时**生效（需重新部署/驱逐 isolate 才会重取）；④ 资源名约定与其它 kind 一致（资源名 == 绑定名）；⑤ dev 离线解析不了资源名，需要 `localConnectionString`。

---

## ADR-130 本地连接复用 = 在 Durable Object 内持有连接（实证 + 接线）✅

- **背景**：用户决定「不做外部组件，本地复用连接即可」（不引入外部池化代理）。ADR-125 曾写「isolate 内由驱动池化」，但这是**未经验证的假设**。该行为已在现行 pinned workerd `1.20260916.1` 的真实套件重验：
  1. **普通 worker 做不到**：模块作用域的 socket 对象跨请求存活，但其 streams 锁在创建它的请求上（第二次请求报 `This WritableStream is currently locked to a writer.`）→ 请求级 I/O 隔离，普通 handler 无法跨请求持有连接，「模块级连接池」不成立。
  2. **Durable Object 可以**：DO 的 fetch 里把 `connect()` 的 socket + writer/reader 存到实例字段，后续请求复用同一连接（实测 3 次请求 → 服务端只 accept 1 次、每次都正确收发）。这正是 CF「用 DO 持有长连接」的语义。
- **决策**：
  1. **本地复用的形态 = 租户自己的 DO 持有连接**（DO 生命周期内复用；重部署/驱逐/owner 变更时按 ADR-081/107 重建）。平台不提供池化服务、不加外部组件。
  2. **接线/可配**：`userruntime.Config`/`doruntime.Config` 增加 `OutboundAllow`（默认 `["public"]`，即 I-09 不变），env `CELLHIVE_TENANT_OUTBOUND=public[,private[,local]]`（`cmd/user-runtime`/`cmd/do-runtime`）。允许 `private`/`local` 才能连私有网段/本机源库——**默认关闭，开启即放松 I-09 的 public-only 底线**，由运维决定。未知类别在 Render 期直接报错。
  3. **README 里给出形态**：DO 内 `connect()` + 实例字段持有（见下方测试用的最小例子）；驱动需基于 `cloudflare:sockets`（如 `postgres`），平台不自带驱动。
- **测试（真实 workerd，已用「改成每请求重连」验证会失败）**：`internal/doruntime TestDoRuntimeHoldsConnectionAcrossRequests`——租户 DO 持有到 loopback echo 服务的 TCP 连接，两次 invoke 复用（服务端 accepts==1，返回 `n=1;echo:ping-1` / `n=2;echo:ping-2`）。
- **边界/后续（如实）**：① 跨节点/跨 isolate 的共享池**不可能**（除非协议终止代理，即之前说的协议终止代理/自研池化器——本 ADR 明确不做）；② 连接随 DO 生命周期（驱逐/重部署/`/v1/do/abort` 断）；③ `local`/`private` 出网默认关闭；④ 普通 worker（fetch/queue/scheduled）仍无法跨请求持有连接——**不要在普通 handler 里做模块级池**，把它放进 DO。

---

## ADR-131 控制面 schema v2 + 域名/路由模型 ✅实现

> **修订注记**：本条正文里 `hosts.verify_*`/`SetHostCheck`/`PendingHosts`/`verify_state` 的**域名挑战式校验部分已由 ADR-133 删除**（登记即授权）；下方保留当时的决策记录。

- **背景**：控制面自 ADR-117 起是单个 cell 的关系表。之后确定了多租户用法（一键跑业务 + 再加一层管理页面，无 role、按 ns 授权）、域名接入（CDN 式验证）、删除可重跑、以及"cell-agent 保持干净/可单独给 cell-fuse 用"的约束，需要把表结构一次定稿。
- **决策（schema 见 `docs/control-plane.md` 的 “Schema v2” 一节）**：
  1. **软删 + purge 作业**：`apps/workers` 加 `deleted_ms`；新增 `purges`（`worker=''` = 整个 ns，状态机 pending|running|done|failed，幂等可重跑）。删除不再"行删了数据没人清"。
  2. **绑定规范化**：新增 `bindings(ns,worker,number,name,type,id,class_name,entrypoint,pin_version)` 派生表（`versions.bindings` JSON 仍是真值），`HasBinding`、service pin、GC 引用走索引。
  3. **域名与路由（传统模型 + CDN 式验证）**：
     - 内置域**只有 worker 独立域** `<ns>-<worker>.cell.internal`（`workers.host_label` 唯一），deploy/promote 时系统生成 `hosts(kind='builtin',verify_state='internal')` + `routes(host,'',ns,worker)`；**不做 ns 默认域、不做 ns 级前缀表、不做 alias 层**。
     - 自定义域：`hosts(host PK, ns, verify_state, verify_method, verify_token/target, …)` 先验证再路由；route 仍是传统 `(host,path) → ns,worker`。
     - 规则：① 自定义域必须验证（CNAME 或 TXT）才进路由 —— **（已被 ADR-133 取代：改为登记即生效，不做 DNS 校验）**；② host 唯一性（他 ns 已占用 → 409）；③ 写 route 前必须有 hosts 行且 ns 一致（并发用 `ON CONFLICT … WHERE ns=excluded.ns` 兜）；④ 删 worker 按索引清理 hosts/routes。
     - DNS 校验放控制面（Go `net.Resolver`，可配 resolver，冷路径 + 后台低频重试）。
  4. **审计归因**：`audit` 加 `actor_kind`/`on_behalf_of`/`request_id`（actor 取 JWT `sub`，静态 token 记 token 名）。
  5. **缓存/ETag**：保留全局 `meta.rev`（投影 ETag 用它）。~~新增 `ns_rev`~~ —— **已删除（ADR-135）**：无人消费，避免死代码/写放大。
  6. **迁移**：`CREATE TABLE IF NOT EXISTS` 不给既有 cell 加列 → 仍按 ADR-117 立场 **pre-production 重建**；必须在线迁移时用 `ALTER TABLE … ADD COLUMN` + 一次性回填 `bindings`。
  7. **拆分准备（不在本次范围）**：将来拆 control 时另建 `__platform__/__dispatch__/main`（cell-agent 拥有，control 写入）承载派发索引，使 cell-agent 不读控制面表；现在不建。
- **理由**：把多租户、域名归属、删除可重跑、索引化查询一次收口；cell-agent 侧零新增概念（内置域只是系统生成的路由行）。
- **实现（2026-09-17 落地）**：
  - schema 由 `schemaV2` + `migrateColumns`（`internal/control/store.go`）建立：新表 `hosts/bindings/purges`（`ns_rev` 已按 ADR-135 删除），既有表补列（`apps/workers.deleted_ms`、`workers.host_label`、`audit.actor_kind/on_behalf_of/request_id` 等），无需重建 cell。
  - 软删 + purge：`DeleteApp/DeleteWorker` 立即停路由并写 `purges` 作业；`PurgeAppRows/PurgeWorkerRows` 由 `RunPurgeLoop`（cmd/cell-agent，5s）执行，幂等可重跑。deploy 会复活软删的 worker。
  - 域名：`PutCustomHost/SetHostCheck/DeleteHost/EnsureBuiltinHost/RoutableHosts`；admin 端点 `POST/DELETE /v1/control/domain`、`GET /v1/control/domains`（**DNS 校验已移除，见 ADR-133**：注册即 verified）；`/v1/control/host` 只放行 verified/builtin；内置域空间（`*.<base>`）拒绝用户认领。
  - 授权：`internal/auth` 返回 principal（JWT `cellhive_ns` 授权、`cellhive_kind`、`sub`）；admin 面逐端点 `authorizeNS`/`requireAll`、列表按 ns 过滤（`allowedNS`/`filterByNS`）、审计写 `sub`；CLI 支持 `CELLHIVE_ADMIN_JWT`（Bearer）。**域名命令以 ADR-133 为准**：`cellhive domain add|ls|rm`（无 verify）。
  - 配置：`CELLHIVE_BASE_DOMAIN`（内置域 `<ns>-<worker>.<base>`）、`CELLHIVE_AUTO_CREATE_APP`（默认开，deploy 自动建 ns）。（`CELLHIVE_DOMAIN_VERIFY`/`CELLHIVE_DNS_RESOLVER` 已随 ADR-133 移除。）
  - 列表分页：`apps/resources/releases` 支持 `limit`/`offset`（audit 原有 `limit`/`since_ms` 游标）。
  - **路由 = 挂载点（总是剥离前缀，无开关）**：loader 选路后把路由的 path 从请求路径**无条件**去掉（query/Host 不变），资产与 worker 都看到剥离后的路径；`path=''`/`'/'` = 整个 host（不剥离）；前缀匹配按**路径段边界**（`/api` 匹配 `/api`,`/api/x`，不匹配 `/apix`）。
  - 测试：`internal/control`（软删+purge、hosts 归属/验证状态、bindings 派生）、`internal/server TestBuiltinDomainOnDeploy / TestCustomDomainVerificationGate / TestHostOwnershipConflict / TestAdminNamespaceAuthorization / TestSoftDeleteApp`、真实 workerd 的 hyperdrive/dispatch 套件与 CLI e2e 同步更新（`mustHost`）。
- **代价/边界（如实）**：① `bindings` 是派生表，deploy 时同步、可从 `versions.bindings` 重建（老 cell 的绑定查询会回退 JSON）；② 数据 cell/桶的删除仍需 owner/cell-agent 参与 —— `RunPurgeLoop` 的 hook 目前为空（保留位），known-issues 的跨节点 purge 仍未闭环；③ 自定义域各配自己的 `(host,path)`，同一 ns 的多个域名不共享前缀规则；④ 证书签发（ACME 等）与 Traefik 部署由运维配置，平台只保证「未验证不下发路由」。

---

## ADR-132 移除边缘配置下发（平台不提供外部代理功能）✅实现

- **背景**：ADR-062 提供 `GET /v1/internal/traefik`（内部 token）从路由投影生成 Traefik 动态配置（`Host()`+可选 `PathPrefix()` → service `user-runtime`；admin host → cell-agent）。审视后发现：① 路由语义**本来就在 loader**（`HostView` 解析 host/path、未验证域 404），边缘只需按 Host 转发，所以该配置对路由正确性是冗余的；② `PathPrefix` 让边缘与 loader **双重执行**前缀匹配，两者刷新节奏不同会产生短暂 skew（边缘先拦住、loader 本可服务）；③ 它是 **Traefik 专用契约**，对其他代理（nginx/envoy/caddy/云 LB）无用；④ admin host 与内置域 wildcard 都是**静态值**，不随部署变化。决定：**CellHive 不提供外部代理/边缘功能**。
- **决策**：
  1. 删除 `internal/server/traefik.go`（`BuildTraefik`/`handleTraefik`/Traefik 类型/`sanitizeName`）与路由 `GET /v1/internal/traefik`；删除配置 `CELLHIVE_ADMIN_HOST`/`CELLHIVE_ADMIN_BACKEND_URL`（随之无用的字段）。
  2. **边界归运维**：TLS/证书、host 分流、限流、admin 入口都由运维自备的 L7 反代或云 LB **静态**配置；平台只保证 loader 级行为（host 门控：未注册/未验证 404；`PathPrefix` 不再是平台的职责）。
  3. `control.RoutableHosts`（builtin + verified）保留，作为运维/未来适配器取"允许清单"的只读来源；`/v1/control/domains` 仍是域名管理的唯一入口。
  4. 文档口径更新：边缘是参考拓扑（Traefik 仅作为示例），平台不下发任何边缘配置。
- **影响/边界（如实）**：① 运维需要在边缘写 3 条静态规则：`*.<base>`（+wildcard 证书）、admin host → cell-agent `:8082`、其余（catch-all 或 host 允许清单）→ `user-runtime:8081`；② 若用 on-demand TLS，证书门控需自行按 `RoutableHosts` 或静态清单实现（平台不再代劳）；③ 不影响域名归属/验证、路由、mount 剥离等语义。
- **测试**：删除 `TestTraefikConfigFromProjection`；`TestBuiltinDomainOnDeploy` 改为断言内置 `hosts` 行与投影路由；`TestCustomDomainVerificationGate` 去掉 Traefik 相关断言（路由拒绝 + host 404 已覆盖）。全量门禁绿。

---

## ADR-133 域名不做 DNS 校验（登记即授权）✅实现

- **背景**：ADR-131 的域名校验（CNAME 指向平台 / TXT 挑战）默认开启。但实际部署里域名常由**外部网关/CDN**接管（DNS 不指向 CellHive），CNAME 模型不成立；租户也未必能改 DNS 记录。同时平台已知的用法是"单运营方 + 外部控制层"，域名的授权权威本来就在控制面/网关，不在 DNS。
- **决策**：
  1. **去掉 DNS 校验**：`cellhive domain add` 注册后**立即生效**（`verify_state='verified'`），不跑 CNAME/TXT、不后台复检；删除 `handleControlDomainVerify`、`RunDomainVerifyLoop`、`resolveHostState`、配置 `CELLHIVE_DOMAIN_VERIFY` / `CELLHIVE_DNS_RESOLVER`、CLI `domain verify` 与 `--method/--target`。
  2. **信任模型**：**能管理该 ns 的凭据 / 外部网关 = 该 ns 域名的权威**（注册即授权）；host 唯一性（`hosts.host` 主键）+ 跨 ns 409 + 审计 + `domain rm` 全部保留；内置域（`*.<base>`）仍不可用户认领；`hostRoutable` 仍要求 builtin 或 `verified`（默认路径下注册后就是 verified）。
  3. **字段一并移除**：`hosts` 只保留 `host/ns/worker/kind/created_ms`；`verify_state/verify_method/verify_token/verify_target/last_check_ms/verified_ms` 与 `Store.SetHostCheck/PendingHosts` 全部删除（`kind` 区分 builtin/custom）。将来若要做挑战式校验或外部担保，再加列即可（`migrateColumns` 支持原地补列；既有库里遗留的空列被忽略）。`hostRoutable` 改为 `hostRegistered`（查得到就路由），未注册返回 `host_not_registered`。
- **风险（如实接受）**：① **平台内抢注**：谁先声明 host 归谁，真实所有者后到会 409 → 靠运维改归属/删除（有审计）；② **证书**：边缘若做 on-demand 签发，需运维侧做允许清单（边缘配置已不归平台，ADR-132）；③ 流量劫持仅在"DNS/网关确实指向我们"时才有意义，且由网关的转发决定。
- **测试**：`TestCustomDomainRegistration`（未注册 404 → `domain add` 后立即路由 → `domain rm` 后 404）、`TestHostOwnershipConflict`（第二个 ns 声明同域 409；内置域不可认领）；删除原校验门控测试。全量门禁绿。

---

## ADR-134 2026-09-17 代码 review 修复批次（授权/水位/加载/存储/文档）✅实现

- **背景**：对 133 条 ADR 的实现做了一次三方 review（文档一致性、Go 后端、JS 运行时、存储核心），发现并修复了一批真问题。本 ADR 记录修复内容与边界。
- **Wave 1 授权缺口（安全）**：
  1. `handleControlRollback` 之前**完全没有** `authorizeNS` → 已补；`handleAssetPut`、`handleLogQuery` 同样补上（asset 的 `ns` 来自 query）。
  2. `authorizeControlPath`（`internal/server/authz.go`）在 `adminAuth` 内、**handler 之前**执行：按 query/JSON body 解析目标 ns，检查 `Allows(ns)`；无 ns 的列表端点（`/v1/control/apps`）由 handler 用 `allowedNS` 过滤；其余无 ns 的端点要求 `*`。**这保证转发到 control owner 之前已完成授权**（此前 `forwardOrClaim` 先于 `authorizeNS`，owner 侧走 internal token、无 principal，作用域被绕过）。
  3. 列表读补齐「先取回再过滤」：新增 `fetchViaOwner`（`forwardTo` 抽取），`/v1/control/apps` 用 `appsForRequest` 取回 owner 的 JSON 后在本地按 grant 过滤；internal 监听补齐 `apps/resources/releases/audit/secret(GET)/status` 读端点（此前只在 admin 面，非 owner 转发会 404）。
  4. promote/rollback 补 `invalidateBindings`；删除类 handler 资产/工作流/本地 cell 清理失败会返回 500 + `errors[]`（不再吞错）。
  5. `Config.Validate()` 拒绝空值/内置 dev 凭据（`local-admin-token` 等），除非 `CELLHIVE_ALLOW_INSECURE_DEFAULTS=1`；`make run`/bench 脚本显式放行。
- **Wave 2 RPO=0 水位（核心）**：`Cell.Tx`（bump `cell_meta.txid`）是唯一能推进 capture 水位的写路径，但 control/timer/queue/workflow 的写此前直连 `c.DB` → capture 的 txid 序列跑在 `cell_meta` 前面，`capturedWrite` 的 `Wait(txid)` 可能提前返回（ack 早于持久化）。已把 **所有被捕获的写**改为走 `Cell.Tx`（`control.tx()`、timer Upsert/RemoveByOccurrence/MarkFired/Prune、queue Send/Claim/Ack/Retry、workflow 全量写 + 迁移 DDL）。回归测试：`TestCapturedStoresAdvanceCellTxID`（repo 内四个 store 的写必须推进 txid；**回退 control.tx 会失败**）与 `TestWaitBlocksUntilCommitted`（committer 未完成时 Wait 必须阻塞）。
- **Wave 3 运行时/加载**：
  1. `loader.js` 的 DO binding spec 补 `version` → ADR-127 的 DO facet 惰性重建在 fetch 路径生效。
  2. **compatibility_date/flags 真正生效**：持久化进 `versions.compat_date/compat_flags`，`/v1/control/worker`（含 `?version=`/`?sha=`）与 `/v1/internal/worker/bindings` 下发，三个 runtime（loader/internal/do-runtime）传给 `LOADER.get`；`TestUserRuntimeNodejsCompatFlagApplied` 证明 `node:*` 只在带 flag 的版本可用（**回退修复会失败**）。
  3. **hostView 冷条目毒化修复**：冷 miss 失败不再把 `value=undefined` 永久留在缓存（失败即删除条目/按退避重试）；`TestUserRuntimeColdLookupFailureRecovers` 证明一次 500 后恢复上游即可访问（回退会持续 503）。
  4. service binding 的 ADR-104 pin 真正生效：新增 `control.Store.VersionEnvBySHA` 与 `/v1/control/worker?sha=`，loader 按 pin 的 sha 取该版本的 env 与 bundle（pin 丢失时显式报错）。
  5. `makeDO` 只在可证明未执行时回退（409/5xx/transport 一律不重放，ADR-080）。
  6. SWR/`envCache` 加 epoch/version 守卫（rev 变更后在途响应不得写回旧值）；`internal.js` spec 失败不缓存；do-runtime `seen`/`#bundles` 加界；D1 facade `batch(prepared)` 暴露 `sql/params`；dev CLI DO 用 `useSQLite:true` 并对 `ai`/`workflows` 打警告。
- **Wave 4 存储加固**：`Bucket.ConditionalDelete`（FS 严格 etag 校验 / S3 `If-Match`；do-supervisor 的 peer 视图显式不支持）→ owner `Release`/`ReleaseAs`/drain `Release` 改为条件删除，**不会抹掉别人刚 CAS 的记录**；`Store.Forget` 等 `busy` 排空（`Cell()` 尊重 `evicting`），新增 `ForgetWithVerify` 供 janitor 在栅栏内重新校验 `Covers(txid)`；`PageFetcher` 要求 L0 txid 链连续（gap fail-closed）；recovery `Collect` 任一 follower 不可达/追加失败即报错（**不再 seal**，留给重试）；生产接上 WAL 自动截断（`Cell.SafeCheckpoint` + `CELLHIVE_CELL_WAL_CHECKPOINT` 默认 64MiB）；async bucket 上传有界重试（3 次退避）并计 `dropped`；`autoscaler` 毫秒/秒比较修正；`ParseScope` 拒绝 `..`/`.`。
- **Wave 5 文档/功能回归**：`internal/wrangler/wrangler.go` 把 `hyperdrive` 移出 `rejectedKeys`（此前 `--config` 会拒绝 ADR-129 支持的配置）+ 回归断言；compatibility-matrix/control-plane/known-issues/testing 同步。
- **边界（如实）**：① `r2.List` 仍会物化键并逐个 Get 取大小（接口级分页/尺寸化待做，记 known-issues）；② async 上传失败仍是「重试后丢弃并告警」，没有持久化重试队列；③ S3 的 `If-Match` 删除在忽略该头的兼容存储上退化为无条件删除 —— **`cellhive diagnose` 已加入该探测**（stale etag 必须被拒、正确 etag 必须删除且对象消失），失败信息点名 "conditional delete (reject-stale)"；④ 授权模型仍是 ns-only（无 role），列表端点在转发前已授权但过滤发生在取回后。
- **验证**：`gofmt`/`vet` 干净、47/47 包、`make build`/`js-test`/`cli-test` 全绿；新增回归测试 9 个（4 个用「回退修复会失败」验证）。

---

## ADR-135 review 遗留问题修复批次（purge 复活/提交栅栏/WS 身份/存储栅栏/加载与鉴权加固）✅实现

- **背景**：ADR-134 修完 5 波后，review 报告里仍有未纳入的发现（含 1 个数据丢失类真问题），本 ADR 记录修复。
- **高**：
  1. **purge vs 重新部署（数据丢失）**：`Deploy` 之前不清 pending purge，且 `PurgeWorkerRows/PurgeAppRows` 无条件删除 → 删 worker/app 后重新部署，异步 purge 会把新版本/整个 app 删掉；且 `Deploy` 只清 `workers.deleted_ms`，被软删的 **app** 仍被投影过滤（新部署不可见）。修复：`Deploy` 同事务清 `workers.deleted_ms` + `apps.deleted_ms` + 删除 `(ns,worker)` 与 `(ns,'')` 的 purge 作业；`CreateApp` 也复活 app 并清 app 级作业；`Purge*Rows` 仅当实体仍软删（`deleted_ms != 0`）时才删数据（已复活 → 幂等跳过）。测试 `TestPurgeSkipsResurrectedWorker/App`（回退 Deploy 清理会失败）。
  2. **捕获提交无 epoch 栅栏**：`commitSegmentCore`（所有捕获提交的唯一出口）加 `requireOwnerEpoch`（`Owner == nil` 时跳过）→ ownership 迁移中的在途写不会被 ack 到旧 epoch。测试 `TestCaptureCommitEpochFence`（stale epoch 必须被拒、当前 epoch 通过）。
  3. **DO WS `/v1/do/connect` 身份与 invoke 不一致**：**两处** connect 处理器（顶层 `connect()` 与 Host actor 内的 `/v1/do/connect` 分支）都只解析 `namespace/worker/class/id/bundle_sha` → 类别名下 shard/hostId/facet 与 invoke 不同（WS 落到不同 facet）。修复：两处都解析 `storage_id/storage_class/version` 并复用 invoke 的身份计算；lease/hint 键也改为按 **storage_class**（一个 storage 只持一个租约）。测试 `TestDoRuntimeConnectMatchesInvokeIdentity`（别名下 WS 读到 invoke 写入的状态；claimKeys 只有一个 CounterV2 scope）。
  4. **`cellstore.DeleteNamespace` 不停 capture/不等 busy**：改为对命名空间下每个缓存 scope 走 `forget`（drain busy + Drop 停 capture + Close + 删文件）后再 `RemoveAll`。测试 `TestDeleteNamespaceDrainsAndDrops`（持 BeginRequest 时删除必须等待；Drop 被调用两次；其他 ns 不受影响）。
  5. **`cellcapture.Ensure` 持 `m.mu` 跨 `Snapshot`**：捕获创建/注册在锁内、快照与 Start 在锁外（`state.ready` 让并发 Ensure 等待初始化；失败可重试）→ 一次冷 cell 快照不再阻塞所有 cell。测试 `TestEnsureDoesNotBlockOtherScopes`（回退为锁内快照会失败）。
- **中**：
  6. `applyDOMigrations` 与 deploy 的自动 `CreateApp` 改走 `capturedWrite`（与 deploy 同等的持久性证明）；ADR-271 起三者合并进同一个 `capturedWrite`，一次 proof 覆盖。
  7. 删除死代码 `ns_rev`（无人消费；投影 ETag 用全局 `meta.rev`）；`getDOOwner` 过期即删（防长跑节点 map 无界）。
  8. JWKS 刷新移出互斥锁 + 单飞 + **在途刷新时用缓存密钥服务**（慢 IdP 不再串行化所有校验）；JWT **缺 `exp` 直接拒绝**。测试 `TestJWKSServesStaleDuringRefresh`、`TestJWTWithoutExpiryRejected`。
  9. `internal.js` bundle 缓存 32→256 并加 single-flight（同 sha 并发只取一次）。
  10. JS 小项：`_headers` 按**请求路径**匹配（SPA/200-rewrite 场景）、log-tail 的 flush 绑定 `ctx.waitUntil`（workerd 取消未 await 的后台 fetch 会丢日志）、R2 `range` 无 `length` 时省略 end（避免 `bytes=5-4`）、`version` 的 `null`/`undefined` 统一（`!= null`）、hyperdrive 解析失败不缓存、DO lease/hint 键按 storage_class。
- **低**：CLI 子命令参数不足返回 usage 而非 panic（`TestCLISubcommandArity`）；`restartDurableObjects` 失败打日志/计数（不再静默）；删除 `--config` 的死代码分支；known-issues 的 P0 清单标注为历史。
- **残余（如实）**：云端条件写/条件删除与跨主机 RTT 仍属 C 类环境验证缺口；S3 忽略 `If-Match` 时条件删除退化（`cellhive diagnose` 可自检）；async 上传无持久化重试队列。

---

## ADR-136 取消未实现的 gRPC 平面 + 环境变量/接线清理 ✅实现

- **背景**：review + 环境变量普查发现三处"纸面设计 vs 实际实现"的漂移：
  1. **gRPC 平面从未实现**：全仓无 `google.golang.org/grpc` 依赖，也只有两个 `ListenAndServe`（`:7001` REST、`:8082` admin）；`:7000` 无监听者，仅在 `cmd/cellbench` 硬编码。内部 Go↔Go 一直是 HTTP（LTX 为长度前缀二进制帧 + HTTP 101 持久流，ADR-042）。
  2. **`CELLHIVE_ADVERTISE` 默认 `127.0.0.1:7000` 指向死端口**：该值写进 owner 记录并被转发方 dial（`ownerclient.OwnerURL` 补 `http://`），默认配置下多节点转发必失败（ADR-080 已记为注意事项）。
  3. **两处死配置与一处未接线**：`CELLHIVE_GRPC_ADDR`、`CELLHIVE_CELL_AGENTS`（`ownerclient.New(seeds,…)` 零调用）无消费者；日志尾缓冲 `Deps.Logs` 在生产从未构造（`logbuf.New` 只在测试里），导致 `/v1/internal/logs` 与 admin `GET /v1/control/logs` 恒 503、`cellhive tail --worker` 不可用。
- **决策**：**取消 gRPC 平面（不是延后）**；内部统一 `:7001` HTTP。
  - 删除 `CELLHIVE_GRPC_ADDR`/`Config.GRPCAddr`；`CELLHIVE_ADVERTISE` 默认改 `127.0.0.1:7001`；
  - 删除 `CELLHIVE_CELL_AGENTS`/`Config.CellAgents`（保留 `ownerclient` 的 `Hint`/`OwnerURL`/`ForwardedHeader` 助手）；
  - `cmd/cell-agent` 接线 `Logs: newLogBuffer(cfg)`（`logbuf.New(cfg.LogBufferEntries, cfg.LogBufferWorkers)`）；
  - `CELLHIVE_DO_OBJECT_INDEX` 统一为 `true`/`1`（此前 cell-agent 用 `envBool`、do-runtime 只认 `1`，`=true` 时两侧行为不一致）。
- **验证**：`internal/config TestFromEnvAdvertiseDefault`、`cmd/cell-agent TestNewLogBufferIsWired`（缓冲往返 + 源码守卫 `Logs: newLogBuffer(cfg)`，去掉接线即失败）、`cmd/do-runtime TestEnvTrue`。
- **文档同步**：`configuration.md`、`architecture.md`、`deployment.md`、`operations.md`、`control-plane.md`、`known-issues.md`（M-02）、`cell-protocol.md` §12 改为"当前实现"，ADR-026/028 加修订注记。

---

## ADR-137 单一根密钥派生全部凭据 + 环境变量简化 ✅实现

- **背景**：环境变量普查发现两处可读性/安全问题：
  1. **角色令牌过多**：peer/internal/dispatch/log/admin/scope/do-ticket/secrets-root 共 8 个独立 secret 变量，每个都要单独配置、单独轮换；漏配其一即部分平面 401，且 dev 默认值众所周知（ADR-134 靠 `Validate()` 拒绝）。
  2. **配置面不一致**：桶凭据用自造名（`CELLHIVE_S3_ACCESS_KEY/…`）；时长混用 `_MS`/`_S`/Go duration 三种写法（数量级写错的风险）；若干变量可由其它变量推导（spool/DO 盘/runtime 目录）、成对变量可合并（日志缓冲、限流、waker TTL、drain wait）。
- **决策**：
  1. **单根密钥**：新增 `CELLHIVE_ROOT_KEY`（base64/hex ≥16B）；`DeriveCredentials` 用 HKDF-SHA256 按 `cellhive/token/<role>` 派生 peer/internal/dispatch/log/admin/scope/do-ticket/secrets-root。所有组件（cell-agent、user-runtime、do-runtime、CLI）读同一个 root 派生同一组值。`CELLHIVE_ADMIN_TOKEN` 保留为 admin 的**可选覆盖**（独立轮换）。删除 `CELLHIVE_TOKEN_*`/`CELLHIVE_SCOPE_SECRET`/`CELLHIVE_SECRET_KEY`/`CELLHIVE_DO_TICKET_SECRET`。`Validate()` 改为要求 root（dev 根仅在 `ALLOW_INSECURE_DEFAULTS=1` 下可用）。
  2. **标准 AWS 桶凭据名**：`AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`/`AWS_ENDPOINT_URL`/`AWS_REGION`；删除 `CELLHIVE_S3_*` 凭据名（保留 `CELLHIVE_S3_PATH_STYLE` 覆盖，默认按是否有自定义端点推断）。
  3. **时长统一 Go 语法**：`CELLHIVE_{PEER_LATENCY,BINDING_CACHE,CELL_IDLE,CAPTURE_GROUPCOMMIT,CAPTURE_PIPELINE,DO_LEASE}` 取代对应 `_MS`/`_S` 变量。
  4. **派生/合并**：`PEER_SPOOL_DIR`=`<DATA_DIR>/peer-spool`、DO 盘=`<DATA_DIR>/do`、`CELLHIVE_RUNTIME_DIR`(`$TMPDIR/cellhive`) 派生各 runtime 目录；`WAKER_TTL`=2×interval、`DRAIN_WAIT`=DRAIN_TTL；`CELLHIVE_LOG_BUFFER=<entries>:<workers>`；`CELLHIVE_NS_RATE=rps[/burst]`；删除 `CELLHIVE_COMMIT_MODE` 兼容别名。
- **结果**：环境变量 **99 → 85**（其中 1 个 root 取代 8 个 secret），语义不变、热路径不动。
  5. **迁移安全**：`config.LegacyEnvWarnings()` 列出被删除/改名但仍被设置的变量（含 ADR-075/132/133/136 的删除项），各组件启动 WARN，避免"设了却没生效"。
- **验证**：`internal/config`（`TestDeriveCredentials` 确定/域分离/异根不同、`TestLoadRootKey`、`TestFromEnvDerivesRoleCredentials`、`TestFromEnvStorageNames`、`TestFromEnvDurationKnobs`、`TestFromEnvMergedKnobs`、`TestValidateRootKey`、`TestLegacyEnvWarnings`）、`cmd/cell-agent TestDerivedSecretKeyDecodes`、`cmd/do-runtime TestDoLeaseSeconds`/`TestRuntimeRoot`、`cmd/cellhive TestCmdCreds`、`cmd/cellhive` e2e 改用共享 root（CLI 与 loader 派生一致）、`make rpo-test` PASS（跨进程 + 工具凭据一致）。
- **代价**：破坏性改名（未发布，无需迁移）；轮换所有凭据 = 换 root（各组件同版本部署）。

---

## ADR-138 `cellhive wrangler` 前缀（wrangler 风格别名 + 配置自动发现） ✅实现

- **背景**：用户希望有 wrangler 风格用法。两条路：① 自有 CLI 加 wrangler 风格别名/翻译（低风险）；② 实现 CF API 子集让**官方 wrangler** 改 `CLOUDFLARE_API_BASE_URL` 直接连我们（零迁移，但要跟随 CF API 漂移、对拍 `content/v2` multipart 上传与 deployments 响应形状）。
- **实测（wrangler 4.133.0 源码）**：`CLOUDFLARE_API_BASE_URL`（旧名 `CF_API_BASE_URL`）存在；SDK 亦认 `CLOUDFLARE_BASE_URL`（默认 `https://api.cloudflare.com/client/v4`）；认证走 `CLOUDFLARE_API_TOKEN`/`CLOUDFLARE_ACCOUNT_ID`；`getTokenType` 调 `/user/tokens/verify`；deploy 用 `/accounts/{id}/workers/scripts/{name}`、`/versions`、`/deployments`、`/workers/assets/upload`、`/settings`、`/subdomain`、`/schedules`、`/secrets`。→ 路 ② **可行**，但 OAuth 登录走 `dash.cloudflare.com` 无法 shim（只能用 API token），且属未文档化契约。
- **决策**：先做**路 ①**：`cellhive wrangler <命令>`：
  - `deploy` 命令翻译 + `wrangler.jsonc`/`wrangler.json` **自动发现**（`-c/--config` 优先）；`--namespace` 必填（无账号概念）；`worker` 缺省取配置 `name`；
  - 命令映射：`delete→worker delete`、`versions list`/`deployments list`→`releases`、`secret`/`tail`/`rollback`/`promote` 同名；
  - 已知 wrangler flag（`--minify`/`--no-bundle`/`--compatibility-date|flags`/`--secrets-file`/`--outdir|outfile`/`--tag`/`--dry-run`/`--var`/`--alias`/`--site`/`--dispatch-namespace`…）**报错并给替代**，不让它落到 flag 包的通用错误；
  - 未支持命令（`pages`/`kv`/`d1`/`r2`/`queues`/`types`/`init`/`login`/`whoami`…）显式报错并指向 `wrangler-compat.md`。
  - 路 ② 记入本文档为**备选**（独立 spike），不阻塞 ①。
- **实现**：`main` 的 switch 抽成 `dispatch(args)` 以便 `wrangler` 命名空间翻译后重入；`translateWrangler`（纯函数，可测）+ `discoverWranglerConfig` + `wranglerDeployUnsupported` 提示表。
- **验证**：`cmd/cellhive TestTranslateWrangler`/`TestTranslateWranglerExplicitConfig`/`TestDiscoverWranglerConfig`；冒烟：临时目录放 `wrangler.jsonc` 后 `cellhive wrangler deploy --namespace acme` 走通"发现→翻译→配置加载→compat 预检"（报 `compat_date_too_new` 而非 usage/未知 flag）；`--minify` 给替代提示；`pages` 显式不支持；`versions list` 映射成 `/v1/control/releases` 请求。
- **未做**：`--dry-run`/`--var`、`secret delete/list`、资源数据面命令（`d1 execute`/`kv:key`/`r2 object`）、`types`/`init`、路 ② 的 CF API 层。

---

## ADR-139 可部署产物：镜像 + compose + kustomize manifests ✅实现

- **背景**：部署产物停在 P0 骨架且已过期：`deploy/Dockerfile` 只 `COPY go.mod`（缺 `go.sum`，有真实依赖 → 构建失败）、只构建 2 个二进制、运行镜像无 workerd/JS；compose 引用**已删除**的 `CELLHIVE_GRPC_ADDR`/`CELLHIVE_INTERNAL_TOKEN` 与死端口 `:7000`，且有 placeholder 镜像；k8s/Helm 只有文档。
- **决策**：提供"能真跑"的最小部署面：
  1. **单镜像**：多阶段；`go.mod+go.sum` + `go mod download`；构建 5 个服务二进制；运行阶段 `debian:bookworm-slim`（workerd 需 glibc）+ `ca-certificates/curl`，**构建期从 npm 拉 pinned workerd `1.20260916.1` 与 esbuild `0.28.2`**并校验 registry SHA-512，复制 `workerd/` JS；`/data/{state,runtime,bucket}`。
  2. **entrypoint dispatcher**：Docker 的 `command:` 只覆盖 CMD，若 ENTRYPOINT 固定为 `cell-agent` 则 compose 换服务**静默失效**；改为 `deploy/entrypoint.sh` 按短名/路径分发，缺省 cell-agent。
  3. **compose**：cell-agent(FS 桶 + `/readyz` healthcheck) + user-runtime + do-runtime（`depends_on: service_healthy`）；profile `s3`(MinIO)/`edge`(Traefik)；只要求 `CELLHIVE_ROOT_KEY`。
  4. **k8s**：`deploy/k8s/` kustomize——cell-agent StatefulSet(headless svc, downward API 的 node/advertise, PVC, grace 120, `/readyz`)；user-runtime Deployment+svc+HPA；do-runtime Deployment(headless, `emptyDir`)；ConfigMap + Secret 示例。
  5. Makefile：`docker-build`/`compose-config`/`compose-up`/`k8s-render`；`.dockerignore`。
- **验证（实测）**：`docker build` 成功；镜像内 `workerd --version` = `2026-06-15`（= pinned）；容器起 cell-agent → `/readyz` = `{"status":"ready"}`；同网络起 `user-runtime`（workerd 监听 :8081/:8088，`/`→404）与 `do-runtime`（监听 :8788，→401）；`docker compose config` OK；`kubectl kustomize deploy/k8s` 渲染 9 个文档 OK。
- **未做/残余**：Terraform/Helm；`do-supervisor` 需要"渲染→托管"启动路径（当前只有 do-runtime 会渲染 capnp）→ DO 的**无条件** RPO=0 部署形态未接线；容器默认 root（未做非 root/fsGroup 硬化）；云 registry/CI 流水线（当前无 CI）。

---

## ADR-140 do-supervisor 接线：DO 的输出门部署形态 ✅实现

- **背景**：ADR-139 遗留"`do-supervisor` 未接线"——`-config` 需要**已渲染**的 workerd capnp，而只有 `cmd/do-runtime` 会"渲染并直接 run"；因此 DO 的**无条件 RPO=0** 部署形态缺启动路径。
- **决策**：
  1. `cmd/do-runtime` 加 `-render-only`：渲染 capnp 后把路径打到 stdout 并退出（不启 workerd、不持租约）。
  2. `cmd/do-supervisor` 在 `-config` 存在（即它托管 workerd）时**接管生命周期**：新增 `-do-url`（默认 `http://127.0.0.1:8788`），跑 `RenewLoop`（10s 续租）与退出时 `Drain`——与 `cmd/do-runtime` 行为一致。
  3. 生命周期逻辑抽到 `internal/doruntime`（`PostLocal`/`RenewLoop`/`Drain`，常量 `RenewEvery`/`DrainBudget`），两个 main 共用。
  4. 部署：`deploy/do-runtime-gated.sh`（`do-runtime -render-only` → `exec do-supervisor -config … -dir <DATA_DIR>/do -do-url http://127.0.0.1:8788`，并把 `CELLHIVE_DO_GATE_URL` 指向本地门）；`entrypoint.sh` 增加短名 `do-runtime-gated`；compose 加 profile **`rpo0`**；k8s 重构为 `deploy/k8s/base` + `overlays/rpo0`（overlay 加 gated Deployment、把 `CELLHIVE_DO_RUNTIMES` 指向它、把无门 do-runtime 缩到 0）。
- **修一个 bug**：gated 脚本里 `-do-url "http://127.0.0.1${CELLHIVE_DO_PORT:-8788}"` 少个冒号 → `127.0.0.18788`，续租一直失败；容器 smoke 抓到并修。
- **验证（真实容器，同一镜像）**：
  - 生命周期：`supervising workerd … do-runtime.capnp`、`do-supervisor listening :18901`、门 `GET /status` 返回 `dir/facets/files`、续租失败数 **0**、SIGTERM 时 drain 正常；
  - **DO 端到端经输出门**：cell-agent + `do-runtime-gated` 起栈，`bundle put` 一个 `extends DurableObject` 的 Counter，直接 `POST :8788/v1/do/invoke`（internal token）四次 → `count:2/3/4/5`（状态跨调用持久）；
  - **落桶**：`cells/workerd/__do__/<hosthash>.sqlite/ltx/e1/*.ltx` + `0.snapshot` + `owner.json`（14 个对象）与 `cells/acme/__do__/counter~Counter~shard8/owner.json`（owner 记录 `node=ch-gated, address=ch-gated:8788, epoch=1`）。
  - 单测：`internal/doruntime TestRenewLoopPostsWithToken`/`TestRenewLoopReportsErrors`/`TestDrain`。
- **残余**：非 root 硬化（A2）、CI（A4）；真实云/多主机属 C 类。

---

## ADR-141 部署加固：非 root + Helm chart + CI 门禁 + 编排完整性 ✅实现

- **A2 非 root**：镜像固定 `USER 65532:65532`（/data 与 /app 归该 UID），k8s 所有工作负载加 `securityContext{runAsNonRoot,runAsUser/Group,fsGroup:65532}`。验证：容器内 `id` = 65532:65532，cell-agent `/readyz` ready，gated DO invoke 正常且 LTX 落桶，续租失败 0。
- **A3 Helm chart**：`deploy/helm/cellhive`（`helm lint` 0 failed、`helm template` 16 docs）。values 控制镜像/副本/资源/存储/`doRuntime.gate`（true → `do-runtime-gated`）/`existingSecret` 或内联 `rootKey`/PDB/NetworkPolicy/ingress；缺 rootKey 时模板报清晰错误。
- **DO 可选部署（2026-10-18）**：Helm `doRuntime.enabled` 默认 true；设为 false 时不创建 DO Service、StatefulSet、PDB、NetworkPolicy，并将 `CELLHIVE_DO_RUNTIMES` 设为空。DO 调用返回 `503 no_do_runtimes`；非 DO 功能保留。已有 DO 工作负载须确认停用后才能切换；Helm 移除 StatefulSet 不自动删除 PVC。
- **A4 CI 门禁**：`scripts/ci.sh`（`make ci`）一键跑 gofmt/vet/test/build/js-test/cli-test/perf-test/rpo-test/s3-test(MInIO)/docker-build/compose-config/k8s-render/helm-lint，工具缺失则 skip（`REQUIRE_ALL=1` 转硬失败），末尾汇总 PASS/FAIL；`.github/workflows/ci.yml` 分 go/js/cli/deploy 四个 job（js job 装 pinned workerd，deploy job 跑镜像与编排校验）。
- **A5 编排完整性**：kustomize base 与 Helm 都提供 ServiceAccount（关闭 SA token 自动挂载）、PDB（minAvailable 1）、NetworkPolicy（cell-agent/do-runtime 仅同 release pod 入站；user-runtime 出网允许 DNS + 公网、排除私网段；admin 入站可用 values 追加）、startup/readiness/liveness 三类探针。
- **k8s 结构**：`deploy/k8s/base` + `overlays/rpo0`（gated），`deploy/k8s/kustomization.yaml` 作为兼容入口；`kubectl kustomize` 与 `helm template` 都离线验证。
- **验证**：`bash scripts/ci.sh` → **GATE: PASS（13/13）**（gofmt/vet/test 49 包/build/js-test/cli-test 8 pass/perf/rpo 1200 keys/s3-test/docker-build/compose-config/k8s-render/helm-lint）。
- **残余**：Terraform 未做（orchestration 以 Helm+kustomize 提供）；真实云/多主机/多云供应商仍属 C 类。

---

## ADR-142 purge 闭环：数据侧清理接线（桶 + 本地副本 + DO 段） ✅实现

**2026-11-15 安全修订（工作区实施/验证中、未部署）**：以下原实现的跨节点重复执行与 pending 自动续跑不再作为当前安全保证。新执行器须在 control owner 下持久认领唯一 job/op/holder 后才物理删除；仅原存活执行器可延续已确认的 partial pass。unknown I/O、认领/完成证明不确定、进程退出后不自动接管，不靠租约过期或一次 404 解除 fence。running/uncertain 阻止重叠复活、发布、上传和回收；完成需匹配身份。资产 deleted 记录及完整清单承诺在删除后保留，防止迟到 Deploy 和子集重传复活；多文件恢复需完整 seal。未知结果的人工恢复必须先证明旧执行者及在途 I/O 已结束。旧版本不识别这些约束，升级须先排空旧回收执行者，不能混版本清理。扫描仍属冷路径，删除数量预算不等于扫描页预算。详细边界见 `known-issues.md` 的剩余数据安全修复契约。

- **背景**：ADR-131 的 `purges` 作业只删控制面行；`RunPurgeLoop` 的 hook 一直是 `nil`（`cmd/cell-agent` 传 `nil`），删除 worker/app 后**数据侧永不清理**（桶前缀、各 owner 的本地 cell、DO 段），known-issues 记为"跨节点 purg/hook 仍为空"。
- **决策**：
  1. **hook 可续跑**：`control.PurgeHook = func(ctx, ns, worker) (done bool, err error)`；`done=false` 表示本轮只做了有界删除、**保留 pending**（不删控制行、不计失败），下一 tick 继续；`err` 才计 attempts。`RunPurgeLoop` 据此支持大 namespace 分多轮清理。
  2. **`internal/purge.Purger`**（Bucket + LocalCells 接口）：worker=="" 时 `cellstore.DeleteNamespace(ns)` + 删桶 `cells/<ns>/`、`assets/<ns>/`；worker!="" 时 `ForgetPrefix("<ns>/__do__/<worker>~")` + 删桶该 worker 的 DO 段与 `assets/<ns>/<worker>/`。
  3. **语义决定**：**worker 删除清理该 worker 的 DO 存储**（对齐 CF：DO 属于 worker）；KV/D1/R2/Queue 资源是独立的，不随 worker 删除（对齐 CF 的 namespace/bucket 语义）。
  4. **跨节点**：每个 cell-agent 都跑 `RunPurgeLoop`，hook 在**每台**执行 → 各 owner 的本地副本被 drain（`DeleteNamespace`/`ForgetPrefix` 走 `forget`：等在途 → Drop 停 capture → Close → 删文件）+ 桶删除幂等。
  5. `cellstore.Store.ForgetPrefix(ctx, scopePrefix)` 新增（按 scope 字符串前缀 drain+drop）。
- **修一个可移植性 bug**：FS 桶 `List(prefix)` 需要**真实目录**，而 DO scope 是 `<ns>/__do__/<worker>~<class>~shard<N>`（worker 边界在段内）→ 以 `.../api~` 为前缀列不出任何键。改为列 `cells/<ns>/__do__/` 目录再按 `worker~` 过滤（S3 与 FS 都正确）。
- **验证**：
  - 单测：`internal/purge`（app 级、worker 级只删自己、`MaxDeletes` 分轮 `2+2+1`、非法 ns/worker）、`internal/cellstore TestForgetPrefixDropsMatchingScopes`、`internal/control TestRunPurgeLoopResumableHook`（首轮不完成→job 保留；完成后删行）。
  - 容器端到端（真实镜像）：删 `acme/api` 后 `cells/acme/__do__/api~Room~shard1/*` 与 `assets/acme/api/*` **被删**，`api2~`、`__kv__`、`cells/other/*` **保留**，审计出现 `purge.done`；删 app 后 `cells/acme/*` 与 `assets/acme/*` **全删**，`cells/other/*` 与平台控制 cell 保留。
- **残余**：列出目标前缀时仍会物化键列表（冷路径，允许 List；bucket 接口无游标分页）——单轮删除量已受 `MaxDeletes` 限制。

---

## ADR-143 async 上传：持久化重试队列（write-ahead spool） ✅实现

- **背景**：async（`CELLHIVE_BUCKET_WAIT=false`，RPO>0）桶上传只有 3 次退避重试，失败即 `dropped`（已知问题：**无持久化重试队列，进程重启后丢失**），而它承载的是"已被 ack 的写的桶副本"。
- **决策**：
  1. `internal/upload.Spool`：**写前落盘**的持久队列，每项一个文件 `<DATA_DIR>/upload-spool/<id>.spool`（tmp + rename 原子；有界条目数，满则 `Append` 报错；坏文件跳过不阻塞）。
  2. `Batcher.SetSpool(sp)`；async `Enqueue` 先落盘再入队；批次上传成功 → 删除对应 spool 文件；3 次重试仍失败 → **保留文件、计 `deferred`**（不再丢）；只有**落盘失败 + 上传失败**才计 `dropped`（`spool_errors` 单列）。
  3. `Start` 起后台 replay：每 5s 按 id 升序重传 spooled 项，成功即删。**重放是先序无关的**：段 key 由 txid 区间命名（`ltx.BatchName(first,last)`），PUT 幂等。
  4. RPO=0 路径不变：`EnqueueWait`（bucket-wait）与 follower `peerUploader` 由调用方等待/拿错误，不落 spool。
  5. 可观测：`/metrics` 增 `cellhive_upload_{batches,segments,dropped,deferred,replayed}_total` 与 `cellhive_upload_spool` gauge（掉线/积压可见可告警）。
- **验证**：`internal/upload` 新增 `TestSpoolDefersFailedUploadAndReplays`（失败→deferred+spool=1，恢复后 replayed 且 spool=0）、`TestSpoolReplaysAfterRestart`（首个进程留下 2 项，重启后新 batcher 重放清空）、`TestSpoolFullCountsSpoolError`（满则 spool_errors）、`TestSpoolRoundTrip`（编解码/顺序/坏文件跳过/删除）；既有 batcher 测试（合批/背压/有序/分片）保持全绿。容器：`/metrics` 暴露 upload 指标、`/data/state/upload-spool` 已建。
- **残余**：spool 写入未 fsync（**进程崩溃安全**，非断电安全）；bucket 接口无游标，重放一次性 `Load` 全量。

---

## ADR-144 service binding ACL + 跨命名空间 service binding ✅实现

- **背景**：service binding 只有版本冻结（ADR-104），**没有允许列表**；目标是"谁能 bind 到哪个 worker/entrypoint"，且跨 ns 时目标解析直接用**调用方 ns**（`proj.WorkerFor(callerNS, target)`），跨 ns 目标永远 404（隐性不支持）。
- **决策**：
  1. **目标侧允许列表**：新表 `service_acls(ns, worker, caller_ns, created_ms)`；控制面 `POST/DELETE /v1/control/service-acl`、`GET /v1/control/service-acls`；CLI `cellhive service-acl add|ls|rm`；审计 `service_acl.put/delete`。
  2. **同 ns 默认允许（不回归）**；**跨 ns 需目标 ns 授权**。
  3. **目标语法**：binding `id` 为 `worker`（同 ns）或 `ns/worker`（跨 ns）；`splitServiceTarget` 校验形态，非法 → 部署期 `invalid_service_target`。
  4. **部署期拒绝**：`validateDeploy` 增 `validateServiceBindings`——跨 ns 无授权 → `deploy_rejected` + finding `service_binding_denied`（带修复命令）。
  5. **运行期再校验**（纵深防御）：`serviceTarget` 在 `handleServiceRun/HandleServiceFetch` 中按 `target_ns` 与调用方 ns 比对，缺授权 → 403 `service_binding_denied`；撤销授权立即生效。
  6. **协议**：`ns` 查询参数保持=**调用方 ns**（与 scope token 绑定，`scopeAuth` 前置校验），跨 ns 目标放 `target_ns`；绑定 spec/投影多带 `ns`=目标 ns、`caller_ns`=调用方，facade 同时下发两者（`bindings.js` 与 `loader.js` 两处 spec 构造都已更新；native JSRPC 路径用目标 ns 加载）。
- **验证**：
  - 单测：`internal/control TestServiceACL`（CRUD/幂等/隔离/非法 caller）、`internal/server TestServiceBindingACLDeployGate`（同 ns 通过；跨 ns 无授权 400 `service_binding_denied`；非法 400；授权后 200；撤销后再 400）、`TestServiceFetchCrossNamespaceACL`（运行期 403 → 授权 200）。
  - 真实 workerd：`internal/userruntime TestUserRuntimeCrossNamespaceServiceBinding`（acme/web 绑 `team/api`，JSON 路径实发 `ns=acme&target_ns=team&worker=api`，目标返回 `svc:from-B:hi`）。
- **残余**：entrypoint 级 ACL 未细分到方法（当前粒度为 target worker）。

---

## ADR-145 R2 list：cursor 分页 + 尺寸化（不物化整个前缀） ✅实现

- **背景**：`r2.List` 之前要么 `ListSizes` 整个前缀（一次物化所有键），要么回退 `List`+逐键 `Get` 取大小；对租户大桶放大内存/IO，且 facade 不返回 `truncated`/`cursor`（R2 list 的 API 语义缺失）。
- **决策**：
  1. 新增可选能力 `bucket.PagedLister`：`ListPage(ctx, prefix, after, limit) ([]ObjectInfo, nextCursor, error)`——有序、游标（`after` **独占**）、只带尺寸/etag、不读对象体。
  2. **FS**：走文件树但只保留 `limit+1` 个 `>= after` 的键（有界选择），返回 `limit` 个 + 下一个游标；**S3**：单次 `ListObjectsV2{Prefix, StartAfter, MaxKeys=limit}`，`IsTruncated` 时游标=最后键——每页一次有界调用，无 per-object GET。
  3. `r2.Store.ListPage(ctx, ns, bucket, prefix, cursor, limit) ([]Object, next, error)`；游标对外是**用户键**（内部前缀已剥离）；无 `PagedLister` 时回退 `SizeLister`（排序切片）或 `List`+`Get`；`List` = 第一页（向后兼容）。
  4. `/v1/r2/list` 接受 `cursor`（兼容 `start_after`），返回 `{objects, truncated, cursor?}`；facade `R2Bucket.list` 透传 `cursor`/`startAfter` 并返回 R2 语义的 `{objects, truncated, cursor}`（不再硬编码 `truncated:false`）。
- **验证**：`internal/bucket TestFSListPage`（独占游标/有序/末页无游标/越界）；`internal/r2 TestR2ListPaging`（2+2+1 三页、尺寸正确、桶隔离、`List`=首页）；`internal/server TestR2ListCursorPaging`（HTTP 层 limit=2 → `truncated`+`cursor=d/b` → 第二页收尾）；**真实 MinIO**：`make s3-test` 中 `TestS3BucketIntegration` 增 ListPage 断言（`StartAfter` 分页 a..e、尺寸/etag、终止）。
- **残余**：FS 后端为了 etag 仍会读对象体（dev/test 后端，S3 无此问题）；未实现 `include`/`httpMetadata`/`delimitedPrefixes` 等 R2 list 细节。

---

## ADR-146 W3C trace context（traceparent）传播 ✅实现（有边界）

- **背景**：`observability.md` 声称"内部调用透传 trace context（traceparent）"，但代码里 0 处实现（文档与实现漂移）。
- **决策**：实现 W3C `traceparent` 传播（自实现，不加 OTel 依赖）：
  1. **入口**：user-runtime loader 给每个进入租户的请求补 `traceparent`（客户端已带则原样透传，否则生成 `00-<32hex>-<16hex>-01`）。
  2. **租户 handler**：平台 wrapper（`queue-wrapper.js`）在 `fetch`/`handleQueue`/`handleScheduled`/`callMethod` 期间把 traceparent 放到 isolate 全局，供同 isolate 的 facades 读取。
  3. **facades → cell-agent**：`facades.js` 的 pfetch 与 `bindings.js` 的 `call()` 自动带 `traceparent`（同 isolate 路径）；native service RPC 通过 `callMethod(..., traceparent)` 传递。
  4. **cell-agent 出向**：把调用方的 `traceparent` 放进 service fetch/run 的 dispatch body（→ user-runtime 再带进目标 handler）与 DO invoke body（→ do-runtime host actor 合并进租户 DO 请求头）。
  5. **dispatch/异步**：queue/timer 的 body 支持 `traceparent` 字段（dispatch 侧有则透传，handler 通过 batch/event 的隐藏字段读取）。
- **验证**：`internal/userruntime TestUserRuntimeTraceContextPropagation`（真实 workerd：租户看到**生成**的 traceparent；客户端给定值时**原样保留**）；`internal/server TestServiceFetchPropagatesTraceparent`（service dispatch body 带调用方 traceparent）、`TestDOInvokePropagatesTraceparent`（do invoke body 带 traceparent）。
- **残余（如实）**：**props-bound facades**（KV/D1/R2/Queue 走 `ctx.exports.*`，运行在 loader isolate，与租户 isolate 不同）拿不到每请求上下文，因此它们的 cell-agent 调用目前**不带**租户请求的 traceparent —— 需要把 trace 作为每次调用的参数或共享 wrapper 才能补齐；后台 queue/timer 由调度循环发起时无入站 trace（默认新 trace）。**无 OTLP 导出/采样**（仅传播）。

---

## ADR-147 控制面 secrets 管理：delete/list ✅实现

- **背景**：secrets 只有 put/get（ADR-059），运维无法删除或清点；`wrangler secret delete|list` 无对应能力。
- **决策**：
  1. `control.Store.DeleteSecret(ns, worker, key, actor)`（幂等；审计 `secret.delete`）与 `ListSecrets(ns, worker) []SecretMeta`（**只返回 key/updated_ms，绝不返回密文或明文**）。
  2. 控制面 `DELETE /v1/control/secret`（`forwardOrClaim` + `capturedWrite`）与 `GET /v1/control/secrets`（`forwardRead`），均 `authorizeNS`。
  3. CLI `cellhive secret delete <ns> <worker> <KEY>` / `secret list <ns> <worker>`；`cmdSecret` 的 arity 改为**逐子命令**校验（修掉 `list` 被 4 参数守卫误拒的 bug）。
- **验证**：`internal/control TestSecretDeleteAndList`（列表只含 key/updated_ms、删除后 get 404、其他 worker 不受影响、幂等）；`internal/server TestSecretDeleteAndListEndpoints`（HTTP 列表**不泄露** value/`wrapped_dek`、DELETE 后 404、审计含 `secret.delete`）；容器 CLI 冒烟：put×2 → list（两条）→ delete → list（一条）+ 审计 `secret.put/delete`。
- **残余**：无版本/别名（密钥名即唯一键）；无轮换 API（轮换=覆盖 put）。

---

## ADR-148 CLI 兼容补齐：dry-run / --var / --secrets-file + 兼容命令组 ✅实现

- **背景**：wrangler 迁移路径缺 `deploy --dry-run`/`--var`/`--secrets-file`，且 `versions`/`deployments`/`triggers`/`workflows`/`queues`/`types`/`init`/数据面命令在 `cellhive` 上无对应或只有 "unknown command"。
- **决策**：
  1. **服务端 dry-run**：`deployReq.dry_run` → 跑完整 `validateDeploy`（兼容门 + bundle 存在性 + service-binding ACL）后**直接返回**，不写迁移/不建 app/不建版本、不设路由。
  2. **CLI**：`deploy --dry-run`（同时跳过 assets 上传与路由副作用；bundle 仍上传，内容寻址可由 GC 回收）、`deploy --var NAME=VALUE`（可重复，覆盖 config vars）、`deploy --secrets-file <JSON {KEY:value}>`（部署**前**逐个 `secret put`，dry-run 时跳过）；`--config` 与显式 flags 的互斥检查不含这三个。
  3. **兼容命令组** `cmdCompat`（顶层 `versions|deployments|triggers|workflows|queues|types|init|d1|kv|r2`）：
     - 映射：`versions list`/`deployments list|status` → `releases`；`triggers list` → `releases` 取 crons；`workflows list`/`queues list` → `resource list --kind`；
     - **结构化拒绝 + 替代说明**：`versions upload|view`、`workflows describe|instances`、`queues purge`、`types`、`init`、`d1`/`kv`/`r2`（无数据面 CLI，指引 `cellhive dev`/binding）。
  4. **wrangler 前缀**：`--dry-run`/`--var`/`--secrets-file` 从"不支持"改为透传；`versions|deployments|triggers|workflows|queues|types|init|d1|r2`/`kv*` 转发到兼容组；`pages|vectorize|dev|login|…` 保持明确"不支持"。
- **验证**：`internal/server TestDeployDryRun`（合法 dry-run → 200 `dry_run:true` 且 **releases 为空**；非法 → 400 `missing_bundle` 且仍无版本）；`cmd/cellhive TestTranslateWranglerCompat`（三个 flag 透传、compat 子命令转发）、`TestCmdCompatRejections`（d1/kv/r2/types/init/versions upload/view/queues purge 的结构化消息）；容器冒烟：合法/非法 `--dry-run`、`--var`（deploy 响应含 vars）、`--secrets-file`（secret list 可见）、`triggers list`/`versions list`、`d1 execute` 结构化拒绝。
- **残余**：`dry-run` 仍会上传 bundle（内容寻址、无状态副作用）；无 `versions view`/`workflows instances`（需新读端点）；无数据面 CLI（设计决定，指引 dev/binding）。

---

## ADR-149 C 类环境的本地替代验证 + 残余清单 ✅审计完成

- **背景**：目标要求"C 类环境（真实云/多主机/真实 IdP/编排）用本地替代覆盖，不可替代的如实列残余"。
- **审计结论（本地替代已覆盖）**：
  1. **对象存储条件写/条件删除** → 本地 MinIO：`make s3-test`（`TestS3BucketIntegration` 含 create/reject/CAS/reject-stale/ranged/ListPage）+ `TestDiagnoseDetectsConditionalDeleteIgnored` + `cellhive diagnose`。
  2. **多进程崩溃/接管/RPO=0** → `make rpo-test`：`RPO-ZERO: PASS (1200 keys 精确)` + restoreverify `integrity:ok`。
  3. **跨节点 RTT/流水线** → `internal/peer TestLatencyTransportInjectsRoundTripDelay`（`CELLHIVE_PEER_LATENCY` 往返 2×）。
  4. **慢/轮换/无 `exp` 的 OIDC** → `httptest` mock IdP：`TestJWTBearerRS256`、`TestJWTWithoutExpiryRejected`、`TestJWKSServesStaleDuringRefresh`。
  5. **owner 时序/分区** → `internal/owner` 确定性仿真；**供应商契约** → `TestVendorMatrixContract`。
- **残余（无环境，不可替代）**：真实云端对象存储的条件写与 `If-Match` 语义/延迟；真实第二主机 RTT、跨 AZ、多机混沌；真实 IdP；真实编排（autoscaler 仅信号）；HTTPS 证书/通配符（运维侧）。
- **落地**：`docs/testing.md` 新增"本地替代（已覆盖）/残余（未覆盖）"两张表并附命令证据；`docs/known-issues.md` 保持同一残余口径。

---

## ADR-150 根密钥来源：env + 文件（KMS 接缝）+ mTLS 取舍 ✅实现（KMS 云侧不做）

- **背景**：B10 要求"根密钥 KMS 抽象（至少 env + 文件两种 provider，可选云 KMS 占位）；评估并实现或明确记录 mTLS/内部 CA 取舍"。
- **决策**：
  1. **文件 provider**：`CELLHIVE_ROOT_KEY_FILE`（Docker/K8s secret 挂载；读取后 trim）。解析顺序 `CELLHIVE_ROOT_KEY` → `CELLHIVE_ROOT_KEY_FILE` → dev（仅 `ALLOW_INSECURE_DEFAULTS`）；文件不可读/为空 → 空串 → `Validate()` 失败关闭。实现集中在 `config.LoadRootKey()`（全组件共用，ADR-137 的派生入口）。
  2. **云 KMS = 接缝、不实现**：`LoadRootKey` 即"取根密钥字节"的接缝，接入 Vault/AWS KMS/Aliyun KMS 只需在该处实现一次；无云凭据环境，记为残余。
  3. **mTLS/内部 CA：决定暂不做**（理由）：需要 CA/签发/轮换/信任分发整套 PKI（当前固定集群无 PKI），而内部角色隔离已是**独立派生 secret + 常量时间比较 + 私网隔离**；收益边际、运维面大。触发再评估的条件：跨信任域互通或合规要求密码学身份。记录在 `security.md`。
- **验证**：`internal/config TestLoadRootKeyFromFile`（文件 trim、env 优先、缺失文件失败关闭 + `Validate` 拒绝、`ALLOW_INSECURE` 兜底）；容器实测：挂载文件启动 → `/readyz` ready，且容器内 `cellhive creds internal` 与 env 方式**逐字节一致**（同一 root 派生）；缺失文件启动 → `invalid config ... CELLHIVE_ROOT_KEY is required`。
- **残余**：云 KMS provider（Vault/KMS）未接；mTLS 未做（有意）。

---

## ADR-151 scaling-and-ha 定稿：autoscaler 冷却 + 跨 AZ follower 放置 ✅实现

- **背景**：`scaling-and-ha.md` 的"待细化"（autoscaler 阈值/冷却、rebalance 批大小/节流、多 AZ 放置）一直没落地；autoscaler 每个 interval 都会给出（可能相反的）动作，rebalance 只有间隔+批大小，跨 AZ 复制没有概念。
- **决策**：
  1. **autoscaler 冷却**：`Advisor.Cooldown` ← `CELLHIVE_AUTOSCALE_COOLDOWN`（默认 5m，0=关）。动作**变化**在窗口内被抑制为 `hold`/`cooldown`，并返回 `cooldown_remaining_ms`；动作不变不受影响。阈值仍为目标 `CELLHIVE_CELLS_PER_NODE`（默认 100）、`AUTOSCALE_MIN/MAX`，压力/`shed_cells` 触发至少 +1。
  2. **rebalance 节流定稿**：间隔 `CELLHIVE_REBALANCE_INTERVAL`（默认关）+ 单轮批大小 `CELLHIVE_REBALANCE_MAX_MOVE`（默认 32，仅空闲且自有 cell）。
  3. **跨 AZ/故障域**：新增 `CELLHIVE_PLACEMENT_AZ`（本节点 AZ）→ `lease.NodeLease.AZ`（随 lease 发布）→ `selectFollowers(leases, self, selfAZ, now, max)` 偏好**不同 AZ** 的 follower（跨 AZ 在前、同 AZ 兜底、排除自己/过期/无 peer_url）。一致性模型不变（仍是 follower fsync + quorum 1）。
- **验证**：`internal/autoscaler TestAdvisorCooldown`（首次 scale-up；窗口内反向信号 → `hold/cooldown` + 剩余时间；窗口后允许 scale-down；Cooldown=0 保持旧行为）；`internal/server TestSelectFollowersPrefersOtherAZ`（跨 AZ 优先、无 AZ 配置时按序、仅同 AZ 兜底）；`internal/lease` 现有测试通过（新增字段 omitempty）。
- **残余**：真实多 AZ 拓扑/网络延迟未见（C 类环境）；autoscaler 仍只产信号（外部编排）。

---

## ADR-152 timers-and-dispatch 定稿：批/重试/DLQ 默认参数 + waker 退避 + timer cell 策略 ✅实现

- **背景**：`timers-and-dispatch.md` 的"待细化"（批处理/重试/DLQ 默认参数、timer cell resident/pinned、waker 退避）未落地；queue/timer/waker 的批大小与 fired TTL 有硬编码默认（timer/waker 256、24h），waker 出错后固定间隔重试（无退避）。
- **决策**：
  1. **Queue**：`CELLHIVE_QUEUE_BATCH`/`CELLHIVE_QUEUE_LEASE`（0=store 默认）、`CELLHIVE_QUEUE_RETRY_DELAY`（默认 30s）；重试上限与 DLQ 仍由 per-consumer 配置（ADR-072/112）决定；语义 at-least-once、owner 独占消费、每次变更走捕获证明（ADR-119，不变）。
  2. **Timer**：`CELLHIVE_TIMER_BATCH`（默认 256）、`CELLHIVE_TIMER_FIRED_TTL`（默认 24h）。
  3. **Waker**：`CELLHIVE_WAKER_BATCH`（256）、`CELLHIVE_WAKER_FIRED_TTL`（24h）、**`CELLHIVE_WAKER_BACKOFF_MAX`（默认 1m）**：连续错误时延时 `interval·2^fails` 封顶；成功复位；空闲不退避。
  4. **timer cell 策略（决定）**：**不 pinning**，timer cell 与其它 cell 同为可驱逐（`MAX_OPEN_CELLS`/`CELL_IDLE`/盘预算统一管理）；正确性不依赖驻留（权威在 cell + 桶 `wake/` 索引，waker 按索引定位、按需重开）。
- **验证**：`internal/waker TestBackoffDelay`（1→2×→4×→封顶、max≤base 关闭、base=0 回退 5s）；`internal/config TestDispatchDefaults`（timer/queue/waker 默认值 + 覆盖生效）；现有 queue/timer/waker/`internal/dispatch` 测试保持全绿。
- **残余**：无 timer 专用配额/驻留（有意）；waker 退避为进程内状态（重启复位）。

---

## ADR-153 兼容矩阵收口：flag 精确列表 + 框架验收 + D1 sessions 初始边界 ✅部分取代

- **背景**：`compatibility-matrix.md` 的"待细化"（`compatibility_flags` 精确列表、框架适配逐项验收）与 D1 "无 sessions/bookmark" 都只是口头结论；探索框架验收时发现**真 bug**：平台 bundler 从不把 `cloudflare:*`/`node:*` 标为 external，凡是 import `cloudflare:workers` 的框架预构建产物（OpenNext 等）在 `deploy --config` 时**打包失败**。
- **决策/修复**：
  1. **bundler 修复**：`Build` 默认 `--external:cloudflare:*`，`NodeJSCompat` 时再加 `--external:node:*`（workerd 运行时提供；否则 esbuild unresolved import 直接失败）。回归测试 `TestBuildExternalizesPlatformModules`（含 node:* 在无 nodejs_compat 时必须失败关闭）。
  2. **flag 列表与 pin 绑定（由 ADR-186 升级）**：`internal/workerdcompat/manifest.json` 从固定上游 revision 生成；Go 与 Bun 消费同一清单，`TestKnownFlagsMatchDevCLI`/`TestPinPairsWithCompatibilityDate` 把 pin `1.20260916.1`、上限 `2026-09-23` 和生成产物绑成一个决定。
  3. **框架验收**：`internal/wrangler TestFrameworkPrebuiltLayouts`（OpenNext/SvelteKit/Astro 三种预构建布局：配置映射 + 平台打包；esbuild 缺失则 skip）。
  4. **D1 sessions/bookmarks 初始边界**：原始实现曾让 `bindings.js` 的 `D1Database.session()`/`withSession()` 显式拒绝，因为 CellHive 没有 read replica。该边界已由后续兼容收口取代：现在提供 `withSession()`/`session()`/`getBookmark()` 的 API 形状，bookmark 使用强一致 cell txid；不伪造 Cloudflare read-replica/region 路由。
- **验证**：新增 4 个测试（bundler 外置、flag 镜像、pin 配对、三框架验收）+ 既有 e2e 的 sessions 断言；`go test ./...` 50 包全绿。
- **残余**：框架验收是"预构建产物路径 + 打包"级别（不跑真实框架构建工具链/SSR 运行时；三框架的产物形状以文档/适配器约定为准）。
- **兼容收口（2026-10-15）**：D1 `run()` 返回 `results: []`，`exec().count` 统计 SQL 语句数，`first(column)` 缺列抛 `D1_ERROR`；新增 txid bookmark session API、脱敏 SQLite `dump()`（32MiB 上限），批量查询补读行统计。完整 replica/region meta 仍不模拟。

---

## ADR-154 全服务 e2e 暴露的 dispatch 缺陷修复（timer namespace / event.cron / DISPATCH_URL / MessageBatch） ✅实现

- **背景**：跑"完整服务部署后的 e2e"（compose `--profile rpo0`，真实 fetch+KV+DO+queue+cron）时暴露 4 个真缺陷：
  1. **timer/cron 派发永远 400**：`internal/dispatch.HTTPDispatcher` 的 body 不含 `namespace`，而 user-runtime `/v1/timers/dispatch` 明确要求 → `kind=cron` 每秒重试并刷 WARN，**scheduled()/cron 从不执行**。
  2. **部署产物没设 `CELLHIVE_DISPATCH_URL`**：compose/k8s/Helm 都没配 → `dispatch.NewHTTP("")`/`queue.NewHTTP("")` 返回 nil → queue/timer/cron/waker 循环**静默不启动**（队列消息永远躺平）。
  3. **`event.cron` 为空**：`timer.Timer` 不携带表达式 → scheduled() 拿不到 `event.cron`（CF 会带）。
  4. **queue 批次不是 CF 形状**：handler 收到的是裸数组（无 `.messages`/`.queue`/`.ackAll()`/`.retryAll()`）；而且 `internal.js` 在 batch 上加的隐藏属性/traceparent 在**跨 isolate 的 RPC structured clone 中被丢弃** → `.messages` 永远 undefined、queue 的 traceparent 丢失。
- **修复**：
  1. `HTTPDispatcher.Dispatch` 从 `t.Scope` 用 `cell.ParseScope` 派生 `namespace` 并放进 body；回归 `internal/dispatch TestHTTPDispatcherSendsNamespace`。
  2. compose 的 cell-agent / k8s base ConfigMap / Helm chart 均设 `CELLHIVE_DISPATCH_URL=http://user-runtime:8088`；`configuration.md` 说明"空则派发循环不启动"。
  3. `timer.Timer` 增（非持久化的）`Cron`；cronEnricher 按 `(ns,worker)` 找到表达式（单条直接用；多条按 slot 重新 `cron.Parse().Matches` 选中的那条）；dispatcher body 带 `cron` → `scheduled(event)` 的 `event.cron` 正确。
  4. **MessageBatch 在租户侧 wrapper 构造**（`queue-wrapper.js`）：批次保持数组形状（`length`/索引，不破坏既有运行时）并补 `.messages`（自引用）、`.queue`、`.ackAll()`（成功即 ack，no-op）、`.retryAll()`（标记后抛 `retry_all`，runner 见 5xx 整批重投）；`internal.js` 只跨 RPC 传可克隆的 `{messages, queue, traceparent}`（修掉 queue traceparent 被 clone 丢弃的问题）。
- **验证（真实全栈 e2e，compose rpo0）**：`fetch /` → `{"kv":"v1","do":"count:1","worker":"web"}`；`/send`×2 → consumer 收到 **一个 2 条消息的批次**（`queue_last={"handled":2,"total":1}`，`queue_count=1` 无重试）；cron → `cron_count=1`、`cron_last="* * * * *"`（分钟边界）；门 facets `Counter/c1`；桶内 `cells/acme/{__kv__/main,__queue__/JOBS,__timer__/do}` + `cells/workerd/...` DO 段；cell-agent **0 条 dispatch failed**（修复前每秒刷 400）。回归：`internal/dispatch TestHTTPDispatcherSendsNamespace`、`internal/userruntime TestUserRuntimeDispatchInjectsBindings`（新增断言 CF MessageBatch 形状 `true:true:1:string:function:function`）。
- **残余**：`delayed()`/队列延迟与 per-message `ack()`/`retry()`（当前只有整批 ack/retry）未做，记录为后续项。

---

## ADR-155 Queue：per-message ack()/retry({delaySeconds}) + 延迟生产 + body 类型化 ✅实现

- **背景**：ADR-154 补齐了 MessageBatch 形状，但仍是**整批** ack/retry（消费端没有 per-message `ack()`/`retry()`，`retryAll` 只能靠 5xx），且 `message.body` 只按 base64 解成**字符串**（JSON 不解析），与 CF 不一致。
- **决策/实现**：
  1. **每消息结果回传**：`internal.js` 的 dispatch 响应带 `ack: [ids]` 与 `retry: [{id, delay_seconds}]`；`queue-wrapper.js` 在租户侧给每条消息装 `ack()`/`retry({delaySeconds})`、给批次装 `ackAll()`/`retryAll({delaySeconds})`——未显式处理的在成功返回时**隐式 ack**（CF 语义）。
  2. **Runner 应用结果**：新增 `queue.DispatchResult{ Ack, Retry[]{ID,DelaySeconds} }` 与可选接口 `DetailedDispatcher`（HTTP dispatcher 实现 `DispatchDetailed`）；runner 优先用详细结果：先按 `retry`（带 delay）重投、超 `max_retries` 进 DLQ，其余 ack；非详细 dispatcher 走原整批语义（向后兼容）。
  3. **延迟生产**：`env.QUEUE.send(body, {delaySeconds})` 之前已通（`Store.Send` 的 `visible_at_ms` + Claim 过滤），本次用真实栈验证并补 store 单测。
  4. **body 类型化**：`decodeBody(b64, contentType)` —— `application/json`/`+json` 解析为对象，`text/*` 为字符串，其它为字节数组（CF 近似；不做 ReadableStream）。
- **验证（真实全栈 e2e，compose rpo0）**：`message.ack()` → acked=1；`message.retry({delaySeconds:5})` → `retried=1`，t+2/4/6 均未 ack、**t+8s** 以 `attempts=2` 重新投递并 ack；`send(body,{delaySeconds:6})` → 响应回显 `delay:6`，t+0/2/4/6 均未消费、**t+8s** 以 `attempts=1` 消费；cell-agent 0 dispatch 失败。单测：`internal/queue TestSendDelayVisibility`（延迟不可见→到期可见）、`TestRunnerPerMessageAckRetry`（显式 ack + 显式 retry + 其余隐式 ack）、`TestRunnerRetryDelay`（60s 延迟内不可见、过后可见）、`TestRunnerRetryExhaustedGoesToDLQ`（超 max_retries 进 DLQ）；JS e2e `TestUserRuntimeDispatchInjectsBindings` 断言 `ack`/`retry` 与 `delay_seconds`，并断言批次里 `typeof batch[0].ack === "function"`。
- **残余**：非 JSON/text 的 `message.body` 是字节数组（非 ReadableStream）；无 per-message `ackAll` 之外的 `message.attempts` 之外的 CF 字段（`timestamp` 已给）。

## ADR-156 vwork 运维接口：资源吊销 + 队列 status/死信重放 + 就绪与排空探针 ✅实现

- **背景**：vwork（外部编排器）需要三个平台能力，均为**运维动作**（不是租户数据面）：①**吊销**某个 app 的 KV/Queue 等资源（关停），此前只有 `resource create`，没有删除；②队列**积压/死信可见 + 死信重放**，此前只能靠 `queue.OwnerGate` 消费日志；③滚动更新时把实例从 LB 摘除并可主动**排空**，此前只有 TCP/`/healthz` 探针（进程活着但拿不到投影或 body 里还有正在处理的请求也会被判 ready）。
- **决策/实现**：
  1. **R1 资源吊销**：`control.Store.DeleteResource(ns,kind,name,actor)` 幂等；**不删数据 cell**（KV/Queue/DO 的 cell 保留，吊销后再访问拿到 `binding_not_registered`，Queue 消费者因 `ResourcesByKind` 不再列出而停止）。为让吊销**立即生效**（版本元数据不可变但其中仍写着该 binding），引入 `revoked_resources` **墓碑表**，`Control.Binding()` **先查墓碑**（命中即 fail closed，不再回退版本声明），并删掉派生的 `bindings` 行；**重新 `resource create` 清墓碑**。`ResourceReferencedBy` 报告仍在声明该 binding 的 worker。端点 `DELETE /v1/control/resource?namespace=&kind=&name=[&force=1]`：被引用且无 `force` → 409 `resource_in_use` + `referenced_by`；不存在 → 404 `resource_not_found`；成功 → `{"deleted":true,"forced":<bool>}` + 审计 `resource.delete` + `invalidateBindings`。CLI `cellhive resource delete <ns> <kind> <name> [--force]`。
  2. **R4 队列 status + 死信重放**：`queue.Store.Status`（`depth`/`visible`/`leased` 计数，**不 List body**）；`GET /v1/control/queue/status?namespace=&queue=` 返回 `{depth,visible,leased,dead_letter_queue,dead_letter_depth,dead_letter_visible}`（`forwardRead` 到 owner）；`POST /v1/control/queue/replay-dlq?namespace=&queue=&limit=` 在 DLQ owner 上 claim、重投进**主队列**（本地写走 `capturedWrite` 保 RPO=0；远端用 `scopedtoken.Mint` 的 queue scope token POST owner `/v1/queue/send`）、成功后再 ack DLQ；无消费者声明 DLQ → 400 `no_dead_letter_queue`。CLI `cellhive queue status|replay-dlq`。
  3. **R3 就绪/排空探针**：`user-runtime`（loader.js）新增 `GET /ready`（免鉴权）：`draining` → 503；否则**先按需刷新一次投影**（探针没有租户流量也会到，不能等请求路径的轮询）——刷新失败且从未成功过 → 503 `cell_unreachable`；成功过但投影超过 `READY_STALE_MS=30000` → 503 `cell_unreachable`；否则 200 `{ready:true,projection_age_ms,cell:"ok"}`（空投影也是 ready）。`POST /drain`（常量时间比较 `x-cellhive-internal-token` 与 loader 的 `CELL_TOKEN`；不匹配 401）置 `draining=true`；`cmd/user-runtime` 在 SIGTERM 时 **POST 本地 `/drain` → 宽限 3s → 停止 workerd**（滚动更新先摘 LB 再退）。`do-runtime`（host.js）新增 `GET /ready`：`draining`（`POST /v1/do/drain` 后）或 cell-agent `/readyz` 不可达 → 503 `cell_unreachable`。compose/k8s/Helm 的 user-runtime、do-runtime 探针从 `tcpSocket` 改为 `httpGet /ready`（liveness 用 `/healthz`）。
- **验证**：`internal/control TestResourceRevoke`（引用报告/幂等/墓碑立即生效/重新登记解禁）、`internal/server TestResourceDeleteEndpoint`（409→`force=1` 200→列表消失→吊销后 deploy 声明该 binding 被 `binding_unregistered` 拒绝→404→审计含 `resource.delete`）、`internal/queue TestStatusCounts`（延迟不可见/租约）与 `internal/server TestQueueStatusAndReplayDLQ`（DLQ 深度→`replayed:2`→主队列 depth 2/DLQ 0→无 DLQ 400）、`internal/userruntime TestUserRuntimePublicLoaderBuildsBindingFacades`（真 workerd：`/ready` 200 + 错 token 401 + drain 后 503 `draining`）、`internal/doruntime TestDoRuntimeReadyAndDrainProbe`（真 workerd：`/ready` 200、错 token 401、drain 后 503 `draining`）。`make compose-config`/`make k8s-render`/`make helm-lint` 通过。
- **残余**：`replay-dlq` 为**至少一次**（主队列入队成功后若 DLQ ack 失败会重复重放）；重放要求该队列已被 producer binding 登记（才能签 scope token）且消费者声明了 `dead_letter_queue`；吊销**不删**数据 cell（DO 存储/队列消息仍在，按 vwork 语义"关停"而非"销毁"）；`do-runtime` 非 gated 模式自身 SIGTERM 不 drain（gated 由 do-supervisor 接管，见 ADR-140），仅靠 readiness 摘除 + 租约过期；`/ready` 对 **props-bound facades 的租户侧**不适用（它只描述入口/DO 宿主）。

## ADR-157 资源管理下放到各功能域 + 每域 stats（metadata-only）+ 旧路径别名 ✅实现

- **背景**：ADR-156 把资源吊销和队列运维挂在 `/v1/control/*` 下，stats 也只有队列有。运维面与数据面分离不清晰：一个资源（KV/D1/Queue/R2/Workflow/Hyperdrive）的登记、列表、吊销、统计本应属于它自己的功能域；同时"能快速拿到的统计"需要一套统一、诚实的取数口径（SQLite 没有行数元数据，见下）。
- **决策/实现**：
  1. **每域资源登记**：`POST|GET|DELETE /v1/<kind>/resources`（kind=`kv|d1|queue|r2|workflow|hyperdrive`）。kind 由**路径**固定，body 里的冲突 kind → 400；`scope` 缺省由服务端补 `<ns>/__<kind>__/<name>`（与 CLI 默认一致）。撤销语义与 ADR-156 完全一致（墓碑 fail-closed、数据 cell 保留、被引用 409 `resource_in_use`+`referenced_by`、`force=1`、审计 `resource.delete`）。队列死信重放随域走：`POST /v1/queue/dead-letters/replay`。旧 `/v1/control/resource`(POST/DELETE)、`/v1/control/resources`、`/v1/control/queue/status`、`/v1/control/queue/replay-dlq` **保留为别名**（同 handler），并在 admin 与 internal 两个监听上注册（CLI 走 admin）。
  2. **每域 stats**：`GET /v1/<kind>/stats`（`kv|d1|queue|r2|workflow|hyperdrive|do`），**全部只读、只读元数据**（PRAGMA / stat / schema / 有界列表），不解码行内容：
     - 通用 `cellstore.Cell.DiskStats`：`page_size`、`page_count`、`size_bytes`(=page_size×page_count)、`freelist_pages/bytes`、`main_bytes`、`wal_bytes`、`total_bytes`、`journal_mode`。WAL **必须单列**：cellstore 关掉了 autocheckpoint（`wal_autocheckpoint(0)`），`page_count` 会低估逻辑大小。
     - **KV**：`expires_indexed`、`expired`、`next_expiry_ms`（走 `kv_expires` 部分索引）、`rows_estimate`（dbstat 叶页 `ncell` 之和，>20000 页跳过并给 `estimate_note`）；`?exact=1` 才给 `keys`=`count(*)`（走最小索引，仍是 O(keys)）。
     - **D1**：`tables`/`table_names`/`indexes`/`auto_indexes`/`schema_version`/`user_version`/`sqlite_version`；`?tables=1` 追加每表 `pages`/`payload_bytes`/`rows_estimate`（dbstat，超阈值 `note=table_stats_skipped_too_large`）。这些只读 PRAGMA 由平台**直连 cell** 读，不经 `handleD1Query` 的"PRAGMA 可能写"判定，因此不需要改 `d1.IsReadOnly` 白名单。
     - **Queue**：`depth`/`visible`/`leased` + `oldest_visible_ms`（`messages_visible` 索引，滞后指标）+ `max_attempts` + `dead_letter_*` + `disk`。
     - **R2**：有界 List（`limit` 默认 1000、上限 10000）+ `truncated`/`cursor`/`listing_ms` + `multipart_uploads`/`multipart_parts`（`r2/.mpu/<ns>/<bucket>/` 暂存区）。R2 对象直接放桶、无本地索引，所以这是**诊断性近似**（文档标注）。
     - **Workflow**：`disk` + `instances_estimate`（dbstat）；`?exact=1` 给 `instances` + `by_status`。
     - **Hyperdrive**：`registered`/`has_config`，**绝不返回**信封加密的 origin URL。
     - **DO**：对象索引聚合（`indexed_objects`/`classes`/`workers`/`available`/`note`）；索引关闭时 `available:false`（不谎报）。
     - 读路径：由控制面资源行解析 scope（`cell.ParseScope`）→ `forwardRead` 到 owner；`requireControl` + `authorizeNS`；被吊销（墓碑）或不存在 → 404 `resource_not_found`。
  3. **KV 过期索引修复**：`kv_expires` 部分索引此前只在"旧表缺 `expires_ms`"的迁移分支创建 → **新库永远没有索引**，`NextExpiry`/`DeleteExpired`（TTL 清道夫，热路径）整表扫且 `DeleteExpired` 扫两遍。现在 `ensureKVExpires` 在 ALTER 之后**无条件 ensure** 索引（索引不能放进 schema 语句：旧表在 ALTER 前没有该列）。
  4. **`/metrics` 补齐**：新增 `cellhive_bucket_ops_total{op}`（put/get/list/conditional_create/cas/delete）、`cellhive_list_calls_total`（热路径禁 List 的回归哨兵）、`cellhive_owned_cells`（`owner.Manager.OwnedScopes()`）、`cellhive_resident_cells`（=cellstore open cells）。`docs/observability.md` 按代码对齐，未实现的指标明确标注"计划中"。
  5. **CLI**：`cellhive kv namespace create|list|delete|stats`、`d1 create|list|delete|info`、`r2 bucket create|list|delete|stats`、`queue create|list|delete|stats`（保留 `queue status|replay-dlq`、`queues list`）、`workflows create|list|delete|stats`（复数=定义登记，`workflow`=实例 API）、`hyperdrive create|list|delete|stats`；`cellhive resource *` 保留为通用入口（兼容脚本/vwork）；数据面子命令（`kv key get`、`d1 execute`、`r2 object put`）仍结构化拒绝。
- **验证**：`internal/cellstore TestDiskStatsAndKVStats`（page/file 字段、**新库必须有 kv_expires 索引**、expired/next、dbstat 估计、`?exact` 语义、prefix 作用域）与 `TestKVExpiryIndexUsed`（`EXPLAIN QUERY PLAN` 必须命中 `kv_expires`）；`internal/d1 TestD1Stats`/`TestD1StatsLargeCellSkipsDetail`（表清单排除 cellstore 内部表、dbstat 明细、超阈值跳过）；`internal/queue TestStatusCounts`（lag 字段 + disk）；`internal/r2 TestStatsBoundedListing`（总量/前缀/`truncated`+cursor/multipart 计数/暂存区对 List 不可见）；`internal/workflow TestStats`；`internal/server TestPerKindResourceEndpoints`（每域 CRUD、scope 缺省、body/path kind 冲突 400、409+force、**与 `/v1/control/resource*` 别名等价**）、`TestPerKindStats`（七种 stats 真数据 + 旧 `/v1/control/queue/status` 保持扁平）、`TestStatsFailClosedAndScoped`（未知/已吊销 404、JWT 跨 ns 403）、`TestMetricsBucketAndCellGauges`；`cmd/cellhive` e2e 追加每域 CLI（create/list/stats/delete）。门禁 `bash scripts/ci.sh` 13/13、`go test ./...` 50 包。
- **残余**：R2 stats 是**有界 List 近似**（`truncated`/`cursor`，大桶不精确）；KV/Workflow 的 `rows_estimate`/`instances_estimate` 是 dbstat 估计（非精确）；D1 每表行数同样是估计；`?exact=1` 的 `count(*)` 在大库上代价是 O(rows)（文档标注，接口显式区分 `exact`）；DO stats 依赖对象索引开启（ADR-109），workflow 的 `by_status` 依赖 `?exact=1`（未加 `instances(status)` 索引，避免写放大）；`do-runtime` 的 per-class 实时统计仍走 `/v1/internal/do/objects`。

## ADR-158 Vectorize 绑定：注册资源 + cell 内 float32 存储 + Go 精确 KNN ✅实现

- **背景**：用户要求支持 Cloudflare Vectorize。此前 ADR-014/ADR-065 把 `vectorize` 列入"平台拒绝"（Miniflare 认识面 > 平台）。**SQLite 本身没有向量类型/ANN 索引**：核心只有 FTS5（全文/BM25，本构建已启用），向量检索靠 C 扩展（`sqlite-vec`/`sqlite-vss`），而 `modernc.org/sqlite` 是纯 Go 转译、**无法加载 C 扩展**；workerd 的 capnp 配置里也**没有 vectorize 绑定类型**（`grep vectorize workerd.capnp` = 0）。因此走本平台既有的 facade 路线，并把检索做成**精确 KNN**（诚实：不假装近似）。
- **决策/实现**：
  1. **索引 = 注册资源 + 不可变配置**：新 kind `vectorize`（`resource create <ns> vectorize <index> --dimensions 768 --metric cosine [--description ...]` 或 `cellhive vectorize create`），配置 `{dimensions, metric, description}` 以既有**信封加密 config** 存控制面（`CreateResourceWithConfig`；ADR-129 同路径）；`Binding()` 的登记即授权/墓碑语义不变。`dimensions` 1..1536、`metric ∈ {cosine, euclidean, dot-product}`，创建时校验、之后不可变。
  2. **存储**：索引 cell `<ns>/__vectorize__/<index>`，表 `vectors(id TEXT PK, ns TEXT, vec BLOB, norm REAL, metadata TEXT, created_ms, updated_ms)` + `meta`（`last_mutation`/`last_mutation_ms`/`created_ms`）+ `metadata_indexes(property, type)`。`vec` 是 **little-endian float32**（cosine 索引存**已归一化**向量 + 原始 L2 `norm`，`returnValues` 时乘回，省掉每行归一化）。写入走 `Cell.Tx`（RPO=0 捕获），批量 ≤1000/请求，每索引默认上限 **100k 向量**（`index_full`）。
  3. **检索**：Go 精确 KNN（`internal/vectorize`）。score 语义与 CF 一致：**cosine = 余弦相似度**（越大越近）、**euclidean = 距离**（越小越近，文档实测 0.46 即"距离"）、**dot-product = 内积**（越大越近）。`topK` 默认 5，无 payload ≤100 / 带 `returnValues` 或 `returnMetadata!="none"` ≤50（CF 同限）。`filter` 支持 `$eq/$ne/$in/$nin/$lt/$lte/$gt/$gte` + 隐式 `$eq` + 点号嵌套路径 + 多键隐式 AND + 字符串范围（前缀搜索）；`namespace` 独立于 metadata（CF 语义）。**性能实测**（含 SQL 扫描）：20k×256 dims ≈ 47ms、10k×768 ≈ 53ms、5k×1536 ≈ 50ms/查询——约"每 20-30MB 向量数据 50ms"，故上限 100k 且 `stats` 暴露 `max_vectors`（见 known-issues 的延迟表）。
  4. **绑定面（CF 兼容）**：`insert/upsert/query/queryById/getByIds/deleteByIds/describe`（+ `listVectors` 扩展）。`workerd/platform/facades.js makeVectorize` 经 `CH_FACADE_SPEC` 注入 `env.<BINDING>`（`bindingStub` 对未知 kind 返回 undefined → 走 facade，ADR-090 增量迁移路径）；**env key = binding 名，资源 = `index_name`（`Binding.ID`）**，scoped token 用 index 名铸造（`loader.js`/`bindingSpecFor` 分流），校验门（`wranglercompat`）对 vectorize 用 `Binding.ID` 做登记检查。
  5. **服务端点**：租户（scoped token，internal 监听）`POST /v1/vectorize/{insert,upsert,query,get,delete}`、`GET /v1/vectorize/{describe,list}`；运维（control auth，两个监听）`GET /v1/vectorize/stats`（ADR-157 通用 stats 面）、`GET/POST/DELETE /v1/vectorize/metadata-index(es)`；资源 CRUD 走 ADR-157 的 `/v1/vectorize/resources`（新增 body `config`，仅 vectorize 合法）。
  6. **CLI**：`cellhive vectorize create|list|delete|info|stats|insert|upsert|query|get-vectors|delete-vectors|list-vectors|create-metadata-index|list-metadata-index|delete-metadata-index`；数据面命令用**根密钥派生 scope secret 现场铸造 scoped token** 调 internal 监听（operator 面走 admin）。`wrangler vectorize <cmd>` 前缀透传；wrangler.jsonc `vectorize[{binding,index_name}]` 映射为 `Binding{Type:"vectorize",Name:binding,ID:index_name}`。
  7. **dev**：Miniflare **只解析** `vectorize` 绑定（workerd 无该服务），所以 `cellhive dev` 遇到 vectorize 时**明确报错退出**（`DEV_UNSUPPORTED_BINDINGS`），不再假装可用；平台校验侧不再拒绝。
- **验证**：容器 smoke（真栈 `cellhive vectorize create/insert/query/info/stats/create-metadata-index/delete-vectors`）暴露并修复了两个只有真运行才出现的问题：①绑定端点误包 `s.auth`（租户 facade 只有 scoped token → 401），现与 KV/D1/R2/Queue 一致**只做 scopeAuth**（写加 `admit`）；②`topK.push` 只在"窗口已满"时位移，导致部分填充时中间插入覆盖已有匹配（third match 的 id 为空），现改为**两种情况都位移**并有 `TestTopKWindowOrdering` 锁定。`internal/vectorize`（store 单测：insert-only 不覆盖/upsert 覆盖、cosine/euclidean/dot 三种 score 与排序、namespace、9 种 filter 操作与嵌套/AND、维度与 metadata 上限、`topK` 夹取、metadata index 目录与上限、`describe`/`list`/`stats`、`queryById`）+ `BenchmarkQueryExactScan`（延迟表）；`TestTopKWindowOrdering`（top-K 窗口在**部分填充时的中间插入必须位移**，且不得留空槽——这条是**容器 smoke 抓到的真 bug**：原实现只在窗口满时位移，导致第 3 条匹配 id 为空/覆盖已有匹配）与 `internal/server TestVectorizeEndpoints`（无 config 拒绝→创建→stats→insert/query/filter/queryById/get/list/describe/维度错误/delete→metadata index CRUD→吊销后 403 `binding_not_registered`→跨 ns scoped token 403；**绑定面只带 scoped token、不带 internal token**，与 KV/D1 一致；写入走 `forwardOrClaim`、读取走 `forwardRead`）；`internal/userruntime TestUserRuntimeVectorizeBinding`（**真 workerd**：facade 全方法往返、`ns=acme&index=docs` 寻址、JS 铸造的 scoped token 可被 Go 验证、响应映射与 CF 形状一致）；`internal/wranglercompat TestVendorMatrixContract`（vectorize 进支持矩阵 + 用 `index_name` 做登记检查）；CLI `cli/test/bindings-parity.test.ts`（dev 必须拒绝 vectorize，且不再是平台拒绝项）。
- **残余**：**精确 KNN = O(vectors×dims)**（无 ANN/HNSW；`docs/known-issues.md` 有实测延迟表与建议规模）；metadata index **不强制**（CF 要求先建，否则过滤报错——我们允许直接过滤完整 metadata，属超集，但 indexed string 的 64B 截断语义未模拟）；cosine 索引的 `returnValues` 是 float32 归一化后乘 `norm` 的回构值（与 CF 一样非精确 float）；`describe` 不返回 CF 的 `processedUpToDatetime` 之外的内部字段；dev 无本地实现；批量上限 1000（CF HTTP 5000，Workers 1000 一致）；**不变更 ADR-001/014 的其余拒绝项**。

## ADR-159 SQLite 换成 CGo + vec1 ANN（向量检索落地）✅实现

- **背景**：ADR-158 用 Go 精确 KNN（O(n·dims)，20k×256 ≈ 48ms/查询）。用户要求"换成 C 的库"以拿到真正的索引。实测确认：①C 版 SQLite（`mattn/go-sqlite3`，内置 SQLite **3.53.4**）可运行时加载 `.so` 扩展，也可把扩展源码静态编入；②SQLite 官方现在自带 **`vec1`** ANN 扩展（IVFADC + OPQ，AVX2/NEON，L2/cosine，单文件 C，public domain，https://sqlite.org/vec1）；③纯 Go 的 `ncruces/go-sqlite3` 也内置 vec1（无 SIMD）——本 ADR 选 **CGo + 静态 vec1**（用户选择 B：极限延迟）。
- **决策/实现**：
  1. **驱动切换**：`internal/cellstore` 从 `modernc.org/sqlite` 换成 **`mattn/go-sqlite3`**，驱动名与逐连接 pragma 集中在 `internal/cellstore/driver.go`（`DriverName="cellhive-sqlite"`、`Open()`、ConnectHook 设 `wal_autocheckpoint=0/synchronous=NORMAL/foreign_keys=1/busy_timeout=5000`）。三者都是 SQLite 3.53.4 → **cell 文件与 WAL 帧格式不变**，`internal/wal` 捕获、快照/LTX、恢复链路无需改动（`TestS3ReplicationRestoreChain`、rpo-test 全过）。
  2. **构建标签**：mattn 的可选特性用 tag 打开，与旧 modernc 能力对齐：`sqlite_fts5 sqlite_dbstat sqlite_math_functions sqlite_column_metadata sqlite_preupdate_hook`。Makefile/`scripts/ci.sh`/Dockerfile 统一传递（`TAGS`/`SQLITE_TAGS`），并有 `internal/cellstore/require_tags.go` 的 `#error` 守卫：漏加 tag 直接编译失败并提示命令。
  3. **vec1 静态注册**：`internal/vectorize/vec1/` vendored `vec1.c`(v0.7)+官方 `sqlite3.h`/`sqlite3ext.h`；`vec1_static.c` 以 `-DSQLITE_CORE` 编入并用 `sqlite3_auto_extension` 注册 → 无需 `.so` 文件，所有连接（含 D1 租户 cell）都能 `CREATE VIRTUAL TABLE ... USING vec1`。x86-64 用 `-march=x86-64-v3`（AVX2+FMA），arm64 用 NEON 默认；`-tags cellhive_vec1_portable` 回退到标量构建。
  4. **存储/检索**：索引 cell 内 `vectors(id, rid, ns, metadata, raw, ...)`（**真源**，raw = float32）+ `vec USING vec1(embedding, ns)` 派生索引 + `meta`(dims/metric/next_rid/ann_*/index_rev) + `metadata_indexes`。写：`vectors` + vtab 同一事务（RPO=0 捕获不变）；**upsert = 删除 vtab 行 + 重插**（vec1 v0.7 对 rowid-targeted UPDATE 会段错误，实测）。查询：`SELECT rowid, distance FROM vec(?, '{"K":..,"nprobe":..}')`，namespace 作为 vec1 metadata 列**下推**，其余 metadata 过滤在后置过滤并按 4× 过采样；score 语义保持 CF（cosine → `1 - distance`；euclidean → `sqrt(distance)`，vec1 的 l2 是平方距离）。
  5. **ANN 生命周期（算子动作）**：`POST /v1/vectorize/rebuild`（`vec1_train`（`nthread=min(NumCPU,16)`）+ `rebuild`，参数 nbucket/quantizer/codesize/nprobe 存入 meta）与 `DELETE /v1/vectorize/ann`（丢弃模型、重建 flat）；CLI `cellhive vectorize rebuild|drop-ann`；`describe/stats` 返回 `ann{...}`。默认（未建模型）是 **flat 精确扫描**，已比 Go KNN 快约 8×；建 ANN 后再快一个量级（见下）。
  6. **兼容性收口**：`dot-product` 指标被显式拒绝（`vectorize_bad_config`，vec1 只支持 l2/cos，记入 compatibility-matrix/known-issues）；`ParseConfig` 校验 1..1536 维；旧的 100k 向量上限移除（vec1 支持百万级，ANN 为次线性）。ADR-158 的 **API/端点/CLI 形状全部保留**（store 内部替换），迁移旧 ADR-158 cell 自动完成（`migrateLegacy`：vec/norm → raw + rid + vtab）。
  7. **性能（本机 EPYC，20k×256，K=10，含我们的 store 开销）**：旧 Go KNN ≈ 48ms；vec1 flat（精确，AVX2）≈ **6.3ms**；vec1 ANN（nbucket=64、OPQ codesize=32、nprobe=0.05）≈ **0.22ms**（≈210×）。官方公开数据集（1M×128d，AVX2，16 线程）recall@10 ≈ 0.92 @ 1954–3180 QPS。
- **验证**：`internal/vectorize`（store 单测全部改为 vec1 后端：insert-only/upsert 替换、cosine/euclidean score 映射、namespace 下推、9 种 metadata 过滤 + 点路径/隐式 AND、维度/ID/metadata 上限、dot-product 拒绝、config 不可变、metadata index 目录、describe/list/stats、`BuildANN`/`DropANN` 后查询仍正确；`TestVec1ExtensionRegistered` 断言无 `.so` 也能 `vec1_info()`/建 vtab；`BenchmarkQueryVec1` 记录 flat 延迟）；`internal/server TestVectorizeEndpoints`（API 兼容未变）+ `TestVectorizeANNEndpoints`（rebuild/stats ann/drop-ann/dot-product 400）；`internal/userruntime TestUserRuntimeVectorizeBinding`（真 workerd facade 全方法）；**LTX 复制**：`internal/vectorize TestVec1CellReplicatesThroughLTX`——把带 **ANN 模型**的 vec1 索引 cell 经 `cellcapture`（快照+delta）捕获为 LTX 段链，再用 `restore.ApplyFile` 还原到全新 cellstore，断言向量数/模型/删除/元数据一致且查询结果逐条相同、还原后可继续写；**驱动回归**：`go test ./...`（51 包）+ `scripts/ci.sh` 13/13（含 rpo-test 精确 RPO=0、S3 复制/恢复链、真实 workerd JS 测试、docker-build）。
- **残余**：dot-product 未支持；metadata 过滤为后置过滤（CF 是先过滤；过滤过狠时可能少于 topK，已 4× 过采样，记 known-issues）；vec1 无 partition key（namespace 用 metadata 列）；训练是显式算子动作（需代表性数据，OPQ 训练较慢）；`-march=x86-64-v3` 构建的二进制需要 AVX2 CPU（2013+），非 AVX2 平台用 `-tags cellhive_vec1_portable` 或 arm64；vec1 只支持 float32（不支持 int8/bit 量化类型）；D1 租户现在也能用 vec1 vtab（视为超集能力）。

## ADR-160 运行期 VFS 懒读：cell-agent 侧按页冷启动（paged restore）✅实现

- **背景**：ADR-092/055/056 的冷恢复是**整库物化**（`replica.Restore` 整读 L1 对象 + L0 尾巴 → `restore.ApplyFile` 写整文件）；ADR-159 换成 CGo（mattn）后，cell-agent 侧可以注册自定义 SQLite VFS；本次把 cell-agent 侧做成**按页加载**。
- **决策/实现**：
  1. **paged VFS（`internal/pagedvfs`）**：一个包装默认 VFS 的 `sqlite3_vfs`（名 `cellhive-paged`，用 mattn 的 `?vfs=` 选择）。主库是**按 pinned cut 尺寸的稀疏文件**；`xRead` 缺页时**同步**调用 Go（`goPagedFetch`）取该页并写入本地文件、标记 hydrated；`xWrite`/`xTruncate` 维护 hydration 位图（checkpoint 写过的页不 re-fault、truncate 的页遗忘）；fault 失败 → `SQLITE_IOERR_READ`（fail closed，不拿零页继续）。只有注册的主库被包装，WAL/SHM/journal/temp 原样转发。
  2. **页源**：`replica.PageFetcher`（ADR-056 的 L1 `index.bin` + 更新的 L0 尾巴）→ 每页一次 `Bucket.RangedGet`。cell-agent 的 hook：`LatestEpoch` → `NewPageFetcher`（无 L1 索引/未 compaction → **回退整克隆**）→ 镜像字节 < `CELLHIVE_PAGED_MIN_BYTES`（默认 256MiB）→ 回退整克隆；否则 paged open。
  3. **cellstore 集成**：`Store.Paged` hook 优先于 `Hydrate`；`Prepare` 建稀疏文件（并清掉陈旧 `-wal/-shm`）；任何路径（`Store.Cell`/`Store.Open`/`OpenAt`）打开已注册路径都会走 paged VFS（避免用默认 VFS 读到零页）；`Close` 停后台 hydrate 并 `Release` 注册（本地文件当缓存保留）。
  4. **捕获/快照协同（我们的额外约束）**：`Cell.SnapshotPages` 在 `ReadDBPages` 前强制 `pagedvfs.HydrateAll`，确保 LTX 快照不会把稀疏零页编码进去（paged cell 的本地文件只当缓存、不据此发快照）。
  5. **后台补齐**：`CELLHIVE_PAGED_HYDRATE_MBPS`（默认 16；0 = 保持稀疏、每个冷页都读桶），每节点同时只跑一个 cell 的补齐。
  6. **窗口预取（run read）**：`replica.PageFetcher.ReadRun` 把**同一 L1 对象内连续存储的相邻页**用**一次 ranged read** 取回（受 `CELLHIVE_PAGED_READAHEAD_BYTES`（默认 1MiB）解码字节预算约束）；pagedvfs 缓存该窗口，后续同窗 fault **零桶读**；`xTruncate` 回调 Go 丢弃超出新末尾的窗口页。稳定扫描因此是"每窗口一次 GET"而不是"每页一次"。
  7. **开关**：`CELLHIVE_PAGED_RESTORE`（默认 true）、`CELLHIVE_PAGED_MIN_BYTES`（默认 32MiB）、`CELLHIVE_PAGED_HYDRATE_MBPS`（默认 16）、`CELLHIVE_PAGED_READAHEAD_BYTES`（默认 1MiB）。DO 侧不变（workerd VFS，后续 FUSE）。
  8. **稀疏感知磁盘口径**：`DiskFile.AllocBytes`（`st_blocks*512`）与 `DiskFile.DiskBytes()`；`DiskUsage`/`/metrics` 与磁盘驱逐预算改用**实占**，paged cell 不再因 apparent size 误触发反压。
- **验证**：
  - `internal/pagedvfs`：`TestPagedOpenFaultsPagesOnDemand`（点读只 fault 少量页、fault 数 < 总页数；`HydrateAll` 后本地文件与源镜像**逐字节相同**）、`TestPagedWritesMarkHydrated`（写入/checkpoint 后不被旧 cut 覆盖）。
  - `internal/cellstore`：`TestPagedCellServesKVAndSnapshots`（冷 cell 经 hook 打开 → KV 点读正确且 fault < 总页；`SnapshotPages` 先 hydrate 全量；写入可用；`Close` 释放注册）。
  - `internal/compaction`：`TestPagedCellAgentEndToEnd`（**真链路**：真 cell → 桶快照 → `Compact` 出 L1 索引 → `NewPageFetcher` → 冷 cellstore 经 paged hook 打开）。实测：**点读 8 次页 fault（共 771 页）、8 次 ranged 读、整对象读 3,158 字节（镜像 3,158,016 字节）≈ 1000× 少**；随后**全表扫描也只用了 20 次 ranged 读**（窗口预取）；`SnapshotPages` hydrate 全量后正确。
  - `internal/pagedvfs TestRunPrefetchReducesBucketReads`（336 页全扫 → **6 次窗口读、0 次单页读**）、`internal/cellstore TestDiskUsageCountsAllocatedBytes`（稀疏文件按 `st_blocks` 计）与 `TestDiskEvictionUsesAllocatedBytes`。
  - 门禁 `bash scripts/ci.sh` 13/13、`make test` 51+2 包。

### 逐项能力对照与本次补齐（ADR-160 续）

| 能力 | 目标做法 | CellHive（本次后） |
|---|---|---|
| fault-in VFS、稀疏 cut 文件、hydration 位图、同步 fault、IOERR fail-closed | ✅ | ✅ 同模型（`internal/pagedvfs`） |
| 页图来源 | LTX 段页索引 | ✅ `replica.PageFetcher`（L1 `index.bin` + L0 尾巴） |
| 链小于阈值整克隆 / 大于阈值分页 | ✅ 256MiB 门槛 | ✅ `CELLHIVE_PAGED_MIN_BYTES`=256MiB |
| 后台补齐限速、每节点一个 | ✅ 16 MB/s | ✅ `CELLHIVE_PAGED_HYDRATE_MBPS`=16 |
| **b-tree 内部分支感知**：内部页登记的 child **单独取**（避免把大行表的 overflow 链一次拉爆），顺序遍历时才按 `SCAN_AHEAD` 预取后续 child | ✅（child 集合 + 预取计划 + 并发 worker） | ✅ **本次补齐**：`parseChildren`（interior index 0x02 / table 0x05，含 rightmost）→ child 集合；child fault 单页；顺序 child 时按 `scanAhead`=64 预取到**内存缓存**（`prefetchBudget`=4MiB），连续 child 合并成一次 run |
| **顺序访问才读窗口** | ✅（点读不预读，每层一次请求） | ✅ **本次补齐**：只有 `pg == windowEnd+1` 才用窗口；否则单页探测 |
| **paged 文件只是缓存**（不据此发快照；重启后重新分页） | ✅（不保留为 eviction snapshot；混合版本用 gate 保护） | ✅ **本次修 bug**：新增 `<cell>.db.paged` **标记位**（pageSize+commit）。有标记=稀疏缓存，必须经 paged VFS 打开；打开时按 cut 匹配**复用缓存并重新注册**，不匹配/无页源则**丢弃并从桶重建**；`HydrateAll`/后台补齐完成即删标记（文件变成完整镜像）。**修复前**：重启/驱逐后用 base VFS 打开稀疏文件 → 读到零页（实测 `database disk image is malformed`） |
| 批量 hydrate（按 run 而不是逐页） | ✅ | ✅ **本次补齐**：`HydrateAll`/`HydrateRate` 用 `ReadRun`（每窗口一次 ranged read） |
| 可观测性 | faults 计数 + `paged_gate` 日志 | ✅ **本次补齐**：`/metrics` 新增 `cellhive_paged_cells`/`_faults_total`/`_runs_total`/`_prefetch_hits_total`/`_hydrated_pages`/`_total_pages` |
| L1 页帧压缩（LZ4 block） | ✅（因此需要"解码字节 vs 帧字节"上限） | ✅ **本次补齐**：`WAL3` page-map v2（逐帧 LZ4，压不小则 raw）+ payload 内 12B/页位置索引；`L1/index.bin` 升级为 `CID2`（每页 off/stored/codec），paged 读取一次 ranged read 取帧并解压（实测解码 1.1 GB/s ≈ 3.6µs/页）。`WAL2`/`CIDX` 仍可解码（向后兼容） |
| 并发预取 worker（`PREFETCH_WORKERS`） | ✅（child 预取并行） | ✅ **本次补齐**：`CELLHIVE_PAGED_PREFETCH_WORKERS`（默认 4），连续 child 合成一次 run 后按 run 并行取（实测 6 个散列 child：peak=4、45.7ms，顺序约 90ms） |
| paged epoch 的链接续（marker 对象） | ✅（无整库快照时用 marker 组合） | 不需要：我们每个 epoch 首次捕获仍写**基线快照**（`AutoSnapshot`，先 `HydrateAll`）→ 恢复永远有基线，无跨 epoch 组合问题（无需 marker 组合，更简单） |

**本次实测**：`internal/pagedvfs TestFaultPolicyChildAloneAndWindow`（内部页 child 单页、顺序 child 预取命中、顺序非 child 才开窗）、`TestParseChildren`、`TestHydrateUsesRuns`（3000 行镜像批量 hydrate ≤ commit/4 次取数）、`TestRunPrefetchReducesBucketReads`（336 页全扫 = 6 窗口读 + 6 单页读）、`internal/cellstore TestPagedCellReopenAfterClose`（**回归**：重启后经标记重新注册，数据正确，不再 malformed）；真栈 smoke 两轮冷启动 + 一次"仅重启不删文件"（marker 复用）均正确，`/metrics` 显示 `cells=1 faults=71 runs=9 prefetch_hits=3 hydrated=12/77 pages`，本地文件 apparent 315,392B / 实占 48K。

- **残余**：**delta** payload（`WAL1`）仍不压缩（逐笔小段，压缩收益低）；LZ4 编码器是朴素哈希匹配（单线程 ~47 MB/s；3MB 快照约 70ms，冷路径可接受），如需更快可换更激进的匹配；paged 本地文件是缓存（`HydrateAll` 在快照前强制物化，标记位管住"缓存≠数据库"）；捕获/快照冷路径仍付一次整库 hydrate（预期）；DO 侧仍需 FUSE；无需 `paged_gate`（每 epoch 都有基线快照）。
- **与 LTX GC 的关系（压缩不改变 GC）**：GC 只依据 **manifest 引用的对象 key** 与 **txid 水位**（`l0Max[k] <= maxTx` 才删 L0），与 payload 编码无关；`index.bin`/`manifest.json` 是**同 key 覆盖写**，从不进入 GC 删除集。因此压缩（`WAL3`）与旧格式（`WAL2`）混链都能正常折叠+回收。验证：`internal/compaction TestCompactFoldsLegacyV1AndGCsCompressedL1`（**v1 WAL2 基线** + delta → 折叠出**压缩 L1** + `CID2` 索引 → 再折叠并 GC：旧 L1/已折叠 L0 被删，index/manifest 保留，`PageFetcher.Page/ReadRun` 从压缩 L1 解压读、`ApplyFile` 仍逐字节正确）、扩展现有 `TestCompactGarbageCollectsSupersededObjects`；真栈：1s 间隔连续 3 轮写入+折叠后 `ltx/e1/L1/` 只剩一个压缩快照 + `index.bin` + `manifest.json`，**L0 计数 = 0**，冷启动 paged restore 正常。副作用：`MinBytes` 阈值现在按**落盘（压缩后）字节**计（更贴近真实取数/IO 预算，符合本意）；`EncodeSnapshotParts` 的分片预算仍按 v1 每页字节估算 → 分片偏小（安全、略保守）。**有意不进一步收紧**（已接受）：分片是 CellHive 的 HTTP `maxSegmentBytes` 传输约束，LTX 无分片概念（一文件一对象，数量由 compaction level 控），精确化收益很小；见 `known-issues`。
- **性能实测（本次，EPYC）**：
  - L1 快照压缩：合成重复页 771 页 **3,161,100 → 140,398 B（4.4%）**；真栈 KV 负载 **315,764 → 86,523 B（3.7×）**（`L1/index.bin` 1,308B、manifest 160B）。
  - 冷启动点读（真链路单测）：8 次 fault/8 次 ranged read，**156,007 B（= raw 镜像的 4.9%）** + 整对象 15,494 B（旧实现整库 hydrate = 3,158,016 B，即 **~18× 更少**）；全表扫描 148 次 ranged read（压缩后帧很小）。
  - 页解码：**1,138 MB/s（3.6µs/页）**，相对一次桶 GET（~ms）可忽略。
  - child 并发预取：6 个散列 child peak=4 worker、45.7ms（顺序 ~90ms）。
  - 真栈：删本地文件后冷请求 **123ms** 返回正确数据，稀疏文件 apparent 315,392B / 实占 48K；`/metrics` `cells=1 faults=72 runs=9 prefetch_hits=3 hydrated=12/77`。
  - **RPO=0 回归**：`scripts/rpo-zero-fault.sh` PASS（1200 acked keys 精确、SIGKILL+接管+桶恢复，`integrity=ok`）。


## ADR-161 LTX 压缩运行期开关（`CELLHIVE_LTX_COMPRESSION`）✅实现

- **背景**：ADR-160 把 L1 快照 / page-map 统一升级为逐帧 LZ4 的 `WAL3`（+`CID2` 页索引），默认压缩。压缩收益在**桶字节数**与**冷启动取数**（L1 315KB→86KB、冷点读 4.9% raw），但编码要花 CPU（朴素匹配 ~47 MB/s），且有些部署更在意 CPU/确定性而非桶字节。
- **决策**：新增进程级开关 `CELLHIVE_LTX_COMPRESSION`（默认 `true` → `ltx.CompressionEnabled`）。关闭时 `ltx.EncodeWALPageMap` 走**v1（`WAL2`）固定帧、不压缩**；解码器与 `PageLocs` 两种格式始终都读，`WAL2`/`WAL3` 可混链折叠与 GC（ADR-160 已证）。开关只影响**本进程**的写出（cell-agent 设；cell-supervisor/do-supervisor 是独立进程，保持默认），契约：必须在任何写者启动前设置、不可并发改。
- **理由**：给"CPU 受限/要确定性"的部署一个逃生门；也让本次性能复核能干净地 A/B（压缩对写吞吐的真实代价）。
- **代价**：关闭后对象体积回到未压缩（L1 快照 3.2× 更大、冷启动取数增多）；不是 per-cell 粒度。
- **验证**：`internal/ltx TestPageMapCompressionDisabledWritesV1`（关闭时输出 `WAL2` magic + 固定帧布局，`PageLocs`/`DecodeWALPageMap` 往返正确）；A/B 实测：单 cell capture-ON `KV put` c=16/32/64 与双 cell c=16/32/64/128，压缩 on vs off 在**同一 box 状态**下差异 1–3%（`docs/archive/bench/ltx-compression-ab.txt`、`single-vs-dual-capture-cgo-on-repeats.txt`）→ 压缩在写热路径**无可见代价**（快照相对逐笔写很稀疏，编码不在 ack 关键路径）。
- **文档**：`docs/configuration.md`（env）、`docs/benchmarks.md`（复测 + A/B）。

## ADR-162 DO 调用支持 RPC（tagged JSON + 原生 JSRPC）✅实现

- **背景**：CellHive 的 DO 只支持 `env.NS.get(id).fetch()`，租户无法 `env.NS.get(id).method(...)`（CF 风格 DO RPC）。常见做法是"自建 RPC 信封 + facet.fetch 哨兵 + 注入基类反射调用"；CellHive 的 host 已用**原生 JSRPC**调 facet（`facet.__chAlarmState()` 等），因此 host→facet 一跳可直接 JSRPC，无需哨兵/反射。
- **决策**：
  - 客户端 `workerd/platform/facades.js`：DO 命名空间 `get`/`getByName` 返回 Proxy——未知方法名 → `rpc(id, method, args)`；保留 `fetch`；`then`/`toJSON` 返回 undefined（不做 thenable）。新增 `getByName`。
  - 传输：`POST /v1/do/invoke` 加 `kind:"rpc"` + `rpc:{method,args}`；Go（`internal/server/do_proxy.go`）用 `json.RawMessage` **字节透传**（不重编码，避免 float64 失真），`request`/`rpc` 互斥，路由体限升到 `8 MiB+256 KiB`（原 1 MiB）。
  - 服务端 `workerd/do-runtime/host.js`：`kind:"rpc"` → 方法名校验（标识符 + 禁 `fetch`/`alarm`/JS 原型内部名/`__ch*`）→ `decode(args)` → `facet[method](...args)`（**原生 JSRPC / structured clone**）→ `encode(result)` 封 `{ok:true,result}`；缺失方法 404 `do_rpc_method_not_found`、handler 异常 500 `do_rpc_error`（带 `name`/`stack`）、参数/结果非法 400/500。仍执行 `reportAlarm`+`gateSync`，RPO=0 不变。
  - 编解码 `workerd/platform/rpc-codec.js`（facade 与 host 共用）：tagged JSON 支持 `undefined`、`-0/NaN/±Infinity`、bigint、Date、RegExp、Map、Set、ArrayBuffer、TypedArray/DataView、Error（含 cause）、URL、URLSearchParams，以及**共享引用/环**（首次出现的可引用节点带 `i`，再次出现 `{t:"ref",i}`）；function/Symbol/Promise/WeakMap/WeakSet/流/RPC stub 拒绝；类实例降级普通对象（同 structured clone 可观察行为）。上限 **8 MiB**（编码后）。
  - 模块接线：`rpc-codec.js` 随 `facades.js` 进所有 tenant module map（user-runtime `loader.js`/`internal.js`×2、do-runtime facet map，以及 do-runtime config 的 `modules` 供 host.js import）；两份 capnp 加 text/`esModule` 绑定 + copy 列表。
- **理由**：补齐 CF 形状的 DO 方法调用；tagged 编解码在跨进程 JSON 约束下尽量贴近 structured clone；host→facet 用 JSRPC 因而 Map/Date/Buffer 无损。
- **代价/边界**：跨进程不能传 function/stub/`RpcTarget`/流；args 与结果各 ≤8 MiB（二进制 base64 膨胀 ~4/3）；类实例丢原型；RPC 无 tenant `Request`，故无 traceparent 透传（仅 requestId）。
- **验证**：`internal/doruntime TestDoRuntimeRPCDispatch`（真实 workerd：普通方法 JSRPC、tagged Map/Date 往返、tagged Map 参数、环、handler 错误、缺失/保留方法、不可序列化结果）、`TestDoRuntimeDurableObjectToDurableObjectRPC`（facet 内经注入 facade 调另一个 DO）；`internal/userruntime TestUserRuntimeDurableObjectRPC`（真 user-runtime：`getByName` → tagged 往返 → 结构化错误）；`internal/server TestDOProxyRPCPassthrough`（字节透传/互斥/超限）。
- **文档**：`docs/compatibility-matrix.md`、`docs/durable-objects.md`、`docs/bindings.md`、`docs/known-issues.md`、`docs/testing.md`、`docs/release-notes.md`。

## ADR-163 R2/D1 契约保真（R2Object 全字段 + put metadata + D1 last_row_id/错误形状）✅实现

- **背景**：`docs/dev-mode.md` 的契约对拍表记录了 facade/binding 相对 CF 的字段缺口：R2 `get()` 只有 `{etag,size,text/json/arrayBuffer}`、`put` 忽略 `httpMetadata/customMetadata/checksums`；D1 `run()` meta 缺 `last_row_id`；错误是平台 `{error:...}` 而非 `D1_ERROR`/`KVError`。
- **决策**：
  - **R2 对象字段**：`get()` 返回完整 `R2ObjectBody`。实现关键：workerd RPC 会**按值序列化数据字段**、把**可枚举的函数属性序列化为可调用 stub**（`RpcTarget` 只暴露方法不暴露数据——实测验证），因此正文对象用「普通对象 + 数据字段 + 可枚举正文方法」：`obj.size`/`obj.httpMetadata` 与 `await obj.text()` 同时可用，`JSON.stringify` 自动跳过函数。`bodyUsed` 为快照值（读取后不翻转）。
  - **R2 metadata sidecar**：`put(key,value,{httpMetadata,customMetadata,md5,sha256})`（md5/sha256 为 hex，写入前校验）把 metadata 存到 `r2meta/<ns>/<bucket>/<key>`（新增保留前缀，owner `r2`；同时登记 `r2/`）；`get()/head()` 读 sidecar 并回填；`delete` 一并删 sidecar。无 metadata 的 put 原为单写；现由 ADR-292 的 sidecar 版本清理取代。
  - **`head()`** 新增（`GET /v1/r2/object?head=1`，只回 R2Object JSON，不声明 object 的 `content-length`）；range 响应用 `content-range: bytes a-b/total`（total 取权威对象 Stat，并校验与读取版本一致，见 ADR-292）。
  - **`bucket.Statter`** 可选接口：S3 `HeadObject`（不传体）、FS 回退读体算 `sha256` etag；`r2.Stat` 优先用它。
  - **list**：透传 `truncated`/`cursor`，对象带 `key/size/etag/httpEtag/version`；**不逐对象**读 sidecar（避免 N 次读），其余字段为默认。
  - **D1**：`d1.Result` 增 `LastInsertID`（`sql.Result.LastInsertId()`），`run()/batch()` meta 增 `last_row_id`/`changed_db`；facade/binding 的错误按 CF 形状抛出（`err.name=D1_ERROR|KVError|R2Error|QueueError`、`err.code`=平台码、`err.status`）。
- **理由**：平台工程责任是契约保真，让同一份用户代码在 CF/`wrangler dev`/`cellhive` 之间可移植；字段通过 RPC 值序列化 + 函数 stub 的机制天然达成，无需把 R2 退回租户本地 facade（避免 ADR-090 反向）。
- **代价/边界**：`get()` 多一次 sidecar 读；`list` 逐对象 metadata 不回填；`bodyUsed` 不翻转；`rows_read/rows_written` 为近似；`put` 的 metadata 只存 map[string]string（CF customMetadata 可含数字会被字符串化）；无 R2 versioning（`version` 恒 `""`）。
- **验证**：`internal/r2 TestR2MetadataStatAndChecksums`、`internal/d1 TestLastInsertID`、`internal/userruntime TestUserRuntimeR2ObjectFidelityAndD1Meta`（真 workerd 端到端）。
- **文档**：`docs/dev-mode.md`（契约对拍表）、`docs/bindings.md`、`docs/compatibility-matrix.md`、`docs/known-issues.md`、`docs/testing.md`、`docs/release-notes.md`。

## ADR-164 peer 自适应 hedge + spool 按 sequence 幂等 ✅实现

- **背景**：fleet 复制是 owner→follower ensemble（≤2 follower、quorum-1 首个 ack）。现状 `ShipBatcher` **无条件并行 fan-out 到全部 follower**：尾延迟已被覆盖，但常态每笔发 2 份（2× 网络/fsync/CPU）。改为"先发一份、超时再补发一份"，自适应等待 = 4×最近最慢 append、下限 250ms；其前提是 append **按 sequence 幂等**。
- **决策**：
  - **spool 幂等**：`Spool.AppendBatch` 按 `ltx.Header.ID()`（`epoch:kind:start:end:CRC`，recovery 本就用它做链去重）过滤已存在的段；纯重复批次是成功的 no-op；进程重启后首次 append 从日志重建身份集。这使重试/流重连/hedge 副本都安全（否则恢复会因重复 txid 报 non-contiguous chain）。
  - **自适应 hedge（默认）**：`followersRace` 先启动 follower[0] 并**同步写**（异步 lane 仍需按批序写主帧），超过等待再 `startNext()` 发下一份，首个成功 ack 胜；全部失败才报错。等待：`CELLHIVE_PEER_HEDGE_MS`（默认 `adaptive`=-1；`0`=只发 primary 单份；`>0` 固定 ms），自适应 = `max(250ms, 4×最近最慢 append)`，上限 `CELLHIVE_PEER_HEDGE_MAX_MS`（默认 2000）。`0`/primary 失败时按 follower 顺序 **failover**（不是副本）。
- **理由**：把该做法作为可选能力；幂等 spool 本身对重试/重连的复制质量也有独立价值。恢复按 `rank+StartTxID` 排序，故延迟副本的乱序到达可容忍。
- **代价/边界**：默认自适应下常态是 **owner 本地 + 1 个 follower**（慢时才补第 2 个；`0` 则永远单份）；相比"无条件并行 fan-out 到 2 个 follower"，常态少一份副本（网络/fsync/CPU 减半），代价是同时坏 owner+follower 的暴露面更大——单节点故障仍可恢复（owner 死→新 owner 从 follower spool `/v1/peer/held` 恢复；follower 死→owner 仍有本地段并后台上传）。无 per-follower 延迟直方图与 hedge 命中率指标（自适应基于滚动窗口的"最近最慢 append"）；延迟副本会让 follower spool 的 append 顺序与 txid 顺序不一致（恢复按 `rank+StartTxID` 排序，已容忍）。
- **验证**：`internal/peer TestSpoolIdempotentPerSequence`、`TestShipBatcherHedge*`（跳过/触发/关闭/全失败/异步/自适应边界）。
- **文档**：`docs/cell-protocol.md`、`docs/networking.md`、`docs/configuration.md`、`docs/testing.md`、`docs/release-notes.md`。

## ADR-165 可观测性指标补齐（batch 1：server 侧）✅实现

- **背景**：`docs/observability.md` 有一份"计划中（勿据此配告警）"指标清单，但**告警建议**里有两条（`cellhive_takeover_total{outcome="timeout"}`、`cellhive_durability_proof_seconds`）当时并不存在——文档自相矛盾。ADR-157 起就要求"未实现的指标显式标注"。
- **决策**（只做 server/cell-agent 侧、可本机验证的部分）：
  - `cellhive_binding_calls_total{kind,outcome}`：`scopeAuth` 包装 `statusRecorder`，按 `ok`(2xx)/`denied`(401/403/429)/`error` 计数（覆盖 kv/d1/r2/queue/workflow/vectorize/do/hyperdrive 等所有绑定端点）。
  - `cellhive_durability_proof_seconds`：`capturedWrite` 里计时 `Capture.Wait`，输出 Prometheus histogram（桶 5ms/25ms/100ms/500ms/1s/5s + `_sum`/`_count`）。实现上每次观测对「`le` ≥ 观测值」的桶都 +1，因此渲染时不二次累加。
  - `cellhive_owner_epoch_changes_total{role="owner"}` 与 `cellhive_takeover_total{outcome=success|failed|blocked}`：`owner.Manager` 加原子计数——`nextEpoch` 成功计 epoch bump；`Claim`/`ClaimAs` 接管**过期且属于其他节点**的记录计 success/failed；活跃外部租约阻塞计 blocked。
  - `cellhive_route_projection_version`：投影重建时把 control `Rev` 存原子量并作为 gauge。
  - `cellhive_peer_hedge_fired_total`/`_won_total`（ADR-164 收尾）：`followersRace` 记录 hedge 副本发出次数与"副本赢得 ack"次数。
- **仍待实现（明确留在"计划中"）**：`cellhive_replication_bytes_total{kind}`、`cellhive_waker_fires_total{kind,outcome}`、以及需 do-runtime 侧暴露端点的 `cellhive_do_*` 系列。`docs/observability.md` 的告警建议改为使用已存在指标（takeover failed、proof p99 经 histogram_quantile、binding denied）。
- **理由**：先消除"文档引用不存在指标"的矛盾，并给最关键的写路径证明延迟、鉴权拒绝、接管竞争加上可告警信号。
- **验证**：`internal/server TestMetricsObservability`（binding calls/proof 桶/投影版本/owner/hedge 行）、`internal/owner TestClaimStatsTakeoverAndEpoch`/`TestClaimAsStats`、`internal/peer TestShipBatcherHedgeStats`。
- **文档**：`docs/observability.md`、`docs/cell-protocol.md`、`docs/testing.md`、`docs/release-notes.md`。

## ADR-166 可观测性指标补齐（batch 2：复制/定时器 + do-runtime）✅实现

- **背景**：ADR-165 后 `observability.md` 的"计划中"还剩 `cellhive_replication_bytes_total{kind}`、`cellhive_waker_fires_total{kind,outcome}` 与全部 `cellhive_do_*`（后者需要 do-runtime 侧暴露端点）。
- **决策**：
  - **复制字节**：`peer.ShipBatcher` 统计每次发出的副本字节（`shipBytes`，`ReplicationBytes()`），server `/metrics` 出 `{kind="shipped"}`；follower 侧在 `/v1/peer/append`、`/append_batch`、持久流 `/v1/peer/stream` 成功落盘后累加 `s.peerRecvBytes`，出 `{kind="received"}`。
  - **定时器派发**：`internal/timer.DispatchDue` 是唯一派发点；新增包级 `FireStats()`（同 `pagedvfs.SnapshotStatsAll` 风格，无需接线），每次派发记 `kind|ok|failed`，server 出 `cellhive_waker_fires_total{kind,outcome}`（waker 与单 scope runner 都覆盖）。
  - **do-runtime**：Go 监督进程 `cellhive-do-supervisor` 在 `-listen` 上新增 `GET /metrics` 与 `POST /internal/do/stats`：
    - 监督进程自己可测的：`SyncAll` 累加捕获输入字节（`cellhive_do_wal_captured_bytes_total`）、`RestoreAll`/`RestoreObject` 计时（`cellhive_do_restore_seconds` summary）、`/sync-all` 失败（`cellhive_do_output_gate_timeouts_total`）。
    - host actor 侧的 `alarm` 结果与 WebSocket 会话数由 `host.js` 在每次 invoke 后 best-effort 上报增量（`alarms_ok`/`alarms_error`/`gate_timeouts`/`ws_sessions`），监督进程累加并在会话 gauge 变负时钳到 0（host 重启语义）。`alarm()` 抛错改为返回 JSON 500（原先是不可区分的 workerd 500），以便仍走 `__chAlarmState`+输出门+指标上报。
- **理由**：把仅剩的三类"设计里有、代码里没有"的指标补齐，`observability.md` 不再有"计划中"项；DO 侧运行期信号（捕获字节、恢复耗时、门超时、alarm、连接数）终于可抓。
- **代价/边界**：do 指标是**进程级**（监督进程/host actor 重启会清零；host 会话 gauge 靠增量与钳零近似）；`cellhive_do_wal_captured_bytes_total` 按捕获时的源文件大小计（非 LTX 落盘字节）；`ws_sessions` 只统计 host 侧能看到的升级/中继与 abort 关闭，facet 内部 socket 生命周期是近似。
- **验证**：`internal/timer TestFireStatsAggregates`/`TestDispatchDueObservesFireOutcomes`、`internal/dosupervisor TestSupervisorMetricsAndStats`、`internal/doruntime TestDoRuntimeMetricsReportedToSupervisor`（真 workerd：alarm 后 host 上报 `/internal/do/stats`）、`internal/server` 既有 `TestMetricsObservability` 覆盖复制/定时器行。
- **文档**：`docs/observability.md`、`docs/testing.md`、`docs/release-notes.md`。

## ADR-167 标准 OpenTelemetry OTLP 追踪导出 ✅实现

- **目标**：走**标准 OTel 协议**，后端可随时更换（Collector/Tempo/Jaeger/云），CellHive 不自存 trace。
- **决策**：
  - 采用官方 `go.opentelemetry.io/otel` SDK + `otlptracehttp`（OTLP/HTTP，不引 gRPC）：`internal/telemetry` 负责 exporter（`CELLHIVE_OTLP_ENDPOINT`、`CELLHIVE_OTLP_HEADERS`）、`ParentBased(TraceIDRatioBased(CELLHIVE_TRACES_SAMPLE_RATIO))` 采样、W3C `traceparent` 传播、Resource（service.name/version/node_id）。端点为空 → 全程 no-op（`telemetry.Enabled()` 早退，零开销）。
  - **Go span**：cell-agent 顶层 `trace` 中间件（`http.server`，`statusRecorder` 转发 Hijack/Flush 以免破坏 peer 流）、`capturedWrite` 的 `cell.durability_proof`、`peer.ShipBatcher` 每个 follower 副本的 `peer.append`；`scopeAuth` 给当前 span 打 namespace/kind/name 属性。
  - **JS span**：workerd 跑不了 OTel SDK，新增 `workerd/platform/telemetry.js`（有界缓冲 + best-effort `POST /v1/internal/telemetry/spans`，internal token）。loader 上报入口 `http.server` span 并在生成 traceparent 时按 `CH_TRACE_RATIO` 决定 sampled 位；do-runtime host 上报 `do.invoke`/`do.gate`。cell-agent 的 `/v1/internal/telemetry/spans` 用 `telemetry.Ingest` 把记录重建进同一 trace 再导出。
  - **传播修复**：loader 在自身 isolate 设置 `globalThis.__cellhiveTraceparent`，props-bound binding 调用（bindings.js）因此带上 `traceparent`，补上 ADR-146 的残余（对应 `TestUserRuntimeTraceContextPropagation` 由"期望为空"改为"期望等于客户端值"）。
- **理由**：标准协议 + 官方 SDK 提供批处理/重试/protobuf/资源语义，避免自研协议；OTLP 端点可换。
- **代价/边界**：引入 OTel SDK 及若干传递依赖（protobuf、`golang.org/x/net` 等；`go mod tidy` 后为直接依赖）；JS 只覆盖平台 worker（loader/host、bindings 调用），租户 isolate 的 `facades.js` 回退路径与 DO connect/abort、后台 compaction/upload 无 span；JS span 时间戳毫秒精度；采样为入口头部采样。
- **验证**：`internal/telemetry TestExportsSpanAndRemoteSpan`/`TestSamplerHonorsRemoteFlag`/`TestDisabledIsNoop`（进程内假 OTLP 接收器解码 protobuf）、`internal/userruntime TestUserRuntimeTraceExport`（真 workerd：loader span 到 `/v1/internal/telemetry/spans`）、`internal/doruntime TestDoRuntimeSpanExport`（真 workerd：`do.invoke` span）、`internal/dosupervisor TestGateEmitsSpan`（`do.gate`）、`TestUserRuntimeTraceContextPropagation`（binding 传播）。
- **文档**：`docs/tracing.md`（含 OpenObserve/Collector/Tempo/Jaeger 对接）、`docs/observability.md`、`docs/configuration.md`、`docs/testing.md`、`docs/release-notes.md`。

## ADR-168 R2 list 的 include / delimiter（CF 对齐）✅实现

- **背景**：ADR-163 把对象的 `httpMetadata/customMetadata/uploaded/checksums` 放进逐对象 sidecar（`r2meta/...`），`list()` 默认只回 `key/size/etag`（避免一页 N 次额外读）；而 CF 的 `list()` 支持 `include:["httpMetadata","customMetadata"]`（正是为"这些字段贵、默认不回"设计的显式选择器）与 `delimiter`/`delimitedPrefixes`。
- **决策**：
  - `/v1/r2/list` 解析 `include`（逗号分隔；只接受 `httpMetadata`/`customMetadata`，其他值 400 `invalid_include`）：**仅当请求时**逐对象 `GetMeta`，响应对象复用 `r2ObjectJSON` 形状带上 metadata/uploaded/checksums；不请求时零额外读。
  - `delimiter`：`r2.Store.ListPageDelimited` 按 CF 语义——把 `keyPrefix` 之后含 delimiter 的 key 归并成公共前缀 `keyPrefix + 到含 delimiter`，去重回 `delimitedPrefixes`，其余作为 `objects`；`after` 独占游标；扫描上限 10000 keys，达到上限或 `limit`（objects+prefixes 合计）时返回 `cursor`（=最后扫描的 key）供续扫，否则 `next=""`。
  - binding（`bindings.js`）与 facade（`facades.js`）透传 `delimiter`/`include`，`delimiter` 时返回 `delimitedPrefixes`（默认 `[]`）。
- **理由**：与 CF 对齐，且默认成本不变（metadata 只在显式 `include` 时读）。
- **代价/边界**：`include` 是 N 次 sidecar 读（用户显式请求）；`delimitedPrefixes` 仅在 `delimiter` 时出现；仍未实现 object versioning / SSE-C / conditional put（有意不做，见 compatibility-matrix）。
- **验证**：`internal/r2 TestListPageDelimited`、`internal/server TestR2ListDelimiterAndInclude`、`internal/userruntime TestUserRuntimeR2ObjectFidelityAndD1Meta`（真 workerd）。
- **文档**：`docs/compatibility-matrix.md`、`docs/bindings.md`、`docs/known-issues.md`、`docs/testing.md`、`docs/release-notes.md`。

## ADR-169 purge 改用游标分页删除 ✅实现

- **背景**：purge 的数据侧 hook（ADR-142）此前用 `objectstore.ListPrefix`（内部 `bucket.List`）**物化整段键列表**再删；大命名空间（`cells/<ns>/`、`assets/<ns>/`）的内存与成本不受控（known-issues 记录为残余）。
- **决策**：新增 `objectstore.Objects.ListPage(ctx, prefix, after, limit)`（优先 `bucket.PagedLister`：S3 `StartAfter`+`MaxKeys`、FS 有界选择；无扩展的 bucket 回退 `List`+切片），并保持前缀边界与 owner 校验；`Purger.delete` 改为每页 ≤1000 的游标遍历，边删边推进（删除是单调的，exclusive cursor 依然有效），预算耗尽返回 `done=false` 由 `RunPurgeLoop` 下一轮续跑。
- **理由**：内存有界、S3 上列取高效；不改控制面 schema、不持久化跨轮 cursor（保持简单）。
- **代价/边界**：每轮从目标前缀起点重扫（未持久化跨轮 cursor）；FS dev 后端每页仍走树（但内存有界）。
- **验证**：`internal/objectstore TestObjectsListPage`（分页/游标/前缀边界/保留前缀拒绝）、`internal/purge TestPurgePaginatesAcrossBudget`（25 键 / 预算 10 → 多轮 drain 且只删目标 ns）。
- **文档**：`docs/known-issues.md`、`docs/testing.md`、`docs/release-notes.md`。

## ADR-170 DO 输出门并发捕获 + orderedDispatcher 主动淘汰（补齐 ADR-047/048 的 workerd 接入）✅实现

- **背景**：ADR-047 的"下一步"（`CommitAsync` + owner 按 `start_txid` 有序交接）由 ADR-048 实现，但两处没闭环：
  1. `orderedDispatcher.sweep`（空闲 scope 淘汰）**没有任何生产调用者**（死代码）：永久 txid 缺口只能靠调用方 ctx 超时，空闲 scope 与其缓冲请求不会释放。
  2. `internal/dosupervisor.SyncAll`（DO/workerd 输出门）仍**逐文件同步 `Commit` 等证明**，完全没有跨 scope 的 RTT 重叠（ADR-048 边界里的"workerd 接入待测"）。
- **决策**：
  1. `orderedDispatcher.Do` 入口调用 `sweep(time.Now())`（`sweep` 内部按 `ttl/2` 节流），把空闲超过 TTL 的 scope 的缓冲请求以 `evicted` 错误释放并删除该 scope；生产不再依赖调用方超时清理。
  2. `Supervisor.SyncAll` 改为**有界并发**捕获：`Concurrency`（默认 8）个 worker 并发跑 `syncFile`，每个文件由 `fileState.mu` 串行、保持自身 txid 顺序；`wg.Wait()` 后**所有证明都完成才返回**（输出门语义不变）；任一失败返回错误且不写 manifest（`n` = 已成功文件数）。
- **理由**：不同 facet 文件是不同 scope，可安全并行提交以重叠 RTT；同一文件内保持串行，回避 `orderedDispatcher` 对"多个 snapshot 分片共享同一 start/end txid"的边界（分片不能走有序分派器）。
- **代价/边界**：同文件内提交仍串行；并发只跨文件（DO 一个门通常有多个 facet 文件，收益在此）；`orderedDispatcher.Close` 仍未接进关机路径（缓冲调用方靠 ctx 取消释放）；跨主机真实 RTT 复测仍属 C 类环境。
- **验证**：`internal/server TestOrderedDispatcherDoSweepsIdleScope`（另一 scope 的 `Do` 触发淘汰，缺口请求收到 evicted）；`internal/dosupervisor TestSyncAllPipelinesAcrossFiles`（6 文件 / 4 并发：max in-flight ≥2、总耗时 < 串行 `files×delay`、失败仍报错）；两包 `-race` 通过。
- **文档**：`docs/decisions.md`（ADR-047/048 修订）、`docs/testing.md`、`docs/release-notes.md`。

## ADR-171 upload spool 断电安全（原子写 + 每次叶目录 fsync）✅实现

- **背景**：`known-issues` 记着异步上传 spool（ADR-143）的残余——`Spool.Append` 只有 `WriteFile(tmp)+Rename`，**没有 fsync**，进程崩溃安全但**断电可能丢**。
- **决策**：`Spool.Append` 使用 `OpenFile(tmp)` → `Write` → `File.Sync()` → `Close` → `Rename(tmp, final)`；每次 publish 后 fsync spool 叶目录，spool 父目录只在本进程首次写时 fsync。`Spool.Remove` 在 unlink 后也 fsync 叶目录，确保完成记录不会因断电复活。任一步失败均返回错误（fail-closed）；残留文件由幂等 replay 安全处理。
- **遥测**：`Spool.Stats()` 暴露 `file_syncs/dir_syncs/sync_us/rename_us`，经 `Batcher.Stats()` 出 `/metrics`：`cellhive_upload_spool_file_syncs_total`、`_dir_syncs_total`、`_sync_seconds_total`。
- **理由**：rename/unlink 每次都会修改叶目录；只 fsync 第一次不能保证后续目录项断电持久。父目录只在 spool 目录创建时变化，可记忆化。
- **代价/边界**：异步上传路径每次 append 增加一次文件 fsync + 一次叶目录 fsync，成功 remove 再一次叶目录 fsync；不在写 ack 热路径。
- **验证**：`internal/upload TestSpoolDurableAppendSyncs`、`TestSpoolSyncsDirectoryForEveryMutation`、`TestBatcherStatsIncludeSpoolDurability`。
- **文档**：`docs/known-issues.md`、`docs/observability.md`、`docs/testing.md`、`docs/release-notes.md`。

## ADR-172 租户日志可选 OTLP 导出（默认关，tail 订阅才导）✅实现

- **背景**：租户 `console.*` 只进 cell-agent 的**有界内存 ring**（ADR-136，非持久、单节点），`cellhive tail` 轮询；运维需要"能集中留存/查询"的能力，但全量导出日志量太大。
- **决策**：在 ring 之外加**标准 OTLP/HTTP logs 导出**（官方 `go.opentelemetry.io/otel/sdk/log` + `otlploghttp`，复用 traces 的 `CELLHIVE_OTLP_ENDPOINT`/`_HEADERS`/resource，路径 `/v1/logs`）：
  - `CELLHIVE_OTLP_LOGS=off|tail|all`，**默认 `off`**（`CELLHIVE_OTLP_ENDPOINT` 为空也视为关）；`config.Validate` 拒绝非法值。
  - `all`：`handleLogIngest` 落 ring 后每条都 `telemetry.ExportLog`。
  - `tail`：**只在存在活跃订阅时导出**。`cellhive tail --worker <ns>/<worker>` 每次轮询前 `POST /v1/control/logs/subscribe`（body `{namespace,worker,ttl_ms}`，TTL 60s，每轮自动续）；订阅过期即停止导出。订阅注册表在 `internal/telemetry`（`Subscribe`/`LogSubscribed`，惰性清理过期项）。
  - 导出是**旁路、best-effort、后台批量**（`sdk/log` BatchProcessor 2s），失败不返回错误、不阻塞请求。
- **理由**：标准 OTLP 可换后端（Collector/OpenObserve/云）；`tail` 门控把日志量限制在"有人正在看"的 worker；需要全量集中采集时切 `all`。
- **代价/边界**：订阅是**单节点**的——`tail` 只向它连接的 cell-agent 订阅，多节点 fleet 中其他节点上的同名 worker 不会被导出（要全量用 `all`）；ring 仍非持久（OTLP 是旁路增强，不替代 ring）；JS 目前不送 `request_id`（tail/导出的行无请求关联）；导出不保证不丢（队列满/后端不可用时丢弃）。
- **验证**：`internal/telemetry TestLogExportModes`（off/all/tail 门控 + TTL 过期）、`TestLogSubscribeTTL`；`internal/server TestLogSubscribeEnablesExport`（订阅端点 + `LogSubscribed`）、既有 `TestLogIngestAndQuery`/`TestUserRuntimeLogTail`/`TestDoRuntimeLogTail`。
- **文档**：`docs/observability.md`、`docs/configuration.md`、`docs/tracing.md`、`docs/known-issues.md`、`docs/testing.md`、`docs/release-notes.md`。

## ADR-173 日志订阅的 fleet 广播（tail 门控覆盖全部节点）✅实现

- **背景**：ADR-172 的 `tail` 门控订阅是**进程本地**的，而 `cellhive tail` 只连一台 cell-agent；多节点 fleet 中由其它节点服务的同名 worker 不会被导出（要全量只能 `all`）。
- **决策**（对等广播，不引入控制面状态）：
  - 新增内部端点 `POST /v1/internal/logs/subscribe`（internal token）→ 本地 `telemetry.Subscribe(ns,worker,ttl)`。
  - admin 的 `POST /v1/control/logs/subscribe` 在本地订阅后调用 `fanOutLogSubscribe`：从 `lease.SampleCached` 取活节点（用 `Advertise`=内部 REST 地址，排除自己），best-effort（3s 超时、fire-and-forget）向每个节点投递同样的 `{ns,worker,ttl}`。**每 worker ≤25s 节流一次**；节点上的 TTL（60s）保证续订期间不失效，漏掉的节点在下次续订（`cellhive tail` 每轮）≤25s 内补上。
- **理由**：复用既有的 lease 节点名单与 `:7001` 内部 REST 平面，零新 schema、零常驻轮询循环；`tail` 的语义变成"整个 fleet 为这个 worker 导出"。
- **代价/边界**：广播是 best-effort（节点短暂失联会漏一次，靠续订恢复）；新增节点在下次广播前不知道订阅；一个 tail 会带来每 25s O(N) 次内部 POST；节点地址用 `Advertise`（需其它节点可达其 REST；跨网段/不同内部端口的部署需一致）。
- **验证**：`internal/server TestLogSubscribeFleetFanout`（admin 订阅广播到第二个（httptest）节点，且内部端点本地生效）、既有 `TestLogSubscribeEnablesExport`/`TestLogIngestAndQuery`/`internal/telemetry TestLogExportModes`。
- **文档**：`docs/observability.md`、`docs/tracing.md`、`docs/known-issues.md`、`docs/testing.md`、`docs/release-notes.md`。

## ADR-174 示例兼容性修复（KV put 体类型 / legacy DO 类 / DO 响应透传）✅实现

- **背景**：用一组 Cloudflare 风格示例逐个跑 CellHive 真实栈（cell-agent + user-runtime + do-runtime）复测兼容性，暴露并按需修复三类缺口。
- **KV `put` 体类型**：此前对非 string 一律 `JSON.stringify`，所以 `env.VALUES.put(key, request.body)`（ReadableStream）被存成了字面量 `"{}"`。改为 string / ArrayBuffer / ArrayBufferView / Blob / ReadableStream 原样交给 fetch（普通对象仍 JSON 兜底）。`TestUserRuntimeKVPutStreamAndBytes`。
- **legacy DO 类**：只实现 `fetch/alarm/webSocket*`、未 `extends DurableObject` 的类，workerd 不允许以 facet stub 调用（`does not support RPC`）。do-runtime 现在按 worker 的 DO binding 生成 facet 入口模块（`renderFacetModule`）：已继承平台基类的类原样导出；legacy 类包装成 `extends cellhive-do.js DurableObject` 的子类，把 `fetch/alarm/webSocketMessage/Close/Error` 转给内部实例（`new Inner(ctx, env)`），从而沿用平台 storage/alarm shim。`TestDoRuntimeClassicDOAndStatus`。
- **DO 响应透传**：`env.DO.get(id).fetch(req)` 此前对任何非 2xx 抛错（边缘变 500），且 cell-agent 代理强制 `content-type: application/json`。现在 do-runtime 的 facet 响应与其顶层 sharding 包装都标记 `x-cellhive-do-app: 1` 并保留 tenant 的 content-type；cell-agent 透传该标记、状态与 content-type（facade 仅在**无标记**的平台错误包络上抛错）。`TestDOProxyForwardsTenantResponse` + `TestDoRuntimeClassicDOAndStatus`。
- **R2ObjectBody**：补 `body`（ReadableStream）与 `writeHttpMetadata`。**边界**：`writeHttpMetadata(headers)` 依赖修改调用方 Headers，而 props-bound binding 走 workerd RPC（参数按值序列化），跨 entrypoint 的修改会丢失——列为 known-issues；`httpMetadata` 字段与 `head()` 正常。
- **历史未通过示例**（当时策略/已登记缺口，非现行回归）：workflow/wsclient 曾因 `compatibility_date` 超过旧平台上限 `2026-06-22` 被拒；facets 的 `worker_loaders`、vectordb 的 `sqlite_vec` 为未登记字段/flag 被拒；当时 wsecho 与 alarm 的其余缺口随后由 ADR-175 等修复。
- **验证**：三个新测试；运行矩阵含 Hono 4.13.8 从 `node_modules` 打包 + 多路径 + `--path` 挂载 + KV binding 全 PASS。
- **文档**：`docs/compatibility-matrix.md`、`docs/known-issues.md`、`docs/durable-objects.md`、`docs/testing.md`、`docs/release-notes.md`。

## ADR-175 兼容性收口（DO WebSocket 接线 / R2 本地 metadata / DO alarm 身份）✅实现

- **DO WebSocket 接线**（补 ADR-174 缺口）：租户 `env.DO.get(id).fetch(升级请求)` 不能走 JSON invoke（活 socket 无法序列化）。facade 现在检测 `Upgrade: websocket` → `GET /v1/do/connect`（scoped token）向 cell-agent 取 `{owner, ticket}` → 带 ticket 直连 owner 的 `/v1/do/connect`；do-runtime 允许 ticket 用于 `GET /v1/do/connect`（仅本 shard，校验 ns/worker/storage_class/shard）。跨节点仍由 do-runtime `connect`/`proxyConnect` 处理，1012 语义不变。`wsecho` 示例的完整 WS echo 通过。
- **R2 `writeHttpMetadata`**（补 ADR-174 缺口）：props-bound binding 走 workerd RPC（参数按值序列化），entrypoint 侧方法无法改调用方 `Headers`。`loader.js`/`buildFacetEnv` 现在传 `CH_R2_BINDINGS`，`queue-wrapper.js`/`bindings-wrapper.js` 对每个 R2 binding 套一层本地 Proxy（`facades.js wrapR2Metadata`），在租户 isolate 重新挂上 `writeHttpMetadata`。`r2` 示例的 content-type 正常；`body`/`head`/`list` 等其余方法原样透传（DO 内 R2 同样生效）。
- **DO alarm 身份补全**：此前 alarm dispatch 缺 `storage_id`/`storage_class`，host 会按 `storage_id/shard` 选 Host actor，导致 alarm 落在与 fetch **不同的 facet**（写进另一份 sqlite，`fires` 永远 0）；且 do-runtime 地址无 scheme 时 dispatcher 每 tick `parse "host:port/..."` 失败。现在 `reportAlarm` 携带 `storage_class`/`storage_id`，occurrence 改为 JSON 身份，dispatcher 原样回放全部身份字段并补 `http://`。`dispatch TestDoAlarmDispatcherAddsScheme`（scheme）、`server TestDOAlarmOccurrenceCarriesIdentity`（身份/`|` 安全）、`TestDoAlarmDispatcherRoutesAlarms` 断言 body 含 storage 身份。
- **验证**：真实门控栈（cell-agent + user-runtime + do-supervisor 门 + do-runtime）跑示例套件 + Hono：alarm/wsecho/r2/kv/d1/counter/router/rpc/async/hello/webapi/cron 全 PASS；workflow/wsclient/facets/vectordb 仍按策略拒绝；`bash scripts/ci.sh` GATE PASS。
- **文档**：`docs/compatibility-matrix.md`、`docs/known-issues.md`、`docs/durable-objects.md`、`docs/testing.md`、`docs/release-notes.md`。

## ADR-176 KV 写入校验对齐 Cloudflare（key/meta/TTL/expiration）✅实现

- **背景**：Cloudflare KV 有明确限制（key≤512B、metadata≤1KiB、`expirationTtl`≥60s、`expiration` 须在未来、value≤25MiB），而 CellHive 服务端此前只拦 25MiB body：`expiration_ttl`/`expiration` 只要求 >0、key/metadata 不校验，会接受 CF 会拒绝的写入（lenient divergence）。
- **决策**：在 `handleKVPut`（并在 `get`/`delete` 校验 key）对齐：key ≤512B（`key_too_large`）、metadata ≤1KiB（`metadata_too_large`）、`expirationTtl` ≥60s、`expiration` 必须在未来（`bad_expiration`）。value ≤25MiB 维持原有 413。query-only 校验放在转发之前，非 owner 本地即拒。
- **语义**：过期仍由读过滤（`expires_ms>now`）+ 每 cell 的 `KindKVExpire` timer 回收；绝对 `expiration` 过去时间从"可写入但立即可见为无"改为**拒绝**，与 CF 一致。
- **代价**：此前能写入的"过去 expiration / <60s TTL"现在报错（有意的兼容收紧）；`internal/server TestKVTTLAndMetadataE2E` 改为用近未来 expiration + 等待来验证读过滤。
- **验证**：`internal/server TestKVValidationLimits`（513B key、1025B metadata、ttl 59/60、过去/未来 expiration、恰好 1KiB metadata）。
- **未对齐（已知）**：CellHive KV 的 value 仍 **≤25MiB 全量内联** SQLite 并走 LTX 复制（对齐做法在 >1MiB 时转 bucket blob + 同 alarm GC），这是规模/延迟缺口，留在 `docs/known-issues.md`。
- **文档**：`docs/compatibility-matrix.md`、`docs/bindings.md`、`docs/testing.md`、`docs/release-notes.md`、`docs/known-issues.md`。

## ADR-177 wake 索引不落后于 timer（先发布 + 可修复）✅实现

- **背景**（"索引非权威、可修复"）：timer 行在所属 cell 的 SQLite、wake 索引 `wake/<scope>.json` 在桶，`timer.Store.syncIndex` 是**提交后 best-effort**。若 owner 在"timer 行提交"与"索引 PUT"之间崩溃，或桶写失败，索引就**落后于** timer：死 owner 的到期项永远没有索引条目，waker 发现不了 → 丢失唤醒（KV 过期、DO alarm、workflow sleep 等）。
- **决策一（不变量：索引不落后）**：`Store.Upsert` **先**把索引条目 PUT（取"本次 due 与当前最早 due 的较小者"，确保不会把更早的 timer 盖晚）**再**提交 timer 行；索引 PUT 失败则 Upsert 失败（fail-closed，调用方重试，且不留下无索引的 timer）。提交后（含提交失败时）再 `syncIndex` 精确校正。这样崩溃只可能留下**索引领先**（false positive，waker 打开后发现无到期项即自愈），不可能落后。
- **决策二（可修复）**：公开 `Store.SyncIndex`，在 `registerTimerScope`（节点注册/认领/接管 timer scope，含启动恢复）时重发索引；新增**有界轮转**的本地修复循环：扫描本节点 `cells/*/*/*.db`（`cellstore.LocalScopes` + `PendingTimerMin`，**只读**、不迁移、稀疏 paged 未挂载则跳过），把有 pending timer 的 scope 重发/删除索引，并给自有 scope 重新 Arm。默认 `CELLHIVE_WAKE_REPAIR_INTERVAL=5m`、`_BATCH=256`（0 关）。
- **理由**：崩溃窗口靠写序不变量消除；索引条目丢失/陈旧靠修复循环与认领点重建；waker 仍只读索引，不引入全量扫描 bucket。
- **边界**：修复只扫**本节点**的 cell（死节点的盘不可达；其 timer 由新 owner 认领时的 `SyncIndex` 重建，且因不变量不存在"根本没被发布过"的 timer）；`PendingTimerMin` 打开 DB 不跑迁移；已知旧数据（本次改动前写入的、缺索引的 timer）由首次修复扫描补上。
- **验证**：`internal/timer TestUpsertFailsClosedWhenIndexDown`（索引失败则不提交 timer）、`TestSyncIndexRepairsMissingEntry`、更新 `TestStoreSyncsWakeIndex`（先发布）；`internal/cellstore TestLocalScopesAndPendingTimerMin`（扫描/只读读取）。
- **文档**：`docs/configuration.md`、`docs/testing.md`、`docs/release-notes.md`、`docs/known-issues.md`。

## ADR-178 日志带 trace 上下文 + 多租户可观测性参考管线（push）✅实现

- **背景**：ADR-167/172 已有 OTLP traces/logs 导出，但（a）租户日志行没有 `trace_id`/`span_id`，后端无法从 trace 跳日志；（b）对外查询一直靠"每节点裸 `/metrics` + 自建鉴权"，与多租户目标冲突。
- **决策**：
  1. **日志关联**：`log-tail.js` 在每次 `console.*` 时取当前 `globalThis.__cellhiveTraceparent` 作为该行的 `traceparent` 上报；cell-agent 解析（`telemetry.TraceIDs`）为 `trace_id`/`span_id`，写入 `logbuf.Entry` 与 OTLP log record（SDK 从 Emit 的 ctx 取 span context）。请求级 `traceparent` 头作为回退。
  2. **统一资源属性**：resource 增加 OTel 规范的 `service.instance.id`（= 节点 id），保留 `cellhive.node_id`；日志/span 继续带 `cellhive.namespace`/`cellhive.worker`。
  3. **对外查询用 push**：日志/追踪走 OTLP push 到内网 **Collector**（参考配置 `deploy/observability/otel-collector.yaml`：redact/route/tail-sample → OpenObserve），平台不暴露查询面；**唯一面向租户的跳是后端**，按 namespace 映射到后端 org/stream + 只读用户，不靠属性做行级隔离。**指标保持内部 Prometheus pull**，`/metrics` 免鉴权、不公网暴露；要并入 OTLP 用 Collector 的 `prometheus` receiver。
- **理由**：push 把"暴露端点 + 自建鉴权"换成"后端 RBAC"；`trace_id` 关联让 指标→trace→日志 可跳转；资源属性对齐 OTel 语义，换后端不改代码。
- **代价/边界**：OTLP 导出仍是 best-effort（后端不可用丢遥测）；租户查询依赖后端能力（无行级过滤时需 per-org/stream 映射）；平台不提供自带查询 API/存储（长期项）。
- **验证**：`internal/telemetry TestLogExportTraceCorrelation`（traceparent → OTLP record 的 trace/span id；非法/全零拒绝；无 traceparent 不携带上下文）、`internal/server TestLogIngestAndQuery`（逐条 + 请求头回退都写入 `trace_id`）；`bash scripts/ci.sh` GATE PASS。
- **实测修复（ADR-179 期间）**：新增 `scripts/openobserve-e2e.sh` 真实起 OpenObserve + 仓库参考 collector 配置做端到端，发现参考配置的 `attributes/redact` 用了 `key_regex`（当前 collector 对 `delete` 只接受显式 key，配置直接启动失败）→ 改为显式删除 `authorization`/`x-cellhive-internal-token`/`x-cellhive-scope-token`；并确认 log record 的 `trace_id`（cell-agent 缓冲区与 OTLP 记录都有，`4bf9…`）与 span 同 trace。
- **文档**：`docs/observability.md`（多租户与对外查询）、`docs/tracing.md`、`docs/modules/observability.md`、`docs/en/*` 同步、`deploy/observability/{otel-collector.yaml,README.md}`、`deploy/compose/docker-compose.yml`（`observability` profile）。

---

## ADR-179 指标按命名空间归属（ns 维度）+ 绑定 span 带租户属性 ✅实现

- **背景**：ADR-165 的 `cellhive_binding_calls_total{kind,outcome}` 与 `cellhive_durability_proof_seconds` 是全局聚合，运维无法回答"哪个租户在打/哪个租户慢"；直接把 `ns` 当标签又会因任意租户名打爆 Prometheus 基数。
- **决策**：
  1. **有界 ns 标签**：`/metrics` 的租户可归因指标带 `ns` 标签；cell-agent 维护已见 ns 集合，超过 `CELLHIVE_METRICS_NS_MAX`（默认 1000，0=不限）的后续 ns 一律记为 `ns="other"`，空 ns（无 scope 的内部调用）记为 `ns="platform"`，基数因此有上界。
  2. **归属范围**：`cellhive_binding_calls_total{ns,kind,outcome}`、`cellhive_durability_proof_seconds_*{ns}`（直方图改为 per-ns）；`cellhive_requests_total` 保持全局不加 ns（避免与绑定调用双计）；cellstore/磁盘/租约等**节点级** gauge 不加 ns 并在文档注明。
  3. **trace 同步归属**：绑定端点的 `http.server` span 在 `scopeAuth` 解析出 namespace 后追加 `cellhive.namespace`/`cellhive.binding` 属性，使 指标→trace 按同一维度关联（未开 tracing 时为空操作）。
- **理由**：把"per-tenant 观测"做成**有界标签**而非无界标签或独立端点，既不炸基数也不新增鉴权面（`/metrics` 仍内部 pull）；ns 与 trace 属性同名同值，后端可按 ns 对齐 指标/trace/日志。
- **代价/边界**：溢出到 `other` 后无法区分是哪个长尾 ns；热路径多一次加锁查表（命中后只读锁、未命中才写入）；`/metrics` 仍免鉴权（留给网关，见 ADR-178）。
- **验证**：`internal/server TestMetricsNamespaceLabels`（两个 ns 各自成标签、超 `MetricsNSMax` 溢出为 `other`、空 ns → `platform`）、`TestMetricsObservability`（既有直方图/计数在新标签下仍正确）；**真实 collector 端到端** `bash scripts/otlp-collector-smoke.sh`（Docker 起 `otel/opentelemetry-collector-contrib`，起 cell-agent + user-runtime，部署会 `console.log` 且写 KV 的 worker，带 `traceparent` 请求）：collector 收到 `http.server` span（含 `cellhive.namespace=otlp`）、`cell.durability_proof` span、带调用方 trace_id 的 log record，且 `/metrics` 出现 `cellhive_binding_calls_total{ns="otlp",...}`；`bash scripts/ci.sh` GATE PASS。
- **文档**：`docs/observability.md`、`docs/configuration.md`、`docs/modules/cell-agent.md`、`docs/testing.md`、`docs/en/*` 同步。

---

## ADR-180 接管丢弃陈旧本地 cell（celld took_over 规则）✅实现

- **背景**：本地 SQLite 只在该 scope 由本节点持有时才可信。一个在**接管期间宕机**的节点重启后，本地仍留着一份完整但陈旧的库：读路径在 owner 租约过期/无人持有时直接读本地（`forwardTo` 的 expired 分支），写路径 `forwardOrClaim` 又会用更高 epoch 在陈旧 base 上继续写，产生一条覆盖正确链的 fork 链。实测：A 写 1–100 → B 接管写 101–200 并改 20–50 → A 重启读到的仍是旧值、101–200 读不到；A 再写则新 epoch 链只有 101 keys（覆盖 B 的 200 keys），全新节点从桶恢复也丢 101–200。`OnLostOwner → Forget` 只在**运行中**失权时触发，宕机重启不补触发；`store.Paged`/`Hydrate` 又只对「缺失/带 marker」的冷 cell 生效，完整陈旧文件绕过了按需加载。
- **决策**（对齐 celld `crates/logic/restore.rs` 的 `took_over` 谓词）：**本地 cell 只在「本节点干净续用」时复用；任何接管都丢弃本地、从 durable chain 冷恢复。**
  1. `server.invalidateStaleLocal(sc)`：解析 owner，若 owner 是本节点（或本节点仍持有）→ 保留；若 owner 是**别的节点且租约已过期**、或**无人拥有**→ `store.Forget(sc)`，使下一次 open 走冷路径（paged `PageFetcher` 或全量 `Hydrate`），从桶恢复最新 epoch 链。live 外部 owner 不删（请求会转发，本地不被使用）。
  2. **调用点必须在 `BeginRequest` 之前**：`scopeAuth` 先按 kind 解析 cell scope（`gateScope`，kv/d1/queue/workflow/vectorize）失效，再 `BeginRequest`；否则 `Forget` 会等待本请求自己的 eviction gate 而死锁。内部 `/v1/internal/claim`（`handleClaim`，不在 gate 内）在 `Claim` 前同样失效。
  3. 内部 claim 陈旧副本仍可能出现在 `ClaimAs`（do/queue_admin）路径，属后续对齐项。
- **理由**：复用已有的 `Paged`/`Hydrate`（ADR-092/160），只补「完整文件是否仍属当前 owner」这一判定；同节点重启（owner 仍是自己）保留本地热开，不牺牲既有优化。这正是 celld 的 `previous_epoch_reusable(epoch, took_over) = epoch>1 && !took_over`。
- **代价/边界**：每次绑定请求多一次（1s 缓存的）owner 解析；无人拥有的 scope 首次访问会多一次 hydrate；`handleClaim` 路径强制 hydrate 会放大既有的 control cell 冷恢复时序窗口（torture cycle 3 偶发一次空 control，重跑稳定复现不了）。
- **验证**：`internal/server TestInvalidateStaleLocal`（外部过期/无人拥有 → 删除本地；自己持有 → 保留）；真实两节点 e2e 复现脚本（`/tmp/stale*.sh`）：重启后读 `MODIFIED20`/`v150`、在陈旧副本上写后全新节点恢复 `k20/k150/k201` 全部正确；`scripts/rpo-zero-fault.sh` PASS；`/tmp/torture.sh` 11/11 PASS；`go test ./...`、`make build`/`vet`、`gofmt` 全绿；`-race ./internal/server` 干净。

## ADR-188 权威桶必须原子化且启动失败关闭（2026-09-22）✅实现

- **背景**：`CELLHIVE_BUCKET=cos://...` / `oss://...` 以前被 `openBucket` 静默当本地目录；启动时的 `bucket.Diagnose` 即使发现条件删除等探针失败也仅告警，节点仍服务。owner/epoch 栅栏依赖条件创建、目标版本 CAS 和条件删除全部原子成立。
- **决策（S3 路径；原生追加路径见 ADR-189）**：空配置用本地 FS，`s3://<bucket>` 必须通过全部权威条件写探针；未知 scheme 立即拒绝。`cell-agent` 启动运行 `bucket.Diagnose`，失败直接退出。COS/OSS 的普通对象 API **不能拼出完整的“条件 PUT CAS + 条件 DELETE”组合**，不做 `HEAD+PUT/DELETE` 适配；ADR-189 另以其原生追加 API 构造条件对象，并同样受启动探针约束。
- **证据/边界**：2026-09-22 对可用 COS 桶通过 S3 API 测得重复 `If-None-Match:*` PUT 成功；对可用 OSS 桶首个相同 PUT 返回 `NotImplemented`。**2026-10-22 复测（Go SDK v2，隔离键，已清理）**：COS（`vwork-hk-1376795072`，ap-hongkong）`PutObject` 的 `If-None-Match:*` 与 `If-Match`（含 stale）都返回 200 且实际覆盖，说明 header 被接受但未执行；同桶 `DeleteObject If-Match` stale 返回 412、current 返回 204，条件删除可用。OSS（`llmfs-bj`，cn-beijing）`PutObject` 的 `If-Match` / `If-None-Match` 均返回 400 `NotImplemented`；`DeleteObject If-Match` stale 也返回 204 且对象被删，条件删除被忽略。两家都支持 `GetObject`/`HeadObject` 的 `If-Match`/`If-None-Match`（读条件），也支持 `x-oss-forbid-overwrite` / `x-cos-forbid-overwrite` 的“仅创建”语义（版本控制下失效），但都不能替代目标对象的条件 PUT CAS。仓库固定的 MinIO `RELEASE.2025-02-18T16-25-55Z` 虽通过条件创建/CAS/range，却把 stale 条件删除当成功，**不能作为当前 owner/lease 权威桶**；`scripts/s3-integration.sh` 因新增真实条件删除断言失败。上述实测均不能推广到未测试云端实例；`Diagnose` 检查序列语义，不证明并发线性化或 presigned URL。测试键位于独立 `itest/` 前缀，未触碰真实状态。
- **验证**：`cmd/cell-agent TestOpenBucketRejectsUnsupportedAuthorityProvider`、`internal/bucket TestDiagnoseDetectsConditionalDeleteIgnored` 和 S3 集成探针覆盖 S3 拒绝行为；原生追加式方案的实桶结论另见 ADR-189。

## ADR-189 OSS 追加式权威对象；COS 需逐桶验证（2026-09-22）🚧验证中

- **背景**：ADR-188 正确拒绝了 COS/OSS 对目标对象 `PUT/DELETE If-Match` 的非原子模拟。原生 `AppendObject(position=N)` 在支持该操作的桶中可作为条件写原语，但不能从 SDK 存在推断任意实际桶可用。2026-09-22 隔离键实测：OSS 北京桶的并发 position=0 只有一个赢家；原 COS 香港桶 `vwork-hk-1376795072` 的 `POST ?append&position=0` 返回 `405 MethodNotAllowed`。2026-09-22 复测新 COS 香港桶 `cell-1376795072`：并发首次追加只有一个赢家，输家返回 COS 实际错误码 `409 AppendPositionErr`；修正该错误码到 `ErrPrecondition` 的映射后，共享并发 claim/CAS/条件删除契约及完整 `bucket.Diagnose` 均通过。失败桶仍须拒绝启动，不能退回非原子 `HEAD+PUT`。
- **决策**：新增 `cos://<bucket>` 与 `oss://<bucket>` provider。不可变数据（LTX、快照、bundle、assets）仍使用普通对象 API；权威可变键（owner、owner-gen、node lease、node-log、fleet lease/token）存为带长度、操作类型和 CRC 的 append-only 帧。逻辑版本令牌是成功追加后的对象长度：首次条件创建要求位置 0，tombstone 后重建要求当前长度，CAS/条件删除要求调用方读到的位置，删除追加 tombstone 而不物理删除；无条件 Put/Delete 先读长度并在冲突后重试，因此仍有一个明确线性化点。现有 `bucket.Bucket` 调用方与 owner/epoch 协议不分叉。
- **安全边界**：解析遇到坏 magic、长度越界或 CRC 错误必须失败关闭；AppendObject 的超时结果未知，调用方重读后判断，不盲目假定失败；热路径不 LIST。追加对象不能被普通 Put 覆盖。日志轮换最初未实现；**ADR-266 已把权威对象改为按时间窗口分段 + GC**，因此不再无限追加，上线前仍需监控单段大小与供应商容量限制。
- **配置**：`oss://` 使用 `OSS_ENDPOINT`、`OSS_ACCESS_KEY_ID`、`OSS_ACCESS_KEY_SECRET`；`cos://` 使用 `COS_ENDPOINT`、`COS_SECRET_ID`、`COS_SECRET_KEY`。若未提供 provider 专用凭据变量，则兼容读取现有 AWS 变量；endpoint 必须是 HTTPS，OSS 可省略 scheme。供应商普通对象的 S3 适配器关闭 SDK 可选 trailer checksum（测试 OSS 桶不接受该编码）。
- **验证状态**：共享条件对象契约覆盖创建竞争、陈旧 CAS、陈旧删除、tombstone 后重建、损坏尾部拒绝；OSS 北京实桶与 COS 香港 `cell-1376795072` 实桶的独立键并发 claim、CAS/删除及完整 `bucket.Diagnose` 通过。2026-09-22 又以两套独立 `cell-agent` 进程、共享各自云桶、`CELLHIVE_DURABILITY=bucket`、6s 租约执行真实进程级 `SIGKILL`/新本地目录接管：COS 192 并发 5000 次写全 ACK，最终冷恢复核对 6488 条已 ACK 键，missing=0/wrong=0，SQLite `integrity_check=ok`；OSS 192 并发 5000 次写全 ACK，最终冷恢复核对 6470 条已 ACK 键，missing=0/wrong=0，`integrity_check=ok`。两桶还在 24 并发流中取得 ≥30 个 ACK 后杀死 owner，接管后所有已 ACK 值精确匹配；断连请求为结果未知，不计入 ACK。原 COS 香港 `vwork-hk-1376795072` 桶追加探针失败（405）；供应商支持须逐桶验证。此结果是**同宿主多进程 + 真实云桶**，不是跨主机网络分区或长期混沌证明。

## ADR-190 JS OTLP span 身份与父子链完整性（2026-09-23）✅实现

- **背景**：workerd 平台 JS 已生成 `trace_id`/`span_id`/`parent_span_id`，但 cell-agent 的 `telemetry.Ingest` 把 JS `span_id` 当 parent 交给 SDK，SDK 又随机生成新 span ID；`ParentSpanID` 字段完全未使用。结果是日志携带的 JS span ID 在 OTLP 中找不到对应 span，`do.invoke`/`do.gate` 也只是同 trace 的兄弟，文档声称的父子链不成立。ratio=0 时，无 parent 的已采样 JS root span还会被二次采样丢弃。
- **决策**：OTel provider 使用仅对内部上报 context 生效的 ID generator/sampler：root 与 child span 都保留 JS 报告的 trace/span ID，child 使用报告的 parent ID，已由入口 sampled 位采集的 JS span不再被二次丢弃；普通 Go span仍用加密随机 ID 与既有 `ParentBased(TraceIDRatioBased)`。workerd telemetry 支持显式 parent span；`do.gate` 成为 `do.invoke` 子 span，并把自己的 span ID 写入发往 supervisor 的 `traceparent`。
- **验证**：`internal/telemetry TestExportsSpanAndRemoteSpan` 解码真实 OTLP protobuf，断言 root/child 的 trace/span/parent ID；`TestSamplerHonorsRemoteFlag` 覆盖 ratio=0 的已采样 JS span；`workerd/platform/telemetry.test.mjs` 覆盖嵌套 span/下游 traceparent；`internal/doruntime TestDoRuntimeSpanExport` 用真 workerd 断言 `caller → do.invoke → do.gate → supervisor` 精确链。

## ADR-191 KV 自然并发读取合批（2026-09-24）✅实现

- **背景**：真实 stock workerd 压测显示 `env.KV.get()` 的主要额外成本是每次读取各自产生一次跨 workerLoader JSRPC 与 cell-agent HTTP subrequest；为每个 Fetcher 增加连接不能降低该成本。平台 `WorkerEntrypoint` 还可能按每次 JSRPC 调用重新实例化，因此平台 stub 内的实例缓存看不到租户 `Promise.all()` 的兄弟调用。
- **决策**：在 loaded tenant isolate 中为每个 KV binding 包装 `makeKVFromStub`，把同一 microtask 自然并发的 `get()`/`getWithMetadata()` 收集后调用一次平台 stub `getBatch(keys)`；不设置 batching timer，单次读取只等待 microtask checkpoint。每个 HTTP batch 最多 256 key、body 最多 256 KiB（容纳 256 个 512-byte 合法最大 key），超出时顺序分块。cell-agent 的 `POST /v1/kv/get-batch` 只执行一次 scope 鉴权/owner 路由，并在一个 SQLite connection/read transaction 上按输入顺序点查；结果保留重复 key、缺失 null、metadata 与 `text/json/arrayBuffer` 语义。批处理状态只存在于单 binding facade，不跨 tenant invocation 或 binding 混合。reader-before-writer 滚动升级期间，旧 cell-agent 对新端点返回 404 时，平台自动回退原有逐键 RPC；新 cell-agent 不返回业务 404，故该哨兵无歧义。
- **验证**：server 契约覆盖顺序、重复、缺失、metadata 与 256 个最大长度 key；真实 workerd 的 tenant `Promise.all([KV.get(a), KV.get(missing), KV.get(b)])` 断言响应语义且后端仅收到一次 `/v1/kv/get-batch`；user-runtime/do-runtime 既有单键 mock 套件覆盖旧 cell-agent 404 fallback。

## ADR-192 tenant native Tail 捕获可按 runtime 关闭（2026-09-24）✅实现

- **背景**：默认 native Tail 为每次动态 Worker/DO 执行采集 `console.*` 与未捕获异常，但即使租户不输出日志，workerd 仍需建立并派发 Tail 事件。真实 workerd 的无 binding ping A/B 显示这是剩余热路径中的可观开销；同时不能靠跳过 Request/header/trace 重建来换吞吐，因为那会破坏保留头清理与 trace 传播。
- **决策**：新增严格枚举 `CELLHIVE_TENANT_LOG_CAPTURE=on|off`，默认 `on` 保持兼容。`off` 时 user-runtime 的 fetch、queue、scheduled、service、workflow 动态 Worker 与 do-runtime facet 都不设置 `tails`；请求、binding、预算、trace/header 隔离和错误响应语义不变。该开关是 runtime 级运营策略，不进入 tenant env；非法值启动失败。Compose、Kubernetes 与 Helm 显式提供该配置。
- **代价**：`off` 的 runtime 不再把租户 console 与未捕获异常送入 `/v1/internal/logs`/OTLP；应用必须依赖显式日志出口或接受该可观测性缺口。平台自身 Go/workerd 日志与 trace 不受影响。
- **验证**：真 workerd 行为测试证明默认模式上传结构化 console/异常，关闭模式请求仍成功且日志上传数为 0；渲染测试覆盖 user-runtime 两个入口和 do-runtime。c=64、200 次预热、8s 的三轮 ping A/B：`on` 为 4,311/4,625/4,549 RPS，`off` 为 4,728/5,244/4,816 RPS（约 +10%–20%）。

## ADR-193 无 binding 公共 fetch 直载租户入口（2026-09-25）✅实现

- **背景**：user-runtime 对所有公共 fetch 都加载 `queue-wrapper.js`，再调用 `CellHiveHost.fetch(Request)` 转发给租户。真实 stock workerd A/B 表明路由缓存不是主要成本，剩余主成本是 workerLoader 跨 isolate RPC；但无 binding Worker 不需要平台 stub/env patch，额外 wrapper 只增加一次租户 isolate 内转发，并使默认导出 `class extends WorkerEntrypoint` 被当作普通对象后错误返回 501。
- **决策**：执行视图的 binding spec 为空时，公共 fetch 以独立 `fetch/` loader id 直接加载租户 bundle 为 main module，env 只含用户 vars，保留 public-only `globalOutbound`、Tail 开关、WorkerCode/env 预算、入口平台头清理、trace 注入和 fetch-shaped RPC。存在任意 binding 时继续加载 `queue-wrapper.js`/`CellHiveHost`；queue、scheduled、workflow、service RPC 与 DO WebSocket 路径不变。不同 loader id 防止同一版本的 direct 与 wrapped WorkerCode 冲突。
- **验证**：真实 workerd 回归把默认导出改为 `WorkerEntrypoint`，旧实现稳定返回 501，直载后通过并保留 vars、路径、平台头清理和 trace；有 binding 的 D1/R2/Queue 与公开 DO WebSocket 套件通过。相同 2C2G/c=64/15s×3 基线为 4,729/4,977/5,093 RPS；优化后 8 轮总体中位约 5,104 RPS（基线中位 4,977，约 +2.5%；周期性尾延迟/失败仍存在，未归因于本改动）。该优化不消除 workerLoader RPC，数量级边界不变。

## ADR-194 gated DO 多 Pod 接管与滚动更新闭环（2026-09-25）✅实现

- **背景**：部署文档把 Kubernetes DO runtime 描述为可水平扩展，但代码仍有四个单 supervisor 假设：所有 Pod 写同一个全局 manifest，后写者会覆盖别的 host 索引；新 Pod 认领 shard 后未在首次租户派发前恢复确定性 host actor；supervisor 收到 SIGTERM 时先取消 workerd、后尝试 drain/capture；gated Deployment 使用 `Recreate`，无法保证滚动期间可用。文档与真实生产路径不一致。
- **决策**：每个确定性 `host_id` 写独立、可并存的 manifest；保留旧全局 manifest 仅作迁移读取回退。do-runtime 赢得新 shard claim 后，必须先调用同 Pod supervisor 的 `/internal/do/restore-host`，恢复该 host 的 actor/facet/sidecar 后才派发；未曾捕获是空恢复，真实恢复错误必须 release owner 并 fail closed。supervisor 优雅退出顺序固定为 drain workerd（停止新请求、等待 in-flight、释放租约并完成最终捕获）后再取消子进程。
- **部署契约**：生产 `rpo0` 使用两个 gated Pod、Pod IP advertise、ClusterIP 任意首跳、`RollingUpdate(maxUnavailable=1,maxSurge=1)` 与 `minAvailable:1` PDB；无输出门 runtime 强制单副本并保持 `Recreate`，不承诺 Pod 替换后恢复。Helm 与 Kustomize 使用同一策略。
- **验证边界**：`scripts/k3d-runtime-e2e.sh` 是真实 Kubernetes 多 Pod 验收入口；2026-09-25 实跑通过：任意首跳、owner Pod 删除后的 per-host 冷恢复（`1→2`），以及 RollingUpdate 期间 120 个逻辑写后精确计数 `123`（无丢写/重复提交）。ownership 切换窗口存在短暂 5xx，客户端重试后以最终计数验证逻辑语义，故不宣称每个物理 HTTP 尝试零错误。`CELLHIVE_K3D_AGENTS` 可在具备健康 worker-node 环境时增加 k3s agent；单节点 k3d 只证明多 Pod/进程接管，不替代真实跨主机 RTT、云对象存储或 NetworkPolicy/CNI 验证。

## ADR-195 公共 function 动态版本退休与字节缓存预算（2026-10-13，实施中）

- **依据**：512 MiB pinned stock workerd 实验确认 named loader 内部 Map 强引用；动态 isolate 自 `abortIsolate()` 可移除条目，匿名加载亦可释放。见 `docs/archive/bench/workerd-loader-lifecycle-2026-10-13.md`。
- **决策**：公共 fetch 使用独立 managed loader id（不可变版本 + incarnation）；可信管理 entrypoint 不作为公网 URL，旧版本标记 retiring、新请求取新版本。宿主在 fetch RPC 完成后释放活动引用，响应 body EOF/cancel/error 由子 wrapper 的 `Lifetime.response` 追踪；宿主退休前必须向子 wrapper 查询 idle，不能只凭宿主引用计数自 abort。子 wrapper 还追踪 handler、ctx/importable waitUntil，101/WS 保守 pin。这样普通响应只经过一层 JS 流包装；无 binding 仍支持默认 WorkerEntrypoint，注入轻量生命周期模块取代 ADR-193 的完全直载；有 binding 继续原 facade wrapper。
- **回收**：只对宿主无活动 fetch RPC 且子 wrapper 无活动响应/后台任务的版本调用自 abort；每次 lookup 使用 incarnation，避免晚到清理影响新实例。容量按条目 + 估算代码/env 字节限制；无法释放（busy/WS）时拒绝新冷加载（503），不强制中止执行。源码/plan/env/assets 缓存有总字节与单项上限；大静态资源走流式路径。
- **边界**：native service RPC/内部 queue/scheduled/workflow/DO 的原 loader namespace 独立，暂不对它们强制回收；其跨请求 RPC capability、facet 和持久性必须分别验收。公共 WS 保守驻留，容量拒绝不能当作全进程 heap 硬限制。并发租户自身分配、内部运行时与 DO、FD 仍有独立压力，RSS 进程监控/drain 是后续兜底。版本历史 artifact 不删除。

## ADR-196 stock runtime 容器级资源配额（2026-10-14）

- **决策**：Helm/Kustomize/Compose 默认 user-runtime 为 1 CPU/2 GiB，DO runtime（含 gated supervisor）为 2 CPU/4 GiB；Helm 通过 resources 覆盖，Compose 通过 `CELLHIVE_{USER,DO}_RUNTIME_{CPUS,MEMORY}` 覆盖并禁用容器 swap。Compose runtime nofile=65536；K8s/TKE 需验证运行时继承值。
- **依据**：pinned standalone 的 `NullIsolateLimitEnforcer`/空 subrequest enforcement 不提供托管 Workers 的 CPU/heap quota。CPU 配额只限速，不会终止同步死循环；内存是容器 aggregate 预算，超限可能 OOMKilled。不修改 workerd，不宣称 per-function CPU/内存硬限制。
- **边界**：初始容量预算，不是安全容量保证；进程高水位 drain/watchdog、云集群 OOM/接管验收另行实现/验证。已有版本退休和缓存预算继续用于避免常规加载累计，不替代容器兜底。

---

## ADR-197 D1 SQL migration 的原子应用（2026-10-15）✅实现

- **决策**：`cellhive d1 migrations apply` 的每个 SQL 文件通过 `/v1/d1/migrations` 以单次请求执行；服务端在同一 cell SQLite 事务里检查文件名、执行 SQL 并写入与 Wrangler 4.133.0 相同形状的 `d1_migrations`。重复请求返回 `applied:false`，失败整文件回滚。`list` 只读，CLI 对比目录显示待执行文件，`--applied` 显示表记录。原生 CLI 与 Wrangler 4.133.0 的标准迁移语句都经过同一原子路径，按所选迁移表中的文件名去重；修改已执行的 SQL 需使用新文件名。端点沿用 D1 scoped token、owner 转发和持久化输出门。
- **原版协议**：管理员兼容层接受 Wrangler 4.133.0 的 D1 `/query` 与 `/import`（init→短期随机 upload URL→ingest）；上传受 8 MiB 与 MD5 校验，实际执行按 SHA-256 在同一事务内去重。KV key、R2 object 管理员端点重用 scoped binding 数据路径，资源必须先登记。原生 CellHive CLI 提供对应数据面命令；本地模式保持 Miniflare 所有，不映射到生产库。
- **自定义迁移表**：Wrangler `migrations_table` 的建表、读取和写入按请求中的表名处理；原生 CLI 用 `--table` 指定同一表。表名作为 SQLite 标识符转义，每张迁移表独立记录已执行文件。离线转换清理旧的私有迁移哈希表，保留已有迁移记录和文件导入记录。
- **边界**：Wrangler CLI 会跳过已应用文件，改写同名本地文件后重跑不会把 SQL 发给服务端，因此无法由服务端检测该本地改动。复杂 R2 存储策略与大于 8 MiB 的 D1 文件导入仍需单独验收。D1 文件上传 session 是单节点内存态（10 分钟、最多 32 个），`init/upload/ingest` 须经同一个管理员实例；若中途节点退出，重跑命令重新上传，SQL 真正应用由 SQLite 摘要表去重。

## ADR-198 Wrangler 常用管理命令补齐（2026-10-15）✅实现

- **D1 export**：从 D1 cell 的 SQLite 读事务生成 SQL 快照；支持全库、指定表、仅 schema、仅数据，排除 cellstore 的 `kv`/`cell_meta` 与 `__cellhive_*` 内部账本，保留 AUTOINCREMENT 序列。导出限 32 MiB，虚拟表显式拒绝；不写内层 `BEGIN/COMMIT`，可交给现有原子 D1 文件导入恢复。Wrangler polling API 返回一小时的单实例下载链接；原生 CLI 同样提供 `d1 export --output`。
- **KV/Secret bulk**：KV bulk 与单 key 写入复用 scoped binding 路径，最多 1000 项、8 MiB，先校验整批，逐 key 执行，部分成功边界显式说明；Secret bulk 最多 100 项、1 MiB，控制 cell 内一次事务完成 puts/deletes，JSON null 表示删除。两者都有原生 CLI。
- **versions view**：按历史版本号或 bundle SHA 返回版本详情，原生 CLI 与 Wrangler 共用接口；Cloudflare 形状的版本 ID 使用唯一版本号字符串，bundle SHA 只作 etag（相同 bundle 可部署成多个不同版本），不会把非活动版本误判为不存在。

## ADR-199 原生 `types` 只生成配置 Env 声明（2026-10-15）✅实现

- `cellhive types [output.d.ts] --config wrangler.jsonc [--env name] [--env-interface Env] [--check]` 复用部署配置解析，按名称排序生成 vars、bindings、assets 的 TypeScript `Env` 接口。重复名称或未知配置字段拒绝；`--check` 只比较文件，不写入。
- 原版 `wrangler types` 仍在本地运行，不经过 CellHive API。原生命令只生成配置推导的 Env；完整 workerd 运行时类型交给 `@cloudflare/workers-types` 或原版 Wrangler。Vars 使用 `string`，不把配置值写入声明。Go CLI 的既有配置边界仍为 JSONC/JSON；TOML 可继续交给原版 Wrangler 或 Bun dev CLI。

## ADR-200 原生 `init` 最小 Worker 模板（2026-10-15）✅实现

- `cellhive init <worker-name> [--yes]` 与 `cellhive wrangler init` 在本地新建独立目录，写入 `wrangler.jsonc` 与 `src/index.js`，使用平台固定 workerd 的最大兼容日期；不访问网络、不安装依赖、不覆盖已有目录。名称限制为小写字母、数字和连字符。
- 原版 `wrangler init` 仍由 Wrangler 自己在本地运行；CellHive 模板只覆盖最小可部署 Worker，不承诺复制原版交互式向导、框架模板或 Dashboard 下载。

## ADR-201 Wrangler deployment 必须反映持久状态（2026-10-15）

- 控制 cell 在部署、提升和回滚的同一 SQLite 事务内追加 deployment event（namespace、worker、version、actor、时间）；列表只读取已提交事件。旧版本升级时不伪造历史事件，可根据当前 active 指针返回当前状态。
- Cloudflare 形状的 `GET /deployments` 返回真实单版本 100% 事件，`POST /deployments` 只接受单版本 100% 并在真实 Promote 成功后返回；多版本流量分割显式拒绝。`versions/{id}/deploy` 共用该激活语义。不得再返回固定空列表或固定成功 ID。

## ADR-202 Wrangler Workflow 实例详情与查询（2026-10-15）

- `instances describe` 应从 Workflow cell 读取真实已提交步骤结果；实例列表须按请求的页码、状态和创建时间过滤。未知查询字段或不支持的操作明确拒绝，不能返回看似完整的假步骤或错误页。
- 当前步骤存储没有 Cloudflare 完整的尝试日志、开始结束时间和运行中步骤记录；兼容端仅展示可证明的已完成步骤及输出，绝不合成尝试记录。原生 CLI 与 Wrangler 兼容端使用同一持久状态。

## ADR-203 Wrangler Vectorize 管理适配（2026-10-15）

- 仅将已有 Vectorize 注册资源可忠实表达的 `create/list/get/delete/info` 映射到原生资源与统计接口；索引配置保持 dimensions/metric/description 的原生验证。点积 metric 仍拒绝。
- Hyperdrive 的原生资源只是加密存储的 origin URL，没有 Cloudflare 缓存池、mTLS、连接池和完整配置更新语义；原版 Wrangler 若提交这些参数，应明确拒绝，管理命令需继续审查后逐项开放，不能用占位成功回执。

## ADR-186 stock workerd 运行时基线与安全加固（已实现并通过 Docker 全门禁）

- **背景（实施前基线）**：旧 pin 为 `1.20260615.1`，宿主 URL/token 被模板渲染进 capnp，user-runtime 还把 `CELL_URL`/`CELL_TOKEN` 序列化进最终 WorkerCode；生产镜像缺少 ADR-005 要求的外部 esbuild。compatibility date/flags 依靠人工清单，最终 WorkerCode 与 workerLoader env 也没有前置预算。
- **决策**：
  1. 固定升级到 stock workerd `1.20260916.1`；固定 **esbuild 0.28.2**。校验下载完整性、随附许可证，并在构建和真实镜像内读回版本。dev CLI 只接受同期间、真实 smoke 通过的精确 Miniflare/workerd 组合。
  2. 宿主平台配置改用 capnp `fromEnvironment`；workerd 子进程从空环境构造显式白名单。渲染 capnp、进程参数与日志不含秘密；user-runtime、do-runtime 与 do-supervisor 托管路径遵守同一契约。
  3. 最终动态 WorkerCode 不得包含平台 URL/token。tenant env 继续遵守 ADR-185（平台键为 0、所有名称归用户）；测试递归检查交给 `workerLoader.get()` 的 env、模块名、文本/二进制模块和兼容字段。
  4. 从对应 pin 的 workerd 上游 compatibility 定义生成带 revision/source SHA-256 的单一 manifest；Go 控制面与 Bun CLI 消费同一清单，真实二进制探测允许 flag、未知 flag 和最大 compatibility date；实验 flag 默认 fail-closed。
  5. 最终 WorkerCode 上限 **64 MiB**；workerLoader env 上游 1 MiB，预留 8 KiB，CellHive 上限 **1016 KiB**。控制面在 active pointer 切换前拒绝超限，运行时在 `workerLoader.get()` 前复核；不截断、不删字段、不暴露源码或 secret。
- **升级/回滚**：reader-before-writer；新 pin 先证明能读取旧 artifact/DO working copy，再开放新 date/flag。manifest 与二进制成对回滚；若存在旧 pin 无法加载的 active version，则拒绝回滚。schema、cell/owner/epoch/RPO=0 协议不变。
- **当前实现证据（2026-09-22）**：stock workerd `1.20260916.1`、esbuild `0.28.2`、Miniflare `5.20260916.0-alpha` 已精确固定；host binding 已改为 `fromEnvironment` 且子进程使用显式环境；compatibility manifest 由上游 revision `adda2635656d09e541b0feeea796da9d2a8bc10e` 生成；控制面和所有动态 `workerLoader.get()` 路径已执行 64 MiB / 1016 KiB 双层预算。Go/JS 单测与真实 user-runtime/do-runtime workerd 套件通过；`scripts/runtime-baseline-e2e.sh` 又验证镜像内 TypeScript 打包、用户自定义 `CELL_URL`/`CELL_TOKEN`、host canary 隔离、真实 fetch/KV、公开 WebSocket 101/双向消息、gated DO 桶 LTX，以及同一 DO 在 runtime 重启前后的持久计数 `HTTP 1→WS 2→重启→WS 3→HTTP 4`，并覆盖 capnp/WorkerCode 扫描、精确预算边界与 288 个 compatibility flag。最终 `REQUIRE_ALL=1 bash scripts/ci.sh` 为 **GATE: PASS 14/14**，无实际跳过项。
- **阶段边界**：本 ADR 只验收秘密隔离、固定工具链、compatibility authority 与 code/env 预算；当时 invocation-scoped context、主动 isolate 淘汰、原生 Tail/OTLP 与多模块 artifact 不在其验收范围。后续 ADR-185 已接入可信宿主原生 Tail，ADR-190 已修正 JS OTLP span 身份/父子链；这些后续完成项不回写为 ADR-186 的原始验收内容。
- **验收**：单元测试先红后绿；真实 workerd 覆盖 `fromEnvironment`、env/KV/D1/R2/Queue/Workflow/Service/DO；真实 Docker Compose 覆盖镜像内 esbuild 打包、用户同名 env、KV、gated DO、重启持久性和秘密扫描；最终 `REQUIRE_ALL=1 bash scripts/ci.sh` 无相关隐式 SKIP。
- **详细设计/计划**：`docs/superpowers/specs/2026-09-22-workerd-runtime-baseline-security-design.md`、`docs/superpowers/plans/2026-09-22-workerd-runtime-baseline-security.md`。

## ADR-187 文档/运行时一致性收口：artifact 直读、managed secret env、Workflow batch ✅

- **背景**：审计发现三类文档/代码不一致：ADR-030 已定直连但 runtime 仍流经 cell-agent；secret 已可信存储但未进入执行 env；Workflow 文档将 `createBatch`/payload 预算列为缺口。
- **决策**：
  1. user-runtime 的 fetch/dispatch、do-runtime bundle 与 user-runtime assets 路径先调用内部 `bundle-url`/`asset-url` 获取短期 URL，再由可信宿主直连对象存储；本地 FS 或后端返回不支持 presign 时才回退内部点查。runtime 不持长期桶凭据。
  2. `runtimeVars` 将当前 managed secrets 解密后覆盖同名 version var，并统一供公开 loader、queue/scheduled/workflow/service 与 DO binding view 使用。明文不进入 bundle、binding props、capnp、参数或日志；已加载 isolate/facet 不原地热改。deploy 与 secret put 都把当前 secrets 纳入 1016 KiB env 预算，secret 超限在写入前拒绝。
  3. Workflow binding 增加 `createBatch(items)`；服务端限制 batch 1..100、请求总量 1 MiB，并在一个 workflow-cell transaction 中创建整批后再派发。create 同样限制 1 MiB。
- **保留边界**：Workflow 仍不支持跨 worker、step 历史列举/progress 回调；`locationHint` 接受但忽略。云对象存储的 presigned 行为仍属供应商矩阵环境验证，本地 FS E2E 走明确回退。
- **验证**：`internal/server` 覆盖 Worker/DO 执行视图 secret、secret env 超限拒绝且不落库、workflow payload/batch；`internal/workflow` 断言 batch 只推进一个 txid；真实 workerd 覆盖 presigned bundle 字节不经过内部 streaming endpoint 与 `env.WF.createBatch` facade；Docker runtime baseline 覆盖 Worker/DO managed secret、KV、gated DO 重启持久性和隔离扫描。

## ADR-204 Secret 写入即创建并发布 Worker 版本（2026-10-15）✅实现

- **目标**：对已有 active 版本的 Worker，`secret put/delete/bulk` 在同一个 control-cell 事务中修改加密 Secret、复制当前版本的代码和配置、生成递增的新版本号并切换 active。无需重新上传代码；Secret 写入成功即发布。尚无 active 版本时只预置 Secret，首次 deploy 捕获它们。
- **版本语义**：每个版本保存自己的加密 Secret 快照；执行视图按请求的版本解密该快照，不能从 Worker 级可变表读取。普通 deploy 捕获当前 Secret。promote/rollback 恢复目标版本的 Secret 到当前表，后续写入和 deploy 以该版本为基线。旧版本历史 Secret 无法追溯，迁移时用升级当时的当前值初始化一次，之后保持不可变。
- **原子性与缓存**：Secret 变更、版本及 Secret 快照、active/previous 指针、部署事件、bundle 引用和审计记录同事务提交。已有 `workerLoader` 的版本键使新请求加载新 env；DO facet 按版本惰性重建。Service binding 无 host pointer，主动版本查询按 host TTL 重验（默认约 10 秒），避免长期命中旧 env；公开入口仍受 host pointer TTL 约束。一次 bulk 只产生一个版本。删除不存在的 key 保持幂等，不产生空版本。
- **安全与预算**：快照只存信封密文；API、日志、版本列表不得返回明文。secret put/bulk 和 deploy 在激活前检查完整 tenant env 的 1016 KiB 预算。保留当前读取/密文存储边界。
- **验证**：`internal/control` 覆盖 Secret 更新→新版本、旧版本值保持、rollback/promotion、bulk 一次一版本、历史快照迁移与错误密钥拒绝；`internal/server` 覆盖按版本的 Worker/binding 执行视图及 Cloudflare 形状 Secret put/delete 发布；真实 workerd `TestUserRuntimeServiceBindingNativeRPC` 覆盖同 bundle 下 Service target 新版本 env 生效；`make test`、`make js-test`、`make vet`、`make build` 通过。

---

## ADR-205 DLQ 只读管理、资源数据清理与 Queue/Cron 调用记录（2026-10-15）

- **复核收口**：物理 scope/共享别名检查与清理快照同事务；资源生命周期 hook 与 create/delete 串行。独立持久本地 incarnation marker 在锁内重验权威 generation 并绑定请求准入；claim 保存 consumed Queue generation，dispatch 持准入至 handler 返回，旧批次不能跨重建执行。源 Queue generation 的转移 intent 先入 control，再由目的地消息事务验证，清理发现全部历史/转移目的地。退休 GC ledger 跨 namespace purge 保留并轮转清迟到旧 epoch，payload PUT 后重验 fence；新 epoch 不受影响。2026-11-20 起调用结果不再保存 tagged result 或逐消息 ack 延迟；Queue 重组批次用 OTLP 上的 `cellhive.logical_id`、`cellhive.attempt` 和 `cellhive.producer_links` 追踪。全部具体复核问题已关闭，见验收记录。

- **定位**：CellHive 控制面扩展，不声称 Cloudflare 提供同名、同语义 API。无副作用 DLQ peek 不得复用 claim；按 ID ack 走 owner/capture，缺失 ID 幂等成功。keyset cursor 绑定 namespace/DLQ，body 明确为 base64，返回原消息来源和失败尝试次数。
- **删除**：KV/Queue revoke 和 cleanup job 在 control cell 同事务提交，快照物理 scope（KV 支持自定义 ID）、主 Queue 引用的 DLQ。删除栅栏先于删除成功响应建立；所有原生 data 请求/consumer 及异步副本写入点查栅栏，不依赖短 TTL binding cache。清理按 scope owner 执行，停止 capture/排空请求、删除 SQLite/WAL、wake 和全部 LTX；保留无业务数据的 owner-generation 与资源 epoch fence，拒绝旧 epoch 上传/恢复。后台 bounded pass、租约/失败次数/退避、手动 retry；完成前禁止同名/同 scope 重建，共享 scope 拒绝破坏性删除。重建沿用单调 owner epoch，旧节点本地副本按 epoch floor 失效。
- **Queue 边界**：删 Q 覆盖 Q 的全部消息（普通/延迟/作为 DLQ 自身收到的消息）与 ledger；可按持久来源删除独立 DLQ 中由 Q 转来的 dead letters，但不删除 DLQ 资源或其他来源消息。旧消息缺 provenance 时返回可查询失败，须 preview/ack 后重试，不猜测归属。purge 保持只清空消息。异步 upload spool 遇持久删除错误丢弃旧 payload；recovery 跳过已删除 epoch，不阻塞同 session 活资源恢复。已 sealed follower recovery logs 仍服从原 session 回收生命周期，不承诺立即逐资源抹除历史副本。
- **调用记录（2026-11-20 修订）**：不再有 invocation cell，也不再在执行前写 running。每个 Queue batch、Cron attempt、Workflow lease 和 HTTP fetch 在结束时导出一条 OTLP 日志；`invocation_id` 与 `logical_id` 的算法见 `docs/operations.md`。console、异常 stack 和 handler 返回值不进 Queue/Cron/Workflow 完成记录。Tail ring 继续独立工作。导出失败不能把业务成功改成 500。
- **预算/查询**：~~namespace 内 `__invocations__/main` SQLite，7 天/10,000 次历史~~（2026-11-20 已删除该表及查询端点）。控制面不提供分页历史；console 见 Tail。`CELLHIVE_TENANT_LOG_CAPTURE=off` 仅关闭 native Tail；是否导出完成记录和 fetch 摘要仍由 `CELLHIVE_INVOCATION_LOGS` 控制。已存在的旧 cell 不因这次修订被删除。
- **协议发布**：新旧 cleanup/fence writer 不得混跑；先升级所有副本/恢复/consumer writer 再开放删除 API。详情/接口/验收见 `operations.md`、`superpowers/specs/2026-10-15-resource-operations-and-invocations.md`。

---

## ADR-207 平台文档与管理前端运行在 CellHive Worker（2026-10-15，实施中）

- **决策**：CellHive 的在线 AI 文档、Skill bundle 和未来管理平台前端都作为专用 Worker 发布到同一个 CellHive 集群和对象存储；文档使用 `platform/docs`，管理前端使用 `platform/admin`，均以 Assets/Worker 版本管理、域名路由和 rollback。多个前端项目不再分别部署到外部静态托管平台。
- **边界**：`cell-agent :8082` 仍是控制面 API，长期桶凭据、控制 cell、资源写入和管理鉴权留在 cell-agent；前端 Worker 只能通过受保护的 Admin API/公开只读 API 访问控制面，不能持有 root key、桶凭据或 internal token。Admin API 不因托管前端而变成租户通用 Worker binding。
- **发布**：仓库源文件 `docs/ai/`、`skills/` 和未来 `platform-admin/` 构建为静态/Worker 产物，通过 `cellhive wrangler deploy` 发布；每次发布生成不可变 bundle/assets/version，active pointer 切换，失败可 rollback，未引用版本由 GC 清理。Skill installer 只访问 docs Worker 的公开 manifest；CLI profile/token 不进入前端产物。
- **域名**：当前推荐分域：`docs.<base>` → `platform/docs`，`admin.<base>` → cell-agent 控制面（CLI/Wrangler），未来管理前端使用 `admin-ui.<base>` → `platform/admin`。不要求文档、控制 API 和前端共享一个 host；若未来采用单域路径，必须由边缘代理明确分流 `/v1/*`、`/client/v4/*`、`/docs/*`，不能让 docs Worker 抢走 CLI 控制请求。
- **在线文档协议**：`/ai/catalog.json`、`/ai/manifest.json`、`/skills/manifest.json` 和 `/skills/<name>/...` 是 docs Worker 的版本化公开只读资源；`cellhive skills update` 和 shell/PowerShell installer 使用 manifest 校验版本和路径。文档源仍以仓库为准，在线站点是发布产物。
- **理由**：减少独立部署项目和凭据面，复用 CellHive 已验证的 Assets、版本、路由、对象存储、GC、rollback 和真实 workerd E2E；同时保持控制面与前端不可信边界。

---

## ADR-206 Workers Static Assets 部署契约（2026-10-15，实施中）

- **目标**：同一份标准 Wrangler assets 配置可用于纯静态 React/Vite 产物与 Worker+assets；支持原生 CLI、官方 Wrangler 上传、生产及本地开发。生产保持 stock workerd、唯一 cell-agent 桶凭据和点查热路径。
- **配置**：`directory`、`binding`、`html_handling` 四模式、`not_found_handling`、`run_worker_first` bool/最多 100 条 glob（否定规则优先）。无 main 的部署由平台创建固定 404 bundle，版本 assets 配置记录 `assets_only`；平台 stub 固定到版本 token，租户不得选择 namespace/worker/token。
- **路由**：worker-first 直接返回 Worker 响应（包括 404）；assets-first 区分资源命中和 not-found handling。导航优先受 compatibility date/flags 控制，显式路径数组关闭自动导航检测；ASSETS.fetch 只进入资产服务，不递归用户 Worker。HTML canonical redirect 为 307；保留查询参数。SPA fallback 遵循官方资产服务行为，不按扩展名自行过滤。
- **发布**：资产逐键条件创建，相同字节重试幂等，冲突失败；manifest 点查校验完成后才激活版本。`.assetsignore` 使用 gitignore 风格匹配，元数据文件只作配置不公开。CLI 本地 build.command 与 assets-only 均需真实验收；服务端不执行构建命令。
- **部署**：边缘继续由运维管理，但仓库提供可用 Compose/Helm 配置与 React/Vite 示例；不声称自带全球 CDN 或所有 SSR 框架完全兼容。
- **验收依据**：CF 官方 Static Assets binding、worker-script、single-page-application、HTML handling 文档及固定 Wrangler/Miniflare 实测。实施进度与边界记录在 `docs/static-sites.md`，未运行的验证不得标为通过。

---

## ADR-185 租户 env 完全由用户拥有：零平台键

- **背景**：ADR-184 把传输与凭据收敛到平台侧 stub，但仍把 `CH_PLATFORM` 写入 loaded Worker 的 `env`，并因此保留 `CH_*`、`CELL_*`、`__cellhive*` 与历史平台名称。平台键即使没有直接暴露凭据，仍占用用户命名空间，也允许租户代码直接触达平台能力。
- **决策**：
  1. **零平台键、全部名称归用户**：tenant Worker 与 DO facet 的 `env` 只包含用户声明的 version `vars`、用户命名的 binding stub，以及未来以同一规则注入的 secrets；不注入任何平台系统键，不保留任何名称或前缀。`CH_*`、`CELL_*`、`__cellhive*`、`PLATFORM`、`LOG_*`、`WF_*` 等任意合法名称均属用户。控制面删除 `ReservedEnvPrefixes`、`ReservedEnvNames`、`ReservedEnvName`，deploy 的 var/binding 与 secret put 不再返回 `reserved_env_name`；保留名称格式、重复用户 binding、配置 schema、资源登记和不支持 binding type 等无关校验。
  2. **Workflow 以 capability 参数传递**：可信 user-runtime internal host 创建 `WorkflowBridgeTarget extends RpcTarget`，由该 target 留存宿主 env，并固定 `namespace`、`worker`、`workflow`、`id`、`run`；再经原生 JSRPC 作为 `CellHiveWorkflow.handleRun()` 参数传给 wrapper。不能用 `ctx.exports.X({props})` 生成的 `ServiceStub`：pinned stock workerd `1.20260916.1` 会在跨动态 `workerLoader` 边界时拒绝序列化（需要 experimental）。wrapper 用闭包构造交给租户 `run(event, step)` 的 Cloudflare 形状 `step`；capability 不进入 tenant `env`，不直接交给租户 workflow 类，固定 op 表继续拒绝原始路径、身份覆盖和跨租户参数。
  3. **日志使用 stock workerd 原生 Tail Fetcher**：pinned `workerd 1.20260916.1` 的 `WorkerCode.tails` 要求 `Fetcher[]`，不是 capnp service designator；旧 spike 传 `[{name:"tenant-tail"}]` 才触发类型错误。可信 user-runtime/do-runtime host 现在用 `ctx.exports.TenantTail({props:{namespace,worker,version}})` 创建 Fetcher 并挂到动态 Worker。Tail entrypoint 独占 log-role token 与 private transport，将 `console.*`/未捕获异常批量写入 `/v1/internal/logs`；身份只取宿主绑定的 `ctx.props`，不信任事件 `scriptName`（动态 Worker 为 null）。日志 best-effort，不影响租户请求。
  4. **租户 env 仍为零平台键**：Tail Fetcher 是 `WorkerCode` 的宿主 capability，不进入 tenant `env`；不得向 tenant 注入 log sink、token、URL 或 transport。若未来 pin 改变 `tails`/transfer 语义，真实动态-tail 测试必须 fail closed。
- **边界**：可信宿主 Worker 自己的 env 可以持有 `CELL_URL`、角色凭据、private outbound 和 loader；它们不得复制、枚举或暴露给 loaded Worker。租户 global outbound 仍为 public-only；不修改/fork workerd，RPO=0 与既有 binding 权限边界不变。
- **取代范围**：仅取代 ADR-184 中「保留命名空间（防用户命名冲突）+ 平台键压到 2 个」这项，以及其中 tenant env 保留 `CH_PLATFORM`、部署/secret 拒绝保留名的结论；ADR-184 的平台侧 stub、DO fetch 形 RPC、workerLoader 与固定-op 安全边界继续有效，除与本 ADR 冲突者外不变。

---

## ADR-184 租户 env 零平台传输：DO/Workflow/Vectorize 平台侧 stub（WDL 对齐）✅实现

- **背景**：`PLATFORM`（指向 private-outbound 的 service binding）此前注入租户 env，供 DO/Workflow facade、vectorize facade 与 log-tail 出网。它虽无凭据，但让租户代码可以把它当通用私网出口（探测/扫描）。ADR-074 已把角色令牌移出租户 env；本 ADR 移出**传输本身**。
- **决策**：
  1. **平台侧 stub**：`bindings.js` 新增 `DurableObjectNamespace`（`get(id)` 返回 `DOStubTarget extends RpcTarget`，显式 `fetch`/`rpc` 方法）、`WorkflowBinding`（create/get/sendEvent/list；get 返回 `WorkflowInstanceTarget`）、`Vectorize`、`WorkflowSteps`（`call(path,method,body)`）、`LogSink`（`send(ns,worker,batch)`）。`bindingStub` 增加 do/workflow/vectorize case，`CH_FACADE_SPEC` 因此恒为空。
  2. **租户 env 只剩 stub 与名字元数据**：`PLATFORM`/`CELL_URL` 不再注入；DO 只给绑定名元数据（模块作用域常量，无 token/spec），WS 的 owner 查询与 **shard ticket** 由平台 worker 内部完成（do-runtime 的 connect 只认 ticket，不需要 scope token）；workflow 身份（ns/workflow/id/run）与日志身份（ns/worker）绑进 `CH_PLATFORM`（`PlatformBridge`）的 **props**，不再以 `WF_*`/`LOG_NS`/`LOG_WORKER` 出现在 env。
- 3. **DO WebSocket 全链路走 `fetch` 形 RPC（无租户传输）**：workerd 只对「方法名 `fetch` + 单个 Request 参数」保留 fetch 语义（流式 + 101/WebSocket 回传），其它名字或把 id 放成前置参数都会退化为普通 RPC、WS 无法序列化（pinned workerd 实测：`Could not serialize object of type "WebSocket"`；同一 101 从 `RpcTarget` 方法返回同样失败）。因此带 DO binding 的公开 loader 必须调用 `CellHiveHost.fetch(request)`，租户 DO facade 调平台侧 `DurableObjectNamespace.fetch(request)`；无 binding Worker 由 ADR-193 直载默认 fetch，仍保持 fetch-shaped RPC。DO id 经共享常量 `DO_ID_HEADER`（`x-cellhive-do-id`）随 Request 传递，平台侧读完即从请求上删除；租户侧 `makeDOFromStub` 只在 CF 形状的 `get(id).fetch(...)` 上补该 header。owner 查询、scoped token、shard ticket 全在平台 worker 内完成，**租户 env 无需任何 WS 传输**。`TestTenantDoWebSocketPassesThroughPublicLoader` 覆盖外部客户端→`:8081`→tenant→DO 的 101/双向帧，`TestTenantDoWebSocketCrossesRpc` 覆盖 tenant 内部消费 DO socket。
  4. **workerLoader 语义（实测）**：`ctx.exports` 是**宿主 worker mainModule 的导出集** → 新增 stub 类必须同步 `export {...} from "bindings.js"`（user-runtime 的 loader.js/internal.js、do-runtime 的 host.js）；**方法返回值若是 Proxy，不被 RPC 认作 RpcTarget**（"receiver does not implement"）→ 平台侧只暴露显式方法，任意名由租户侧 Proxy 转成 `(method,args)`。
  5. DO 传输经**模块级缓存**（`doTransports`）跨 RPC 实例保持 owner hint（workerLoader 可能按调用实例化 entrypoint）。
  6. **stub 参数受限（安全边界）**：数据型 stub 不暴露原始 path/身份参数——`WorkflowSteps.call(op,params,body)` 的 `op` 走**固定表**（13 个 workflow 内部端点），`ns` 由 props 强制为调用方 worker 自己的命名空间（参数里的 `ns` 被忽略）；`LogSink.send(batch)` 的 ns/worker 同样来自 props；各 binding stub 的资源名/scope 由 props 固定。故租户即使直接调用这些 stub 也无法把 internal 角色令牌变成开放中继或跨租户操作。
- **理由**：租户 env 不再含任何通用网络出口；私网可达面收敛为「DO WS 的 cluster-only 窄绑定」，其余全部在平台 worker 内完成。与 CF 的一致性提升（CF 租户也只有 namespace 语义的绑定）；与 WDL 的实现方式一致。
- **代价/边界**：DO WebSocket 与普通 DO 调用共用同一个平台侧 stub，**无额外网络跳**（平台 worker 直接连 owner）；租户 env 中已无任何凭据（scoped token 只在平台 worker 内使用，shard ticket 由平台侧 mint 并只发给 owner）。任意 DO 方法仍走 `rpcObject(id, method, args)` 数据通道（ADR-162），因此**返回 RpcTarget/子对象的方法仍不支持**（与 CF 语义的已知差距，未变）。
- **残留**：`CH_FACADE_SPEC` 机制保留但**恒为空**（全部 kind 已 stub 化），作为"新 kind 未处理"的哨兵——非空时打 `console.error` 而非静默丢弃。
- **[ADR-185 仅部分取代] 保留命名空间（防用户命名冲突）+ 平台键压到 2 个**：本项关于 `CH_*`/`CELL_*`/`__cellhive*`、历史平台键的保留和 tenant env 注入 `CH_PLATFORM` 的结论，已由 ADR-185 取代；本 ADR 其余平台侧 stub 与传输结论不变。
- **验证**：`internal/userruntime`（DO fetch/RPC、DO owner hint 直连、vectorize、log tail、workflow 全套、`TestTenantEnvHasNoPlatformCredentials`=PLATFORM/CELL_URL 缺席、`TestTenantWsBindingNarrowed`=窄绑定 allow 生效）、`internal/doruntime`（DO/facet 全套）；`make build/vet/test` 54 包 + `make js-test` 全绿。

---

## ADR-181 凭据收敛与能力令牌委派（a+b 已实现，收敛设计）✅部分实现

> 历史记录：旧 scoped token/`iss` 与注册表建议已由 ADR-304 替代。现行无状态 issuer 使用 namespace pattern kid 和独立 JWT key 域，明确接受 root 轮换作为泄露 key 的止损方式，不实现 per-issuer kill switch。下文保留原始决策及当时测试，不作为本次修订验收证据。

> 状态：**凭据收敛的 (a)+(b) 已实现（2026-09-20）；8 凭据收敛/非对称（档 1–3）仍为设计，
> 未实现**。本 ADR 记录收敛设计与已落地部分。

- **已实现（2026-09-20）**：
  1. `internal/scopedtoken`：新增 `Iss` claim（空值仍产出 ADR-074 的 canonical 字节，字段序 `ns,kind,name,iss,exp_ms`）；段级 glob `MatchKind`/`MatchName`（`*` 任意、`pre*` 前缀、否则精确，**逐段锚定**，`acme` 不匹配 `acmex`）；`IssuerKey(scope,iss)=HKDF-SHA256(scope,nil,"issuer/"+iss,32)` 与 `VerifyIssuer`（未验签的 `Iss` 仅用于选 key，伪造者无对应 key 无法签名）。
  2. `server.scopeAuth`：改用 `VerifyIssuer`；**delegated（`Iss != ""`）强制 `exp`**、按 ns/scope 授权（跳过 `HasBinding`）；平台令牌（`Iss==""`）仍走注册绑定 ACL。**ns 始终精确**（隔离边界）；`kind`/`name` 支持 glob；token 派生的资源（kv/vectorize/service/do）**拒绝通配 name**（无法解析 cell）；资源在请求里的 kind（d1/r2/queue/workflow）支持通配。
  3. CLI（**统一签发入口**）：`cellhive creds issuer <name>` 打印派生 issuer key（供可信租户平台持有，vwork 不持 root）；`cellhive token --ns --kind --name [--iss <issuer>] [--ttl 5m] [--key <b64>]` 签发 scoped token（`--key` 让委派方不持 root 也能签；委派令牌强制 `--ttl > 0`）。
  4. 验证：`internal/scopedtoken`（glob、issuer key/verify、canonical 字段序）、`internal/server TestScopeAuthDelegated`（glob 命中/落空、跨 ns 拒绝、强制 exp、kv 通配拒绝、错 issuer 拒绝）；`make build`/`vet`/`test` 全绿。
- **未实现（下一步）**：外部数据面入口（`ExternalHandler` 只挂数据面 + 公开 8 凭据收敛全景）；**委派模型**：`issuer`（vwork 等入口）持由其 `iss` 派生的签名密钥（当前不按 ns 收窄，故可签任意 ns——对应"入口管多个 ns、可委派所有 ns"），**每请求现签短 `exp`（30s–5min）** 的 scoped token；cell-agent 只做无状态验签 + 强制 exp + authorize + 请求 ns == token ns，不做动态 epoch/吊销表。撤销靠"委派方停签 + 短 exp"；per-user/跨 ns 隔离由委派方自律（信任声明）。
- **对称不能合，非对称才能合**：终态引入单一 Ed25519 签名密钥对替代全部 HMAC 签名密钥——私钥只在一处（cell-agent/专用 issuer），其余组件只持公钥，验证者不可伪造；loader 不再本地签，scoped token 改由 cell-agent 在加载期（冷路径）下发（do-runtime 已如此）。
- **key 泄漏必须留最小止损**：`issuer` 密钥泄漏时，纯无状态 + 短 exp **不构成止损**（攻击者可无限现签新 token）。必须二选一并显式记录：(a) 一份 per-issuer 注册表（`{key_version, active, allowed_ns}`，控制面 + TTL 缓存，量级为"每个入口一行"）；或 (b) 接受"整平台换 root"。**推荐 (a)**。
- **理由**：把"全局权"表达成"具名 issuer + ns 范围"，而非"所有组件共用 root"；用非对称把"验证"与"签发"解耦，从而在不牺牲隔离的前提下减少密钥数量；用短 `exp` + 委派方自控替代服务端逐 token 状态，保持热路径无状态。
- **未实现 / 待定**：issuer 取 per-ns 还是 `issuer×ns`；allowlist 存放（控制面保留前缀 vs 静态配置）；是否引入 `jti` 吊销表；引导凭据（bootstrap）；外部 API key 管理 API、审计归属、按 key 限流；外部令牌与 role 令牌的 header/入口区分。

---

---

## 待定（🕓）

无。历史待定项均已定稿：bundle/assets 读取路径 → **ADR-030**；路由投影下发 → **ADR-031**；管理后台/身份模型 → **ADR-036**。

## 待 P0 确认（⏳）

- workerd actor SQLite 是否为 WAL 模式、可被外部只读打开、checkpoint 可对齐（决定 WAL 捕获可行性）。
- **跨节点"捕获→cell-agent→证明"的 p50/p99**（DO 写 ack 热路径）。
- do-runtime **冷激活/恢复**时间（临时盘）。
- cell-agent 集群在 DO 写复制下的吞吐上限。
- bucket 供应商条件写实测（S3 兼容对象存储）。
- 兼容日期/flag 表与固定 workerd 的对应关系。

---

## 修订记录

- ADR-194：gated DO 多 Pod 闭环（per-host manifest、claim 后派发前恢复、drain-before-cancel、双 Pod RollingUpdate/PDB；无门 runtime 强制单副本 Recreate；真实 k3d 验收入口）。
- ADR-003：由"独立无状态 `cell-router` 服务"改为"**Go 库 + 本地端点**"。
- ADR-006：由"WAL sidecar → S3"改为"**WAL → cell-agent**；owner 记录指 do-runtime"。
- ADR-008：明确默认捕获路径为"上报 cell-agent"。
- ADR-011：`do-runtime` 由"StatefulSet + 本地 PV"改为"**弹性、本地盘可临时**"。
- ADR-012：由"独立 `control` 服务"改为"**并入 cell-agent**（分监听/分鉴权）"。
- 新增 ADR-017 ~ ADR-025（去 gateway、固定/弹性分层、数据落位、双端口、桶角色、唯一桶凭据、ownership、无心跳）。
- ADR-057：无（compaction GC 并入 ADR-056）。
- ADR-107：DO 会话策略 + 删除锁（对齐 CF）。
- ADR-108：owner epoch 单调 generation（Claim 统一走持久 gen 计数器；活租约不再自我 bump；修 epoch 复用）。
- ADR-109：DO 租约 TTL 可配（`CELLHIVE_DO_LEASE_S`）+ 持久对象登记索引（`CELLHIVE_DO_OBJECT_INDEX`，默认关）。
- ADR-110：bundle GC（两阶段标记 + 宽限期；引用集=所有版本 bundle + service pin；默认关）。
- ADR-111：assets GC（`internal/objgc` 泛化；引用集=各版本 `AssetsSHA`；admin/CLI `gc assets`）。
- ADR-112：Queue `max_concurrency`（`Consumer.MaxConcurrency`；每 Pass 一波并发派发，默认 0/1=串行）。
- ADR-113：R2 multipart（服务端分片暂存 + 内存拼装；facade `createMultipartUpload`/`resumeMultipartUpload`）。
- ADR-114：dev CLI assets 对齐生产 loader（`_headers`/`_redirects`/`not_found_handling`/worker 回退；`make cli-test`）。
- ADR-115：路由读取两段式（per-host 指针 + 按版本 worker 详情）+ 服务端投影缓存/revision + loader LRU/单飞/SWR/退避 + 失所有权 forget 本地 cell。
- ADR-116：路由撤销加速（轮询 `/v1/control/routes` 的 ETag）与未知 host 查询节流。
- ADR-117：单控制库 + 关系表（取代 ADR-060 的按 app 分片；`meta.rev` 驱动投影缓存；`version_bundle_refs` 表）。
- ADR-118：无主写路径（`forwardOrClaim` 透明认领/转发；控制面写也在内部监听；KV/D1/Queue/Workflow/控制面接线）。
- ADR-119：Queue 消费者归属（`queue.OwnerGate`，只由 owner 消费）+ runner 写经 `CaptureWrite`（RPO=0）。
- ADR-120：读转发给 owner（KV/D1 只读/workflow/控制面读）+ 转发重试分类（dial 失败与 409 各重试一次；Ambiguous 不重放）。
- ADR-121：写路径所有权审计，补齐 `timer/upsert`、`kv/expire`、`do/alarm/upsert` 的 gate 与捕获。
- ADR-122：本地磁盘账本 + 字节预算 + LRU 驱逐（owned 文件永不删；`Forget` 变可选；磁盘指标）。
- ADR-123：owned 文件安全回收（L1 manifest 覆盖 → LRU 可删）+ 磁盘高水位反压（readyz/claim/写认领 503 + 释放空闲 cell）。
- ADR-124：`cellhive deploy --config wrangler.jsonc`（Go 侧解析+映射+预检+打包，`internal/wrangler`）；修正 dev/服务端对 `ai`、`workflows` 的过时判定。
- ADR-125：Hyperdrive 绑定（只给连接串，平台不做连接池；facade 为普通数据对象；dev 走 Miniflare `hyperdrives`）。
- ADR-126：loader 缓存 id 加入版本号（修「同 sha 只改 binding/vars 的部署不生效」）；含可证伪的 e2e。
- ADR-127：版本号贯穿内部派发路径（service/DO invoke+alarm；queue/cron/workflow 的 body 亦带 version）；isolate/facet 键含 version（含两条可证伪 e2e）。
- ADR-128：queue/scheduled/workflow 派发按版本解析 binding spec 注入 env（`/v1/internal/worker/bindings?version=`）；顺带修每次派发重复下载 bundle；内部 loader id 与公开入口统一。
- ADR-129：Hyperdrive = 注册资源（origin URL 信封加密存储，`/v1/internal/hyperdrive` 按名解析；内联 URL 兼容）；两条读取路径 + CLI/dev 接线。
- ADR-130：本地连接复用 = DO 内持有连接（实测普通 worker 不能跨请求复用 socket）；`CELLHIVE_TENANT_OUTBOUND` 可放出网类别（默认 public）。
- ADR-131：控制面 schema v2 + 域名/路由模型（**已实现**：软删+purge 循环、bindings 派生表、hosts 验证与 loader 门控、内置域 `<ns>-<worker>.<base>`、JWT 按 ns 授权 + 审计主体、列表分页、路由挂载剥离）。
- ADR-132：移除边缘配置下发（删 `GET /v1/internal/traefik` 与 `CELLHIVE_ADMIN_HOST/_ADMIN_BACKEND_URL`）；边缘（反代/云 LB）由运维静态配置，平台只保证 loader 级 host 门控。
- ADR-133：域名不做 DNS 校验（登记即授权）：删 `domain verify`/验证循环/`CELLHIVE_DOMAIN_VERIFY`·`CELLHIVE_DNS_RESOLVER`；host 唯一性/409/审计/`domain rm` 保留，校验字段与状态机保留备用。
- ADR-183：KV TTL 放开 60s 下限（平台要求，vwork 迁移开放项 3）：`expirationTtl` 接受任意正整数秒，`expiration` 仍须在未来；技术依据——过期是**双机制**：读路径惰性过滤（`expires_ms > now`，get/put-if/incr/list 全部带该条件，过期即刻不可见）+ timer 清扫（`kv-expire` 按最近到期武装、`CELLHIVE_TIMER_INTERVAL` 秒级）只负责空间回收，故 60s 下限从来不是技术必需（ADR-176 是对齐 CF 的人为收紧）。影响：与 CF Workers KV 的显式差异（CF 拒 <60s），wranglercompat 不含该校验（已核实），JS facade 直传；`internal/server TestKVTTLAndMetadataE2E` 用例更新（59s 接受）。
- ADR-182：KV 条件写与原子自增（超 CF API 的能力）。**条件写是原子存在性判定（`absent`/`present`），不是版本 CAS**——先后否证两版：① cell txid 守卫（cell 级计数器，无关 key 写入也推进，伪冲突）；② per-key version 列（实现对，但评审发现 vwork `onlyIf` 只有 `"absent"|"present"` 两个字面量，无值/版本比对，version 令牌是过度设计——`sqlite` 单写者 + 同事务 `EXISTS` 判定即原子）。终版：`put?if_exists=absent|present`（`cellstore.PutTxIf` + `PutTxCondition`，存在性判定与写入同事务，条件不满足整体回滚不推进 txid 不捕获，HTTP `200 {applied:false}` 对齐 vwork 布尔语义而非错误码）；过期行计为 absent（锁 + TTL 过期后可重新获取）。`POST /v1/kv/incr?by=`（默认 1，可负）单事务读-加-写（`IncrTx`/`IncrTxIn`，溢出/非整数 `400 not_integer`，纯加保留原 metadata），支持可选 `if_exists` 守卫。动机：vwork 平台适配层需要 `put(onlyIf)`/`incr` 语义（锁/幂等/计数器），SQLite 单写者 + `writeMu` 使事务内判定天然原子。schema 零变更（version 列已从终版移除）。
- ADR-185：tenant env 完全由用户拥有：零平台键、零保留名；`CH_*`/`CELL_*`/`__cellhive*`/历史平台名均可作用户 var、secret 或 binding。Workflow 改由可信 host 创建持有宿主 env 与 dispatcher-bound 身份的 `WorkflowBridgeTarget extends RpcTarget`，作为原生 JSRPC capability 参数交给 wrapper；不用 pinned workerd 无法跨动态 loader 序列化的 `ServiceStub`。日志优先 stock workerd Tail Worker，固定版本动态-tail spike 不通过则关闭平台日志，绝不恢复 env 注入。
- ADR-184：租户 env 零平台传输（WDL 对齐）：DO/Workflow/Vectorize 改为**平台侧 entrypoint stub**（`ctx.exports.X({props})`，:7001 传输与 scoped token 全在平台 worker）；**DO WebSocket 也走同一条 stub**——公开 loader→`CellHiveHost.fetch(request)` 与租户 facade→`DurableObjectNamespace.fetch(request)` 两个 workerLoader 边界都保持 fetch 形 RPC，id 经 `DO_ID_HEADER` 随 Request 传，101 + socket 原样跨 RPC，因此不再需要 `CH_DO_CONNECT`/`CELLHIVE_CAP_WS`；workflow step 回调与租户日志 ring 分别走数据型 `WorkflowSteps`/`LogSink` stub（后合并为 `PlatformBridge`）；`PLATFORM`/`CELL_URL` 不再进入租户 env。关键实现事实：workerLoader 的 `ctx.exports` = **宿主 worker mainModule 的导出集**（新增 stub 类须同步 `loader.js/internal.js/host.js` 的 re-export）；**只有「方法名 fetch + 单个 Request 参数」的 RPC 才保留 fetch 语义**，只有它能携带 WebSocket 101（pinned workerd 实测；WDL 的 `fetchObject` 同形）；**方法返回的 Proxy 不被 RPC 认作 RpcTarget**，故任意 DO 方法名由**租户侧 Proxy**（`facades.js makeDOFromStub`）转发为 `(method,args)` 数据；其保留名/`CH_PLATFORM` 结论由 ADR-185 部分取代。
- ADR-181：凭据收敛与能力令牌委派（**a+b 已实现**：scoped token 段级 glob + `iss`/`IssuerKey`/`VerifyIssuer` 委派签发，`scopeAuth` 对外部令牌强制 exp/跳 HasBinding，CLI `creds issuer <name>`；**8 凭据收敛/非对称仍设计**）：按信任边界分三类凭据；对称不能合角色、非对称才能合；最小分发；per-issuer kill switch vs 换 root 取舍；log 独立、secrets-root 移出 root；分档 1→1.5→2→3。
- ADR-179：指标按命名空间归属（ns 维度，有界标签）+ 绑定 span 带租户属性。
- ADR-178：日志带 trace 上下文 + 多租户可观测性参考管线（OTLP push + Collector + 后端 org/stream 隔离；指标内部 pull）。
- ADR-177：wake 索引不落后于 timer（先发布 + fail-closed + 认领时重建 + 有界轮转修复）。
- ADR-176：KV 写入校验对齐 Cloudflare（key≤512B、metadata≤1KiB、expiration 须在未来）；其 `expirationTtl≥60s` 下限后由 ADR-183 取消，现接受任意正整数秒。
- ADR-175：兼容性收口（DO WebSocket→`/v1/do/connect` 接线 + ticket、R2 `writeHttpMetadata` 本地包装、DO alarm 身份/storage_id 与 scheme 修复）。
- ADR-174：示例兼容性修复（KV `put` 体类型、legacy DO 类包装为 facet、DO 响应状态/content-type/`x-cellhive-do-app` 透传、R2ObjectBody `body`/`writeHttpMetadata`）。
- ADR-173：日志订阅的 fleet 广播（`POST /v1/internal/logs/subscribe` + lease 节点名单，best-effort、每 worker ≤25s 节流）。
- ADR-172：租户日志可选 OTLP logs 导出（`CELLHIVE_OTLP_LOGS=off|tail|all`，默认 off；`tail` 由 `cellhive tail` 的 TTL 订阅门控）。
- ADR-171：upload spool 断电安全（tmp fsync → rename → 每次 publish/remove 后叶目录 fsync，父目录创建项记忆化；`/metrics` spool fsync 计数/耗时）。
- ADR-170：DO 输出门跨文件并发捕获（`dosupervisor.Concurrency`）+ `orderedDispatcher.sweep` 生产接线。
- ADR-169：purge 数据侧改 `objectstore.ListPage`+`bucket.PagedLister` 游标分页删除（内存有界）。
- ADR-168：R2 list 的 `include`（按需逐对象 metadata）与 `delimiter`/`delimitedPrefixes`（扫描上限 10000 + cursor）。
- ADR-167：标准 OTel OTLP/HTTP 追踪导出（官方 SDK；Go span + JS 经 `/v1/internal/telemetry/spans` 汇总；`CELLHIVE_OTLP_ENDPOINT` 可换后端；修复 ADR-146 binding 传播残余）。
- ADR-190：修复 JS OTLP span 身份重写与错误父子链；保留上报 trace/span/parent ID，`do.gate` 成为 `do.invoke` 子 span并向 supervisor 传播自身 context。
- ADR-193：无 binding 的公共 fetch 直载租户默认入口，删除多余平台 wrapper 转发并支持默认导出 `WorkerEntrypoint`；有 binding/dispatch/DO WebSocket 保持原 wrapper 路径。
- ADR-166：可观测性 batch 2（replication_bytes shipped/received、waker_fires{kind,outcome}、do-supervisor `/metrics` + host `/internal/do/stats` 上报 do_*）。
- ADR-165：可观测性指标 batch 1（binding_calls/durability_proof histogram/owner epoch+takeover/projection_version/peer hedge；仍待 replication_bytes、waker_fires、do_*）。
- ADR-164：peer 自适应 hedge（默认自适应、`0`=单份、adaptive=4×最近最慢≥250ms 且封顶）+ spool 按 `ltx.Header.ID()` 幂等（重试/重连/hedge 副本安全）。
- ADR-163：R2/D1 契约保真（R2ObjectBody 全字段 + `put` http/custom metadata/checksums + `head()`；`r2meta/` sidecar；`bucket.Statter`；D1 `last_row_id`/`changed_db` + `D1_ERROR` 错误形状）。
- ADR-162：DO 调用支持 RPC（`kind:"rpc"` tagged JSON 信封 + host→facet 原生 JSRPC；8 MiB；`getByName`；Map/Date/ArrayBuffer/环保真；保留名/超限/错误信封）。
- ADR-161：LTX 压缩运行期开关 `CELLHIVE_LTX_COMPRESSION`（默认 true=WAL3/LZ4；false=WAL2 固定帧不压缩，解码/GC 两者兼容）；A/B 证明压缩对 capture-ON 写吞吐无可见代价。
- ADR-160：cell-agent 侧运行期 VFS 懒读（按页冷启动）：`internal/pagedvfs`（包装默认 VFS 的 fault-in `sqlite3_vfs`、稀疏 cut 文件、hydration 位图、同步 fault、`SQLITE_IOERR_READ` fail-closed）+ `replica.PageFetcher` 页源 + `Store.Paged` hook（< `CELLHIVE_PAGED_MIN_BYTES` 整克隆）+ `SnapshotPages` 前 `HydrateAll` + 后台 `CELLHIVE_PAGED_HYDRATE_MBPS`；实测点读 8/771 页、整对象读 3KB/3.1MB。DO 侧仍待 FUSE。
- ADR-159：SQLite 驱动换 CGo（mattn/go-sqlite3）+ 官方 vec1 ANN 静态编入（构建 tags、`sqlite3_auto_extension`、`-march=x86-64-v3`/NEON）；Vectorize 存储/检索改为 vec1 vtab（flat 精确默认 + `vectorize rebuild` 建 ANN），API/端点/CLI 形状不变；dot-product 显式拒绝；旧 ADR-158 cell 自动迁移。
- ADR-158：Vectorize 绑定（注册资源 + 不可变 dims/metric 配置 + cell 内 float32 存储 + Go 精确 KNN + CF 兼容 score/filter/namespace；facade 注入 `env.<BINDING>`，资源=index_name；CLI `cellhive vectorize ...`；dev 明确不支持）。修订 ADR-014/ADR-065 对 `vectorize` 的"拒绝"。
- ADR-157：资源管理下放到各功能域（`POST|GET|DELETE /v1/<kind>/resources`）+ 每域 metadata-only stats（`/v1/<kind>/stats`）+ 旧控制面路径别名 + KV `kv_expires` 索引真 bug 修复 + `/metrics` 补齐 bucket/list/owned/resident。
- ADR-156：vwork 运维接口（`DELETE /v1/control/resource` 吊销 + 墓碑立即生效；`/v1/control/queue/status`、`/v1/control/queue/replay-dlq`；user-runtime `/ready`+`/drain`+SIGTERM 自排空、do-runtime `/ready`；compose/k8s/Helm 探针改用 `/ready`）。
- ADR-155：Queue per-message `ack()`/`retry({delaySeconds})`（`DispatchResult`/`DetailedDispatcher` + 租户侧 outcomes + DLQ 语义）+ 延迟生产验证 + `message.body` 按 content-type 类型化。
- ADR-154：全栈 e2e 缺陷修复（timer body 缺 namespace、DISPATCH_URL 未配、event.cron 为空、queue MessageBatch 非 CF 形状/跨 isolate 丢属性）。
- ADR-153：兼容矩阵收口（bundler 外置 `cloudflare:*`/`node:*` 真 bug 修复 + flag 列表/CLI 镜像测试 + pin↔兼容上限绑定 + OpenNext/SvelteKit/Astro 验收 + D1 sessions 显式拒绝）。
- ADR-152：timers-and-dispatch 定稿（queue batch/lease/retry、timer batch/fired TTL、waker batch/fired TTL/**退避封顶**、timer cell 不 pinning 的决定）。
- ADR-151：scaling-and-ha 定稿（autoscaler 冷却 `CELLHIVE_AUTOSCALE_COOLDOWN`、rebalance 间隔/批大小、`CELLHIVE_PLACEMENT_AZ` 跨 AZ follower 选择）。
- ADR-150：根密钥文件 provider（`CELLHIVE_ROOT_KEY_FILE`，Docker/K8s `_FILE` 惯例）+ KMS 接缝 + mTLS 决定暂不做（记录理由与触发条件）。
- ADR-149：C 类环境本地替代验证（MinIO/RPO 多进程/延迟注入/mock OIDC/模型仿真/契约测试全部 PASS）+ 不可替代残余清单。
- ADR-148：CLI 兼容补齐（服务端 `dry_run` + `deploy --dry-run/--var/--secrets-file` + `cmdCompat` 兼容组/结构化拒绝 + wrangler 前缀透传）。
- ADR-147：控制面 secrets 管理（`DeleteSecret`/`ListSecrets` 只列 key + CLI `secret delete|list` + 审计）；修 `secret list` 被 arity 误拒。
- ADR-146：W3C `traceparent` 传播（入口生成/透传 + wrapper + facades + cell-agent service/DO 出向）；props-bound facades 与后台 dispatch 的边界如实记录。
- ADR-145：R2 list cursor 分页 + 尺寸化（`bucket.PagedLister`：FS 有界选择 / S3 `StartAfter`+`MaxKeys`；HTTP 与 facade 返回 `truncated`/`cursor`）。
- ADR-144：service binding ACL（目标侧 `service_acls` + 部署期拒绝 + 运行期校验）+ 跨命名空间 service binding（`ns/worker` + `target_ns` 协议）。
- ADR-143：async 上传持久化重试队列（写前 spool + 启动重放 + 有界退避；失败从 dropped 改为 deferred）+ `/metrics` 上传指标。
- ADR-142：purge 闭环（可续跑 hook + `internal/purge.Purger` + `cellstore.ForgetPrefix`）：worker 删除清 DO 存储、app 删除清整 ns；桶/本地副本跨节点幂等清理；修 FS 桶按段内前缀无法列键的可移植性 bug。
- ADR-141：部署加固（非 root 65532 + Helm chart + `scripts/ci.sh`/GitHub Actions 门禁 + SA/PDB/NetworkPolicy/三类探针 + kustomize base/overlay 重构；全门禁 PASS 13/13）。
- ADR-140：do-supervisor 接线（do-runtime `-render-only` + supervisor 托管 workerd/续租/drain + compose profile `rpo0` + k8s base/overlay），DO 经输出门的端到端落桶已验证。
- ADR-139：可部署产物（单镜像 + pinned workerd + entrypoint 分发 + compose + kustomize manifests + Makefile 目标）。
- ADR-138：`cellhive wrangler` 前缀（wrangler 风格别名 + `wrangler.jsonc` 自动发现 + flag 翻译/引导）；真 wrangler 的 `CLOUDFLARE_API_BASE_URL` 兼容记为备选。
- ADR-137：单根密钥 HKDF 派生全部凭据 + 标准 AWS 桶凭据名 + 时长统一 Go 语法 + 目录派生/成对合并（99→85 个 env）。
- ADR-136：取消未实现的 gRPC 平面（内部统一 :7001 HTTP）+ 删 `CELLHIVE_GRPC_ADDR`/`CELLHIVE_CELL_AGENTS` + `ADVERTISE` 默认改 `:7001` + 接线日志尾缓冲（`cellhive tail --worker`）+ 统一 `DO_OBJECT_INDEX` 解析。
- ADR-135：review 遗留修复（purge 复活赛、捕获提交 epoch 栅栏、connect/invoke 身份与 storage_class 租约、DeleteNamespace 栅栏、Ensure 锁范围、JWKS/JWT 加固、JS 小项、CLI arity）。
- ADR-134：2026-09-17 review 修复批次：授权先于转发（rollback/asset/logs/apps/内部读镜像）、所有捕获写走 `Cell.Tx`（RPO=0 水位）、compat flags 真正生效、DO spec 带 version、hostView 毒化修复、service pin 按 sha、`makeDO` 重放收紧、owner 条件删除、Forget 排空/`ForgetWithVerify`、PageFetcher 连续性、recovery 不 seal 部分收集、WAL 自动截断、上传重试、`--config` 接受 hyperdrive。
- ADR-106：快速路径开关 + A/B 延迟量化。
- ADR-105：service fetch 本地化 + DO 调用方 1 跳（按 shard 签名的 owner ticket）。
- ADR-104：service 目标版本在部署时 pin。
- ADR-103：DO owner-hint（cell-agent 侧）省一跳。
- ADR-102：service binding 走同实例原生 JSRPC。
- ADR-101：resident 上限 + 所有权 rebalance（雏形）+ RPO=0 故障注入测试。
- ADR-100：D1 只读语句跳过捕获。
- ADR-099：timer/waker 规模化（bucket 唤醒索引 + 到期才扫；修 alarm 失效）。
- ADR-098：KV TTL 与 metadata（清理复用 timer/waker 激活）。
- ADR-097：KV 库必须有 id（不再写死 default）。
- ADR-096：cell 句柄 LRU + 空闲驱逐。
- ADR-095：写路径成本分解 + txid 内存镜像。
- ADR-094：单键写路径优化（per-cell 写串行化 + 窗口生效）。
- ADR-093：cell-agent 写路径优化（binding 缓存 / capture 调参；KV 批写已移除）。
- ADR-092：backend-A 捕获接线（cellstore → LTX → fleet → bucket）。
- ADR-091：CLI 资源命令（app/resource list、tail）+ assets 版本 token（deploy --assets-dir）。
- ADR-090：Bindings 迁移为 RPC entrypoint env（Phase 0 KV 试点）。
- ADR-089：DO 内 bindings（CF parity：shim 注入 env，`this.env.KV` 可用）。
- ADR-088：P5 协议版本化（reader-before-writer）+ 诊断增强 + 矩阵回归守卫。
- ADR-087：P4 发布日志/幂等部署/Admission/Autoscaler 信号。
- ADR-086：Workflows 自研引擎（shim base + 记忆化 step + sleep via timer；Partial）。
- ADR-085：运行期 VFS 懒读边界（不可行 + 替代；冷启动按对象/按页 materialize）。
- ADR-084：跨节点冷激活/恢复（可逆 scope + manifest + RestoreAll + sidecar；双 runtime e2e）。
- ADR-083：do-supervisor（facet/shard 存储捕获 + 输出门；`.facets` 内部格式不解析）。
- ADR-082：DO migrations v2（对象注册表、rename 别名保数据、delete 标记+物理回收、主动重启）。
- ADR-081：DO 存储生命周期（版本惰性重启、migrations 校验、doStorageId）。
- ADR-080：DO 协议端到端（客户端绑定+放置、owner 转发/hint、result_unknown、WebSocket 1012）。
- ADR-079：DO alarm shim（facet 原生 alarm 不可用；shim 到对象存储 + 统一 timer 派发）。
- ADR-078：DO 归属/栅栏/排空/驻留（ClaimAs + owner-gen 单调栅栏 + shard + drain/renew + resident/evictable）。
- ADR-077：do-runtime host-actor 骨架（facets + getDurableObjectClass + localDisk；真实 workerd e2e）。
- ADR-076：cron 调度器（5 字段 UTC，物化 slot 为 KindCron 定时器；幂等/不补跑）。
- ADR-075：平台内部 Tier-1 按角色令牌（peer/internal/dispatch）+ dispatch 入站鉴权；诚实标注未做 mTLS。
- ADR-074：内部绑定鉴权简化（本地 HMAC、无过期、资源绑定；绑定端点免 internal token；删 mint）。
- ADR-073：租户 binding facade 经平台 service binding（PLATFORM）出网（隔离 + 可达性）。
- ADR-072：队列消费者配置 + 死信 DLQ（Consumer 结构升级；runner DLQ/drop/retry）。
- ADR-071：资产路由配置（run_worker_first / not_found_handling）。
- ADR-070：scheduled/timer 派发接入 user-runtime（cron→scheduled()，Version.Crons + cronEnricher + /v1/timers/dispatch）。
- ADR-069：user-runtime 资产管道（loader 侧 index/type/ETag/_headers/_redirects/fallback）。
- ADR-068：user-runtime 公开 loader（路由投影纯拉取 + 版本 bundle 加载 + facade env + 清头；入口完整）。
- ADR-067：Queue 消费者派发（cell-agent 轮询控制面 queue 资源 + `/v1/queues/dispatch` 客户端；worker 由 user-runtime 解析）。
- ADR-066：节点死亡自动 recovery 编排（waker leader-only；lease 判活；幂等；完成 P1 node-log/recovery 缺口）。
- ADR-065：新增（`cellhive dev` = Bun+Miniflare；deploy 服务端功能/兼容拦截；修订 ADR-005 与 ADR-064）。
- ADR-064：新增（`cellhive dev` 本地开发模式设计，见 dev-mode.md）。
- ADR-063：新增（binding facade + cell-agent API：KV/D1/R2/Queue）。
- ADR-062：新增（bundle/assets 内容寻址 + Traefik 下发 + 审计保留 + OIDC/JWT admin）。
- ADR-061：新增（binding 鉴权纵深防御：scope token + HasBinding）。
- ADR-060：新增（控制面骨架：应用/版本/路由/密钥，按 app 分片；独立 admin 监听；路由投影）。
- ADR-059：新增（owner 解析库 + 端点 + 非 owner 转发）。
- ADR-058：新增（统一定时器抽象 + 本地派发 + 单 fleet waker）。
- ADR-057：新增（drain token + 优雅 handoff + node-log/recovery 完整化；段去重修复）。
- ADR-056：新增（冷启动按需拉取：L1 页索引对象 + ranged-get PageFetcher）。
- ADR-055：新增（按需分页原语 + snapshot watermark 一致性修复）。
- ADR-051~054：新增（workerd DO→WAL→LTX→cell-agent 输出门；cellstore per-scope cell 缓存；do-runtime host-actor+facets 与 supervisor 生命周期；快照分页）。
- ADR-038~050：新增（Go 技术栈；持久性姿态；group commit；HTTP 101 peer 流；真实 SQL benchmark；capture 优化：WAL2 page-map、prepared statement、延迟注入、fleet/capture pipelining、snapshot/apply、连续写入安全 checkpoint 接管）。
- 早期草案中"凭据权威 + 字节直连"已被 ADR-023 取代。

_最后更新：2026-10-22_

- ADR-285 operational clarification (2026-10-24): automatic recovery remains fail-closed. Explicit operator acceptance of a named legacy missing tail requires original-object backup, durable audit, inactive-session guard and CAS closure with `recovery_resolution`, without fabricated coverage; see `cell-protocol.md`.

- ADR-285/驻留优化澄清（2026-10-24）：Pin 保护缓存驻留，不得阻止 owner 切换时失效旧副本。所有权失效使用 Invalidate/TryInvalidate；普通回收仍尊重 Pin，旧副本忙碌或失效失败时禁止继续 claim。

- KV 热访问刷新补全（2026-10-25）：成功转发的 PUT/GET/get-batch 与 owner 本地访问同样登记原有有界热集合；正常 GET 404 视为有效读取，鉴权失败及服务端失败不激活。只移动既有缓存刷新到后台，不延长缓存/租约、不绕过删除 fence，也不改变确认持久性。证据见 `archive/sg-kv-performance-2026-10-25.md`。

- owner 转发连接复用补全（2026-10-25）：数据面与admin转发共用默认HTTP client，保留原30s超时和重试规则，idle pool总上限256、每目标128。Go默认每目标仅2条idle连接会在并发流量下频繁关闭连接，SG连续GET已实际触发临时端口耗尽/502；不通过修改系统端口或降低安全检查规避。显式注入的 `ForwardClient` 保持优先。

- SG KV 尾延迟观测（2026-10-25）：请求分段span与后台commit用scope/epoch/txid区间关联；>=50ms提交记录mode、fallback原因和选择时lease快照。实际确认follower缓存过期导致桶回退；本次不改变ADR-293的发现/采样实现和既有RPO=0规则。上传队列满仍可能同步回压，单独记录enqueue耗时；本次555ms样本明确是no_eligible_follower桶等待。见 `archive/sg-kv-performance-2026-10-25.md`。

- 内部 binding 鉴权结构整理（2026-10-26，ADR-074/181 语义不变）：`scopeAuth` 依次调用 `authenticateBindingToken`（签名与有效期）、`authorizeBinding`（namespace/资源范围及签发者授权策略）、`beginBindingAccess`（删除快照、旧副本失效、请求保护）。保持原检查顺序、错误码、缓存策略、平台 token 无过期与委托 token 必须过期的规则；请求保护由外层 defer 释放，覆盖整个 handler。此变更不减少控制面查询次数，不改变 owner 转发验权。

- Wrangler API 临时安全边界（2026-10-26，暂存 501 部分已被 ADR-301 替代）：官方 `versions upload` 和版本化 Secret 修改暂不支持 upload-only，必须返回 501 Cloudflare 错误结构，禁止转成原子发布；普通 PUT script 发布不变。未知/未实现 binding 必须拒绝，禁止静默忽略。settings 和 version detail 返回对应真实版本配置及 Secret 名称（不含值）；settings PATCH 未实现时明确拒绝。原生 CLI 的原子发布别名不等同官方 staging 语义。

## ADR-301 Wrangler staged versions（2026-10-26）

官方 POST versions 创建不可变暂存版本，保留 bundle 引用、binding 记录、当前 Secret 密文快照与 durability proof；不改变 active/previous、部署事件、Secret 基线、DO 实例或内置路由。首次上传 active=0，只有显式 promote/100% deployment 才上线。普通 PUT script/原生 deploy 仍原子发布。上传待发布版本不得复活已删除 Worker/app，也不得执行 DO migrations；携带 migrations 的暂存请求明确拒绝，使用原子发布路径。

PATCH workers/:worker/versions/latest 的 env Secret merge patch 在单一事务中复制最新版本及其 Secret 密文快照，仅对新版本增删 Secret，禁止改动当前基线或 active。激活恢复该版本的 Secret 基线。多版本流量分配仍不支持。所有写入沿用 owner 转发、namespace 授权及 capturedWrite 确认。替代先前暂存 API 501 的临时安全边界，settings PATCH 仍明确拒绝。

- Binding 刷新合并（2026-10-27）：同一 binding、同一失效 revision 的前台与后台刷新共享在途查询；失效后的请求不得复用旧查询，旧结果不得回填缓存，等待者取消不取消其他请求。复用远端 control owner 路由，但所有本地 binding 读取保留权威 owner/session/liveness 检查，防止 routing fallthrough 读到旧控制副本。缓存 TTL、资源 fence、token 语义不变；不宣称移除全部 COS 查询。验证结果待本次测试记录。

## ADR-302 Worker KV binding 固定映射（2026-10-27）

Worker 版本中的 KV binding ID 由受信 loader/cell-agent 签入 scoped token，附 worker/version；接收端验证平台签名后以该 ID 解析 cell，不以当前 namespace binding 映射重定向旧版本。只接受完整、精确的 KV 固定声明，委托 token 不得携带此声明；跨 namespace 或非 KV class 的 scope 拒绝。原 token 保持兼容。D1/R2/Queue 已按运行时资源名寻址，不引入第二种通用映射协议。

本阶段保留 registered-binding ACL 的短 TTL 查询以及 resource fence；固定映射不等于永久授权，资源撤销/删除不得被绕过。故本阶段解决版本漂移，但不能宣称消除每秒授权查询；要移除该查询须另建独立的撤销分发与版本生命周期契约。DO/service/vectorize 等原有策略不变。

- ADR-302 授权拆分（2026-10-27）：固定 KV token 使用独立的版本授权检查（app/worker 存活、指定版本 binding 一致、资源未撤销），不再查询当前 active binding 的映射。授权结果仍有最多原 BindingCacheTTL 的有效期；后台有界刷新，活跃固定版本保留 60s，刷新失败不得延长有效期，过期同步校验或拒绝。保留 cold miss 与故障情况下的等待，不以无限缓存换取可用性。资源 fence 独立保留。不是撤销推送协议，也不声称移除后台 COS 查询。

## ADR-303 本地控制读证明与退出续租（2026-10-27）

只对当前manager同node/session的node-lease本地route复用已完成权威点查的证明。读取控制SQLite前取得route revision与健康截止时间，读取后再确认revision/session/lease、原截止时间未过；foreign/legacy/冷route仍走权威查询。Release开始即标记releasing并失效缓存，结束（包括CAS失败）再次失效；释放期间不能取得本地读证明，旧在途读必须丢弃结果。无需改变桶owner协议或延长授权TTL。

SIGTERM关闭HTTP/后台任务后，独立node lease续期继续运行至capture drain、上传flush、node-log seal、owner release完成。watchdog始终有效；真正lease失效仍退出，不以停止watchdog伪造handoff成功。续期上下文只在退出末尾取消。

- ADR-303 验收发现的节点发现饥饿修复：后台Sample逐个GET历史node会耗尽15s预算并发布前缀部分结果，导致新节点长期不可见。改为最多8路点读、保持结果顺序；上下文取消/超时返回错误，不替换已有完整快照。仅后台发现/诊断List路径改变，数据热路径不新增List。

### 全量 E2E 后续修复（2026-10-27）

- 冷 cell 请求在进入 BeginRequest 前，使用 Owner.ClaimWithReset 的同 scope 串行门完成失效旧副本和发布 ownership；后台 claim 使用同一门。busy 旧副本仍拒绝接管，不等待持有自身请求门的请求，不放宽 epoch/lease fence。
- control schema 的 migrated 检查、DDL 与完成标记串行，防止 PRAGMA/ALTER 竞争。binding 鉴权发现无 owner/旧 session 时主动使用现有 claimForRead 恢复并重新路由一次，不等待后台调度，也不直接读取未获 ownership 的副本。
- Wrangler `inherit` 元数据从同 Worker 当前 active 不可变版本复制支持的 binding/普通变量；不存在的名称或无 active 明确拒绝，资源仍走发布验证，暂存上传不改变 active。暂不支持通过 inherit 引入 Secret/JSON 变量等原本未支持的类型。
- DO 持久化 gate 失败继续返回 result_unknown，不自动重放；supervisor 记录底层错误。压测须将 HTTP/socket 错误判为失败，不以 wrk 退出码零代替请求成功。

DO gate 捕获发现 WAL checksum mismatch 时可进行最多5次观察（重读间隔1/2/4/8ms），仅处理并发写造成的瞬时不完整读取；持续错误仍拒绝确认。失败 poll 已发现的 checkpoint 在重试及后续 gate 间保留，直到快照成功持久化后清除。不得忽略校验或重放业务请求。

### COS 后台合批窗口（2026-10-27）

cell-agent 的 COS 上传周期从20ms调整为200ms，保留64项/1MiB阈值、scope+epoch隔离、磁盘spool及handoff Flush。只有无需等待COS的写入利用较长窗口；bucket同步确认仍主动唤醒上传，消费等待项后再次唤醒，避免独立channel选择顺序造成丢失唤醒。follower spool的2ms窗口不变。确认条件与epoch fence不变；单节点顺序bucket确认不能合并尚未到达的后续请求。200ms是空闲调度周期，并非包含COS请求/重试的完成上限。合批对象包含多个逻辑LTX段，恢复日志中的segments不代表GET数量。

- 冷恢复分段观测（2026-10-27）：沿用既有OTLP采样，补充冷open等待、分页探测、epoch发现、恢复对象列表、fence/manifest、并行下载、解码去重、链校验、SQLite应用及打开span。记录对象数量/字节和解码重复段数，不记录对象正文或凭据。后台timer注册保留独立上下文；前台等待其同scope冷open单独记录，不把跨trace时间关联伪造成父子调用。不改变恢复顺序、并发度、所有权或确认条件。

### Follower sealed recovery 合批（2026-10-27）

封存session的Tail恢复按返回页遍历，连续同scope/epoch且txid相邻的delta可合为一个既有LTX batch对象，最多64段/1MiB（单段本身超限则单独上传）。遇scope/epoch切换、非连续txid、快照或marker即flush；非delta保留独立对象以保持恢复基线/epoch标记发现。每页所有对象成功持久化或被权威删除fence明确替代后，才更新该follower的node-log checkpoint；任何失败不得封存或reclaim，重试仍使用immutable对象语义。此次不改legacy Held及active DO live-tail恢复路径，不跳过与owner batch重叠但未单独证明覆盖的内容；重复逻辑段仍在restore按ID去重，只减少其物理对象数。

- COS发布验收补全（2026-10-27）：专用HK COS真实存储契约入口为 `scripts/e2e/cos-contract.py`，不依赖MinIO/Docker，要求6项实际执行通过。使用生产native-append适配层验证authority CAS和不可变LTX写入，普通对象经S3数据面验证读取/range/签名HTTP下载/分页，复制恢复测试支持相同COS provider。原生COS S3重复条件创建未拒绝的实测作为能力边界保留，不修改严格S3测试断言或将该失败当成通过；不得将cos://生产provider替换为裸S3条件写。

### Append authority首次创建空对象观察（2026-10-27）

HK COS真实并发请求捕获：首次POST Append(position=0)尚未返回时，GET可返回200、Content-Length=0、X-Cos-Object-Type=appendable；之后GET读到完整CHL1记录。AppendAuthority对成功但零字节的读做最多5次观察（等待5/10/20/40ms），覆盖Get及ConditionalCreate，CAS/ConditionalDelete通过Get复用。仅重读，不重试Append、不将空对象转换成NotFound、不使用空内容构造token。持续为空仍失败，非空截断/CRC/格式错误立即失败；等待响应context取消。每次网络请求继续使用调用者context，75ms仅是额外退避上限，不是总网络时限。既有位置条件写、单winner、删除/epoch fence保持不变。

### 数据路径优化计划（2026-10-27，未实施）

后续优化按[实施计划](todo.md#存储性能后续评估)逐项设计与验收。优先减少compaction无效读取、优化上传spool持久化和capture空闲轮询；第一轮保持桶格式、确认条件、epoch/resource fence不变。增量分层和跨cell bundle仅列为独立设计/实验，不代表已经采纳新格式或放宽RPO=0。

### Compaction 新增尾部预检（2026-10-27，实施中）

读取manifest后先读取并校验L0，统计未被manifest水位覆盖的去重逻辑段、字节和对象；旧L1及完全覆盖的残留L0不参与触发阈值。只有达到阈值才下载L1进行完整合并，发布manifest和GC继续遵守原链校验与owner检查。此阶段不省略L0正文校验，不增加新对象格式；无新尾部时不下载L1，不能以此宣称零COS访问或已有L1正文已被重新校验。

### Spool 分段观测补充（2026-10-27，实施中）

保持现有 spool 文件格式、锁范围、fsync 与 ACK 顺序。增加有界累计统计：Append 次数/总耗时、锁等待、编码、文件打开及写入、目录同步耗时。新耗时内部以纳秒累计，导出微秒，包含失败尝试；目录同步同时覆盖 Append 和 Remove。现有 sync_us 保持文件 Sync+Close 成功路径含义，不冒充全部持久化耗时。Append 总耗时包含子阶段，目录同步又包含后台 Remove，不能简单相加或当作单请求延迟。统计无 scope 标签，不记录用户数据。

Uploader 同时导出 Enqueue 次数/耗时及队列满同步回退次数/耗时，失败回退也计数。原有 HTTP spool_sync_seconds_total 是成功文件 Sync+Close 加 Rename，仍不含目录 Sync；新 spool_dir_sync_seconds_total 独立导出。

### KV 纯转发准入与 fence 查询合并（2026-10-27，实施中）

原生 KV GET/PUT/get-batch 在 scopeAuth 完成原有 token 与 binding 授权、设置 scope context 后，允许先尝试转发远端 owner。只有实际转发路径绕过入口本机 resource fence、旧副本清理与 SQLite gate；目标节点仍经过完整 scopeAuth 与资源 generation 准入。无远端 owner、已转发请求、路由失败或接管走原有本机准入。保留一次转发与不重放不确定写入规则，不推广到 Queue/D1 或其他操作；请求参数由最终执行节点继续校验。

同 scope 的普通 fence 缓存未命中和后台刷新共享有界 in-flight 查询。失败不续期；等待者可独立取消；leader context 取消不传染其他请求；本地删除/重建改变 fenceRev 后旧结果不得返回或回填，新请求重新读取。写侧 readResourceFenceFresh/CAS 不参加合并。保留1秒缓存，不延长权限/删除生效窗口，不改持久化证明。并发去重最多1024个scope，超出时保持原点查路径，不生成额外后台goroutine。

### 远端转发提示复用已刷新的节点租约（2026-10-27，实施中）

新增仅用于HTTP转发和转发预热的ResolveForwardRoute。已有远端node-lease路由提示可配合内存中的同node/session、未过期节点租约继续使用，不因原记录的旧租约截止重新读取cell owner。提示不写回ResolveRoute的权限证据，不能用于本机SQLite读取、capture或接管。自身node、session改变、租约缺失/过期、显式Invalidate仍走原权威查询。最终目标仍完整校验资源/epoch/本机租约；只有明确409或连接未建立才允许既有一次重路由，不重放不确定写。后台节点租约由原有点查更新，不在热路径List，也不延长租约。

同轮观测修复：user-runtime sampled HTTP 的best-effort span上报交给ctx.waitUntil，响应不等待上报HTTP完成。业务写入/持久化屏障不变，span仍在业务结束时闭合；上报失败不改变业务响应。用阻塞上报的回归证明响应与resident release不被遥测阻塞。

节点单点查询成功得到有效租约时，也通过observed时间戳保护的合并逻辑纳入known refresh集合；不再等全量节点发现完成才刷新该owner。仅登记仍有效节点，点查新增路径最多4096条；旧响应不能覆盖新session，失败/取消不更新证据。此处不新增后台List。

节点发现底层补充：ProviderBucket.List 对物理 authority window 的逻辑解析使用最多8个并发读取，保留最新窗口折叠、tombstone隐藏、GC竞争后的重新解析与最终排序。任一读取失败或context取消都不返回部分列表；不改变热路径禁止List的约束。避免历史节点逐个串行解析耗尽后台发现15秒预算。

## ADR-304 Bearer JWT 与无状态 issuer 授权（2026-11-03，无状态修订实施与验收中，未部署）

本次无状态修订实施与验收中，未部署；此前有状态 issuer 的测试不证明本次修订通过。替代 ADR-074/075/131/137/181 中的客户端静态 token、自定义鉴权 header、OIDC/JWKS 验签及有状态 issuer 规则；保留角色密钥域隔离、控制 cell 所有权、RPO=0、ADR-302 的固定 binding 映射与生命周期撤销语义。issuer 授权无状态，不访问 control cell 或 namespaces 注册表。

本次修订的新增验证证据（2026-11-03）：`make build`、`make vet`、`make test` 通过；bearertoken/server/CLI 完整 race 复跑通过（server 58.395 秒），覆盖 Control 不可用时验签、namespace 上限、旧 ID 拒绝和无状态会话。四项真实 Wrangler 4.133.0 本地兼容测试通过（26.345 秒）。VWork Platform 1707 通过/19 门控跳过、Runtime 370 通过/1 忽略、preflight 30 通过、TypeScript 检查通过。独立审查未发现阻断问题；本次未执行 VWork Docker 联调、未更新运行实例，不能沿用此前有状态镜像的部署或联调结果。

### 凭据和授权

- 普通 HTTP 凭据统一为 `Authorization: Bearer <JWT>`；固定 HS256，JWT header 必须是 `alg=HS256, typ=JWT, kid=<key-id>`。拒绝未知算法、未知 token 类型、缺失/无效有效期、歧义 header 和签名不匹配；不保留旧静态 token 或旧 admin/scope header 回退。OIDC 不再是 CellHive 的认证路径；vwork 自身登录不变。
- token 公共 claims 为 `ver=1, type, sub, aud=cellhive, iat, exp`，时间为 Unix 秒。namespace token 的 `ns` 为非空字符串数组；binding token 使用具体 namespace 和 kind/name，并保留平台签发的 worker/version/resource 固定映射字段。类型/字段不能通过 HS256 验签即越权：不同 key 域允许签发的类型由服务端固定。
- `namespace` token 拥有授权 namespace 的全部业务权限，包括原生发布、CF API、资源数据、secret、日志和 namespace 监控；不引入 actions、control/metrics-reader 角色。`binding` token 是进一步收窄的能力，只允许具体 binding，不得用于部署。namespace token 调 binding 时仍须明确目标 namespace/资源并经过资源注册表解析和 resource fence。
- namespace 范围仅支持精确值、末尾 `*` 前缀和单独 `*`。key 上限、token 范围、本次请求范围依次收窄；越过上限整张 token 拒绝，不静默截断。列表、日志、指标和跨资源引用执行同样限制，平台级指标不能按无 ns 标签假装归属某租户。
- 一个 `vwork-*` issuer key 可以签整个前缀、单 App 或受限 binding token，不强制 Platform/runtime 使用两把 key。签名 key 不随业务请求发送；只有平台能派生独立 issuer key，持有 JWT 不能再签发。

### Issuer 标识与撤销（无 key_version）

- issuer key 不依赖持久化记录。`kid=issuer/<pattern>` 是公开的、规范化的权限上限标识；允许精确 namespace、末尾 `*` 前缀和单独 `*`。派生 key 使用独立 JWT 域标签和完整 `kid`，`kid` 不是密钥本身。
- 验签只需 root 派生 key、token claims 和 namespace 规则，不访问 control cell。token 的 `ns` 必须是 `kid` 上限的子集；未知格式、前缀越界或签名不匹配直接拒绝。
- 删除 issuer CRUD 与内部 issuer-info 接口，不做 enabled/deleted 记录、`key_version`、每张 JWT 记录或 jti 撤销名单。无即时单 issuer 撤销；已签 JWT 靠 exp 到期，泄露 key 可持续签发新 JWT，必须轮换 root 并重新分发派生 key 才能止损。
- 历史 issuer 表数据可保留但不参与认证，不做破坏性迁移；namespaces 注册表也不决定 issuer 授权。资源注册、生命周期和持久化契约不变。
- 每个 issuer JWT 必须验证 `kid` 格式、固定 `0 < exp-iat <= 86400` 秒上限、claims 不超过 `kid` 上限；恰好 32 位十六进制旧 issuer ID 拒绝，无兼容回退。无 issuer 缓存、owner 查询或持久化检查。
- key = `HKDF-SHA256(decoded_root_key, nil, "cellhive/jwt/v1/" + kid, 32)`；`cellhive creds issuer 'vwork-*'` 本地从 root 派生原始 32 字节 key 的无填充 base64url。可信签发方运行 `cellhive token --issuer 'vwork-*' --key "$key" --ns vwork-42 --ttl 5m`；同一 key 可签精确 binding，默认 TTL 5m。secret 加密与 Hyperdrive 非 HTTP ScopeSecret 派生不变。

### Bootstrap、内部调用与协议会话

- root_key 只在受信任的平台派生环境中使用。bootstrap 使用 root 派生的 `token/admin` key 签短期全局 `admin` JWT，不把 key 本身当 Bearer；无需创建 issuer 记录。
- internal/peer/dispatch/log 保留独立派生 key，用途由已验签 kid 限定，不配置多份长期密钥、不重复 role claim。只向调用组件交付所需 JWT，不扩散 root_key；无内部 issuer 查询。
- namespace/CF 操作仍走 admin 监听（默认 :8082），owner 转发保留原始授权并在目标重新验证。CF 数据代理或进程内 bridge 不能替换成全权静态凭据后丢失 namespace 上限。原生 :7001 内部控制镜像仅允许指定内部身份。
- assets/Tail 等会话保留客户端协议所需的响应和传输形式；使用用途隔离派生 key，无状态绑定父 issuer pattern、目标 namespace 与父有效期，不扩大权限或超过父 exp。固定版本 binding 继续执行 ADR-302 授权和 resource fence。
- 不做旧 header 双接受过渡；必须同步迁移 Go、JS facades、CLI、vwork TS/Rust 和部署/采集配置。长期组件必须更新 JWT。真实 Wrangler、owner 转发、无注册表认证、旧 ID 拒绝、namespace 越权和监控过滤验证完成前不宣称切换完成。

实施边界补充：`issuer/*` 签发且显式声明 `ns=["*"]` 的 namespace token 允许全部全局业务，包括既有全局运行状态、容量、全量监控与 GC；具体 namespace/前缀不能借查询参数升级。`token/admin` 保留全局 bootstrap 权限；issuer CRUD 已移除。私网 :7001 `/metrics` 保留 ADR-178 免凭据抓取例外；业务监控 API `/v1/control/metrics` 必须 Bearer 授权并过滤 namespace，排除 `platform`、`other` 等无法归属租户的序列。不要求 Prometheus/Vector 持有签名 key 或新增刷新代理。原生部署上传的 bundle SHA 仍需持久记录 namespace 授权关联；物理对象全局去重，已知 SHA 不等于有权引用。

DO 直连票据使用 `token/do-ticket` 用途隔离的 JWT，除 namespace/worker/storage-class/shard 外，还签入 class、bundle SHA、storage incarnation、版本及执行 limits。host 在任何对象索引副作用或转发前校验这些身份，不接受票据调用 alarm 或覆盖兼容配置；limits 以签名内容为准。票据最长 30 秒且不超过父调用 JWT 的剩余有效期，签发时无状态重新验证父 JWT 的签名、pattern 与有效期；已发票据不承诺即时取消。Tail 流每 500ms 检查有效期而非 issuer 记录；assets 上传读完请求体后再次检查有效期与权限。

本次验收须覆盖精确/前缀/全局 pattern、固定 86400 秒上限、旧 32 位十六进制 ID 拒绝、无 issuer/namespaces 注册表依赖、CLI 本地派生与跨语言签发、会话父上限及到期、全局业务和受限监控隔离。旧 metadata/CRUD/持久化确认测试不再是 issuer 授权验收门。

以下保留历史有状态版本验收记录，不作为本次无状态修订的通过证据：

本地验收：`make build`、`make vet`、全量 `make test`、`make js-test` 通过（后者包含 111 项 JS 测试与真实 workerd runtime 套件）；DO 票据收紧后重建镜像的完整 `runtime-baseline-e2e.sh` 输出 PASS，无跳过。真实 Wrangler 4.133.0 assets/control/vectorize 三项通过；VWork Docker publication/assets/issuer lifecycle 三项通过且无跳过。另通过 issuer/control/server race、元数据大小跨节点一致性及持久化确认失败注入。云 COS、k3d、MySQL 等外部环境脚本仅完成格式迁移与语法检查，未执行；不宣称已部署或完成生产切换。

## ADR-305 Cron 重试终止预算（2026-11-04）

ADR-211 的指数退避只限制重试频率，没有次数上限。租户 handler 的永久错误（例如飞书 webhook token 失效）会让同一 occurrence 每 5 分钟重试一次，长期占用 timer/SQLite/日志，并掩盖真正的失败原因。Cloudflare 的公开契约是 `ScheduledController.noRetry()`：租户可把本次标记为不可重试；CellHive 已支持该路径（`no_retry=true` 直接消费 slot）。

本次补充平台侧安全网：新增 `CELLHIVE_CRON_MAX_ATTEMPTS`（默认 **10**，0=保持无上限）。`ScheduleRetryBounded` 在同一个 cell 事务内递增 attempt；达到预算时不写新的 retry 行，而是写 fired 标记、删除 timer 和 retry 行，`DispatchDueWithCommit` 输出 `timer dispatch exhausted`（含 `attempt`、`max_attempts`、`retry_scheduled=false`）并记录 `cron|exhausted` 指标。成功、`noRetry()` 和未达预算的失败仍沿用 ADR-211 的 5 秒→5 分钟退避；原 slot/due_ms 不变，cron 调度器会在下一个匹配分钟重新物化新的 slot。该预算只在平台侧兜底，不替代租户对永久错误的 `noRetry()` 处理。

2026-12-04 HTTP 派发补充（本地修订）：Cron 请求可等待 90 秒，由每个 cell-agent 有界并行执行，每个 Cron scope 只运行一个派发批次。Cron 与其他定时器独立轮询，到期 Cron scope 在 DO Alarm 等派发等待期间仍可执行。收到成功响应后仍通过现有 owner 检查和耐久写入记录 fired。fleet waker 接管 Cron scope 后，若已开启本地 Timer Runner，则由该 Runner 完成派发。

## ADR-306 性能缓存与有界 I/O 的安全边界（2026-11-04，增量本地验收通过，未提交、未部署）

本批增加资源限额及缓存可见性边界，不改变 owner/epoch/lineage 或 RPO=0 确认协议。源码实现、局部回归和整合验收分开记录，最新状态见 [known-issues](known-issues.md)。初始审计候选不是已经复现的性能缺陷，更不是统一的 P0。

- 对象读取默认 512MiB（原生 COS/OSS、S3；S3 可由 `S3Options.MaxReadBytes` 覆盖）；超限明确失败、不返回截断数据。supervisor blob/segment 为 64MiB，blob PUT 超限 413。provider 默认连接/响应头各 30s、TLS 10s，body 仍由调用 context 约束；默认 peer HTTP 总期限 30s、supervisor HTTPStore 总期限 60s。慢链路大 body 可能失败，不把这些默认值描述为完整恢复/后台 Range 的统一超时修复。
- compaction 每 scope 独立 deadline 默认 5m，失败不无限占住这一 scope 的本轮工作。名称预检只信严格 canonical 范围；covered-L0 快捷 GC 要求持久 index 水位不低于 manifest 水位并复核 owner。缺失/落后 index 延后 GC、读错不删；未知/混合/跨水位输入不走快捷 GC。分页小 image 提前退出只允许零 L0，不能由压缩字节数证明解码 image 小。
- 读/派发投影可复用 5s TTL/single-flight 视图，不能据此宣称发布同步可见；涉及 mutation 的派生配置必须用 strict 权威读取，失败不得用旧视图覆盖新状态。全部 mutator 的 `projectionStrict`、owner 原子 read-fence guard 与防止 trim 后 `0==0` 的 `cacheEpoch` 已完成本地增量验证，不因引入缓存而放松检查。
- invocation 的 7 天/10000 条为软保留目标，清理由写入触发，首次及随后 1 分钟或 256 次写运行，每条年龄/数量清理查询至多 1000 行；旧时间戳记录可强制清理。timer 只记录已保留的索引优化，不采用省掉提交后 `NextDue` 对账的方案。
- Go logbuf 每 worker entries/events 各 1MiB；Entry message/args 各 64KiB，异常最多 16 个、message 8KiB/stack 16KiB。拒绝记录不分配 seq，已保留记录可因容量淘汰。截断/拒绝/淘汰是可观测数据损失，不是业务失败或持久确认。该预算不等于进程 RSS 上限。
- bundle 源码 cache 65MiB 是保留预算而非准入限额；有效超预算源码旁路缓存继续加载，WorkerCode/env/runtime capacity 校验仍独立生效。DO `seen` 可用 10000 项 CountLRU，但 native facet/version 身份 Map 不得以普通 LRU 丢弃，以免 resident 沿用旧版本。WS pinned 状态须重新查询，不能永久锁存。
- HTTP response stream 转发仅覆盖 workerd JS hops，Go DO proxy 仍缓冲到 8.25MiB；invoke JSON envelope 同为 8.25MiB，RPC 编码结果 8MiB，超限明确错误。不得把这一改动宣传为端到端 DO fetch 或完整恢复流式化。

增量审查 ACCEPT：本批引入的四个阻塞项已修复，native facet/version Maps 与 timer 提交后 fresh `syncIndex` 已恢复，保留 pre-Put 崩溃安全顺序及新索引；owner fence 与 strict mutation 如上。最终本地 Node 141/141、全量 Go、vet、timer/owner race、focused server 与真实 pinned user-runtime/do-runtime 测试通过，详见 [known-issues](known-issues.md)；不是早期 134 项结果，也不是生产验收或 GA。

未纳入完成声明：完整恢复内存/流式化、旧 epoch GC 成本、所有 Range/后台超时覆盖、慢链路风险。有效源码按 UTF-16 权重超过 65MiB 时旁路缓存，仍可能 thrash；native facet Maps 无界保留的既有内存边界未消除，该优化已撤回。timer 失败 Delete 与并发 publish 的既有窄窗口仍可能存在。用户提出的六项 epoch/lineage 协议缺陷仍是发布门禁；后续修订状态与 GC 边界以 ADR-307 为准，本批增量接受不解除该门禁。

## ADR-307 复制物理 GC 默认延后与离线静默边界（2026-11-04，契约先行，实施与验收中，未部署）

数据正确性优先。最终 epoch 审查确认：跨 owner 对象与待删 payload 的检查/删除没有原子性，现有协议也不能证明 pinned readers 已退出或 lineage cut 对所有读者安全。owner 复核、索引水位及 payload ETag 均不能单独构成在线删除证明。本决策收紧 ADR-306 及此前复制 GC 描述；不改变 bundle/assets 运维 GC，不新增 pending-deletion registry。

- **默认 DEFERRED**：compaction 继续生成并发布 L1、manifest/index；自动物理复制 GC 不删除 covered L0、旧 L1 或 `RetireEpochs` payload。`Options.GC` 只表达清理意图，不构成删除授权。
- **唯一显式离线开关**：相关删除 options 使用 `OfflineQuiescent bool`，零值/default 为 `false`。只有调用者在外部停止并排空该范围的所有 writers **和 readers**、并在整个删除期间保持静默，才可显式设为 `true` 执行破坏性清理。此布尔值是调用者承担的前提，不是系统自动取得的锁或证明；缺少 owner、`Verify == nil` 都不是删除许可。生产后台不得启用；调整 interval、timeout 或阈值不能绕过默认延后，不新增生产环境变量开关。
- 离线破坏性模式仍逐次 Delete 前执行配置的 `Verify`；观察到 owner 丢失立即停止，不继续后续删除。检查成功到 Delete 之间仍有窗口，不能称为原子 owner fence。可选 payload ETag 只约束该对象版本，不证明 owner、reader 或 lineage 安全；无 ETag 不能放宽静默前提。
- 所有模式都保留 marker、link、不可变 epoch-cut、snapshot-started/done 以及未知名称对象；不得用名称猜测或宽前缀删除绕过保护。离线许可也不豁免 manifest/index 完整覆盖证明、对象分类与错误时不删的要求。
- `ReportDeferredGC` / `GCSkipped` 必须确定性报告延后与原因：相同输入和模式得到相同结果，不受枚举顺序影响，不把未执行的 Delete 记成成功。默认延后不得阻断压实发布，也不得伪报已回收字节；已观察到的读取/验证错误不能伪装成清理成功。

同步的 epoch/lineage 修复契约仍在实施与验收：新增 **不可变 epoch-cut** 记录确定的继承截止点，不以可变 manifest 代替历史 cut；manifest/index 必须提供完整 baseline/覆盖证明，仅水位相等或更高不足以证明完整；cut 必须在 prune 前持久化，不能先删除再补 lineage；大 marker 所需持久化必须在 Serve 前完成。marker/link 与 snapshot-started/done 的恢复语义继续保留。这些修复不等于读者已 pin generation，也不解除默认物理 GC 延后。

代价：桶中历史 payload 持续增长，历史 List/扫描开销保留，不能宣传为存储空间有界。完整在线 GC 仍需未来的 generation descriptor、单调 epoch reference 与 reader pinning 协议及并发/崩溃证明，目前未解决。验收需覆盖默认不删、显式离线删除、每次删除前观察 owner 丢失后停止、所有保护对象保留、确定性延后输出以及压实继续发布。此处仅记录目标契约，不宣称实现完成、测试通过、已提交或已部署。

## ADR-308 epoch 恢复下界与 reader-pin / tombstone 删除协议（2026-11-05，实施与验收中）

ADR-307 把物理删除默认延后，但恢复链本身仍存在可导致“数据在桶里却恢复失败”或“静默恢复到更旧状态”的缺陷。本 ADR 固定修复契约：先保证恢复正确，再允许受 pin/tombstone 约束的删除；生产默认仍为 DEFERRED。

- **恢复下界**：epoch marker 的 cut 是继承下界。`selectChain` 选出的链必须满足 `watermark >= max(cut)`；cut 在不同 epoch 间必须单调不减。marker-only（尚无新 epoch delta）也必须校验，不能把更旧的快照视为成功。
- **cut-before-prune**：加载任一 epoch 前先计算其后继 epoch 的最小 cut。若该 epoch 的 `manifest.max_txid > cut`，manifest 的整库快照不可用，恢复必须忽略它并保留可用于恢复到 cut 的 snapshot/L0；该 manifest 也不得授权 prune。`DurableWatermarkChain` 对这类 manifest 跳过，不得用错误阻断后续健康基线。
- **无 L1 的完整快照证明**：除 `.snapshot-done` 外，必须用 `restore.IndexChain` 验证快照 part 的 page map 覆盖 `1..commit`、delta 连续且 watermark 达到 done txid；仅 header/CRC 通过不构成完整证明，避免离线 GC 删除唯一前驱。
- **retired 元数据**：成功退休一个 epoch 后写不可变的 `<prefix>/gc-retired`。恢复与 watermark 扫描必须跳过该 epoch；旧 manifest/index 仍保留作为审计/血缘，但不再参与恢复。
- **reader pin**：读者在读取前写 `<prefix>/gc/pins/<id>`（含 lease expiry），随后读取 `<prefix>/gc/sealed`；若已 sealed 则删除 pin 并失败重试。pin 由后台续租，释放时删除；崩溃靠 lease 过期。读取路径 `Restore`、`RestoreChain`、`PageFetcher`、compaction 和 watermark 扫描必须持有对应 epoch 的 pin。
- **seal/drain**：退休整个 epoch 前写不可变 `<prefix>/gc/sealed`，阻止新 pin；随后等待该 epoch 全部 pin 过期或释放。新 pin 在 seal 后必须 fail closed。seal 只用于将被退休的旧 epoch，不用于当前正在服务的 epoch。
- **tombstone 与宽限期**：Safe 删除必须先写 `<prefix>/gc/tombstones/<sha256(key)>`（记录 key 与 `not_before`），宽限期后再次验证 seal、无 live pin、tombstone 到期、对象仍是 canonical payload，才允许 Delete；成功后删除 tombstone。崩溃或失败保留 tombstone，下一轮幂等续跑。
- **授权**：保留 `OfflineQuiescent bool`（外部停止 writers 和 readers 的离线断言）。新增 `RetireOptions.Safe bool`：只有 seal + 无 live pin + due tombstone 同时成立时，`DeleteObjectWithOptions` 才接受 Safe 删除。零值/default 仍返回 `ErrGCDeferred`；生产后台不得设置 Safe。`Options.GC` 仍只表达意图。
- **同 epoch covered-L0**：Safe 删除只允许 `end <= manifest.max_txid`、index.Watermark >= manifest.max_txid、`completeBaseline` 通过、当前 epoch 无 live pin、tombstone 到期的严格 canonical 对象。新读者从已发布 manifest 读取时会跳过 covered L0；旧读者由 pin 与 404 重启语义保护。
- **读端重启**：`Restore`/`RestoreChain`/`PageFetcher` 遇到 `bucket.ErrNotFound` 必须重读 manifest/epoch 链并按 generation/cut 变化重试；无变化则 fail closed。`RestoreChain` 遇到 sealed epoch 必须重新 List；若仍有更新的完整基线则从该基线重试。
- **保护对象**：所有模式继续保留 marker/link/epoch-cut/manifest/index/snapshot-started/done/gc 元数据以及未知名称对象；`gc-retired` 只表示 payload 已退休，不删除血缘证据。
- **验收**：必须覆盖 marker-only 下界、cut-before-prune、无 L1 页覆盖、悬空 manifest、pin/seal 竞态、seal 后新 pin 拒绝、lease 过期排空、tombstone 到期与崩溃续跑、Safe 删除中断、默认不删，以及多 epoch owner 来回切换和大数据量恢复。默认路径不得删除任何 payload；未运行证据不得声称通过。

此决策不改变 ADR-307 的默认 DEFERRED，也不宣称在线 GC 已可投产；它只定义实现与验证的目标契约。

## ADR-309 Safe GC 运营化、L1 保留代数与清理原子性（2026-11-05，实施与验收中）

ADR-307/308 已定义默认 DEFERRED 与 pin/seal/tombstone 协议，但缺少可执行的运营入口、L1 代数保留和清理原子性，导致真实 100k 多 epoch 测试出现旧 L1 累积、旧 epoch 无法自动退休，以及 namespace 清理 502 后只删掉 e1/e2 和部分 e3。本 ADR 固定优化契约。

- **默认不变**：生产后台仍为 DEFERRED；Safe 只能由显式运维动作启用，环境变量/interval 不得绕过。零值 `Options`/`RetireOptions` 继续返回 `ErrGCDeferred`。
- **L1 代数**：`compaction.Options.KeepL1Generations` 默认 2，表示按 L1 snapshot txid 枚举代数后保留最近 2 代；`1` 只保留最新一代；`>2` 保留最近 N 代。README 的 "already compacted" 快路径和正常 compaction 路径都必须执行同样的代数清理。删除仍走 Safe/Offline 授权、tombstone、宽限期和 owner 检查。manifest/index 不可变语义不变。
- **运维入口**：提供显式 admin/CLI Safe GC，参数包含 scope、keepPrevious、grace、dry-run；必须校验 admin 授权、scope、当前 owner/epoch，并且只在 owner 节点执行。返回 compaction/退休计数、保留代数与延后原因。`dry-run` 只做分类和证明检查，不写 tombstone、不删对象。
- **指标**：暴露 `l0_backlog_objects`、`l0_backlog_bytes`、`oldest_l0_age_seconds`、`last_compaction_lag_seconds`、`l1_generations`、`deferred_gc_bytes`、`retained_epochs`。零值、未压缩、读取错误必须有确定性语义；不得把延后/未知计为已删除字节。
- **清理原子性**：namespace/resource 删除必须先写 deleting fence，再以幂等 job 按前缀续跑；控制面记录只在 payload 删除完成后移除。502、context canceled 或进程退出不得留下“控制面仍在、数据半删”的可服务状态；重试必须收敛。
- **验收**：单测覆盖 KeepL1Generations 1/2/>2、Safe 入口 dry-run/owner 拒绝/授权、指标、cleanup 中断续跑；race；本地 e2e；真实 HK COS 30k–50k 跨 2–3 epoch，记录 Safe GC 前后对象数/字节、保留 L1 代数、最新 epoch 全量可恢复。未运行证据不得声称通过，也不改变生产默认。

## ADR-312 celld 原生 LTX 协议迁移（2026-11-08，实施中）

CellHive 不再维护自定义 44 字节 LTX header、`kind` 快照标志或 WAL2/WAL3 私有 payload 作为对象存储协议。对象存储必须使用 `/opt/celld` 的原生 LTX v3：100 字节 header、`min_txid == 1` 快照判定、原生 page block/index/trailer/checksum 与 `<min>-<max>.ltx` 命名。

level 固定为 celld 的 `0/1/2/3/9`：L0 实时写入，L1/L2/L3 分别按 30 秒、5 分钟、1 小时逐级压缩，L9 保存完整快照。epoch 恢复按 continuation cut 建链：从最新 epoch 向前裁剪到上一个 epoch 的精确 cut，找不到连续前驱则失败；不再用独立 marker/link/snapshot sidecar 代替 continuation 关系。compaction 采用 celld 的 additive publish，再由独立 GC 策略处理源对象删除。

本 ADR 覆盖 ADR-311 中仍使用 CellHive 自定义 LTX codec、单 interval compaction、marker-based epoch chain 的实现；迁移期间不得新写或读取第二套对象格式。迁移完成前不得宣称与 celld 文件级互通。

ADR-312 编号约束：新建 SQLite cell 的初始持久 TXID 为 1（初始数据库镜像），首笔应用事务为 2。capture、writer ticket、checkpoint watermark 必须使用同一编号；禁止仅在编码器中把 0 钳制成 1，否则会提前释放 durability barrier 或把首个增量误识别为快照。快照分页仅为本地读取批次，必须合并为一个原生 LTX 文件后发布；同路径不同内容必须报冲突，不能覆盖已确认对象。

ADR-312 owner 合并约束：`own.json` 同时承载 owner epoch 和资源 retirement 信息，但两者不可混为一个 resource generation。普通 owner epoch 更新不表示资源已删除重建；resource generation 只使用 retirement job 与 retired epoch floor。否则 1 秒缓存刷新会将正常 owner 变化误判为删除代际变化，触发本地数据失效。owner takeover 的 epoch 校验仍由 ownership 路径执行。

ADR-312 续链与扫描细则（对照 celld `client/epochs.rs`、`replica.rs`）：新 epoch 的零页 continuation 位于 `[cut+1, cut+1]`，而非旧私有反向范围 `[cut+1, cut]`；其后的真实增量从 `cut+2` 开始。恢复先由文件名求出各 epoch 最小 TXID，自最新 epoch 向前裁掉 `max >= successor.min` 的对象，只有恰好结束于 `successor.min-1` 的前驱可以接链，遇到最小 TXID=1 的 epoch 停止。恢复计划先选最新 L9，再跨 L3/L2/L1/L0 选择延伸最远的连续范围；允许压缩文件与已恢复前缀重叠，不能因重叠丢弃包含新事务的尾部。元数据规划不 GET LTX 正文，下载所选对象后必须检查 header 与路径范围一致。写入端的本地 TXID/ticket 推进仍在实施中，不得将扫描迁移视为续链整体验收。

ADR-312 原生 compaction 实施细则：L0→L1→L2→L3 只合并相邻源 level 尚未覆盖的连续范围；不会把每次增量晋升都改写为完整快照。允许源范围跨越已压缩水位，按 celld `compact_from` 输出尚未覆盖的范围。输出仅一个原生 `.ltx`，不发布 manifest/index sidecar。流式合并器每个输入保留一页并保留内嵌索引；最后输入的 commit 决定截断，重复页取最新。对象 provider 的 Get/Put 仍是缓冲接口，尚不能将该合并器的内存界限等同于整个 COS 链路。后台 L1/L2/L3 分别使用 UTC 对齐的 30 秒/5 分钟/1 小时独立时钟；阈值仅限制 L1，不抑制高 level 定时晋升。旧 COMPACTION_INTERVAL 正值只启用调度，0 关闭，不再覆盖周期。L9 在显式快照/受大小预算限制的 owner release 路径发布，不能将部分增量标记为 L9。原有物理 GC 与原生内嵌索引分页读取的迁移仍未完成，保留未验收状态。


原生分页恢复进展（2026-11-08）：PageFetcher 已改为从原生恢复计划读取 LTX 尾部内嵌索引，以范围请求读取原生 LZ4 页帧，不再依赖外部 page index/manifest 或整库 fallback。跨 epoch 选页、截断、覆盖页中断 read-run、ETag 固定恢复视图已加回归；对象缺失不会重建为较新 cut，避免混读。内嵌索引长度/范围/顺序与页号均校验；范围读不声称验证整文件 CRC（与 celld paged 路径相同），完整读取仍校验 CRC。目前仍逐对象 Stat 获取 size/ETag，后续可复用列表元数据减少请求。ltx/restore/sqlcapture/cellstore/dosupervisor/objectstore 整包通过。真实指定 HK COS 64MiB 测试通过：1MiB 随机 blob 字节一致，查询 5 次范围读、2,118,006 字节，整项测试 8.53s（含建库、上传、压缩、清理，不是冷激活延迟）。epoch continuation 写入和本地 TXID 推进、GC、旧 codec 清理及全量验收仍未完成。


原生 epoch continuation 进展（2026-11-08）：生产 cell-agent 不再调用旧 MarkEpoch；改用 SQLite 实际 page_size/page_count/WAL salts 的零页 `[cut+1,cut+1]` 文件（WALOffset=32），发布成功后持久化本地计数并重建启动前 capture cursor/barrier，首笔业务增量从 cut+2 开始。上传成功但响应丢失时，仅对已存在的原生零页文件做只读证明后重试；真实缺失增量不可冒充续链。完整冷恢复在临时文件原子发布前采用已验证链水位，分页恢复在开放业务写入前采用页源水位，避免续链未修改 SQLite 元数据页导致 TXID 复用。对应恢复/失败发布/首次增量回归和 native race 通过。

分页恢复已删除远端 `gc/pins/*.json` 创建；PageFetcher 固定 cut，无远端续租或自动换链。HasCompleteSnapshot 同样删除 pin/manifest/index 证明路径，使用原生当前 epoch 独立链验证。在线物理 GC 当前仍 deferred；缺失对象读取报错，不能将去掉 pin 解读为在线删文件已获安全证明。真实指定 HK COS 测试：前驱57、续链58、首笔增量59，跨 epoch L1 压缩及完整/分页物化后41行字节与 integrity_check 通过，9–10 对象全部 .ltx（批次数不同）。测试是单 Go 进程+真实 COS，非 fleet owner lease 接管。旧 MarkEpoch API/测试、旧 codec/manifest/index 接口、物理 GC 策略和全仓验收仍未清理完成，不能宣称全面对齐。

原生完整性证明修订（2026-11-08）：`ValidateChain` 已直接流式解码原生 LTX，验证文件 CRC、页面尺寸和最终页面覆盖，不再仅凭 TXID 连续性证明完整快照。只保存页号集合，不保留数据库页面正文；截断后扩库必须重新提供被截断的页面。已补缺页但 CRC 正确的快照、真实零页续链、错误页尺寸、损坏 trailer、截断后页复活及当前 epoch 独立性回归。此修订加强删除前的证明，物理 GC 仍未完成。


原生恢复/上传收口（2026-11-08）：restore.IndexChain/ApplyFile/Compact 已只接受原生100字节header；按内嵌索引保留原始压缩帧位置，按需解压写入1MiB磁盘写窗口，不再转换WAL page-map或保留整库解压页集合。恢复选链仅使用MinTXID/MaxTXID，旧header epoch/marker/分页snapshot选择逻辑删除；epoch前驱裁剪继续由replica路径规划负责。旧内部marker测试替换为原生续链缺前驱回归，epoch裁剪回归保留在replica。restore.Compact现在无分片预算参数，输出单个原生索引快照。

Append/AppendL1及批量入口已走原生校验/合并，拒绝私有44字节格式。批量上传改用CompactNative，修复缩库后旧page超出Commit导致上传失败，并去重字节一致的重试，冲突内容仍拒绝。readNativePlan与AppendSnapshotFile校验不再为验证创建私有page-map。restore/ltx/cellcapture/cellstore/sqlcapture/dosupervisor整包和native race通过；真实指定COS续链冷恢复通过（41行、57→58→59，全对象.ltx）。provider仍缓冲对象正文，故尚不能声称全链路内存有界；旧codec在其他模块、旧GC/manifest接口和全仓测试失败仍待处理。


原生 follower/灾难恢复修订（2026-11-08）：follower spool 已直接验证原生LTX，epoch来自请求/session envelope，不再比较不存在的header epoch。非session spool内容去重改为原始文件SHA256，同范围不同内容必须保留到恢复阶段，由不可变对象冲突阻止误确认；seen集合只在文件fsync和目录sync成功后更新，避免失败重试误认已持久化。recoveryBatch使用原生header/CRC验证与MinTXID==1快照识别，不再转换私有page-map。peer/recovery/upload整包通过；新增同范围冲突不得seal/checkpoint、损坏文件不得ack、目录sync失败必须重新证明回归。

真实指定HK COS新增TestCOSNativeFollowerRecovery通过：两个实际HTTP follower spool先确认SQLite捕获数据，writer停止时COS尚无cell LTX，恢复从followers上传COS再冷恢复新SQLite，20行逐字节一致、TXID21和integrity_check通过；2个LTX对象，恢复及冷恢复校验约1.512s，总测试2.43s。测试是单Go进程内两个HTTP服务+真实COS，不代表多节点进程崩溃或owner lease接管验收。旧格式接口/GC与其他包旧测试仍未清理完成。


owner 删除代次修订（2026-11-08）：删除围栏合并进 own.json 后，Claim/ClaimAs 必须保留 RetirementJob/RetiredEpoch，普通 Release/ReleaseAs 对带删除历史的记录只清空持有者，不删除记录；ClaimAs 与 Claim 一样拒绝 Retired。修复更高 epoch owner 接管时丢失删除代次、导致离线节点接受旧本地 SQLite 的实际回归。普通 owner epoch 变化不改变资源 generation；没有新增 COS 对象。owner 整包、server 离线旧数据隔离与 KV/D1 捕获一致性测试通过；全量协议对齐验收仍未完成。


原生 HTTP/fleet 测试迁移（2026-11-09）：server 主要 commit/append/peer stream、DO recovery、resource cleanup 测试已用真实原生页文件，epoch 只在请求 envelope 中传递；大 JSON 请求使用不可压缩页保持大于1MiB的边界，range 断言比较原始压缩文件字节。binary commit/pipelined commit 改为 ValidateNative，慢提交日志只读原生 header，不再转换私有 page-map；新增旧格式必须入口400拒绝回归。相关测试通过。KV TXID偶发跳号已用调用栈确认来自首次owner激活后的异步timer建表事务；测试先初始化timer schema后仍严格断言每个应用写TXID连续，并保留250行逐字节冷恢复验证，重复20次通过。指定HK COS follower恢复重跑通过：20行、TXID21、2个LTX，恢复与冷校验662ms、总测试1.24s（单进程两个HTTP follower，非多节点故障验收）。server GC指标自动更新和旧GC测试对退休幂等性的断言仍待处理，不宣称全量通过。


原生 GC 诊断修订（2026-11-09）：BacklogStats 删除 manifest 与 retired/seal 对象读取，按原生0/1/2/3/9文件范围的并集判断低层覆盖；高层范围缺口不会被最大TXID掩盖。压缩时间使用高层对象LastModified，秒数单位修正；epoch数量报告实际列出的目录，不再推断私有退休标记。列表经owned objectstore校验。显式诊断与管理维护更新进程内指标快照，压缩与metrics scrape不触发额外广泛扫描。原生压缩前后统计、范围缺口/跨level并集/无metadata GET及server指标测试通过。更正待办：旧管理GC实现仍调用SealEpoch/MarkRetired/EnsureTombstone，其特殊文件路径必须整体替换；不能只调整旧测试的第二次退休计数就宣称符合无特殊文件要求。


快照标记接口删除（2026-11-09）：彻底移除 cellcapture 的 SnapshotStarted/SnapshotDone/ClearSnapshotStarted 回调、replica 同名空API和 skipPartialSnapshot 旧标记判定；sqlcapture 删除 SnapshotWithStart，RequestBaseline不再接受外部标记回调。仅保留内部onImageReady用于固定镜像边界确定后释放捕获锁，不产生远端对象。初始快照测试检查整个scope只含LTX，后台快照测试直接校验原生header与continuation后的精确水位，上传失败测试要求启动失败；旧started/done前置设置删除。指定COS的level/续链/冷恢复通过（57→58→59，41行，9个LTX）。回归同时暴露并修复capture失败竞态：barrier已返回fatal而Done尚未关闭时，Ensure必须取消并等待退出清理再重建，不得把失败实例当作warm。GC特殊文件路径、旧codec及全量验收仍待完成。


原生 epoch GC 实施（2026-11-09）：RetireEpochsWithOptions已整体替换为celld恢复链基线算法，使用已有epochChain而非“最新快照”猜测；必须看到当前owner epoch为最新链和最新目录，已记录退休基线高于本次基线时拒绝清理。默认一小时对象上传年龄、保护紧邻前一epoch，未知时间/截断列表/非原生对象保留。扫描后重新验证owner，再写与上游完全同名同字段的ltx/retired.json（retired_below），随后删除候选LTX；不创建每epoch seal/tombstone/gc-retired/pin文件。这个retired.json在固定celld 90b4301中确实存在，不是CellHive自定义扩展。

2026-11-20 修正（年龄与删除集合）：任何对象缺少可信上传时间（`LastModifiedMs<=0`）都使该 epoch 不可删，而不是把 0 当作"无限旧"通过宽限期；分页后端不提供时间时整代保留。删除只使用年龄扫描已证明的对象清单（`deleteEpochGCKeys`），不再重新 LIST 并清空整个前缀，因此扫描后新写入的 LTX 与未知类型键不会被过期批准误删。测试：无时间后端零删除、有时间的对照仍可删除、扫描后注入新键与未知键必须保留。

后台与管理GC使用AcquireResident持有本地请求门闩，不打开冷cell，分页恢复未完成则不扫描/不删除；完整扫描后再次检查本地就绪与精确owner epoch，删除中owner失效停止。默认不授权调用仍返回deferred；显式离线调用保留外部静默前提。纯判定、前一epoch保护、时间边界/时钟偏差、缺opener/旧视图/本地pinned、owner丢失前不得发布退休标记、重复清理和管理接口无私有sidecar测试通过。旧level GC辅助API、旧codec和全量验收仍待清理，尚不能宣称全部对齐或生产发布。


原生epoch GC验收补充（2026-11-09）：补充恢复计划可解析检查，当前epoch虽有快照但TXID中间缺口时不得发布退休标记；每轮最多扫描64个旧epoch，与celld一致。owner验证在扫描后及每个候选epoch删除前执行，不为每个LTX重复读取owner。server整包通过（46.039s），GC/驻留门闩相关race通过。真实指定HK COS：停止两个producer并完成分页物化后，以测试时钟推进保留窗口，epoch3发布原生L9，删除epoch1的6个LTX，保留epoch2，剩余5个对象只含LTX和上游retired.json；随后冷恢复41行逐字节一致且integrity_check通过。总测试6.39s；这是离线静默GC+真实COS验收，不代表在线多节点竞争/一小时真实等待验收。全仓make test仍在运行，其他旧接口/level GC测试待修齐。


退休epoch恢复覆盖（2026-11-09）：恢复sealed follower和旧Held收集在验证原生LTX后查询精确scope退休标记；已退休epoch不重新上传。持久化upload spool仅在重放路径查询标记并移除退休记录，实时Append/AppendBatch不增加标记GET。Covers先用原生链回答，覆盖不足时退休epoch视为全TXID已覆盖；未退休范围冲突依然拒绝。缓存按celld存在5分钟/不存在30秒，本地GC成功写标记后立即更新；并发/迟到读取不降低已知退休水位，读取错误不缓存为absence，scope隔离，缓存最多4096项。退休覆盖/缓存TTL/精确scope/读取失败重试、恢复不复活且活跃冲突不隐藏、spool清理回归及race通过。最新全仓测试完成，仍失败的包为compaction和replica（旧格式与旧GC契约测试）；其余包通过，整体目标仍未完成。


旧epoch marker接口删除（2026-11-09）：删除MarkEpoch及ErrEpochMarkerConflict，清除反向范围[cut+1,cut]生成和旧page-map转换；Go调用点归零。旧marker测试迁移为真实AppendContinuation：[cut+1,cut+1]零页、WALOffset32、真实page size/commit；并发同键不同尺寸必须仅一方成功，冲突统一包装bucket.ErrPrecondition；发布成功响应丢失后的Check/Append重试不增对象。原先跳过的旧marker/混合batch测试由原生前驱裁剪/缺失前驱/压缩续链/已覆盖L0不下载/未知对象保留测试替代，不提供旧格式兼容。

基础replica测试同步原生语义：批量输出单个原生合并文件并验证最终页；L1按范围优先无需manifest；重叠增量保留未覆盖后缀；单文件和批量混合按最长连续范围去重；Covers只由真实原生数据证明。资源删除围栏fixture改为原生页，保留晚到上传拒绝断言。目标仍未完成：其他旧manifest/index/GC辅助API、其余两包旧测试和完整验收继续清理。

原生分页恢复完整性补强（2026-11-09）：PageFetcher 在原生内嵌索引合并及截断裁剪后，验证最终 Commit 范围的每个数据页都有来源（排除 SQLite pending-byte lock page），缺页在激活前拒绝。按唯一页数 O(1) 检查，不遍历声明的巨大数据库，不增加对象存储请求。基线证明测试覆盖 0000/0001/0002/0003/0009 的 MinTXID=1、损坏、截断、范围不符和缺失对象；冷恢复及大小阈值测试迁移原生格式。相关原生测试和 race 通过；指定 COS 桶 64 MiB 分页恢复通过（8.07 秒，读取 1 MiB 查询数据使用 5 次范围读、2118004 字节）。该结果不是全量 fleet/灾难恢复验收；旧 GC 接口和其余旧测试清理仍未完成。

原生压缩/GC契约收敛（2026-11-09）：以固定 celld 90b4301 的 crates/ltx/src/replica_compactor.rs 为准，level 压缩是 additive：只发布目标原生 LTX，不删除源文件，不按 L1 generation 数清理，也不写 seal、reader pin、tombstone 或 gc-retired。物理回收由原生 epoch GC 执行；一小时是旧 epoch 对象 upload-age 安全窗口，不代表活跃 epoch 的 L0/L1 一小时后自动删除。此条替代此前同 epoch pin/tombstone 和 KeepL1Generations 的设计描述。原生退休证明仍是 celld 自带的 stream 级 retired.json。显式离线单对象删除只允许外部静默且原生路径与文件内容验证通过的 LTX；不得由 Safe 布尔值独立授权。相关旧 API/测试正在删除和替换，尚未宣称全量验收完成。

原生 epoch GC 大前缀排空（2026-11-20）：`retireNativeEpochs` 不再复用 `BacklogStats` 的 `maxStatsObjects` 截断结果；截断不得作为跳过整代删除的理由。GC 对每个低于恢复链 base 的候选 epoch 完整分页列举以计算 upload-age，删除时按页 List+Delete 并从前缀头续扫（对齐 celld 每轮最多 64 代）。含非原生对象的 epoch 仍整代保留。单测 `TestNativeEpochGCDrainsWhenStatsListWouldTruncate`。

跨代 L9 迁基线 FoldBaseline（2026-11-20）：空闲驱逐与交权前用 `compaction.FoldBaseline`（大库不因体积 skip；Fold 失败不挡 release）。先规划 snapshot max 之后的有界 L3 分块，再从**最新 L3 向最旧**发布，最后拷/合成 L9：oldest-first 会抬高当前代 `lo`，让 `epochChain` 裁掉仍需要的前代区间，中途崩溃即 non-contiguous；newest-first 下每次成功 PUT 后切点仍可恢复。前代增量可能跨过快照水位（如 L9[1,5] 加增量 [3,10]），整块发布会让当前代从 3 起步而 L9 尚未拷贝，恢复报 "continuation at txid 3 has no complete predecessor"；因此完全被快照覆盖的输入丢弃，首个块用 `CompactNativeFrom` 裁剪到 `snap.max+1`。仅当「恢复链只依赖当前代」才视为已完成并 skip；半成品不当 base、不抬 `retired_below`。Fold/上传全程 Verify(node,session,epoch)，失主即停；重启后只对最新 own 重折。L9 复制先 `Stat` 取对象大小并检查临时盘，再下载，复制后核对实际字节数。随后由 epoch GC 删 `< base` 前代。不在换代时搬 L9；不做同盘重启继承 epoch。单测含 rehome+GC、verify 中止、L3 已落地后补拷 L9、逐块中断仍可恢复、跨水位重叠裁剪、复制前磁盘预算。

空闲/交权抬 base 与压缩调度（2026-11-20）：确认抬 base 触发为**交权前**与**空闲驱逐**（同 owner、同 epoch 也可 Fold）；不是每次裸 epoch+1。再平衡和磁盘压力交还空闲 cell 时，Fold 在 claim 锁之外先做；这期间 cell 被打开，或 epoch 已不是自己的，就不删 owner。仍关闭才拿锁，最多 10 秒删 owner 记录，这次 release 不再 Fold。Fold 失败仍交还，下一任从剩下的链恢复。进程取消时不删。关机交权仍在 `BeforeRelease` 里 Fold，时间片仍是 DrainWait 里剩下的部分。后台晋升只跟在 L0 进桶之后，只做 L0→L1（2026-11-21）：未覆盖对象满 256 个或存放字节满 64MiB 才收。个数和字节在每次 L0 上传和每次 L1 之后按光标重算：L0 把光标放到已上传的最大事务号，L1 把光标放到这批的最大事务号，只统计还在 L1 光标之后的文件和字节。完全落在光标里的重叠 L0 不再累加。判断不列桶。64MiB 只决定开始，一批最多 256 个整份 LTX，合成一个输出。后台不发布 L2、L3，也没有定时扫描。`CELLHIVE_COMPACTION_INTERVAL` 与 `CELLHIVE_COMPACTION_TIMED` 已删除。连续收直到不再满足条件或没有新对象发出，一轮最多 32 批。32 批后仍超过门槛，或本轮失败且所有权未变，则延迟后再排入同一 scope：失败从 1 秒退避到 1 分钟，满批让出 50 毫秒。进程退出或所有权已经换走则不重试。仍不列桶。异步桶上传合批段数与 L1 文件数共用 `CELLHIVE_COMPACTION_MIN_OBJECTS`（默认 256），`CELLHIVE_UPLOAD_INTERVAL=30s`。`CELLHIVE_UPLOAD_MAX_SEGMENTS` 已删除。单机和没有备机确认的写先 fsync 到本地 spool 再返回，与后台队列按 30 秒、256 段或 1MiB 合成上传；spool 写失败才立即上传。还在队列里的 spool 项不由 5 秒重放提前单传，重放只补失败和进程重启留下的项。这台机器的盘如果在上传前损坏，窗口内已确认的写会丢。follower 之间的 fsync 确认仍等待本批落盘。同 epoch 被覆盖 L0 物理删除仍 DEFERRED。`CELLHIVE_EPOCH_SNAPSHOT_MAX` 自 2026-11-21 起默认 1GiB，作为显式整库 L9 和换代时新合成 L9 的逻辑大小与输入字节上限。超过就不再合成新 L9，同一段收到 L2。已有 L9 仍整份拷进当前代，不看这 1GiB。快照之后的增量按 256MiB 收到 L2。Fold 不再发布 L3。设计见 `docs/superpowers/specs/2026-11-20-l0-batch-cascade-fold-design.md`。换代只写续链 seed，恢复继续读上一代 L9，没有 L9 就读上一代 L1 和它后面的 L0，不再把上一代重编码成一份本代 L0。空闲驱逐在恢复链还读着上一代时直接 Fold 到本代 L9 或 L2，不再等本代 L0 凑满 256。

同 epoch 空闲物理回收（2026-11-20）：不恢复运维 `--prune-l9`。`PruneIdleEpoch` / `PruneSupersededL9` / `PruneCoveredBelowL9` 必须 `IdleDeleteOK`（调用方持有排空保护且无读者仍引用旧对象）才删；Fold/空闲驱逐默认不置位，因此自动删旧对象关闭。开启时先校验**保留** L9 正文并 `ValidateChainReaders` 证明恢复链，再删被支配对象；不得只验待删对象。不覆盖「L9 之后仍被 L3 盖住的增量 L0」的在线删除（仍 DEFERRED）。选链仍取最大 `max` 的 L9。

wake due 孤儿回收（2026-11-20，实施/验收中，未部署）：后端对 `wake/due` 不支持 ConditionalDelete 时，`wake.New` 自动启用 immutable revisioned due keys，过时 hint 用无条件 Delete 回收（与 S3ControlBucket 的 `ImmutableWakeHints` 同路径）；仍不对可变 ptr 做无条件 Delete 回退。`CleanupPage`/`CleanupDrain` 按分钟前缀排序并支持 resume；cell-agent waker 每 10 分钟最多删除 16384 条，并且最多检查 16384 个键（512/页）。pointer 仍指向的条目删不掉，但也占用检查预算，本轮到键预算或 1 秒就停，下一轮从进程内游标继续，不再把整段历史扫完。到点留下游标并正常结束，不记成清理失败。这替代 ADR-267 的每轮 128 上限。单测覆盖 CD-unsupported 即时回收、CleanupPage 跨预算续扫，以及删不掉时的检查预算。

原生GC清理验证（2026-11-09）：已删除 gcproto.go 中 seal/pin/tombstone/gc-retired 全部实现、旧同 epoch 删除辅助函数及其并发工具；移除 ReaderPinTTL/DisableReaderPins/ReadOnly pin 配置。EpochRetired 只读原生退休缓存；显式离线删除改为原生路径/header/CRC完整验证，并支持全部五个level。删除中断后可从已发布retired.json继续回收，保留链始终可恢复；新增测试覆盖无静默拒绝、跨epoch拒绝、校验失败/owner丢失拒绝、重复删除、原生GC中断重试。DryRun与真实compaction共用原生范围计划，不读manifest或LTX正文。新增additive测试覆盖全部晋升级别后旧PageFetcher首次读仍保持原cut、新reader得到更新且只有.ltx对象。replica/server/dosupervisor全包、相关race、build/vet通过。指定COS真实续链57→58→59、41行冷恢复、旧epoch删除6个LTX并保留直接前驱，GC后再次恢复一致；总测试4.35秒。仍有旧compaction测试和manifest/index API需清理；不代表完整fleet验收。

独立LTX元数据与压缩契约清理（2026-11-09）：删除 Manifest/PutManifest/ReadManifest/ManifestName、PageIndex/PutIndex/ReadIndex/IndexName 及 CIDX/CID2 sidecar codec；移除 compaction 的 GC/Safe/OfflineQuiescent/KeepL1Generations/MaxPartBytes 等无效选项和虚假 deferred/deleted 结果字段。维护接口不再接受 keep_l1_generations，压缩发布前验证真实 owner；日志仅报告实际增量压缩输入/输出。移除已失效 CELLHIVE_LTX_COMPRESSION 配置，生产原生 LTX 无格式切换。旧格式兼容、同epoch删除、独立索引契约测试被原生字节完整恢复、稀疏materialize、范围去重、阈值、续链、旧cut保留和epochGC测试替代；replica/compaction完整包测试通过（清理最终选项后全仓重跑中）。protocol-formats、storage-and-s3、cell-protocol、configuration 中英文正文已同步，不再把44字节/WAL3描述为生产协议。最终全仓与COS验收结果待后续记录。

本轮最终检查（2026-11-09）：make test 全仓通过（Go允许复用未变更包缓存），make build、make vet通过；replica/compaction两包完整race重跑通过（4.045s/6.230s）。后台压缩测试改为验证两个原生L0/L1对象、源保留且无sidecar，不再要求已删除的gc-deferred日志。CLI去除--keep-l1，--grace默认3600秒并说明epoch对象upload-age；相关e2e脚本已同步。指定COS续链/GC/冷恢复再次通过（4.22秒，57→58→59，41行，旧epoch删除6对象后恢复一致）。完整fleet灾难恢复、SQLite导出导入及工具命令旧codec清理仍未完成；全仓单元/集成命令通过不等于该端到端验收完成。

原生工具与乱序上传修复（2026-11-09）：删除仅由P0 spike引用、非当前部署依赖的cmd/cell-supervisor及Makefile构建目标，历史gate目录标为不可运行的研究记录。cellbench/realbench改为真实原生512字节单页文件（synthetic transport benchmark，不是SQLite SQL吞吐），restoreverify只用ValidateNative。删除未使用的EncodeNative私有page-map转换入口及DecodeAny/SplitAny混合格式回退。发现并修复真实并发上传bug：到达顺序下一个scope的队列可能含TXID间隙，不能整体交给单文件原生compactor。replica.UploadBatch排序并分割为连续范围逐个不可变发布，AppendBatch仍严格要求连续；上传实时、spool重放、队列满同步回退共用该入口。缺失TXID仍使恢复失败；只有全部分组成功才确认队列项，失败保留spool供幂等重试；同范围内容冲突仍拒绝。新增测试覆盖乱序[5,1,4,2]与迟到[6,3]、部分发布失败重试、缺口不隐藏、冲突不隐藏。replica/upload/cellbench完整race通过；修复后的16请求×4并发fleet/bucket均零失败（仅smoke，不能作为性能对比）。COS两HTTP follower恢复20行通过1.84秒。用本轮Go生成输入/输出再次运行固定celld Rust Compactor，header及页面完全一致。最终全仓测试结果随后记录；完整fleet灾难恢复/导出导入/大文件有界内存仍未全部验收。

本轮收尾验证（2026-11-09）：上述乱序上传与工具清理后的 make test 全仓通过，make build/vet通过；COS follower恢复和固定Rust互操作通过。该结果仍不代替独立多进程fleet崩溃/切owner/SQLite导出导入验收。

原生快照分片残留清理（2026-11-09）：删除私有 EncodeSnapshotParts/EncodeSnapshotPart、SnapshotFlags/SnapshotPart 及对应旧格式测试；SnapshotStream 的批次仅是原始页面读取缓冲区，送入同一个原生 encoder，不产生独立对象。缓冲区页数按原始页面预算计算，移除44字节/WAL3开销；新增精确页边界测试。S3集成fixture改为原生完整快照，修正L1读次数探针及owned cells前缀清理；指定HK COS验证快照恢复、压缩、按页恢复通过，无新增压缩的L1 body GET=0。恢复启用大数据A→B→A测试，验证原生快照/增量、压缩、离线GC物理保留前一epoch与逐页恢复；逻辑retired_below不等于物理删除边界。
真实双agent batch-recovery本轮失败于初始化：共享控制cell cells/__platform__/__control__/main 中存在旧index.bin/manifest.json/epoch-cut；只读盘点104对象、536978字节。未添加旧格式兼容、未删除这些共享数据。须经数据库导出/导入迁移后重跑，不能把局部COS成功宣称为完整fleet验收。其他旧44字节codec残留、provider大文件有界内存及完整迁移验收仍未完成。

本轮最终验证（2026-11-09）：清理后的 make test 全仓通过（允许Go缓存），make build/vet通过；恢复启用的大数据owner切换测试race通过（19.456秒）。本轮独立双agent COS测试失败仍按上述记录，未将全仓测试通过当作完整fleet验收通过。

原生codec最终清理与控制数据库迁移（2026-11-09）：删除44字节Encode/Decode/Split、DecodeNative私有page-map转换、WAL1/WAL2/WAL3编解码器和开关，保留WAL捕获内存结构及只写原生格式的encoder。测试直接校验原生header/pages/CRC，旧格式拒绝仅保留固定字节fixture；删除无兼容要求的旧resource-fence迁移跳过测试。对齐celld WalReader::page_map，过滤超过最终commit页数的旧页，修复同批WAL数据库缩小时原生编码失败；回归先失败(commit=2却保留page9)后通过。增量批次大小估算改为原生header/frame/LZ4最坏开销/内嵌index/trailer，上限1MiB（单个事务不可拆除外）；不可压缩fixture修复前1053403字节超限，修复后通过。
HK测试桶控制cell迁移已完成：104个旧对象先完整备份（含ETag/SHA256），隔离旧版工具导出watermark86/89页SQLite，integrity_check=ok；导出文件与原生LTX恢复文件逐字节一致。共享桶测试锁内确认36个node lease均不存活、owner不存在、备份对象未变化后，先发布e34/L9原生快照，再删除103个旧LTX/辅助对象，保留owner-gen；COS恢复SQLite SHA256=aea1e731ebfdbf5dac926e59369f7b7430cae691819dd30f246d5baa884e2357，与导出一致。备份及一次性工具仅保存在/tmp/native-control-backup，旧codec没有加入当前生产代码。该迁移仅覆盖共享控制cell，不表示所有历史测试cell都迁移完。
双独立agent真实COS batch-recovery通过：确认fleet ack后写100条，SIGKILL owner，接管恢复100/100；清空接管节点本地SQLite后COS冷恢复100/100，首次GET1.077385秒；命名空间清理HTTP200。日志/tmp/native-migrated-batch-recovery.log，产物/tmp/hk-review-1794158724-4f060b-fg9gkqek。provider大文件有界内存、通用SQLite导出导入产品入口与完整100k epoch-stress验收仍待完成；不宣称全部goal完成。

本轮最终检查（2026-11-09）：删除旧codec并修正native增量字节预算后的 make test 全仓通过，make build/vet通过。ltx/sqlcapture/replica完整race在本轮codec清理及缩页修复后通过（1.180s/31.025s/25.569s；后续仅调整批次字节预算，其回归及全仓测试通过）。10万条真实COS epoch-stress已启动，尚未终态，不作通过声明。另修正S3集成测试清理前缀：Scope.Key本身含cells/，不能再拼接一次；测试使用owned Objects。

原生快照流式上传（2026-11-09，真实provider验收进行中）：新增bucket.StreamCreator与Objects.ConditionalCreateReader，FS临时文件完成后hard-link原子发布（.tmp不进入扫描）、S3 IfNoneMatch、COS/OSS原生forbid-overwrite。AppendSnapshotFile不再os.ReadFile，使用NativeDecoder完整CRC校验再上传；同范围重试按1MiB以内Range GET与spool逐字节比较并检查ETag稳定，复用既有resource fence后置校验/晚到写条件清理。FS Stat/Range改为流式hash避免整文件分配。COS阈值/分片均5MiB，与固定celld默认相同，最多10000片；最终complete禁止覆盖，失败或取消用独立30秒清理context abort。只产生原有canonical LTX对象，没有新marker/manifest文件。
单元测试覆盖初始/重试流式路径、冲突与损坏拒绝、原子可见性、尺寸不符/取消不发布、COS multipart成功/完成冲突/分片失败/取消/短源全部abort；bucket/objectstore/replica完整race通过2.761s/1.021s/32.404s。真实COS8MiB不可压缩SQLite multipart+同字节重试+按页冷恢复测试已加入，等待现有100k epoch-stress释放共享测试锁；目前不能把SDK wire测试当作真实provider验收。当前100k运行仍使用开跑时旧二进制（此前nativecodec清理/缩页/预算修复版本），未混入本轮流式上传版本。普通Get与部分compaction仍非完整有界内存；对象timestamp metadata与producer时间戳语义尚须继续对齐审计。

真实COS流式上传与恢复性能验收（2026-11-09）：TestCOSNativeStreamingSnapshotMultipart已真实通过（随机SQLite约8.48MB/2054页，原生分片上传、相同内容重试、禁止整文件GET、Range冷恢复、SQLite逐字节SHA256及integrity_check）。分阶段定位旧Materialize逐页GET瓶颈：上传0.393秒、重试1.250秒、完整恢复66.548秒；Materialize改为复用ReadRun，按来源key/ETag/相邻帧及稀疏范围边界截断，最多缓存1MiB解码页，并对SQLite lock page写零而不请求不存在的远端帧。回归先失败600次GET，再通过5次GET（含覆盖页）；稀疏恢复4页仅2次GET、未请求页面保持空洞。相同规格真实COS复测：上传0.375秒、重试0.738秒、恢复0.531秒、整项1.993秒，SHA256一致。两次随机内容不同，属同规格单次对比，不是统计吞吐基准；日志/tmp/native-cos-stream-phases.log和/tmp/native-cos-stream-optimized.log。
100k独立双agent真实COS epoch-stress终态PASS：单写线程100000确认写入909.8秒，三次SIGKILL A→B→A→B；在线及冷恢复各100000/100000值相同，cold首GET2.529947秒，清理HTTP200。运行使用本轮流式变更前的固定二进制。发现旧cold脚本可回退备用节点，因此额外直接读取冷恢复peer的SQLite对ledger验证100000/100000，integrity=ok，文件SHA256=bcc7234641207b625148752fc31042a61c4391bc4f11f1d97b9cf5a5ec50203a（/tmp/native-epoch-cold-sqlite-proof.log）。后续脚本已改为cold前停备用节点并禁止备用URL，语法检查通过，严格新脚本尚待重跑。证据/tmp/native-epoch-stress-current.log，/tmp/hk-review-1794158867-ea5bdf-3pa_wq66。不能把该串行故障注入用例的平均速率当作并发RPS。

本轮收尾（2026-11-09）：上述流式/multipart/Materialize合并读取最终状态的 make test 全仓通过、make build/vet通过；Materialize/原生PageFetcher/流式快照定向race通过5.229秒。未运行新严格版100k脚本；下一轮须继续compaction输入/输出缓冲和timestamp metadata/生产时间戳审计，不能以本轮上传及恢复性能结果代替整个goal完成。

压缩流式路径修订（2026-11-09）：L1/L2/L3/L9不再GetVersion/RestoreChain保留全部正文，也不再bytes.Buffer输出；owned Objects.OpenReader打开同一对象版本，最多16个并发开流请求，校验文件名范围与100字节header一致，再由原生compactor校验CRC/合并页面到临时spool，AppendLevelFile复用不可变上传与resource fence。失败关闭全部流、删除spool；provider禁止通过流接口绕过authority记录语义。没有新增COS对象类型，页索引仍随页数增长。四包race通过；真实指定HK COS约8.48MB/2054页，禁止buffered LTX GET/PUT，逐级L1/L2/L3/L9均成功（1.344/1.622/0.866/1.178秒），L9冷恢复0.639秒，SQLite SHA256一致、integrity_check=ok，整项7.532秒，日志/tmp/native-cos-compaction-stream.log。该单次结果不是吞吐基准，也不代表timestamp metadata和最终严格fleet验收已完成。

真实fleet发现并修复小spool上传生命周期错误（2026-11-09）：COS SDK单次PUT会关闭实现io.Closer的请求体，导致小于5MiB的os.File在成功上传或409冲突后无法Seek/ReadAt，出现app_create_failed。multipart使用内部分片buffer，因此此前大文件测试未覆盖。COS/OSS/S3单次流上传现在借用仅暴露Read/Seek的包装器，文件仍由调用方关闭，保留重试内容比对和上传后fence校验。新增成功/冲突两条回归均先复现file already closed，再通过修复；bucket race通过6.907秒。首次新fleet失败记录/tmp/native-stream-compaction-batch-recovery.log已清理测试namespace；修复版本正在重跑，不能把首次失败写成通过。

小spool修复最终验收（2026-11-09）：make test全仓、make build、make vet通过。真实HK COS双agent batch-recovery重跑通过：owner SIGKILL后100/100确认值恢复，清空本地SQLite后的COS冷恢复100/100精确一致，首GET1.835647秒，namespace清理HTTP200。日志/tmp/native-spool-fix-batch-recovery.log，工件/tmp/hk-review-1794161476-950fc0-d1skjv3j；该结果覆盖修复后的真实小文件上传及故障恢复，不代表最终严格100k多epoch脚本完成。

原生对象时间戳契约（2026-11-09）：与固定celld object_store.rs一致，原生LTX上传从100字节header读取Timestamp，负值钳为Unix epoch，写标准litestream-timestamp metadata，值为UTC RFC3339Nano（去尾零）；超出RFC3339年份范围拒绝。COS单次PUT和multipart initiation、OSS单次PUT、S3条件创建均写该属性，不额外发写请求、不新增对象文件，也不改LTX正文或不可变重试比较。bucket仍是通用字节存储，非原生正文和其他命名空间不添加此属性；replica保持原生CRC严格校验。生产capture时间戳与同watermark重复snapshot的重试身份仍待完成，不能用固定timestamp测试fixture宣称已完成生产语义。

同轮provider路径纠正：真实COS HEAD发现普通字节LTX仍走AppendObject，导致continuation缺少metadata；已改为与spool相同的原生forbid-overwrite PUT，禁止回退append。源level仍保持additive，旧格式不兼容。替换旧AppendETag/HEAD回退测试为原生create/冲突/缺能力拒绝测试。真实COS复测6个对象（L0、L1/L2/L3/L9、下一epoch零页seed）均有正确litestream-timestamp=2025-01-01T00:00:00.5Z；大文件multipart、相同内容重试、逐级压缩、SQLite冷恢复SHA/integrity全部通过，总9.717秒，日志/tmp/native-cos-metadata-put.log。生产端Timestamp仍待下一步实现和重试验证。

metadata/原生PUT最终验收（2026-11-09）：最终make test、make build、make vet通过，bucket race通过2.643秒。修复后真实HK COS双agent故障测试通过：100/100确认写入在owner SIGKILL后恢复，清空本地SQLite后的COS冷恢复100/100一致，首GET0.874078秒，清理HTTP200，日志/tmp/native-metadata-put-batch.log。尚未补齐生产capture时间戳和增量WAL坐标，也未运行最终严格100k脚本，goal继续。

增量header坐标实施契约（2026-11-09）：WAL cursor返回本次已提交帧的实际起始字节位置与长度（不含未提交尾部），capture分块按原始帧数量推进offset/size，在页去重和截断过滤前计算；原生增量header保留本代WAL salt。与celld db.rs的info.offset/sz/rd_salt语义一致。该修订不改变快照、压缩输出或续链seed的既有坐标语义；实施与验收中。

增量坐标与producer时间戳进展（2026-11-09）：WAL PollResult现返回已提交offset/size，SQL capture按chunk原始帧数推进，DO capture保留本次提交跨度；两者增量均填真实WAL salts和当前Unix毫秒Timestamp。DO快照与cellstore续链seed也填当前时间；DO失败保留原生字节，seed重试保留首次发布对象，新增测试验证时间改变仍不覆盖原字节。SQL capture快照时间戳仍未改，须先完成同watermark重复快照的幂等设计。600次重复页更新和独立baseline分块回归验证跨度精确覆盖实际WAL；损坏尾帧不进入跨度，修复后从上一已提交cut继续且不重复。四包race通过（sqlcapture35.497秒），补充最终坐标/seed定向race通过。

本轮最终验收：全仓make test通过（/tmp/native-coordinate-full-test.log），build/vet通过。指定HK COS新二进制双agent测试通过：owner SIGKILL后100/100确认数据恢复，删除本地SQLite后冷恢复100/100一致，首GET0.807389秒，清理HTTP200；证据/tmp/native-coordinate-batch.log。SQL capture快照Timestamp重试身份与最终严格多epoch验收仍待完成。

原生快照时间戳重试契约（2026-11-09）：SQL capture快照现按celld SnapshotReader填生成时Unix毫秒Timestamp，不消耗额外TXID。同一canonical快照范围重试仅允许生成Timestamp（header偏移32..40）及随之变化的最终file CRC不同；旧对象必须经NativeDecoder完整校验，其他header、页面、索引、trailer字节必须一致。成功重试不覆盖对象，不修改原ETag或首次timestamp metadata；真实数据/其他header不同、损坏旧CRC、增量时间戳不同仍拒绝。byte与spool路径均执行该规则，spool旧对象最多1MiB Range缓冲并检查ETag一致；普通首次上传无额外请求。该规则是同一快照重复生成的幂等性，不是旧格式兼容或额外marker。测试覆盖跨capture实例的两种提交接口、并发首次发布、页面/header冲突、旧CRC损坏及增量拒绝。

快照时间戳真实COS验收（2026-11-09）：约8.48MB/2054页快照以不同Timestamp重新编码，重试保持原ETag，6个LTX对象HEAD均保留首次标准metadata；随后L1/L2/L3/L9压缩及SQLite冷恢复逐字节SHA和integrity_check通过，总9.739秒，时间戳重试1.889秒，冷恢复0.655秒（/tmp/native-cos-snapshot-timestamp.log）。刷新固定celld 90b4301双向互读：当前Go生成含Timestamp/WAL坐标文件，Rust真实Compactor输出header/pages与Go完全一致；Go再读取本次Rust输出并逐页验证通过（/tmp/native-current-rust-interop.log、/tmp/native-current-reverse-interop.log）。最终严格100k多epoch测试已启动，尚未完成；不以该单次对象测试替代fleet验收。

大cell删除前证明修订（2026-11-09）：HasCompleteSnapshot改用OpenNativeFiles+ValidateChainReaders，逐页解码验证完整CRC、TXID续链、截断后页面覆盖，再证明当前epoch独立于前驱；不再readNativePlan/GetVersion保留整条链正文。页身份集合仍随数据库页数增长，所有输入流在成功/失败后关闭。新增测试禁止LTX完整GET并验证坏CRC拒绝、流无泄漏；真实COS proof用例已加入，等待当前严格100k测试释放共享锁后运行。当前运行二进制保持不变，不把其结果声称为本次证明实现的验收。

无桶凭据DO原生恢复修复（2026-11-09）：审计发现httpBucket无Stat使PageFetcher失败回退整段读取，Range丢失ETag，HTTP列表只含当前epoch。新增segment HEAD大小/ETag点查，Range透传ETag，chain=1返回原生planner选出的完整前驱链；HTTPStore通过1MiB以内Range构成StreamReader。新增ProvenWatermark按流完整验证CRC和页面覆盖，DO seedCaptureWatermark在真实HTTP/直接bucket路径使用该证明，不再保留全部LTX正文；仅外部旧SegmentSource接口保留兼容适配（不涉及旧对象格式）。测试禁止LTX完整GET，验证跨epoch分页读取/水位、HEAD无body、Range版本、旧列表和完整链列表语义。当前严格100k仍使用启动时二进制，本次DO/证明修订独立测试中。

严格100k与DO真实COS终态（2026-11-09）：固定快照时钟修复后二进制的10万单写线程测试已PASS，891.5秒完成全部确认写入；25026/50033/75042确认处三次SIGKILL，在线100000/100000核对，冷恢复先停止备用节点、删除活动节点SQLite且只请求冷节点，100000/100000核对，首GET2.081096秒，清理HTTP200。日志/tmp/native-final-strict-epoch-stress.log。该运行不包含运行期间新增的流式证明/HTTP适配修订，不能混称同一二进制验收。
新增修订的独立真实COS验收通过：8.48MB/2054页快照，流式HasCompleteSnapshot证明0.323秒；真实鉴权cell-agent Handler + 无桶凭据HTTPStore跨epoch水位cut41、分页恢复SHA一致，合计1.034秒；原生metadata/时间戳重试/逐级压缩/直接冷恢复亦通过，总13.879秒，日志/tmp/native-cos-http-stream-proof.log。首次HTTP测试因fixture仅设TokenInternal未设RootKey导致401，按实际DeriveCredentials修正fixture后通过，未放宽鉴权。

最终原生HTTP/证明版本验收（2026-11-09）：make test/build/vet通过；指定cellhive-e2e-hk-1376795072真实COS双节点owner SIGKILL与清空本地SQLite恢复均100/100，冷首读1.035300秒，清理HTTP200。证据/tmp/native-do-proof-full-test.log、/tmp/native-do-proof-build.log、/tmp/native-do-proof-vet.log、/tmp/native-do-proof-final-batch.log。六项协议审计见storage-and-s3.md；通用SQLite export/import产品入口仍待交付，不以本次协议验收代替。

2026-11-09 大 cell 资源预算实施：按 docs/archive/plans/2026-11-09-large-cell-storage.md 执行。原生 LTX 格式不变；增量分批、可选 L9 超预算跳过并保留链，生产分页恢复错误不得悄悄退回全量缓冲。10 GiB 真实 COS 验收尚未运行，不宣称完成。

2026-11-09 大 cell 优化实现与当前验收：见 docs/reports/2026-11-09-large-cell-storage.md。原生格式不变，压缩256输入/64MiB、可选L9正文前预算拒绝、进程维护/恢复/文件上传限流、64MiB本地LTX版本缓存、DO恢复错误不回退全量正文、LZ4查找表复用、磁盘缓冲和分块索引校验已实现。全量go test ./...、build/vet及相关race通过（/tmp/large-cell-verified-{test,build,vet}.log；/tmp/large-cell-latest-race.log）。原20ms压缩测试在共享磁盘负载下误失败，改为500ms取消隔离测试后连续10次通过；捕获一致性测试先完成真实owner激活及后台注册，保留精确TXID递增断言，连续20次通过。10GiB第一优化版跨epoch恢复约503秒，最终数据校验和8MiB读取批次版本复测尚在进行，不能宣称全部10GiB验收完成。

大cell缓存复核：仅已有文件的快照/压缩输出在成功新建后填充本地LTX缓存，普通字节增量不额外写缓存文件，避免确认写入增加小文件IO；有专门回归约束。

2026-11-09 大cell最终验收：指定HK COS的10GiB实库测试通过（SQLite10,751,451,136字节，LTX787,262,031字节），全库SHA、SQLite integrity、10,240行逐条校验一致，跨epoch恢复水位42。最终续链证明+索引+完整恢复107.672秒（上一轮502.646秒），总测试536.62秒，进程峰值RSS762,564KiB。L9只读取100字节header后按预算跳过。最新全量go test/build/vet与相关race通过，测试对象已清理。报告docs/reports/2026-11-09-large-cell-storage.md；不是部署fleet或100GB验收，默认capture8GiB配置与索引随规模增长的边界仍保留。

### 2026-11-09：分页冷激活校验边界（实施中）

在线冷激活对齐 celld：固定原生恢复计划，验证 header/path、结构化页索引、最终覆盖和截断语义，以 ETag 固定对象版本；不以前置完整正文 CRC 审计作为分页激活要求。`ProvenWatermark` 保持完整审计语义，复用现有 PageSource 固定索引 cut，不静默弱化原 API。单页读取错误必须失败。此设计不改变 owner/epoch fence，也不新增桶文件。workerd DO 仍需 fork 侧分页接入，未完成前不得宣称 DO 已按需激活。实施与验收计划见 `archive/plans/2026-11-09-cold-activation.md`。

### 2026-11-09：原生 DO 分页接入实施契约

workerd fork 的主库 VFS 通过独立 loopback 服务、每进程 capability 请求 supervisor 补齐缺页；无桶凭据。缺页只补一次，写入前先补齐原始页面，禁用分页库 mmap；截断后原始页上界只降低，避免重新扩展复活旧页。失去页面注册表、源对象版本变化或读页失败必须拒绝打开/读取。恢复后的首次捕获用原生零页 LTX 接续并抓取 WAL，后续绕过 VFS 的完整 checkpoint 快照必须先补齐缺页。实现和原生测试进行中，尚未完成生产验收/部署。

2026-11-09 capture 一致性补充：主库 write/truncate 使用开始/结束计数和 generation 校验，失败 native I/O 不释放 capture 屏障。checkpoint 快照提交后，同一次 gate 必须重读并持久化当前 WAL，不能等待下一次请求。新增立即跨目录恢复回归：旧行为返回值 1（预期 42）失败，修复后返回 42 且 dosupervisor race 通过。原生 DO/COS 验收仍待新 workerd 构建完成。

2026-11-09 通用 cell SQLite 迁移实施契约：管理员 GET /v1/control/cell/export?scope=ns/class/id 返回一致的完整 SQLite 文件；POST /v1/control/cell/import?scope=... 接收 SQLite 文件，仅接受无本地激活、无历史 LTX 的新目标，已有数据返回冲突。鉴权始终使用 scope 内命名空间，不能由其他 query 覆盖；二进制 body 不经过 JSON 探测。导入在上传前 integrity_check，流式编码原生 LTX，持有本地独占 admission gate 并在发布前后核验 owner/epoch，成功后从对象存储重新打开。最大导入64GiB，数据经过磁盘 spool、不整体读入内存。旧库应先导出 SQLite 后导入新目标；不新增 COS 标记文件、不改变原生格式。实施与验收中。

2026-11-09 COS/fleet 验收更新：指定桶 cellhive-e2e-hk-1376795072、官方 workerd 1.20260916.1 的100k确认写入、3次owner强杀、清空本地库后100k全量验证通过；通用SQLite导出/导入及无CellHive元数据旧SQLite迁移真实COS通过，包括导入后写入、冷恢复、BLOB和索引保留、重复导入拒绝及测试命名空间清理。10GiB cellstore分页首条验证0.808s，随后全链审计49.709s通过；这不是原生workerd 10GiB验收。原生分页fork构建、全量恢复及完整性能报告仍在执行，goal保持active。证据见 docs/reports/2026-11-09-cos-fleet-acceptance.md。


### 2026-11-09 COS multipart 分片大小修订

依据真实 HK COS 三档对比，原生 LTX 上传默认每片 32MiB；当单对象超过 10000 个默认分片容量时，按 `max(32MiB, ceil(size/10000))` 选择分片字节数，最后一片可更小。除法向上取整必须避免整数溢出。仅改变 provider 上传分片，不改变 LTX 内容、对象键或原子发布契约；上传缓冲随单片大小增长，仍逐片发送。

单次 PUT / multipart 切换阈值继续为 5MiB，与分片大小解耦；本次仅调整分片大小，不扩大单次 PUT 路径范围。

### 2026-11-09 DO 大库快照有界传输修正（验收暴露，实施中）

真实10GiB原生DO测试发现supervisor仍使用ReadDBPages整库读入及整段LTX缓冲，进程RSS超过10GiB；此路径不符合有界恢复/存储目标，不能以小库PASS接受。改为逐页编码到本地fsync spool，跳过SQLite pending-byte lock page，保留相同原生LTX单对象格式。失败重试保留同一spool与水位，成功持久化后再推进cursor/baseline。

生产HTTPCommitter须流式提交完整快照；cell-agent流式落盘、验证native checksum、复核capture及DO owner后原子发布COS对象，获得bucket确认才应答。快照允许bucket RPO=0证明，普通增量仍走fleet；不得把大文件拆成私有COS marker或part文件。跨agent转发同样必须流式且不自动重放已发送的大请求；上传完成后再次检查owner。兼容测试committer的内存路径必须有明确小文件上限，不能对大文件静默退回ReadAll。

2026-11-09 原生分页顺序读取修正（验收中）：连续读遇到缺页时最多预取128KiB，随机点读保持按需；命中本地页不滑动扩展窗口。预取受固定恢复下界和截断上界约束，跳过已物化/本地写入页，不改变LTX格式或新增远端对象。真实fleet全表扫描期间续租超时仍须复测，不以扩大lease掩盖失败。


### 2026-11-09 DO 独立续租（原生分页验收修正，实施中）

真实fleet扫描虽在有界预取后通过，workerd同步SQLite仍会阻塞其HTTP续租入口。受supervisor管理的运行时，将已确认DO owner的同一scope/node/epoch交给Go进程独立续租；不执行claim、不提高TTL、不增加COS对象。注册发生在已claim后的restore-host边界，覆盖慢恢复；恢复失败、续租失败、显式释放及子进程退出必须停止该身份续租。旧身份不能覆盖新epoch；失败状态不能由状态读取复活。

JS保留请求前和响应后的身份检查，长请求结束时从supervisor读取该身份最新有效到期时间；不得仅因本地旧expiry而拒绝已由Go成功续租的请求，也不得接纳已失效身份。普通短请求不增加逐次begin/end网络开销。未协商独立续租的非supervised测试/运行方式保留原有续租入口。此处保持现有“持有claim即续租”的生命周期，不引入额外闲置owner永久保留策略。


2026-11-09 大DO增量提交修正（128MiB事务验收暴露）：64MiB是现有缓冲复制接口上限，不能作为SQLite有效事务的隐式限制。超过保守编码阈值的DO WAL增量逐页编码到fsync spool，经有界流式HTTP上传，以原生L0单对象发布；仍保留原生TXID范围、WAL坐标和CRC，不拆成私有格式或半事务。成功以bucket RPO=0确认，普通小增量仍使用fleet；失败重试保留同一spool且不推进capture水位。该修正消除额外整段编码缓冲，WAL poll的事务页索引/数据内存仍与本次事务有关。

2026-11-09 最终验收证据刷新：官方workerd1.20260916.1的review/queue/multinode、workflow、routing、batch、SQLite导出导入与旧SQLite迁移全部通过。100k写入经历3次owner强杀，在线及清缓存冷恢复均100000/100000一致，首次冷GET2.642489s。双节点fleet性能36组/153960请求零错误，3轮Wrangler上传/激活及真实运行版本验证通过。实际10GiB原生DO、128MiB单事务与超过租约时长扫描的先前本轮证据已逐项复核；全量快照内存、独立续租和大增量413修正完成验收。性能首轮因端口占用未启动，改用临时端口范围外26700重跑完整通过，失败日志保留。报告及边界见[最终验收报告](reports/2026-11-09-final-acceptance.md)。无提交、无生产部署。

### 2026-11-10 七项性能优化（实施中，尚未验收）

计划见 `archive/plans/2026-11-10-storage-performance.md`。COS multipart默认32MiB及动态10000片上限不变，改为最多4个在途缓冲/上传、源流单读者；完成列表按part number排序，失败取消并等待全部请求退出后abort，仅所有分片和长度校验通过才原子Complete。不得改变原生LTX格式、owner/epoch、鉴权TTL及resource fence边界。后续checkpoint安全续捕获、恢复seek、fork review和间隔访问延迟改动须分别有故障回归及真实COS验收；本条不是完成声明。

2026-11-10 checkpoint续捕获实现契约：仅原生分页激活的CKPT_START可发起进程内证明；supervisor先持久化旧WAL已提交前缀，再绑定盐值、滚动校验、提交帧边界、库页数和主库mutation generation。复制期间gate不得确认；每次主库mutation须带同一证明，普通写入使证明失效。CKPT_DONE仅结束复制阶段，不能作为SQLite截断/sync完成证明；后续truncate只可使用匹配已持久化库大小的证明。WAL轮换必须精确匹配旧cursor位置并消费证明一次，轮换后的新事务仍须在当前gate持久化。任何缺失/失配维持全量快照fallback；不新增远端对象或LTX字段。该协议实施中、尚未通过整体验收。

2026-11-10 snapshot coherence correction (implementation, acceptance pending): full snapshots now overlay the committed WAL prefix while encoding main pages. The WAL scanner retains frame references rather than page payloads; validates rolling checksums and per-page references; validates inode/header/truncation after encoding. Main-file size/mtime/identity and paging mutation generation must also remain valid. An uploaded snapshot with a lost acknowledgement must itself preserve previously acknowledged WAL data; later replay cannot be its safety proof. No native LTX format or remote object names change.

2026-11-10 checkpoint owner context (implementation, acceptance pending): a claimed paging activation retains its exact shard owner identity locally. Checkpoint capture validates that identity against the supervisor managed live lease before passing it to the existing fleet commit protocol; expired, replaced or unmanaged identities fail closed. Unclaimed administrative activations retain bucket durability. No new remote metadata or owner lookup is introduced.

2026-11-10 checkpoint ambiguity recovery (implementation, acceptance pending): production supervisor requires native `do-paging-fail-stop/1` support and enables process fail-stop for poisoned paged activations. Lost checkpoint-begin/end responses, failed paging callbacks and failed native main-file mutations terminate the workerd child after the existing bounded callback deadline (30s preparation, 5s ordinary callback); no certificate is reset or retried. Supervisor waits for child exit before stopping independent owner renewal, skips graceful ownership release for that dead child, and lets the existing lease expire. Recovery requires a new activation and authoritative restore; sparse local guards remain intact. This intentionally sacrifices all activations in the affected child for safe bounded recovery, creates no COS objects or new persistent metadata, and is not production acceptance.

2026-11-10 bounded historical epoch discovery (implementation, acceptance pending): a successor epoch fixes predecessor upper TXID at successor minimum minus one. Discover native levels9/3/2/1/0 in descending order. Only when discovered files alone form a complete contiguous restore chain from a snapshot through that exact upper TXID may lower levels be skipped. Crossing ranges beyond the cut are excluded as before. The newest epoch has no proven upper bound and retains exhaustive discovery; a minimum-TXID seek alone cannot prove absence of an earlier crossing range. No metadata object or publication-format changes.

2026-11-10 forwarded request fencing correction (implementation, acceptance pending): an already-forwarded request that reaches a node which resolves another live owner must return409 not_owner before any local data handler. The one-hop guard prevents loops, not owner validation. It must not return an unhandled result that lets a stale/non-owner local read proceed. Original ingress retains its existing single reroute on a pre-execution409; no ambiguous mutation retry is added.

2026-11-10 foreign-owner forwarding follow-up: after a foreign owner is established, forwarding is terminal. If its second route lookup cannot forward (including route changes or unavailable routing), return pre-execution 409 not_owner; never fall through to a local handler without a fresh claim/fence. Applies to both admin and data requests.

2026-11-10 critical owner authority regression: real COS bucket cellhive-e2e-hk-1376795072 ignores S3 PutObject If-None-Match and If-Match on own.json; repeated create and stale CAS both overwrite successfully (cos-owner-conditions.log). Nodes use append authority, so the existing nodes-only startup probe misses the distinct raw owner path. Startup diagnostics must test both nodes and cells/.../own.json conditional semantics and fail closed before serving. Queue multinode acceptance failed with node1 epoch1 writes and node2 epoch2 empty reads. Prior passing suites do not prove owner safety. LTX format remains unchanged; provider authority remedy pending resolution of COS versus strict plain owner format requirement.

2026-11-10 authorized COS owner exception: user explicitly chose native conditional append for owner authority. Provider own.json now uses the existing segmented append authority (position fencing, bounded tail reads, hourly windows and8MiB cap), shared with node authority. Physical owner segment naming/content differs from celld plain JSON; native LTX names/bytes and restore chain are unchanged. No snapshot/checkpoint marker is introduced. No compatibility with prior unsafe raw owner objects is claimed. Startup probes cover both authority key families.

Native authority boundary correction implementation plan: docs/archive/plans/2026-11-10-native-authority-correction.md. Replace independent time-window authority with one stable capped append root, position-fenced terminal seals, and recoverable generation publication. Retired generation payloads require same-key sentinel retention against delayed append ABA; no native LTX or snapshot marker changes. Exact limits, metadata footprint, and maintenance behavior require tests/review before acceptance. User COS native owner exception remains governing.

Native authority read optimization: cache only at most4096 root descriptors (no values, tokens granting owner access, seed payloads or authorization). Every Get still reads the selected generation tail from COS. A terminal seal, retired stub, missing generation, or invalid lifetime forces authoritative root discovery. Stable root is never reset online; retired generations never admit a writer. This removes the second steady-state COS request without extending any resource-fence TTL. Cold discovery remains bounded root+generation reads.

2026-11-10 paging memory refinement: supervisor hydrated-page membership uses sparse 1024-page bitmap blocks, matching the native bridge granularity. Membership is monotonic within an activation; truncation floor remains authoritative, so regrowth never resurrects removed remote pages. Duplicate marks do not increase hydrated-byte accounting. This is local in-memory representation only, with no COS files, protocol, authority or activation-lifetime change. Bitmap membership and truncation/read-ahead regressions plus allocation benchmarks are required before acceptance.

2026-11-10 fence CAS atomicity: deletion/recreation decisions and retired-epoch floor updates must derive from the same owner record and version used for conditional publication. A conflicting write requires rereading and reevaluating the decision; copying an earlier fence into a later owner read is forbidden. Deterministic interleavings reproduced stale reblocking and epoch-floor regression; repair and acceptance are in progress. No TTL or object format change.

2026-11-10 owner-mediated retirement plan: docs/archive/plans/2026-11-10-owner-mediated-retirement.md. Before eliminating idle resource-fence GETs, durable control intent must precede external retirement, owner admission must close and drain before exact-owner conditional retirement publication, and dead-owner cleanup must remain lease-fenced. Unreachable live owners cannot yield successful completed retirement; pending cleanup remains retryable. Preserve the existing one-second fence checks until all admission paths, authority transitions and fault tests establish the new protocol. No new COS objects or LTX fields; mixed old/new retirement writers are not supported by a future zero-network fast path. Implementation is staged and not accepted.

2026-11-10 critical suffix-read version regression: real COS concurrent native fence test returned success for all eight floor updates but recovered floor6. Deterministic HTTP regressions show TailGet combined older GET bytes/ETag with a newer HEAD length, creating an invalid authority CAS token. Authority payload, byte length and version must come from one response; fallback HEAD/range must compare versions and fail on mismatch. Partial responses without valid suffix Content-Range fail closed. Repair and real COS revalidation pending; earlier functional passes alone do not establish concurrent authority safety.

2026-11-10 retirement intent identity: the deletion callback must receive the exact cleanup job snapshot read under the control lifecycle lock before the durability proof. Re-reading the resource name after proof can substitute a later unproven cleanup incarnation. A deterministic test reproduces this substitution; snapshot binding is required together with releasing the lock before external callbacks.

2026-11-10 suffix fallback hardening: the explicit-range fallback also validates raw HTTP status and exact start/end/total against the HEAD observation, in addition to ETag. A 200 fallback is accepted only for an offset-zero full-object request with the matching length. Malformed/missing Content-Range, wrong offset/total, or changed version fail closed. Deterministic regressions reproduced the prior acceptance and now pass; the primary same-response fix passed five real COS native-fence repetitions. Final runtime acceptance remains pending.

2026-11-10 scoped node discovery: optional immediate-child logical listing filters nested recovery authorities before authority reads, collapses physical generations through the stable root, and hides tombstones. Recursive List remains unchanged; backends without the extension retain recursive discovery. Raw listing remains recursive, so this bounds authority reads rather than listed-key volume. Per-node Get/JSON errors in lease.Sample remain a separate startup fail-closed audit; no runtime/deployment acceptance is claimed.

2026-11-10 owner-mediated retirement publication contract (staged): retirement publication must validate the exact drained node/session/epoch and source generation from the same owner record/token used for CAS. A CAS conflict may retry a renewal of that tuple, but a successor tuple or recreation must fail closed and be separately gated. Publication sets retired/job/floor together; an identical already-published job is idempotent. The primitive does not itself prove admission drain or control-job authority and is not enabled until coordinator integration.

2026-11-10 node discovery fail-closed follow-up: Sample returns no partial peers on any listed node read error except concurrent disappearance (ErrNotFound), or invalid JSON. This enforces the existing startup compatibility gate; cancellation remains fatal. No additional Node/session field validation is introduced.

2026-11-10 cleanup-only owner claim contract (staged): a separate administrative claim requires a validated durable cleanup job, exact prior owner/incarnation snapshot, and a locally closed admission gate. It refuses a fresh live owner, preserves predecessor recovery and local reset before publication, revalidates the cleanup authority immediately before conditional publication, and acquires a new monotonic epoch already marked retired. Ordinary Claim remains unable to acquire retired resources. A missing owner must be explicitly expected missing; a retained unowned lineage record keeps its epoch/floor without attempting recovery for an empty session. This helper remains unconnected until authenticated coordinator integration.

2026-11-10 SQL capture checkpoint correction (targeted local race verification passed): explicit Capture.Checkpoint must serialize with the WAL poll boundary so TRUNCATE cannot race Stat/header ReadAt and terminate capture with EOF. Cell checkpoint helpers must inspect the SQLite wal_checkpoint result row and reject busy checkpoints, which Exec alone reports as successful SQL execution. Existing quiesced-writer requirement and snapshot rebaseline protocol remain unchanged; this is not deployment acceptance.

2026-11-10 owner-mediated resource deletion integration (validation ongoing): KV/queue revoke now captures a cleanup lease after the intent durability barrier and prepares the actual data owner before acknowledgment. Background cleanup uses the same preparation; cleanup-data is authenticated with explicit lease credentials and expected owner, without ordinary forwarding/claim. Dead/unowned cleanup recovers the predecessor session and creates an already-retired administrative epoch whose retirement floor covers itself. Physical cleanup revalidates authority, bypasses residency Pin only for validated invalidation, releases ownership preserving lineage, and reclaims the exact local gate under released-owner exclusion. Completion persists a fresh authority floor, not a remote-stale fence cache. Stale/lost-owner gate sweeping and local generation fast proof are still integration gates; no production deployment or zero-network idle acceptance is claimed.

2026-11-10 former-owner gate lifecycle: all cell-agents perform bounded process-local gate pagination before control-owner-only cleanup. A requested scope can also reclaim its old gate before admission. Reclamation drains, stops capture, serializes local owner transitions, and fresh-reads absent/foreign authority; it rejects same-process ownership at every epoch, including apparently expired leases. It discards local owned/read evidence, removes local files, refreshes generation evidence and clears only the exact drained gate. This is local cache maintenance and adds no remote object or bucket List. Remote errors/capture failure preserve the gate. Requests still use existing resource-fence checks; no local generation fast proof is enabled by this change.

2026-11-10 continuous lease evidence: local owner route and local control-read proofs now bind a node lease health revision. Renewals preserve it only across uninterrupted safe deadlines; Publish detects unobserved margin gaps and recovery creates a new revision. Actual expiry remains permanently fenced. Idle access can reuse the exact owner tuple across continuous publications, while local ownership transitions invalidate its cache revision. Foreign routes keep fixed deadlines. This does not enable resource-generation fast admission, change pinned authorization TTL, or remove resource-fence reads. Targeted race regressions passed; current full verification and real performance acceptance remain pending.

2026-11-10 request-bound resource proof integration (under verification): native KV/queue scope admission may derive generation from an exact retained local owner proof instead of refreshing the one-second fence cache. Validate before preparation, after taking the resource gate, and before response headers. Release evidence only after the handler finishes; cold/foreign paths keep authoritative checks. Retirement drains the same gate before publication. The node liveness compatibility identifier is now `node-lease-fence-v2-recovery-v3-retirement-v1`, rejecting live old unilateral-retirement writers; coordinated replacement is required, with no deployment performed. Pinned authorization TTL and background capture/queue/timer checks remain unchanged. No remote object or LTX-format changes. Integration/race/COS/performance acceptance is still pending.

2026-11-10 native paging 生命周期实施约束（验收中）：原生 MAIN_DB 显式 attach/detach，所有分页回调绑定不透明 activation；最后 clean detach 才允许释放 native registry/bitmap。Go 保留有总数预算的小型 activation descriptor（包括固定 transport/claim、poison、递减 floor 和 checkpoint/write proof），将 immutable page index/object identity 和 hydrated bitmap 原子写入本地受 guard 保护的状态文件后释放大块 RAM；重开只加载同一 cut，不重新读取远端 head，不整库 hydrate。捕获必须显式借用/归还 cut。活跃 payload、构建中索引、descriptor 数量、本地状态字节分别有准入预算；饱和返回可恢复拒绝，不杀健康 child，不遗忘 poisoned state。guard 与本地状态不属于 COS 格式或远端 marker；进程重启不信任旧 sparse cache。预算为实施上限，不作为已测生产容量声明；真实 native reopen/churn/fault acceptance 尚未完成。

2026-11-10 wake 删除竞态修订（实施/验收中）：现有 wake pointer/due JSON 增加每次发布随机 revision，同一次发布的两个对象使用同一值，避免相同到期时间/内容跨重建造成内容 ETag ABA；不增加远端文件，不改变 LTX。删除先捕获候选对象及版本，之后校验调用方 authority，再按捕获版本 ConditionalDelete，冲突不重读重删。清理旧 due、遗留条目、运维 Cleanup 也使用该边界。资源清理传入当前 cleanup lease/owner 验证；定时任务侧检查本节点有效 owner。真实 COS 的 raw If-Match DELETE 已重新验证通过，不能与其不支持原子普通 PUT 混淆。此修订处理删除竞态，不能被引用为普通 wake PUT 跨节点发布具备 CAS 的证据。

Wake provider boundary: verified COS/FS conditional deletion continues to reclaim stale hints. Providers returning ErrNotSupported (including current raw OSS path) defer only physical hint reclamation; they never fall back to unconditional Delete and do not fail an authoritative timer mutation solely for unavailable hint GC. Retained hints can cause extra cold scans on those providers and are not counted as removed. Authority-validator failures still reject deletion. No COS cleanup is disabled.

2026-11-10 bounded paging facet retirement follow-up: explicit loader admission precedes numeric facet native open; retirement closes admission, proves native last-close and capture/borrow/checkpoint/write quiescence, commits final durable capture without sparse full hydration, removes/syncs the complete local cache tuple, then releases descriptor/capture/claim/admission capacity. Next admit restores authoritative object identity before native open. Capture acquires file state through live admission, preventing queued scan resurrection. Failed-admit discard is allowed only for a wholly absent cache/guard/capture tuple newly constructed by that attempt; existing rejected/poisoned/uncaptured descriptors never acquire discard authority. Root Host metadata is excluded. New lifecycle capability and local native four-cycle retirement plus delayed-start/issued-open scheduling regressions do not establish final COS/10GiB retirement acceptance; see the paging review report.

2026-11-10 bounded native lifecycle acceptance update: actual10GiB COS gate passed on the lifecycle-capable fork, including four cache-retirement/re-admission cycles without extra hydration, both delayed-start/issued-open races, two checkpoints without new snapshots and complete independent BLOB/counter verification. This verifies the implementation boundary above; it does not change native LTX or authorize deployment. Remaining system/performance gates are recorded in the storage-performance report.

2026-11-10 storage/request optimization acceptance closure: final current-binary real COS functional/native10GiB/fleet100000-ACK cold audit and interleaved throughput gates passed; implementation contracts above are unchanged. Owner authority retains the explicitly authorized COS native conditional-append exception; native LTX remains the sole data format without auxiliary snapshot markers. Sustained throughput is approximately unchanged in these local measurements, not a claimed universal speedup. Exact identities, measurements, historical failures and limitations are in docs/reports/2026-11-10-storage-performance.md. No commit or production deployment.


2026-11-10 权威追加容量调整：按用户要求，将共享 SegmentedAuthority 默认单段上限从 8MiB 降为 1MiB，根文件上限从 128MiB 降为 16MiB。适用于 owner、owner-gen 及使用同一适配器的节点/fleet 权威记录；不是预分配空间。每次切段描述约 64 字节，根容量约 262144 次切段（扣除初始化帧）。保持条件追加、尾部读取、旧段占位和容量耗尽失败关闭语义；不删除或重置已有权威对象。旧对象若已超过新上限会被拒绝读取，部署前须核对容量。此变更不代表已部署或已通过真实 COS 验收。


2026-11-10 全量回归发现 COS 并发唤醒清理边界：ConditionalDelete 的 NoSuchKey/404 原先直接透传 SDK 错误，绕过 wake.deleteCandidate 对 bucket.ErrNotFound 的安全忽略，导致 Workflow sleep/event 返回500。统一映射为 ErrNotFound；412 仍是 ErrPrecondition，权限等其他错误继续传播，不降级无条件删除。HTTP适配器回归覆盖404/412/403；真实COS复验状态见 /tmp/cellhive-authority-small-acceptance/report.md。

2026-11-10 容量调整与NoSuchKey修复回归结果：修复版全量Go/vet及相关race、JS/CLI、真实COS条件写/轮转、Workflow故障恢复、导入导出、队列、多节点、批量恢复及原生DO fleet复验通过；容量版10万写入三次强杀在线/冷恢复均100000/100000一致。保留首次失败证据及条件跳过，不含本轮10GiB/100epoch或生产部署。见[回归报告](reports/2026-11-10-authority-capacity-regression.md)。

2026-11-10 S3 条件 PUT 控制记录适配（用户确认，实施中）：为支持不实现 DeleteObject If-Match 的 MinIO，s3:// 的 owner/owner-gen、nodes、node-logs、fleet 选举/排空以及 wake 控制记录采用原 key 上的带随机 revision 的 CAS 值/删除帧。条件创建可按已读 tombstone 的 ETag CAS 重建，删除以 If-Match PUT 发布 tombstone；不执行读后无条件 DELETE，不物理删除这些 key，避免 ABA。LTX、bundle、asset 字节与路径不变。非控制对象的条件删除必须明确声明不可用，不得继续调用忽略条件的后端 DELETE；已有 deferred-GC 行为保留。列表仅对控制 key 解码过滤，LTX 按原生前缀/游标扫描。COS/OSS 原生追加适配不变。与旧 s3:// 控制格式不混跑，需要离线迁移或空测试桶；当前未部署，测试验收中。

2026-11-10 S3 适配验收补充：原 key CHC1 帧的 live/tombstone CAS 已实现，随机 revision 防止同值/删除重建 ABA；非控制对象条件物理删除明确 ErrNotSupported，控制 tombstone 不自动回收。真实 MinIO 两个 Docker 版本的适配契约、导入导出、双节点强杀/冷恢复、Workflow 故障恢复通过。另修复空 node/session 的已释放 owner 错误触发前任恢复（node-logs//.json），保留 epoch/retirement/reset/CAS；修复后真实 OSS/MinIO 删除重建隔离均通过。详细边界与原始失败见 reports/2026-11-10-oss-minio-acceptance.md。未部署。

2026-11-10 上线前 review 修复契约（已回归，未部署）：DO SQLite import/export 的 cell-agent owner 仅用于传输，返回成功前必须释放，失败/取消也尝试有界释放；同 scope 的传输串行化到释放结束；runtime 对 node-lease 前任采用 session/lease 活性检查。S3 的 r2meta 纳入原 key CAS live/tombstone 帧，支持重复覆盖写。资源 retirement 对已证明 epoch <= 持久 retirement floor 的 LTX 使用与初始 purge 相同的物理删除规则；successor 永远使用更高 epoch，不能复用旧对象 key，未知/越界 key 拒绝删除。S3 wake due hint 使用每次发布的随机 revision 作为 key 的末级，ConditionalCreate 发布且不覆盖，允许物理删除该不可变 hint；ptr 仍在原 key 条件 PUT 删除。其他原生支持条件删除的 provider 保持现有 due key。LTX 文件格式不变，不增加 LTX marker。验收结果见 reports/2026-11-10-prerelease-review-fixes.md；Go 全量、vet、相关 race 与指定 MinIO/OSS E2E 通过，原生 workerd DO 迁移尚未单独 E2E，未部署。

2026-11-10 原生 DO 迁移 E2E 修订（实施中）：DO 用户类 SQLite scope 与 __do__ shard owner scope 不同。非 reserved 用户类及 __do__ 的本地 cell-agent CellStore 不作为 DO SQLite 权威，不得由通用 timer 注册创建空库；export 使用该数据 scope 的原生 LTX。测试必须由真实 workerd 创建 SQLite，经 export/import 后首次加载、修改及全新 runtime 本地目录恢复，不允许只用 shard owner scope 的 Go 模型替代。

DO 新对象首次加载补充：native 创建 facet 映射之后、SQLite 打开之前按对象 scope 探测并恢复原生 LTX；仅明确 ErrNoPageIndex 允许新空库，网络/恢复错误拒绝打开。首次恢复之前确认无旧 WAL/SHM/guard/capture 状态，并保留 path/failed/disposable 清理归属，避免 guard 已落盘后的失败泄漏。沿用既有本地 paging guard，不增加对象存储格式。

2026-11-10 DO 迁移验收：上述修订已通过真实 workerd + MinIO/OSS 同 shard SQLite 导入导出、HTTP 读写和全新 runtime 目录恢复；双节点 fleet 分页恢复两次强杀、epoch 1→2→3 及全量 BLOB 哈希校验通过。77 包 Go、相关 race、vet 通过；未部署，见 reports/2026-11-10-native-do-transfer.md。

2026-11-10 原生 DO import 并发隔离补充（已实现，未部署）：导入用户类 SQLite 前，必须由 control owner 的当前投影验证 storage_id，并取得对应既有 __do__ shard owner 的独占权。独占领取不允许同 session 重入；任一 live shard owner 均拒绝导入。同 shard 的其他对象暂时不能激活。上传、校验、发布前后验证 shard 与数据 scope owner；成功响应前释放 shard，失败/取消使用独立有界 context 释放。__do__ 是运行时 host/owner scope，不接受 SQLite 导入。不新增桶 marker 或 LTX 格式。

原生 DO transfer epoch 修订：当前标准 supervisor 的 capture LTX lineage 固定为 epoch 1，cell-agent owner epoch 只是独立授权栅栏（见 TestDOCaptureSurvivesAgentEpochChange）。DO import/export 使用同一 capture epoch，不能把导入写到已递增的 agent owner epoch。import 的新 native lineage 从 TXID 1 完整快照开始；保留实际 owner epoch 验证。上传失败/租约丢失可能留下不可变对象，不保证回滚，绝不返回成功或覆盖已存在目标；重试需核对目标。

2026-11-10 跨节点 SQLite import 修复契约：仅 POST /v1/control/cell/import 的 admin 转发使用30分钟总超时，沿用共享 Transport 流式传输和请求取消，不重放导入，普通请求仍为30秒。独占 shard release 失败进入进程内按 scope/epoch 去重的后台清理队列；每次条件释放只针对原 epoch，已无 owner 或 epoch 改变即移除旧任务，不重新领取。没有新远端格式；进程退出后沿用节点租约接管。已通过77包 Go、相关race、vet、独立review及真实COS跨节点暂停31秒上传/原生DO修改和冷恢复验收，未部署。

2026-11-10 独占 shard 领取丢响应修复契约：ConditionalCreate/CAS 已提交但响应丢失时，领取仍报错、不读取导入 body；在写操作的失败分支将本次已分配 epoch 登记到现有进程内释放队列。后台只条件释放原 scope/epoch，写未落地、已无 owner 或已接管均安全收敛；不重试领取、不依赖请求 context继续存活、不新增对象存储记录。修复前后故障注入、相关race、77包Go、vet、独立审查及最新二进制真实COS双节点fleet强杀/冷恢复通过；未部署。

2026-11-10 全量发布前审查修订（验证中，未部署）：普通 cell 全库快照排除 SQLite locking page；continuation 与 DO retirement 显式关闭 WAL cursor；分页索引缩库时释放已删除 block 的驻留预算；资源清理保留原生 retired.json 退休下界并正确跨页；worker purge 与 namespace purge 一致保留 own.json/owner-gen 单调授权记录；同 scope transfer 等待可取消且不占全局执行额度。不新增对象存储格式。

2026-11-10 OSS R2 metadata 修订（验证中）：OSS 不支持原子条件 DELETE，因此 metadata 采用既有 native append authority 的条件逻辑删除与分段，不使用裸 DELETE。r2meta/<ns>/<bucket>/<sha256(key)> 固定命名防止用户对象名与 .gN 物理代际文件冲突；COS 使用相同 adapter，S3 仍走条件 PUT tombstone。LTX 与 r2 正文格式不变。旧 sidecar 不在线兼容，空目标桶或离线迁移；R2 正文 onlyIf 能力不因 metadata 修订扩大。

原生 R2 sidecar 容量在正文写入前预检：序列化请求 metadata 加 1024 字节生成字段预留不得超过 authority 配置的 valueMax（默认64KiB）。超限失败不更改原对象。正文与 sidecar 仍是两个对象，既有并发发布限制不变。

COS/OSS R2 正文条件替换明确失败关闭：r2/ 的 CAS 不下沉到不具备已验证原子条件 PUT 的 S3 兼容端点；返回 ErrNotSupported、不改正文。普通覆盖写及 native append metadata CAS 不受影响。S3/MinIO 的条件替换继续使用已验证的条件 PUT。

2026-11-10 验收更正：COS native forbid-overwrite PUT 在真实并发不同内容创建同 key 测试中出现多个成功返回，已独立复现。此前顺序冲突、恢复及内容验证通过不能证明并发条件创建；assets/LTX 共用路径的不可变发布契约仍待根因排查，发布验收阻塞。尚未采用新的对象格式或替代发布协议。

2026-11-10 R2 原子发布修订（实施中）：按 object-publication-correctness 计划，以既有 r2meta 权威记录一次 CAS 发布独立不可变正文版本和 metadata。r2 逻辑 key 仅作 listing 索引，读/删除/onlyIf 均由同一发布记录决定；读请求固定一份版本，不用内容 ETag 拼接另一次 metadata。旧布局不在线兼容。旧正文保留以保护读取/签名 URL，未实现安全在线版本 GC。COS LTX append 候选仍待单请求原子性与尺寸验证，不以计划代替验收。

2026-11-10 用户确认 LTX 上传按 celld 普通覆盖语义：LTX 使用完整 PUT/multipart 发布，允许同一 epoch/level/TXID 路径的幂等重传；不要求 bucket create-if-absent，不增加发布协调记录。普通 LTX 上传不再触发冲突后下载比较。保留 owner/epoch 隔离、捕获与压缩串行、上传前完整校验、资源退休检查、Range ETag 校验。续链 seed 的既存文件语义验证仍保留，避免把业务增量当作续链占位。此决定仅针对 LTX，不放宽 owner/metadata CAS 或 assets 的条件创建契约。此前把 COS 条件创建探针失败直接等同于必须新增 LTX 协调文件的结论撤回；实际单写者/重试/恢复验收另行进行。

2026-11-10 普通LTX上传验证更新：不增加发布协调文件，撤回此前等待用户许可协调状态的条目。COS普通multipart/metadata/跨epoch完整SHA恢复与cell-transfer正常流程通过。但原生DO仍固定数据epoch1，迟到导入故障注入可覆盖接管者数据；普通覆盖的整体切换尚未验收，不可上线。必须先满足原生DO的数据epoch隔离前提，不能删除或放宽这两项失主导入测试。详见 reports/2026-11-10-object-publication-fixes.md（docs下相对位置以该文件实际路径为准）。

2026-11-10 原生 DO 数据 epoch 修订（实施中）：移除固定 e1。原生 DO 的 LTX 数据 epoch 使用已验证的 DO shard owner epoch；cell-agent 的 data-owner epoch仅验证接收节点权限，不能替代数据epoch。导入先独占同一shard并固定该epoch；恢复以该shard epoch为上界沿原生LTX续链查找。每个本地文件状态固定首次捕获身份，跨epoch不得重用待上传数据。旧稳定e1布局不在线兼容；无新增桶文件或防覆盖记录。普通PUT的安全前提是旧写者与接管者写入不同epoch目录，不能以写后校验替代。

2026-11-10 DO数据epoch修订验收：固定e1已移除，导入/捕获/有claim恢复使用shard owner epoch。原先两项失主导入故障注入保留安全断言并通过；全量77包、全量vet、相关race及真实HK COS DO transfer/fleet paging通过。无新增桶记录，无workerd重编译，未提交或部署。详见 docs/reports/2026-11-10-object-publication-fixes.md。

2026-11-10 全量 E2E/examples 验收修订（已实现并回归，未部署）：Workflow 注册校验使用资源 ID/name，binding alias 仅用于租户 env。冷 host lookup 若与 routes revision 更新竞态而丢弃结果，允许在同一请求内有界重查控制面，仍不得使用旧 revision 结果或重试租户业务执行。examples 覆盖真实源代码部署；AI 为协议 fixture、React-static 为配置模板，不能记作模型推理或 React 构建验收。报告单列环境失败和功能失败。

本轮 examples 修订补充：R2 get/head/put 返回对象均在租户侧提供 writeHttpMetadata，不能经 RPC 修改 Headers 副本。DO WebSocket connect 与 invoke 一样传递已验证的 shard/owner node/epoch 至 Host actor，并覆盖来客携带的同名字段；不得依赖另一个 actor 的进程内 claims Map。冷 WebSocket 和 runtime 重启后连接列为回归门禁。

2026-11-10 默认 supervisor 多租户命名空间修订（已实现并回归，未部署）：DO facet 的复制 scope 必须使用 router/loader 提供的实际应用 namespace，与 paging admission 相同；ScopePrefix 只作为未绑定内部 host 文件及旧测试 fixture 的默认值。既有 host binding 元数据携带 namespace，不新增对象类型。不得通过把 paging 身份改为进程默认 workerd 来绕过不一致。旧错误 namespace 布局不在线兼容，按既定 SQLite export/import 迁移。

2026-11-10 COS assets 原子创建修订：实测普通 PUT 携带 forbid-overwrite 仍可并发多赢家，不能用于 manifest token 下的不可变文件。COS assets 改为同一个 key 的 native append(position=0)，对象前置固定 16 字节长度头（包含格式标识），空文件也占用非零长度；读接口剥离头并拒绝截断对象。Get/Stat/range/stream/list-size 返回逻辑正文语义，禁止普通 Put/CAS 绕过创建。COS assets 预签名返回不支持，由既有 authenticated agent 点读回退；OSS/S3 和 LTX 不变，不新增桶前缀或协调对象。旧 COS raw assets 不混读；应在新空桶/新 namespace 重传，或停服清理旧 assets 后重传。同内容 manifest token 不变，不能只重发同名版本。实现与真实竞争验收结果见后续报告。

2026-11-10 COS assets 修订验收完成：修复前真实 COS 10 轮有 7 轮多赢家；修复后 10 轮双场景竞争及最终 3 轮复验均通过，64MiB 实际上传读回、静态 HTML/二进制/空文件公开访问、相同内容重试/不同内容冲突均通过。agent 返回逻辑 Content-Length 保留 runtime 小文件缓存。最终 77 包 Go/vet、bucket/artifacts 与相关 HTTP race 通过；未提交、未部署。见 [修复报告](reports/2026-11-10-cos-assets-atomic-create.md)。

2026-11-10 文档收敛：删除已替代的 assets PUT 创建说明、旧数据路径/对象发布中间计划、P0 任务和 9 月中英文路线图；有效后续评估归入 TODO。中英文 known-issues 改为当前状态索引，逐轮记录归档并保留原始证据。此整理不修改存储设计或自动关闭未核实问题。COS assets 原失败项再次真实复验 10/10、64MiB 和公开发布 E2E 通过，详见 assets 修复报告末尾。


2026-11-10 原生 DO 多 class 隔离修订（实施中）：host actor 的确定性 identity 改为 `<storage_id>/<storage_class>/shard<N>`（无 storage_id 时使用 namespace/worker 前缀），与 class-scoped owner shard 边界一致。invoke、connect、restore、abort/delete/restart 共享同一派生函数；storage_class alias 不随代码 class 重命名变化。facet scope 仍为 namespace/class/base64(storage_id/class/facetName)，class 从 facetName 的 class 前缀取得，不再取可被后续 Bind 覆写的 hostBinding.Class。旧共享 host 本地 cache 不在线沿用；对象原生 LTX scope 保持不变，由新 host 首次 native open 按 scope 恢复。已错误归类的数据只能在停机核对后导出/重播到正确 scope，不能把 admission 放宽为接受错 class/owner。既有 manifest/sidecar 类型保留，不新增 LTX/桶格式。必须验证同 shard 多 class、alias、相互独立写入、空缓存恢复、不同 owner epoch、idle retirement 和真实 Workbench SchedulerDO。

2026-11-10 多 class 隔离验收：已实现；supervisor 全包、相关 race/vet、24 项 JS、多 class 同 shard 独立 epoch 冷恢复与 3 轮 idle、5 轮 retirement、原生 DO SQLite transfer 均通过。本地恢复实例切换修复镜像，原失败会话 events 和 SchedulerDO health/status 均 200。错放数据仅在停机、目标 LTX 不存在时校正，恢复 SQLite 字节一致；原始 volumes/备份保留。未提交，验收范围见 [报告](reports/2026-11-10-do-retirement-owner-fix.md)。

2026-11-10 DO 并发 admission 修订：同一 Host/facet 的首次并发请求必须共享一个进行中的 admission promise，不能用重复 admit 响应覆写构造回调固定的身份对象。retire 关闭准入后须等待进行中的 admit 结束，再按同一 activation 退休；不得通过去掉身份校验绕过竞争。补真实 native 空缓存并发读取和 idle 重开回归，实际验收另记。

2026-11-10 并发 admission 验收：26 项 JS、FS 与真实 HK COS 的 16 路冷读/5 轮 idle 重开、多 class 独立 epoch 回归通过。已切换本地恢复实例 do-runtime，指定会话 URL 48/48 HTTP 200，旧卷保留，未提交。详见 retirement-owner-fix 报告后续事件。

2026-11-10 普通 cell 驻留默认值修订：用户确认将 CELLHIVE_MAX_OPEN_CELLS 默认值从 32 提高到 128，覆盖 Go、Compose、Helm 默认配置。CELLHIVE_CELL_IDLE 维持 5m，仍为含 control cell 的 LRU 驻留软上限，busy/pinned 可以超限；DO admission/facet 限制不变。此条覆盖 ADR-286 中保持默认32的历史描述，小内存节点仍可显式降低。

128 默认值验收：internal/config 测试通过，Compose 配置校验、Helm 渲染通过；本地恢复实例 agent 重建后 healthy，运行时 metrics 的 max_open_cells=128、idle_ttl_seconds=300。原数据卷保留。

2026-11-10 DO 重接管恢复冲突修订（方案撤回，待实现）：旧 native 数据库 registration 与新 claim 冲突时，继续禁止覆盖活跃分页视图；撤回因该冲突终止整个 workerd/supervisor 的方案。修复应在 shard 范围协调停止请求、native 句柄退出和注册清理，并验证同进程其他 DO 不受影响；未取得安全退出证明前不得删除注册或重用文件。先前整进程重启验收不构成此修复通过。既有 checkpoint ambiguity 协议不在本次撤回范围内。

2026-11-10 DO 续租瞬时失败修订（实施中）：仅网络错误、请求超时、HTTP 408/429/5xx 可在最后确认租约的有效期内继续续租；不得本地延长 expiry。明确拒绝、身份不符、过期立即停止。JS 路由的 lease 查询瞬时失败也保留未过期 claim，但当前请求失败关闭，不触发重新 claim/restore。原生失权退出仍须单独验收，不能用此缓解代替局部恢复。

2026-11-10 DO 版本切换修订（实施与验收中）：版本变化不再因旧 WebSocket 常驻而永久返回 do_runtime_capacity。对单 facet 合并切换，阻止新请求进入旧版本，等待已执行请求结束，关闭旧连接（1012），通过原有 native detach/retire 证明后创建新版本；不重启 workerd，不中断其他 facet。等待切换的请求不计作旧版本执行中请求；关闭旧 socket 的迟到回调不得扣减新版本连接计数。

2026-11-10 DO WebSocket-only 退出捕获修订：RetirePagingLoader 在首次构造 fileState 前刷新本地 facet 映射，避免尚未经过 HTTP gate 的 facet 使用 relpath scope 发布数据，随后按 object scope 无法恢复。只读取本地目录，不增加桶 List。真实 native 版本切换测试覆盖首次 WebSocket 写入、退出、恢复后累加。

2026-11-10 原生失权退出修订（实施中，未验收/未部署）：分页模式关闭 SQLite 时禁止自动 checkpoint，保留 WAL 至 supervisor 观察 native detach。checkpoint 准备在任何证书/主文件修改前因失权被明确拒绝（HTTP 412）时，仅 fence 当前原生激活的后续 I/O，允许最终 close/detach；其他不确定回调/主文件修改失败仍保持 fail-stop。旧缓存只有在新 claim 验证、旧 native 句柄全部退出且捕获已停之后才可丢弃。不得将本地丢弃伪装为持久化成功。

2026-11-10 DO 局部 owner 恢复验收补记（未部署）：上述局部退出方案已实现。supervisor 使用有效的新 claim 对目标 Host 关闭 admission，等待普通/分页 native detach 与捕获退出，再清理本地旧 tuple 并恢复；同 claim 重试幂等，跨 scope 恢复拒绝，按 Host 独立互斥。真实 HK COS 连续三轮同进程接回、B→C 写入→B 接回和后续五轮 idle 重开通过，native PID 不变、无关 shard 持续可用。版本切换/WebSocket 问题另有真实 COS 验收。详见 reports/2026-11-10-do-owner-recovery.md。此记录不表示当前服务镜像已更新。

### 2026-11-11 Runtime 502 correction (implementation/validation in progress)

Invocation-log and span exporters consume collector response bodies before completing their tasks. Adaptive watchdog failures first remove a generation from admission, then permit bounded in-flight completion before terminating it; no automatic business-call replay. Child shutdown remains generation-scoped. Workerd CLI periodically polls I/O under continuous ready tasks. Release builds explicitly use optimized compilation, never blindly copy the current bazel-bin target. Local reproduction: fd exhaustion with unconsumed log responses and independent multi-second health I/O starvation. Production unchanged pending validation.

2026-11-11 Runtime 502 本地验收：完整修复版 Hello 1/8/32 并发短测零失败，32 并发持续 120 秒 150150/150150 成功；KV 33553/33553 成功并校验内容。Hello 子进程句柄峰值79，未发生健康检查失败或重启。代码尚未部署；详见 [验收记录](reports/2026-11-11-runtime-502-fix.md)。

2026-11-11 遥测慢服务隔离（实施中）：调用日志与 spans 共用每 isolate 最多16个并发导出，无等待队列；超额遥测丢弃，不影响业务数据。导出覆盖响应头及响应体的3秒超时，响应体最多64KiB，正常读取释放连接、超限取消。业务响应和 resident release 不等待导出，保留 ctx.waitUntil 生命周期管理。需验证慢响应、挂起响应体、不可用及饱和时业务请求成功。

2026-11-11 冷加载 admission 修订：同一不可变 Worker 版本的 preparedInflight 等待者复用加载，不重复占用 coldLoads；保留16个不同冷加载的资源上限。避免32并发首次访问同一 Worker 时误报 cold-load capacity。

2026-11-11 遥测隔离/冷加载补充验收：真实 workerd 32 并发，首次冷访问及日志服务挂起响应头/响应体、断连、503、恢复六阶段，共 131118 次请求零失败；无 unhealthy/进程退出。相关单测30/30、loader 全套49/49通过。此处为本地验证，尚未部署。

2026-11-11 Runtime 本地日志出口（实施中，未部署）：user-runtime/DO 的调用和 console 日志经可信 host 专用随机标记输出到父进程管道；Go 在有界队列中异步写入独立滚动 NDJSON 文件，Vector 保存 offset 后批量上传。业务请求不等待队列、文件或 collector；内存/磁盘超限可丢遥测并计数，不能声称日志 RPO=0。记录保留原 namespace/worker/request/trace 属性；未经标记验证的租户 stdout 仅视为 runtime diagnostic，不可冒充调用记录。Tail ring 保留并标明已导出，避免轮询重复导出。DO spans 改用 waitUntil，durability gate 不改。实现计划见 superpowers/plans/2026-11-11-runtime-file-logs.md。

2026-11-11 Runtime 文件日志验收补记：共享spool+Vector实现及本地验收见 reports/2026-11-11-runtime-file-logs.md。native DO在span collector挂起时仍返回；停采集器与文件轮转补采集通过。Tail ring记录file_exported后不重复OTLP导出。8x16MiB本地保留和256条内存队列均为有损遥测边界，不影响业务RPO。未部署。

### Runtime telemetry transport revision (2026-11-11, implementation)

The unshipped runtime Vector sidecars are superseded by a Go supervisor spool consumer. Trusted host logs and sampled spans enter local bounded rotating files; Go batches OTLP/HTTP to the CellHive regional Vector, which owns schema mapping and backend credentials. Cell-agent retains its Go OTLP exporter to that same service. No VWork Vector changes are in scope. Consumption offsets advance only after acknowledged export (or explicit terminal partial rejection); retry is at least once within bounded retention. Telemetry loss under retention pressure is permitted and counted; business persistence is unaffected. This revision is not deployed.

2026-11-11 DO统一入口（实施中，未部署）：`do-runtime` 单一Go入口负责生成workerd配置、启动子进程、输出门、分页、owner续租、drain及遥测。原 `cmd/do-supervisor` 生命周期逻辑移入 `internal/doruntimeapp`，不改变 `internal/dosupervisor` 持久化协议、存储前缀或owner身份。默认启用gate；无持久化门的测试模式显式 `-gate=false`，`-render-only`仅诊断。删除独立supervisor产物及两阶段启动脚本，保持既有Service/StatefulSet名称，防止因命名变化影响PVC与路由。

### 节点续租有界 I/O 与结果确认（2026-11-11，实施中，未部署）

节点租约到期仍永久 fencing，不延长未获桶确认的本地权限。每次 Publish 的总预算不超过 TTL/3 和原租约剩余时间的一半，写阶段使用总预算的一半，为读取确认留出时间。条件写超时或响应丢失后保留精确待确认 payload；仅在原租约尚未到期且权威记录逐字节等于该 payload 时接受成功。相同 session 不足以证明成功；不同记录/token 必须 fail closed。失败后加快重试，禁止并发续租。节点 authority 换段后的旧段压缩采用最多一个后台任务、2 秒截止时间；拥塞时保留已封口旧段，不能影响已发布续租结果。日志记录续租耗时、剩余租约、执行阶段与 fencing 原因，不输出凭据。此修改不能证明 14:19:59 事故中具体哪次网络请求阻塞，也不包含启动恢复 fragments.log 缺失问题的修复。

2026-11-11 本地验收：lease/bucket/cell-agent 单测与 race、owner/server 回归、相关 go vet 通过；真实双进程 session-recovery E2E 通过（80 条已确认数据、恢复中断重试、空替代盘拒绝、SIGSTOP 超 TTL 接管与旧 session 退出）。明确 CAS 冲突且无法确认时仍立即 fencing。未做本次真实 COS 故障注入、未部署，不宣称线上根因完全闭环。

2026-11-11 存储 debug 诊断：cell-agent 支持 CELLHIVE_LOG_LEVEL（默认 info）。COS/S3/OSS HTTP 逐请求记录 start/headers/body completion，允许对象路径、Range、耗时与 provider request ID；禁止 raw query、凭据、正文和带签名 URL 的错误文本。取代 S3Options.Debug 原有 SDK 正文 dump。续租成功/start 为 DEBUG，失败与 fencing 保留 WARN/ERROR。未部署。

### Stable agent service addresses (2026-11-11, implementation)

Keep the existing headless Service and StatefulSet serviceName unchanged. Add a ready-only ClusterIP Service `<release>-cell-agent-api` for ordinary runtime requests and one ClusterIP Service `<release>-cell-agent-<ordinal>-endpoint` selecting exactly that StatefulSet Pod for owner/peer/log-registration access. Per-node endpoints publish not-ready addresses to preserve peer-assisted startup recovery; they never select a different ordinal. Advertise and peer URLs use these stable endpoints. Session/epoch authority checks remain mandatory; stable routing does not confer ownership or authorize replay of ambiguous writes. Service addresses survive Pod replacement, not Service deletion. Validation must check service selection, rollout recovery and data continuity.

2026-11-11 发布记录：上述 stable agent Services、runtime 统一入口与本地遥测出口已部署 SG revision 131、USW revision 118，镜像 digest `sha256:127f15ba5a9cb98d458a2988a69d1e3f2e3d8e794edce515defc38fee280b3db`。两个区域组件 Ready，采样重启为零；SG 公开 KV 12/12 成功，运行时连接采样已使用 Service IP。此前续租/debug 修正也包含在镜像内，但 USW 早前发生的 ambiguous renewal / lease_replaced 仍未闭环，不能据此声称续租问题彻底解决。详细范围与局限见 `docs/reports/2026-11-11-stable-agent-routing.md` 及运维仓发布记录。

### 超时续租保持同一条件操作（2026-11-11，修复中）

超时后的确认读取看见旧版本或初次创建尚不存在，不能证明服务端写入已取消。保留 pending 的完整 payload、expected token 和原 expiry；下一次 Publish 先确认，仍为旧值时仅重试同一条件操作，不重新生成 expiry/load。仅精确内容确认或条件写成功才能接受；真实竞争、确认失败的明确冲突和已过期权限仍 fail closed。此修订不增加请求重放权限、不改变桶格式，不承诺消除网络超时。

2026-11-11 验收补记：精确 pending 重试已实现。本地时序复现、lease/bucket race、真实 HK COS 4 项确定性故障注入（含换段）、双进程恢复 E2E 通过；真实竞争与到期 fencing 保持。未部署，详见 `reports/2026-11-11-lease-delayed-commit.md`。

2026-11-11 pending 续租修复发布：`3e08b76` 已上线 USW revision 119、SG revision 132。仅更新 agent 镜像；发布后的权限与恢复检查、SG 公开 KV canary 通过，仍保留真实冲突/过期 fencing。详见续租修复验收报告。

### Authority 分段物理回收实验（2026-11-11，未部署）

保留永久根与严格递增代数，不复用物理 key。实验模式在每次读取前后校验根 instance/generation/length，跳过旧 locator 快路径；写入成功必须验证该代仍为当前权威，已推进的换段帮助路径不得返回旧代 token。根发布完成后可删除旧段；延迟 genesis 即使重建旧段也只能成为垃圾，行政批量 GC 再次清除。不承诺任意时刻固定对象数，也不解决根文件 16MiB 上限。

通过 AuthorityOptions 显式启用实验回收，默认仍保留占位对象；不接入生产启动配置。启用前必须停止/排空所有旧版参与者，且旧版本不得重入该桶，否则旧 locator 读取与写确认不具备新保护。根对象禁止删除或重置。所有失败/未确认结果保持 fail closed。实验验收须包含跨读写窗口换段、延迟旧段重建、并发 GC、错误响应与真实 COS 条件追加；没有这些证据不得部署。

2026-11-11 管理请求转发修复：逐节点 stable Service 必须同时暴露 7001（peer/data）和 8082（admin）。遗漏 8082 导致非 owner 接到 releases 等管理查询时转发等待 30 秒后返回 502；直接访问 owner 正常。补齐 Service 端口，不修改鉴权、owner 协议或镜像。1/2/3 副本渲染回归覆盖两个端口。

2026-11-11 gN 实验优化契约：缓存只提供段地址；热读先读取该段，再点查永久根，只有 instance/generation 仍匹配才返回值或 tombstone。根验证失败不得使用缓存值；换代时回到完整发现流程。冷读保留 root/segment/root。运维回收增加显式游标分页，单轮扫描和删除均有界；根与代数不重置，旧客户端混跑限制不变。仍为未部署实验。

2026-11-11 gN 分阶段启用：增加 cell-agent 独立配置 `CELLHIVE_AUTHORITY_MODE=legacy|validate|reclaim`，空值为 legacy。validate 使用与 reclaim 完全相同的根验证及写确认，但退休时仍保留 stub；reclaim 在此基础上物理删除退休段，且必须显式设置 `CELLHIVE_AUTHORITY_RECLAIM_ACK=all-readers-validated`。非 COS/OSS 禁止启用 validate/reclaim。部署必须先在同桶全部参与者完成 validate 升级、核对实际镜像/模式和健康状态，再进行 reclaim 升级；不得一步跨越。ACK 是运维确认，不是自动检测混合客户端。启用删除后不得回滚到 legacy/旧二进制，只能回到 validate。永久根不删、不重置、不复用代数；该次只启用正常换代回收，不自动遍历/删除历史 backlog，后台补扫仍未接入。USW 部署验收中，SG 不启用。

2026-11-11 USW 启用结果：Helm 121 已完成全节点 validate 升级，随后 Helm 122 开启 reclaim；同桶独立 scope 验证退休段物理删除、validate 读者不接受旧代、旧 token 被拒绝。仅覆盖正常换代回收，未做历史批量清理。SG 不启用；运行时开关默认 legacy，USW 禁止降回 legacy。见 [USW 发布记录](reports/2026-11-11-usw-authority-reclamation.md)。

2026-11-13 当前部署状态：SG 已完成 Helm 134 validate → 135 reclaim 两阶段启用，与 USW 一致；两 agent 实际镜像、模式及 Ready 核对通过，SG 独立 COS 探针通过。随后观察到节点租约和 waker 的 g46 已删除、g47 正常写入；历史占位、失败补扫与永久根增长仍未解决。只能回退到支持根校验的 validate 模式。见 [SG 发布记录](reports/2026-11-13-sg-authority-reclamation.md)。

2026-11-13 同 epoch L9 回收移除：删除 `replica.ListSupersededL9`/`PruneSupersededL9`、admin `gc/scope` 的 `prune_l9`/`keep_l9` 字段与分支，以及 CLI 的 `--prune-l9`/`--keep-l9`。ADR-309 的运维入口仍只含 scope/keepPrevious/grace/dry-run，不再提供同 epoch 多余 L9 的显式清理。常态下一个 epoch 至多两张 L9：`compaction.Snapshot` 对已有 `max >= watermark` 的 L9 返回已压缩（ADR-312 的水位去重），idle 路径另要求不存在 L9，release/handoff 走同一门控；因此「两张」是按水位去重的结果，不是硬上限，水位在两次 release 之间继续推进或运维显式 `--snapshot` 仍可增加。移除后旧 L9 不影响恢复：`planEpochFiles` 取 `max` 最大的 L9 作 baseline，其余仅占存储，直到 epoch 退休时整目录回收。旧的 `prune_l9` 请求因 `decodeControl` 不做 unknown-field 拒绝而静默失效；该改动未部署。

### 2026-11-17 前驱 epoch 精确 cut 的 seek 优化（已部署本地与 USW，SG 未部署）

仅当后继 epoch 给出精确 `upper=successor.min-1` 时，允许利用已完整发现的高层连续链末端 `covered`，从下一层的 `covered+1` seek。候选对象仍按 `max<=upper` 裁剪；只有候选与高层组成从 TXID 1 连续、恰好结束于 upper 的完整链，才跳过该层较早对象。缺口、缺少快照、跨界文件被 seek 跳过而无法到达 cut 时回退该层完整发现；对象读取错误直接返回，不当成空尾。最新 epoch（upper=0）仍完整发现，不以本地 TXID 或快照 max 推断远端最新水位，不放宽 activation 的 local<durable 拒绝。LTX 正文验证、reader pin 与 GC 协议不变，不删除任何对象。

本地部署代码为 `17ab586756`。初次镜像曾额外保留此前 D1 冷启动预算补丁，随后按用户要求撤回叠加；当前运行提交原始预算逻辑，seek 保留。部署与冷开库证据见 `known-issues.md` 同日条目。保留本地库的重启首查通过不等同于从空目录完整下载恢复验收。

USW 随后发布 Helm revision 126，仅更新两个 cell-agent 至 seek 提交版本，不包含预算补丁；实际镜像、二进制、双向跨节点 KV canary 与滚动告警边界见 `known-issues.md`。SG 未操作。

### 2026-11-22 换代后异步 Fold（实施中，未部署）

本修订取代 2026-11-20/21 的空闲驱逐、交权前自动 Fold：同代仅 L0→L1，L9/L2 不按 idle、L1 数量或周期刷新。接管先恢复服务，本代持久化接链对象可见后，后台固定输入切点异步收敛跨代链。预算内合成完整新 L9，超预算搬基线并有界生成 L2；self-contained 后停止，失败退避且不阻止交权。中间代未完成维护时沿实际链跨代续做。显式快照入口、GC 读者保护、不可变对象与持久化协议不变。不承诺长期同代 L1 对象数有界。详见 [设计](superpowers/specs/2026-11-22-epoch-fold-design.md)。

本修订已在本地实现，完整验证结果及既有全量测试阻塞见 [报告](reports/2026-11-22-epoch-fold.md)，未提交、未部署。

2026-11-23 纯读接管修订：GET/List 不初始化 capture，原异步 Fold 会持续等待本代接链。后台现对已驻留 cell 安全初始化 continuation，限定预期 epoch、发布前复核 owner，复用 capture 初始化串行化；不冷开库、不回退完整 snapshot，保留 Fold 未接链保护。原测试手动预置本代对象不能证明纯读路径，已替换为真实 HTTP GET 接管、无后续业务写入的回归，并增加失败安全用例。本地验证、未部署；详见 [报告](reports/2026-11-22-epoch-fold.md)。

2026-11-23 空链 Fold 优化：恢复规划成功且链为空时休眠，只比较本进程的 L0 上传水位；水位变化、换代或重启后重新发现。扫描前记录水位，避免并发上传丢失唤醒；L1 覆盖 pending 不影响唤醒。读取失败和等待 continuation 仍退避重试，已自包含 epoch 不刷新。不增加通知队列或桶轮询。FS bucket 定向 race 验证空闲窗口 List 由 4 次降为 2 次，后续零新增；未做真实 COS 负载验证，未部署。详见 [报告](reports/2026-11-22-epoch-fold.md)。

2026-11-23 同 owner 重开维护登记修复（本地验证通过，未部署）：驱逐会 Forget 本地 OwnedScopes，但请求快路径确认同 node/session 后直接服务，未重新登记，导致 GC 与异步 Fold 漏掉重开的 cell。请求已验证 live owner 后恢复本地 advisory 登记，不新增桶 I/O、不改变 owner/epoch，不将其他 node/session 或退休记录加入本地集合；后台执行前仍重新校验 owner 和恢复链。回归覆盖真实请求驱逐重开及安全过滤，结果见 epoch Fold 验证报告。


2026-11-23 本地部署验收更新：当前未提交改动已部署本地 cell-agent/do-runtime/user-runtime，生产未部署。独立真实 MinIO 多节点验证通过纯读接管、GET/List/PUT 驱逐重开登记、固定切点并发尾部、L9/L2 两种预算路径、跨未完成中间代 Fold、Safe GC、SIGKILL 后已确认数据恢复、旧 epoch 拒绝、空链休眠/上传唤醒和阻塞 PUT 的 bucket-proof；实际 GiB 普通测试通过。独立 GC 仍会扫描空链，不能把 Fold 休眠解释为整个服务无桶扫描。既有 session 进程测试缺少 B 控制库文件，在新旧镜像都失败；全仓 WAL 测试导入环仍开放。默认一小时 GC 自动删除与真实 COS/生产负载尚未验收。完整证据及测试配置见 [报告](reports/2026-11-22-epoch-fold.md)。


2026-11-23 测试阻塞修订：WAL 集成测试改为外部测试包以解除导入环；session 进程测试显式构造缺少注册的旧控制库，并在故障注入前等待准备阶段 spool 上传，避免依赖非 owner 自动建库及误删启动阶段唯一持久副本。生产协议与部署不变。真实双进程恢复原有断言通过，相关用例 race 驱动下连续三次通过；详见 [报告](reports/2026-11-22-epoch-fold.md) 文末。此记录取代此前两项测试阻塞开放的状态。

2026-11-23 最终复验：上述测试修订后的 `make test`、`make vet` 全仓通过，独立目录 `make build` 与 `git diff --check` 通过。此前 WAL 导入环和 session 缺文件阻塞已解除；生产未部署。


2026-11-23 USW 发布：epoch Fold/纯读接链/重开维护登记/空链休眠/bucket-proof 批次 `351c23b7` 已发布 USW Helm revision 132。真实 KV、原生 DO 和 Worker 服务路由通过；TEST 只读重开后自动完成 e17 Fold，生产后台 GC 删除 e14/e15 共 630 个对象、保留 e16/e17，退休下界推进到 17。另有 `vwork-1/__queue__/jobs` epoch=29 因 local TXID=2、durable=1 安全拒绝 continuation，跨代维护仍延期，未修复或人工改数据。SG 未部署。详情见 [发布记录](reports/2026-11-23-usw-epoch-fold-release.md)。


### 2026-11-23 Queue 资源寻址与 schema 捕获修订（已部署本地与 USW）

消费者以资源登记的 `<ns>/__queue__/<storage-id>` 为唯一数据/owner/claim/ack/retry/删除代次身份；业务名称仅用于消费者配置匹配、日志和发送给 handler 的 `batch.queue`。DLQ 同样从本 namespace 的 queue 资源登记解析，不把业务名直接拼为存储路径；缺失或无效映射必须拒绝该消费者，不能退回名称建库。跨 namespace/class 的 scope 拒绝。

Queue 冷开/重开首先只读检查 schema；已完整迁移的库不执行空事务、不增加 TXID。实际 schema 初始化/升级经过正常 capture 和持久化确认，确认失败不得把该本地句柄标记为已就绪；同一 cell 初始化串行。后台 Fold 保留本地/持久水位相等与 owner 校验，不通过篡改 TXID 或强制快照消除未知差异。旧错误路径保留数据，先只读核查消息和引用，不自动迁移或删除。验收覆盖别名≠存储ID、handler 名称、死信、重开、失败重试、真实收发及接管。

- 真实 Worker 回归补充：Queue binding 授权已解析的 scope 必须贯穿发送、批量发送、claim、ACK/retry 与 admission/owner gate；转发保留原请求名称以便接收节点重新鉴权，禁止改写 URL 后造成 token 名称不匹配。

本地验收通过；Queue 接管测试必须明确启动 spool 已上传的前提，不能作为 spool-only 写在节点丢失后可恢复的证据。该已有策略窗口与本批 Queue 修复分开记录。见 [验证报告](reports/2026-11-23-queue-scope-durability.md)。

2026-11-23 发布验收：源码 `9dcacebc` 已部署本地与 USW revision 133，真实生产测试 namespace 收发/ACK/重试/DLQ 通过；604 秒观察的 11 次采样均通过，六个服务 Pod 全程 Ready、零重启。SG 未部署，旧错误 jobs 路径保留。完整边界与日志说明见 [验证报告](reports/2026-11-23-queue-scope-durability.md)。

2026-11-23 SG 发布：复用 USW 已验证的源码 `9dcacebc` 镜像，SG revision 136→137；原生 Queue 收发/ACK/重试/DLQ 与 DO SQL 写读通过。601 秒观察中服务 Pod 全部 Ready、零重启，HPA 3→2 缩容导致两次本机端口转发探针断连，重连后通过。另有 vwork-105/pageverra-api scheduled 聚合任务主动抛错、Cron 500 持续，具体子任务未确认，未修改租户代码。保留 authority/storage 配置，USW 未再次更改。见 [SG 发布记录](reports/2026-11-23-sg-queue-release.md)。

### 2026-11-23 Queue 发现缓存与控制面重复读收敛（本地验证通过，未部署）

Queue 消费者发现资源列表最多缓存 5 秒，TTL 从刷新开始计时；合并并发刷新，成功结果绑定该次查询返回的 authority identity，已知换主或读取错误使旧缓存失效。过期查询失败不回退旧值，取消不返回缓存；资源变化最多延迟 5 秒进入发现视图，实际消费继续通过资源删除代次、owner gate、dispatch 校验与持久化门禁。严格配置/授权/删除查询不使用发现缓存。

本地 ControlReader 外层已点查的 owner 作为同一次本地读取的起始样本，保留读取结束后的权威点查以及 node/session/epoch、ACK、本地 ReadFence 验证；不重复做外层结束校验。跨节点读取仍保留调用端前后校验、接收端前后校验和响应 owner 一致性检查。不得缓存或跳过 authority 根验证。性能结论以调用计数测试为准，SG 全量 COS 降幅需发布后另行采样。

本批 make test/build/vet、相关 race 与 owner GET 计数检查通过；本地读取两个 owner GET，跨节点仍为两端各两个。30 次每秒发现轮询仅刷新 6 次。生产 COS 总降幅尚未验证，见 [验证报告](reports/2026-11-23-control-read-cost.md)。

2026-11-23 本方案已随源码 `0620be29` 发布 SG revision 138，只更新 cell-agent；Queue 功能通过，线上总 GET 请求未见显著下降，保留后续归因事项。USW 未更新，见 [发布报告](reports/2026-11-23-sg-control-read-release.md)。

### 2026-11-23 Recovery 历史发现限频止血（已发布 SG revision 139）

恢复 runner 保留 5 秒选主与已知节点 lease 权威点查；历史 node-log 全局发现及每节点记录刷新默认最多缓存 60 秒（从读取开始计时）。启动、重新取得领导权、已知节点 lease session 或存活状态变化立即刷新发现。缓存仅用于恢复候选发现，不提供 owner/lease 权威证明；Recover 仍重新读取 session 并执行原有恢复校验。发现失败不得推进成功刷新时间，不把缺失/错误记录视为 sealed；周期补扫保证晚发布记录和未知节点最终可发现，新增未知节点后台发现延迟最多一个补扫周期加执行耗时。请求触发的同步恢复不受影响。本批不改变 authority 根校验、Queue 或存储格式。

Recovery 全局发现可复用同一次逻辑枚举中已通过权威根校验的 node-log 正文。仅用于本轮候选发现；未随枚举返回正文的记录继续逐条读取，已知节点租约变化后的定向刷新与执行恢复前的权威点查照常进行。

源码 `24266ea6` 已发布 SG revision 139；全量测试/build/vet 与 recovery/nodelog race 通过，十分钟观察 11 次检查通过。稳定窗口 GET 下降约 39.75%，未保证消除剩余后台读取。见 [验证报告](reports/2026-11-23-recovery-read-cost.md)。USW 未改。

### 2026-11-23 Queue、Cron 与 Alarm 低频调度（本地实施）

Queue 由消息变更提示和本地到期时间驱动，保留低频对账发现重启、接管和错过的通知。Cron 复用本地计划，到期时维持现有 owner、提交和重试校验；配置按有界间隔对账。孤儿 Alarm 以分钟级周期扫描，已驻留 timer 仍按本地截止时间派发；可由键名识别的到期提示无需逐条读取正文。兼容旧索引和滚动版本，SQLite 与桶继续保存权威数据。

Queue 默认每秒只检查进程内通知和截止时间，启动及成功对账后每 60 秒检查已登记的消费者。Cron 正常每个 UTC 分钟校验一次控制面 owner 与 revision，首次加载或版本变化时重新编译计划。若新配置在本分钟检查后发布，首次匹配从下一次检查起算。孤儿 Alarm 默认每 60 秒发现一次，当前分钟仍按需读取提示正文确认精确到期时间。长时间空闲下的桶操作计数及故障恢复边界见[本地验证报告](reports/2026-11-23-low-frequency-dispatch.md)。

### 2026-11-23 资源清理与历史会话发现降频（本地实施）

资源删除准备及手动重试通知本机清理循环。启动和每分钟对账持久任务、扫描退役记录与本机 gate，任务处理后按控制库中的下一次到期或租约到期时间调度；通知只作提示，丢失通知或 owner 转移由对账恢复。每批仍校验控制 owner、任务租约和数据 epoch。Recovery 同轮全局 node-log 枚举的 key 用于按节点读取记录，lease 变化的独立刷新仍重新枚举该节点；恢复操作仍读取权威记录。

对象存储 HTTP 响应按调用来源、对象类别、方法与状态码计数（`cellhive_bucket_http_responses_total`），包含重试收到的各次响应。标签不含租户、对象名或路径；没有收到响应的传输错误不计入该指标。

本地 FS 桶、相同空闲 KV 配置、单节点 60.5 秒对照中，原 2 秒循环执行 30 次 control owner GET，新循环含启动与首次对账共 2 次。1 节点 100 条已封存的历史会话，整轮枚举由 2 次减为 1 次，仍读取全部 100 条正文。上述计数不代表生产桶的请求总量。

### 2026-11-23 显式选择本地或共享调度

显式模式仅接受 cluster 和 shared。默认 cluster 沿用既有调度、恢复及 COS 权威，不创建 Redis 客户端。显式 shared 才启用 Redis/Kvrocks 辅助到期索引；配置固定于进程启动，不因节点数、peer 或辅助服务健康而切换。辅助服务故障期间，既有本地 timer、Queue 对账和持久 wake 继续提供发现。业务、owner、复制 ACK 和 Cron 计划语义独立于调度模式。

### 2026-11-23 Purge 空闲对账

删除 app 或 worker 的事务提交后向本机 purge 循环发合并通知。循环启动时检查一次，空闲时每分钟对账；有分批清理或整批候选时按原短间隔推进。首次运行、通知、周期检查均通过原有控制 owner、持久 claim 和完成证明；跨进程接管或丢通知依靠周期检查。

2026-12-15 日志分级：仅在本机没有执行中的任务、首次权限检查确认有效控制 owner 在其他节点时记录 DEBUG。无法确认租约、同节点会话不符、持有任务或执行中失主继续 WARN。对账周期和写入保护不变。

### 退役资源的后台补扫

KV/Queue 删除与重试继续按事件执行。后台对历史退役记录完成一轮遍历后，至少间隔一小时再从头扫。两轮之间仅对有分页游标或上次失败的记录继续补扫。启动后重新遍历持久记录，保留跨进程迟到 PUT 的回收能力。空页、本机 capture 排空和节点租约过期都不足以证明全域写入已排空。

### R2 分片上传回收的扫描周期

每个 agent 启动一分钟后处理第一页。成功扫完整轮后等待一小时再开始下一轮；有续页或遇到错误时，一分钟后从返回的游标继续。每批仍限时 30 秒，最多检查 128 个状态和删除 128 个分片，过期条件仍为最后更新至少 24 小时。双节点各自执行，重启会重置本机游标。

### 已知节点的重复租约点查

后台刷新已知 peer 前检查本机已收到的桶读取证据。若读请求开始于最近半个刷新周期内，且原租约覆盖下一次刷新，则本轮跳过该节点。Recovery 每轮仍直接读取权威租约，成功观察可供后台刷新复用。接管点查、租约续写、自我隔离和原始到期时间沿用原协议；超时、读取失败和本地读取缓存均不更新观察时间。

### 2026-11-24 借鉴 celld 的按需授权和终态发现复用（已部署 SG / USW / GZ）

Pinned KV 改为请求驱动、维持现有授权 TTL 和失效规则，删除后台预热；token 到期仍逐请求校验。nodelog 对已权威确认的 sealed session 在进程内记忆并在 provider 发现解析前过滤，保留新 session 和 cold restart 校验。Recovery 可复用极短期且有剩余有效期的节点 lease 观察，死亡/接管仍权威读取。不迁移 node-log 存储协议。详见 [设计与验证](reports/2026-11-24-celld-read-reuse.md)。

本批最终工作区 make test/build/vet 与相关 race 通过；实际恢复候选在封存前额外权威读取 lease，避免缓存的前任 session 误伤新活跃 session。已从独立发布分支部署 SG / USW / GZ，未包含主分支其他待发布改动；版本与验收见 [发布记录](reports/2026-11-24-three-region-read-reuse-release.md)。

### 2026-11-24 限时对象存储诊断

运维可用 `cellAgent.logLevel: debug` 显式开启已有对象存储 HTTP 诊断日志；默认不设置，维持 info。仅作用于 cell-agent，逐台重启生效，不改变请求、缓存、租约与仲裁策略。诊断窗口结束须移除该值并逐台恢复普通日志。日志不记录认证头、签名查询串或对象正文；对象路径仍属内部诊断信息，原始日志仅保存在运维目录。逐请求日志与同期 source/key_class/via 指标联合归因；现有日志没有任务 span/调用栈，不应声称已实现端到端分布式 trace。

### 2026-11-24 Peer 与 Recovery 有界复用（已部署 SG / USW / GZ）

后台 peer 与 Recovery 发现共同复用最近 min(TTL/2, 5s) 内成功权威观察，且原 expiry 必须覆盖下一次本地刷新；复用不更新观察时间。显式 NodeLeaseFresh、接管与实际恢复前校验仍读桶。Recovery 默认 30 秒一轮，保留现有选主，已知候选后台死亡发现最多多等一个周期加执行耗时；60 秒历史发现与请求触发同步恢复不变。不改变 node-log 格式、不取消恢复互锁、不改变自身续租和 authority 根校验。此条替代前述 1 秒发现复用和 5 秒 Recovery 默认周期，详见 [设计与验证](reports/2026-11-24-peer-recovery-read-reuse.md)。

2026-11-24 发布：独立源码 `892c9797`，SG revision 147、USW 139、GZ 3；租约 TTL 保持 10s，三地区十分钟验证与 GET 采样见 [记录](reports/2026-11-24-peer-recovery-release.md)。

### 2026-11-24 Redis/Kvrocks 协调权威 adapter（本地实施，未部署生产）

修订此前 shared 只能作辅助索引的约束：显式 redis coordination 后端可承接 owner/owner-gen、node lease、fleet 调度选主和 wake 元数据。对象模式保持默认。租约 fencing、接管恢复与 cell 耐久证明保持；Redis 失败禁止自动回退 COS 授权。切换需停止全部写者并离线迁移，绑定 marker 防止新版本误用空 Redis 或重返旧 COS 权威。异步副本丢失已确认授权后的透明提升不在保证范围。详见 [设计](superpowers/specs/2026-11-24-redis-authority-design.md)。

本批 Redis/Kvrocks 集成与双进程恢复、最终 make test/build/vet、关键包 race 通过，未部署生产；见 [验证报告](reports/2026-11-24-redis-authority.md)。

### 2026-11-24 Redis 调度补齐（本地实施）

timer/Queue 通过与业务事务同提交的 schedule_outbox revision 记录待投影变更；relay 必须经当前 owner、资源门禁和耐久证明后同步发布，只有成功发布才能条件确认 revision。共享提示按 kind/scope 合并，过期提示仅唤醒原业务状态机。Cron 下一计划 deadline 及控制清理/purge deadline 可投影共享索引，保留配置对账、业务去重和删除安全证明。详见 [设计](superpowers/specs/2026-11-24-redis-scheduling-completion.md)。

调度补齐的本地实现及验收边界见 [报告](reports/2026-11-24-redis-scheduling.md)。pending outbox 在驱逐前通过本地 gate 暂缓移除；跳过本轮被保护候选以免阻挡其他 cell。共享索引 v2 不与旧调度器混跑，持久业务状态负责重新投影。

### 2026-11-24 启动 upload spool 屏障（完整 E2E 发现，本地修复）

恢复本机 upload-spool 必须在任何 session 恢复、owner 接管、本地失效及桶 hydration 之前同步完成；不能等后台五秒重放周期。否则已 fsync 确认的尾部尚未入桶时，接管删除原 SQLite 并恢复旧桶切点，随后 spool 上传使驻留库落后于耐久链。重放失败须拒绝启动，保留原 spool 和本地库；不放宽 TXID/fencing 校验、不把本地计数抬高冒充恢复。此屏障不改变既有写 ACK 策略，也不保证原磁盘丢失时恢复 spool-only 数据。

### 2026-11-24 shared 到期提示即时接管（本地实施）

共享提示在 owner 缺失或经租约检查确认失效时，可请求现有接管入口（资源门禁、过载检查、恢复、ClaimWithReset/CAS），成功后重新读取 owner 并唤醒原业务 runner。提示本身不授予写权；活 owner 的 RPC 故障和租约读取错误不得触发抢占；retired owner 不复活。接管失败保留提示重试。明确失败的共享领取通过 token 条件释放并延后 1 秒，避免固定等待 30 秒；进程消失仍依赖原领取超时。分钟级发现保留兜底。验收需延长兜底扫描到 10 分钟，测量 Redis/Kvrocks 恢复后的真实 Alarm/Queue 延迟，不以扩大等待预算代替修复。

### 2026-11-24 协调与调度单入口配置

将协调和共享调度合并为 `CELLHIVE_COORDINATION_BACKEND`：空值/default `object`（或 `cos`）使用现有对象存储；完整 `redis://` / `rediss://` URL 同时启用 Redis/Kvrocks 权威和共享调度，使用同一地址。移除独立 SCHEDULE_MODE/REDIS_URL/REGION 及 COORDINATION_REDIS_URL/REGION 环境项，设置旧项必须明确报错，禁止静默忽略改变权威。Redis namespace 由既有 bucket URL 与 endpoint（本地 FS 为规范化绝对目录）稳定哈希生成，与 node/session 无关。所有节点使用一致 bucket 配置。非法/空主机 Redis URL 报错，错误不包含凭据。初始化及后端 binding/generation 检查保持；旧实验 namespace 不自动迁移、不清空授权。此修订尚未部署生产。

### 2026-11-24 本地 Compose 启用 Redis

本地 overlay 启动持久 Redis，单参数同时启用协调与共享调度；基础 Compose 默认仍为 object。Redis 不发布宿主端口，使用 AOF appendfsync always 与 noeviction。既有本机实例停写、完整备份后离线迁移，保留原桶和卷。仅本地已部署，生产未切换；见 [本地部署记录](reports/2026-11-24-local-redis-compose.md)。

同日本机进一步启用双 agent fleet：独立数据卷、共享远程桶及 Redis、显式 fleet durability 和各自可互访的 peer URL。提供 `docker-compose.fleet.yml` overlay；保留协议规定的无 peer 时本地 spool 行为。2026-11-28 本地修订：普通 fleet 写必须获得其他节点的 fsync，缺少证明时写入失败。auto 回退和 bucket 模式沿用原有本地 spool 确认。显式对象证明、原生快照和超大事务继续走独立写桶路径。取得 follower 证明前先将当前 cell 和平台控制 cell 已确认的本地独占前缀写入桶，确保接管时可连续恢复。同机验证不作为跨机高可用证明。

### 2026-11-24 GZ Redis fleet 发布

GZ 从独立发布分支 `e7577f8c` 构建 agent-only 镜像，revision 4 先部署单实例 Redis，revision 5 停写后迁移，revision 6 恢复双 agent fleet。Redis 使用持久 PVC/AOF always/noeviction，不使用托管服务的自动副本提升；现有业务数据和恢复日志仍留在 COS。仅 GZ 切换，SG/USW 保持原后端。验收与运维边界见 [GZ 发布记录](reports/2026-11-24-gz-redis-fleet.md)。

### 2026-11-24 shared outbox 本地数据库边界

GZ 发布采样发现：owned scope 包含原生 DO 的 host/actor，而 outbox relay 对非驻留 scope 无条件调用 Store.Cell，会反复触发不属于 agent 本地 SQLite 的 LTX 恢复。relay 只检查已有 agent 本地数据库，文件不存在时不 hydration；正常接管/Queue/Timer 恢复负责打开冷 cell，之后 relay 才处理其 outbox。已有且被驱逐的本地文件仍能重新打开、证明耐久并发布。新增来源归因 shared_schedule，不能用丢弃 pending revision 或关闭耐久证明降低请求量。

2026-11-24 GZ revision 7：`d5a0d38f` 已发布 outbox 本地数据库边界修复；真实 KV、Queue/重试、Cron、Alarm 验证通过。180 秒稳定窗口 COS GET 5.215→0.215 次/秒，LIST 0.161→0.242 次/秒；负载未固定，不作账单降幅承诺。详细证据与稳定性结果见上述 GZ 发布记录。

### 2026-11-24 Redis recovery discovery（已部署三地区，版本见后续发布记录）

Redis 模式将待恢复 session 发现迁至 generation-guarded Redis 索引；必须先登记 hint 再创建 COS node-log，只有观察到 sealed 正文才可移除。COS 保留恢复正文与 CAS，Redis 故障不回退扫描。已有安装需停写执行一次性索引初始化，新程序拒绝未初始化索引。设计与崩溃边界见 [设计](superpowers/specs/2026-11-24-redis-recovery-discovery-design.md)。epoch GC 的事件驱动候选登记另行实施，本次不改变删除条件。

发布前本地验收：全量 make test、build/vet、nodelog/recovery/coordination race，以及 Redis/object 两种后端的真实双进程恢复测试通过；Redis 发现测试断言零 node-log COS GET/LIST，实际恢复保留正文点查。当时未提交、未部署，见 [验证记录](reports/2026-11-24-redis-recovery-discovery.md)。

### 2026-11-24 三地区 Redis / recovery index v2 发布

源码 `5ba2cee3` 从独立分支发布，GZ revision 9、SG revision 150、USW revision 142。各区使用独立持久 Redis（AOF always/noeviction），按停写、备份、离线初始化、恢复业务执行；GZ 为 v1→v2，SG/USW 为 COS→Redis v2。三地区 KV/Queue 重试/Cron/Alarm 均通过；最终观察与采样见 [发布记录](reports/2026-11-24-all-regions-redis-recovery-release.md)。epoch GC 本轮未改，仍周期检查；普通恢复发现不再扫描 COS node-logs。


### 2026-11-24 托管 Redis 部署选择修订（已部署 GZ / SG / USW）

用户选择 GZ / SG / USW 使用各区域同 VPC 的腾讯云 Redis 7.0 标准主从服务，SG / USW 采用 1 GiB、包月 1 个月。迁移仅替换 Redis endpoint，停止全部写者后完整复制协调与 shared scheduler 数据，保留 generation / revision / epoch / TTL，不重复执行 coordination-init，不回退 COS。

托管服务异步副本自动提升可能回退已确认写；当前 generation guard 不检测同 generation 回退。此部署选择明确放宽禁止损失已确认写的自动提升这一运维前提，不宣称跨托管故障切换的协调 RPO=0 或旧 owner fencing 安全已证明。保留 noeviction、主节点读写、原有 CAS/lease/fence 和业务耐久 ACK 协议。发现回退须停写、隔离旧 session，再人工恢复；不自动恢复旧备份或切回旧 Redis。

迁移与实际包月订单核验、三个区域的功能及 10 分钟稳定性验收已通过，见 [托管 Redis 切换报告](reports/2026-11-24-managed-redis-cutover.md)。

### 2026-11-24 Redis recovery authority v3（本地、SG、USW 已部署）

Session 正文和 DO 恢复指针纳入 Redis CAS，需停写执行 v3 离线迁移。epoch GC 默认周期改为 1 小时，首次仍为 1 分钟，每节点集中遍历 OwnedScopes；事件驱动尚未实现。设计与兼容性边界见 [设计](superpowers/specs/2026-11-24-redis-recovery-authority-design.md)。

本地 v3 验收：全量 make test、build/vet、coordination/nodelog/recovery race、object/Redis 双进程恢复均通过，见 [本地验收](reports/2026-11-24-redis-recovery-authority-v3.md)。SG revision 153、USW revision 145 已离线升级 v3；GZ 仍为 v2。发布与性能观察见 [记录](reports/2026-11-24-sg-usw-recovery-v3-release.md)。


### 2026-11-24 GZ 限时 trace 日志诊断

新增 CELLHIVE_TRACE_LOG_UNTIL 限时 RecordOnly stdout span 日志，补充 object GET/LIST、local validation、epoch chain 阶段。无凭据/正文/完整 URL，原 sampled 位和 ARMS 采样不变。目的为定位 5–6 秒冷访问，目前未据此确认根因或修复延迟；不包含 Redis recovery v3 迁移。

## Cron retry celld parity（2026-11-24，本地实现与测试通过，未部署）

按用户明确选择，覆盖 ADR-211/305 的 Cron 重试策略：固定 6 次失败预算，4/8/16/32/64 秒退避；同一 worker 所有表达式的下一次 occurrence 优先（相等也优先），过期重试不补跑。失败表达式、原始 scheduledTime、次数与 cutoff 仅存当前驻留 cell 内存；持久层只保留重试唤醒标记，重启/驱逐/换 owner 后清理孤立标记，不还原失败任务。旧版持久 retry 行也直接消费。取消生产 CronMaxAttempts 配置；其他 timer 类型不变。普通 occurrence 的物化/停机补跑行为不在本次变更范围。实现与验收见 docs/superpowers/specs/2026-11-24-cron-celld-retry-design.md。

## 2026-11-24 Redis review 修订（本地验证通过，未部署）

- Cron 重试 cutoff 以原始 scheduledTime 之后的下一次正常 occurrence 为准；首次执行跨过该时间后失败，也不得重新延后 cutoff。退避仍从失败完成时间计算。
- Cron Nudge 只发布合并通知，不等待 Pass 的 I/O 锁；Pass 消费通知后重查版本，保留本 slot 的成功写入集合。
- Redis 混合前缀分页使用底层有界物理页与 Redis 有界范围合并，保留底层游标边界、空页续扫和对象元数据；不逐页全量 List。Redis 纯前缀目录枚举跳过已发现子树，不下载其全部键；不新增持久索引或迁移要求。
- Outbox 保留持久 revision/ACK、权威与耐久检查。owned 候选低频快照、通知优先、轮转扫描；限制并行度和整轮时间，未处理/失败候选保留，避免单个冷 cell 阻塞整轮。轮转游标仅越过实际尝试或已跳过的候选，预算耗尽未执行项不得推进游标；ACK 保留原耐久写门禁但不发送 relay 自通知，业务写通知不变。

验收见 [修复报告](reports/2026-11-24-redis-review-fixes.md) 与 docs/known-issues.md；全量 make test、build/vet 和六个相关包 race 通过。不改变托管 Redis 回退故障模型，也不代表线上修复。

## 2026-11-24 Redis review 后续优化（本地验证通过，未部署）

shared hint 失败保留重投递，采用按 member 的 1/2/4/8/16/32/60 秒有界退避；新发布重置失败计数，失败旧 claim 不得覆盖并发新通知的 deadline。每轮仍最多处理 32 项，共享 3 秒 handler 时间预算（Redis claim/收尾 I/O 另受客户端超时限制），handler 失败不终止其他候选；Redis 操作失败终止本轮。claim 返回真实 member 与 payload，损坏或缺失 payload 通过原 token/revision ACK 清理，并发新发布继续保留。新增失败计数 hash 与现有 hint 同生命周期，不改变权威或业务 ACK。

Redis ListPage 使用每批最多 128 个键的原子元数据读取，返回 HSTRLEN 与 revision，不下载正文；保留 generation guard、缺失跳过、混合物理页边界和游标语义。锁排序、启动策略、epoch 释放和混合目录枚举不在此批修改范围。测试使用隔离 Redis；不宣称托管故障切换安全或生产性能收益。

本地验收：隔离 Redis 7.2 / Kvrocks 定向回归、scheduleindex/coordination race、make test、make build、make vet 和 git diff --check 通过。详情见 [验证报告](reports/2026-11-24-redis-review-optimization.md)。

### 2026-11-24 后续本机部署

Redis review 后续优化与 invocation 日志诊断已随源码 `8fa81f58` 部署本机 Compose，未推送、未发布云端。无权威数据迁移；Vector 配置仅本地实际日志重放验证，本机未配置持续 OTLP 采集。功能验收及保留告警见 [部署记录](reports/2026-11-24-local-redis-logging-review-release.md)。

### 2026-11-24 Redis / invocation 日志优化三区发布

源码 `8fa81f58` 已推送并发布 SG revision 154、USW 146、GZ 13；GZ 经停写备份完成恢复权威 v3 迁移，不能回退旧 v2 写者。三区业务验证、各十分钟观察、真实失败日志经 Vector 进入 SLS 的分类与脱敏检查通过。既有 Cron 失败、部分 fold deferred 未修复，托管 Redis 主从回退安全未验收。详情见 [发布记录](reports/2026-11-24-redis-logging-three-regions-release.md)。

## 2026-11-25 平台 JS 内存与调用上下文修复（本机已部署，云端未部署）

- Tail 全局 8 MiB / 10000 条为所有 worker ring 共享的记录大小预算；任一索引淘汰必须清除旧记录引用，全局淘汰同步移除 scoped 索引。序列化大小不是精确堆内存；仍保留单 worker 1 MiB / 1000 条与 200 worker 上限。
- R2 get 返回上游流，只有显式消费方法聚合；跨 RPC 后在调用方重建消费方法，body 与这些方法共用一次消费状态，不 tee 或复制完整正文。
- Assets binding 传递 HEAD，GET 流式转发；agent HEAD 使用对象元数据点查，GET 使用 Objects.OpenReader 并关闭 reader，不降级为全量 Get 或 List。
- trace/request ID 属于异步调用上下文，跨 isolate 显式传递；不得从共享可变全局推断调用者。缺失上下文为空，不能继承最近一次其他请求。
- 修复先完成本地回归，后按用户指令将 `23d6821f` 推送并部署本机 Compose；云端未发布，未做线上 OOM 验证。见 [本机发布记录](reports/2026-11-25-platform-js-local-release.md)。

本地实现及测试证据、R2 agent 端既有聚合读取和 FS/COS 元数据边界见 [验收记录](reports/2026-11-25-platform-js-memory-trace-fixes.md)。

2026-11-25 HTTP fetch 诊断边界修订（本地，未部署）：动态用户处理器抛错在 RPC 前捕获脱敏原始 name/message/frame，以 user_function/threw 标识；绑定包装器自身失败标识 platform；响应处理失败保留 response_processing/returned，无法区分租户响应流错误与生命周期故障时责任为 unknown。内部诊断响应头在正常租户响应和公网出口两端剥离，不能由租户返回头伪造。worker_load / 未捕获 RPC 异常没有责任证据时保留 unknown。HTTP 请求日志三种出口补齐实际选定 script_version；具体约定见 docs/observability.md。

2026-11-28 本地修订：`CELLHIVE_CELL_WAL_CHECKPOINT` 默认阈值由 64 MiB 调为 1 MiB。原生写入在已证明当前 WAL 边界后才允许截断。较短的 WAL 减少连续小事务重复校验历史帧的开销，也会增加 checkpoint 的频率。显式阈值和关闭选项继续生效。

2026-11-28 本地修订：移除 `CELLHIVE_BUCKET_WAIT` 和入队即确认的模式。普通 bucket 写及 auto 回退在本地 spool fsync 成功后确认，spool 无法持久化时须等对象 PUT。后台仍按时间、段数或字节数合批上传。普通 fleet 写等待 follower fsync，显式写桶仍等待对象 PUT。

2026-11-28 本地修订。原生 capture 停止后，下一次打开该 cell 必须重放已确认的写入并验证恢复链。同一 epoch 的已验证镜像在写连接尚未观察到改动时可直接续写。已有恢复链需要重建基线时，支持文件流式提交的路径可以超过首次建库的快照大小上限。磁盘回收须在驱逐门内重新验证镜像仍处于恢复水位，并确认桶已覆盖该水位。普通 fleet 流水线只接受内容和范围均一致的重发，收到连续的持久化确认后才向调用方返回成功。

2026-11-29 follower 本地复制日志回收。此实现随 `08057394` 部署至 GZ、USW 和 SG。每 30 秒检查活跃会话，文件达到 64 MiB 时在后台验证对象桶中的恢复链。只回收从文件开头连续、所属 scope/epoch 已有耐久证明的完整记录；保留逻辑序号和字节位置。用 fsync、原子替换和目录 fsync 一起发布检查点及剩余日志。单活跃会话达到 512 MiB 时拒绝超额追加，让严格 fleet 写等待可用副本。故障恢复识别 follower 持久化的前缀检查点，旧恢复端遇到该标记将失败封闭，需先升级恢复端再启用新版 follower。两种业务 spool 的确认条件保持不变。
回收还会对照同 scope/epoch 的不可变 LTX 内容；批量上传的范围用原来的 LTX 合并算法重建并逐字节比对。桶不可访问、内容冲突、无法重建完整上传批次时保留对应前缀。检查运行在后台，包含对象列举和读取，会产生对象存储请求及读取流量。


## ADR-313 bundle 上传完成确认与已验证内容复用（2026-12-02）

对象存储 I/O 已明确完成后，上传排他记录的结束提交使用独立的最长 10 秒 context，继续执行 owner 检查和远端耐久确认。客户端取消请求不会取消这项结束提交。对象存储结果不确定时保留排他记录。

相同 SHA 的上传遇到已有上传排他记录时，可以点读已有 bundle，验证 SHA-256 和全部请求字节一致，然后在控制 cell 中持久记录内容校验凭据。该凭据允许部署引用这份不可变内容，原上传排他记录继续阻止 GC。删除中、不确定删除和已删除状态继续拒绝此恢复路径。原上传结束后可正常移除其排他记录。历史未知上传由管理巡检显示为 `verified-upload-pinned`，需要单独证明旧 I/O 已结束后才能释放 GC 占用。

### 2026-12-01 Cell 资源身份（本地修订）

D1、KV、Queue、R2、Workflow 和 Vectorize 新建时由控制库分配 UUID v4，`resources.id` 是绑定和存储使用的固定 ID。存量空 ID 回填为注册时的名称，保留物理 scope 和历史引用。`(ns, kind, name)` 是资源表主键，`(ns, kind, id)` 对非空 ID 建唯一索引。删除后同名资源可以重新登记，新资源分配独立的 ID 和 scope。

显式 ID 字段按 ID 选择资源。名称字段选择当前在册的资源，发布时将解析结果固定到 Worker 版本。撤销与 KV/Queue 清理按原 ID 记录，同名新资源有独立生命周期。Cloudflare 兼容接口按各自字段接收 ID 或名称。[Wrangler 资源引用规则](wrangler-compat.md#资源名称与-id)

既有 owner、epoch、capture 与资源退休校验在原有边界执行。DO 使用 Worker StorageID，系统 cell 使用各自的协议身份。

注册不会重新开放已退休的 KV/Queue 物理 scope。旧控制库中已经重开过的 scope 继续使用已保存的退休下界。KV/Queue 请求在准入、旧副本失效和请求门之间复用本次解析出的 scope，阶段间仍复核资源证明或退休代际。启用退休校验的 KV 请求必须先成功解析 scope，解析失败则拒绝请求。处理器沿用通过准入的 KV scope。

旧 DO 版本的 D1/R2 路由使用原绑定别名。重发仍引用旧身份的绑定时沿用别名。新发布版本只有在登记的资源使用独立 ID 时才固定 DO 的 D1/R2 路由，版本记录显式保存该选择。现有数据不会因为平台升级自动换 scope。操作员按名称查统计先解析当前注册资源，显式 ID 直接查询该代。运行时授权使用固定 ID，复用现有绑定缓存 TTL、并发合并和失效机制。

新版节点的旧协议读取回退会读取同一 control owner 的资源注册表，并在接受结果前复核 owner 身份。旧接口没有 ID 字段时，按存量迁移规则将原名作为 ID。

首次引入 UUID 资源身份时使用短时停机切换。暂停请求和控制面变更，排空并停止全部旧 cell-agent，再统一启动新版。确认就绪、control owner 和存量资源读写后恢复流量。首个 UUID 分配后，回滚目标必须支持固定资源 ID 和对应运行时路由。[停机切换步骤](operations.md#资源-id-切换短时停机)

原生创建接口允许显式 `scope` 与已有登记一致时重试。新登记由控制库分配 scope。存量 DO 的 D1/R2 授权同时检查历史完整 scope 和对应 ID 的撤销记录，路由继续使用已发布版本的原别名。

### 2026-12-01 自托管 Workers Images Binding（本地修订）

`images.binding` 可部署到真实 user-runtime，由 Go 处理图片，cell-agent 通过租户的 `__images__/hosted` cell 持久化托管数据。应用按图片 ID 执行删除，旧交付票据绑定原代际。已上传图片的业务引用由应用管理，历史数据沿用 CellHive 存储回收策略。开发 CLI（Miniflare）暂不提供此绑定。[绑定与示例](bindings.md#images本地实现)

DO 和可休眠 WebSocket 复用同一个 Images facade。可信 DO 宿主通过 user-runtime 内部 HTTP 入口转发原始图像流，使用内部角色 JWT；adaptive 入口直接使用 Go 图片处理服务。托管操作沿用 cell-agent 的 namespace 及 owner 边界，处理入口不开放到租户网络或公网。

Hosted Images 的列表响应为每页设置扫描预算，只为返回的图片生成变体票据。筛选后页面可能为空，只要 `listComplete` 为 `false` 就可用返回的 `cursor` 继续。

带 Images 绑定的 HTTP Worker 提供 isolate 本地的 `caches.default.match/put/delete`。缓存接受显式 `s-maxage` 或 `max-age` 的公开 GET 200 响应。两者同时出现时以 `s-maxage` 为准，值为 0 时跳过缓存。每项最多 512 KiB，每个 isolate 最多 2 MiB，最多保留一小时。缓存随 isolate 回收，可选缓存未命中时照常执行图像变换。

Wrangler 的并发上传分别记录文件收据。Worker 发布前基于完整收据统一封存清单。多模块 ESM 记录原始相对路径，通过隔离的模块目录加载。已有单文件 Worker 继续使用原格式。

原生 DO facet 缺少名称时，CellHive 将请求的逻辑名称暴露为 `ctx.id.name`，保留 workerd 的 `ctx.id.toString()` 和存储标识。平台生成的 UUID 及 64 位十六进制 ID 不作为名称暴露。

DO facet 用同一不可变版本的兼容日期和 flags 构造。WebSocket 转发在内部请求头携带租户的原始路径和查询参数，再在送入 facet 前还原 URL 并清除内部请求头。

### D1 单库 PITR（本地实验）

按物理 D1 scope 隔离。首次调用 enable 或 bookmark 时归档当前可验证切点，并启用该库后台追赶。后续每个连续、已入桶的 L0 批尾都可以发布为恢复点。按时间解析返回不晚于请求时刻的已发布书签，书签在 30 天窗口内可用于恢复到新 D1。完整基线可以早于窗口。恢复到新库时先在控制事务外安装私有 UUID 的完整快照，再在短事务内重新确认源库 ID、命名空间清理栅栏和目标名的排他性后发布注册。失败或结果不明时，未发布的快照暂留，待孤立目标清理。

桶前缀为 `pitr/<sha256(scope)>/`。`head.json` 使用控制对象条件更新，`index/<sha256>.json` 和 `data/<sha256>.ltx` 分别保存不可变的恢复点及原生归档 LTX。归档任务先写入不可变数据和索引，然后对在线 owner 的同一记录做条件写，授权一条具体发布记录（归档 scope、预期 head 版本、书签和 writer）。这是授权提交点，与 owner 接管和交还互斥。接管或交还先成功时，旧任务的授权条件写失败。授权成功以后，归档任务用该记录条件投影 head。交还、接管和续租保留最近的授权，因此已授权但未投影的切点可以重试投影，后续授权须先完成前一条投影。在线 D1 和 DO 冷恢复无需访问归档。DO 同一 shard 上的 PITR 发布共享这条授权记录，投影失败可暂缓这个 shard 的 PITR。启用前，所有可写 owner 记录的节点都须升级到保留该字段的版本。新 manifest 记录连续序号和按 2 的幂跳转的祖先引用。书签、时间查询和分页从已发布 head 验证可达性，未发布的候选仍不可查询。旧格式书签保持有效，访问进入旧链后继续按 Previous 校验。单个恢复计划超过 64 段时从已验证切点合成完整基线，既有恢复点继续引用原链。

跨代发布必须证明继承已发布切点。旧代文件跨过接管切点时整段排除。若本代以完整 L0 快照起步，归档器先验证它与前任切点逐页一致，再在归档中记录水位推进。缺段、冲突或无法证明继承时暂停发布。

管理入口及限制见 [D1 PITR 运维说明](operations.md#d1-pitr-本地实验) 和 [known-issues](known-issues.md)。

### DO 实例 PITR 第一阶段

原生 DO 按已部署的物理数据 scope 独立归档，沿用 `pitr/<sha256(scope)>/`。通过当前控制面投影解析 StorageID 和 shard，归档写权使用 shard owner 任期与会话，LTX 选择使用该任期。管理员可从已入桶切点启用、查询书签和下载恢复后的 SQLite。实例归档只跟进连续且能证明继承原切点的 L0。在线 key、实例身份及 shard 路由沿用现有协议。

真实 runtime 接管时，首个 L0 可以将续链与业务写入合批。无完整基线的 epoch 使用与在线恢复相同的连续起点规则，要求前任精确结束于该起点的前一 TXID。已有较新的整库基线且没有独立 L0 基线时，允许当前归档水位落后于合批起点。历史链必须达到前任精确切点，且从这条 L0 链重放得到的整库镜像须与 Fold 基线逐页一致，之后才发布批尾。跨过前任切点的旧代尾部仍排除。归档继续校验已发布切点的原始页内容。

## ADR-314 follower 复制日志容量切换（2026-12-04，本地实施）

后台 proof 失败只阻止对应 scope/epoch 的记录及其后的全局未验证前缀，并记录会话标识、scope、epoch 和原始错误。任何与错误一同返回的 proof 结果均不可用于回收。

追加预计超过 512 MiB 时，follower 可以把当前文件保留为前一代，并在同一 owner session 内启用一个新的物理日志。新文件继续使用绝对序号和字节游标，原节点租约、node-log 和恢复 HTTP 协议不变。只有写入和 fsync 成功才发出原有 fleet ACK。每个文件仍限制 512 MiB，同一 owner session 最多保留一个前一代和一个写入文件。前一代挡住回收且新文件也到上限时继续背压并告警。物理切换不替代缺失 LTX 的补齐。

前一代在新日志可见前必须持久化。前一代只有在完整桶覆盖并校验原内容后才允许回收。已封存且收到 reclaim 请求的切换会话持久化本地延迟回收标记，等剩余记录也有桶恢复链和内容证明后删除。旧二进制不能读取切换期间的本地磁盘标记，存在该标记时应使用支持此格式的版本读取和恢复。其他 follower 继续使用原有恢复接口。

命名空间 purge 先用 owner CAS 持久化 Cron scope 的退役 epoch 上界并释放旧 owner，再删除该页 LTX。上界取已发现的 LTX epoch、持久 owner 代次及已有退役上界的最大值。副本回收、重放和上传识别这个保留记录。已退役 Cron 重新 claim 前读取命名空间是否已恢复为活跃状态，旧调度提示无权重建已删除的 scope。

## ADR-315 Cloudflare Sandbox 1.0 的单机 OpenSandbox 后端（2026-12-04）

CellHive CLI 接受 Wrangler 的 `containers` 和 SQLite DO `exports` 子集，
在本机 Docker 构建命名镜像，并将镜像引用随 Worker 版本保存。
配置了 OpenSandbox 的 do-runtime 为指定租户 DO 提供 `ctx.container`，
通过现有 DO 平台基类挂载按对象授权的能力。单机预览复用现有 workerd 二进制。
Go 适配器持有 OpenSandbox 凭据，通过 OpenSandbox 管理生命周期，并使用沙箱内
进程服务转发 sandbox-shim 所需的字节流。跨进程 DO RPC 文件数据沿用现有
有界 envelope。沙箱身份使用稳定 DO 存储身份。实例重连和显式删除走后端
实例 ID。多 DO runtime 竞态、Containers 应用删除、快照、
预览域名和 PTY 待实现。详见 [设计](superpowers/specs/2026-12-04-opensandbox-compat-design.md)。

ADR-315 规格补充：`ctx.container.start({ instance })` 支持 `lite`、`basic`、
`standard-1` 至 `standard-4`，省略时默认 `lite`。OpenSandbox Docker 按
Cloudflare 标准设置 CPU 和内存限额。命名规格仅在创建实例时生效，已附着的
实例保留创建时的资源限制。Cloudflare 磁盘限额和自定义规格不在本次范围。

ADR-315 原版 Wrangler 发布路径（本机隔离验收）：固定 Wrangler 4.171.0。用户通过
`CLOUDFLARE_CONTAINER_REGISTRY` 指向平台 OCI Registry。CLI 构建并直接推送，
CellHive 提供符合 Wrangler 形状的仓库凭据、镜像准备与 DO Container 应用查询接口。
上传元数据中的命名镜像绑定到 Worker 不可变版本。发布前通过配置的 OpenSandbox
创建一次短命沙箱并等待 execd 就绪，仅接受本命名空间下的 digest 引用。
平台为每个命名空间配置 Registry 推送账号，Registry 负责限制其 push/pull
权限。OpenSandbox 凭据和运行节点的只读镜像拉取凭据由平台管理。


验收使用带认证的 OCI Registry 与 OpenSandbox Docker 1.1.0。原版 Wrangler
执行构建、推送和 Worker 发布。清除本地镜像引用后，OpenSandbox 从 Registry
按摘要拉取，`sandbox-minimal` 完成命令、文件、DO 重连和销毁。提交不存在的
镜像摘要返回 400，原版本保持激活。多机集群和生产未验收。

ADR-315 管理接口补充（单机隔离验收）：原版 Wrangler 4.171.0 支持
`containers list`、`containers info`、`containers instances`、
`containers images list` 和 `containers images delete`。应用由租户、Worker 和
DO 存储身份确定，实例查询按 OpenSandbox 标签验证所属租户和应用。升级前创建且
缺少标签的实例可继续重连，由新创建的实例进入管理列表。Registry 管理入口签发
命名空间范围的短时凭据。镜像删除仅移除 tag，保留 Worker 版本引用 tag 或相应
摘要时拒绝删除。Registry 必须支持独立 untag，层数据回收由仓库运维流程管理。
验收使用原版 Wrangler、Distribution 3 和 OpenSandbox Docker 1.1.0，覆盖实例
创建和销毁前后的查询、保留版本镜像删除被拒绝和闲置 tag 删除。

ADR-315 Registry 凭据补充：配置管理网关时，CellHive 签发带命名空间、推拉权限和
到期时间的短期 Registry 凭据。网关在请求到达 Registry 前验证凭据、仓库路径及
跨仓库 blob mount 的源路径，再以运营方配置的仓库账号访问上游。跨命名空间的
挂载尝试降级为普通上传，源仓库信息不会转发。原版 Wrangler 的镜像管理命令仍请求五分钟有效期。直连 Registry 的部署继续由上游决定实际的权限和有效期。单机 Compose 使用原版
Wrangler 验证了 Registry 列表、短时凭据、独立构建和推送。

ADR-315 Compose 自建 Registry：可选的 `docker-compose.registry.yml` 使用
Distribution 3 和独立命名卷，Registry 源站只连接内部 Compose 网络。cell-agent
复用现有 Registry 网关，面向 Wrangler 的 HTTPS 入口由部署方配置。分发镜像
走 OCI Distribution API，平台持有上游账号，租户使用网关签发的命名空间凭据。
镜像 tag 删除默认关闭，可由部署方显式启用。

ADR-315 Compose Registry HTTPS：可选的 `docker-compose.registry-tls.yml`
提供默认仅绑定宿主机回环地址的 TLS 入口，使用部署方证书。入口只转发
`/v2/`，保留 Registry Host 并流式转发上传。部署方也可以复用现有 HTTPS 入口。

ADR-315 Compose Registry Zot 示例：`docker-compose.registry.yml` 的自建后端改为
Zot 2.1.23。独立的 `sandbox-zot-data` 卷保存 OCI 镜像，原 Distribution 3 卷
可通过 Registry 协议迁移镜像。Zot 删除最后一个 tag 时可能同时移除 manifest，
因此该示例关闭网关 tag 删除和 Zot 后台 GC。推送、按摘要拉取、短期凭据和镜像列表
继续经现有 CellHive 网关与 HTTPS 入口。

ADR-315 Compose 编排收敛：OpenSandbox 连接、Zot 和 Registry TLS 入口统一定义在
主 `docker-compose.yml`。OpenSandbox 仍由部署方提供，Zot 和 HTTPS 分别由
`registry` 和 `registry-tls` profile 启用。默认启动无需 Registry 或
OpenSandbox 凭据。Zot 的持久卷沿用 `sandbox-zot-data`。

ADR-315 远端端点：OpenSandbox 返回的运行时端点若省略协议，沿用生命周期 API 的
HTTP(S) 协议。显式端点协议优先，生命周期与运行时客户端继续禁用重定向。

ADR-315 发布预检复用：镜像准备接口和 Worker 上传仍分别校验命名空间及完整
`repository@digest`。同一个 cell-agent 内，同一命名空间、镜像引用与 OpenSandbox
及 Registry 拉取配置的成功预检可复用 2 分钟，最多保留 1024 条成功记录。
并发请求可共享进行中的探测，单个请求取消允许其他请求重新探测。失败可以重试。
缓存随进程重启丢弃，不影响实际沙箱的创建和就绪等待。

ADR-315 发布与重连接边界。配置托管 Registry 时，原生发布与 Wrangler 都校验本租户的不可变镜像摘要，并复用 OpenSandbox 镜像预检。未配置托管 Registry 时，只有平台管理员可以通过原生发布使用单机 Docker 构建出的 `cellhive-sandbox:<image-id>` 引用。当前 Worker 版本只重连其声明的镜像。原实例的镜像已经移出声明时，下次启动在同一 attachment 下替换旧实例。取消 exec 会取消正在等待的执行通道请求。

## ADR-316 重启与按 cell 接管（2026-12-15，仅 GZ 已部署）

USW 两个实例保留了卷，旧会话的所有 follower 写入仍串行阻塞节点就绪。取消启动时的整会话归档屏障。保留实例互斥、同步 upload-spool 重放、恢复地址发布和新 session 的权威点查。无法证明 session 未使用时拒绝启动。已有后台 Runner 负责发现和归档旧会话，包括同名节点的旧 session。

普通接管、清理接管和失活 DO 捕获会话按 scope 恢复。v2/v3 检查旧会话活性和 follower 集合，CAS 进入 recovering，逐个封住 follower 并读取到 final。仅补传目标 scope 在未覆盖部分的各代段。连续性由 follower 的有序日志校验，封口后的内存索引只复用同一文件版本。任一证明缺失、游标异常或补传失败均阻止接管。活跃 DO 仍使用原有 head 协议，旧格式保留完整恢复。局部恢复不写全局进度、不回收日志。完整归档严格按连续页 checkpoint，全部覆盖才能 sealed 和回收。沿用原有 owner CAS、退休水位和恢复链校验。Redis 协调故障边界不变。

USW 恢复时间线及本地验收见[验证记录](reports/2026-12-15-usw-scoped-recovery.md)。

### ADR-316 补充：已完成命名空间清理的旧 Cron（2026-12-15，仅 GZ 已部署）

USW 两个已删除的命名空间在旧版完成清理后仍保留未退役的 Cron owner。全量恢复补传了原会话的增量，历史基线已随命名空间清理。封存证明只覆盖日志上传，单凭缺链、命名空间不存在或会话已封存都不允许丢弃数据。

为旧版本留下的孤立增量增加单 scope 运维修复。平台管理员在控制 owner 上预览。仅接受当前无 app、无待处理 purge、最近两条审计依次为本命名空间的 app.delete 与 purge.done、旧 owner 已失活、v3 会话已完整封存、无特批跳过、最新代与原 owner 代次相符且确实缺少前序的 Cron。应用必须回传预览指纹，重新取得持久控制证明，并对原 owner 版本做一次 CAS。拒绝更新的代次、活跃 owner、未知结果自动重试和跨 scope 操作。仅记录原代次的退役上界并释放旧 owner，保留 COS 和 PVC 内容，后续由正常的副本证明与连续前缀回收处理。预览不清除待恢复索引。旧版本不识别完整的 Cron 退役语义，先升级相关写者和回收者，再执行修复。

补录与重建互斥（仅 GZ 已部署）。应用预览时只读。执行时在同一个控制库事务内复核删除审计、应用缺席及无其他清理任务，并在 purges 写入命名空间级 cron-backfill 保护。沿用应用重建、部署和删除的既有检查。保护记录完成捕获并将控制库待上传数据刷到桶后，才能按预览版本提交一次 Cron owner CAS。成功后按精确操作号释放。不同命名空间不互相阻塞。

中断时保护不超时、不进入清理队列。只读预览返回 pending_operation。管理员可用 --resolve 和该操作号核对原版本，不能重发退役。原版本仍在时以一次条件写加入 cron_backfill_cancel 随机操作号，保持归属及代次不变，让迟到的退役 CAS 失效。原版本已变化时不改后继。确认原版本失效后才释放对应保护。任何无法确认的写入均须重新预览。

## ADR-317 副本日志按已验证区间顺序回收（2026-12-15，仅 GZ 已部署）

修订 ADR-314 的连续前缀限制。保持顺序追加、fsync 后 ACK、每个物理文件 512 MiB 和最多一个前代。后台每 30 秒检查，活跃日志达到 8 MiB 触发验证。按 scope 和 epoch 核验完整恢复链与内容或权威退役证明，完整帧及其证明组才可回收。单个证明失败保留原文并报告，其他组独立推进。验证分窗，跨窗无法证明的组保留。阈值是触发条件，不是未确认数据的保留上限。

只保留前缀时沿用 v1/v2。中间已确认区间采用 v3/v4（普通/切换），头部带绑定会话目录的 SHA-256、绝对序号及逻辑字节区间，按序合并相邻区间。文件内按原顺序复制未验证帧和并发追加，临时文件同步后原子替换并同步目录。切换边界保持不变，前代全部确认后才解除引用。整会话分页以独立 bucket-covered 页返回连续区间，按 cell 分页跳过区间。恢复不得跨越未证明的缺口。已有磁盘可升级，写出新区间后旧二进制不能直接读盘或原地回滚。COS GC 策略不变。

### ADR-316/317 补充（2026-12-15）：已清空 Cron 与小副本日志

已删除命名空间的单 scope 补录允许第二种预览，first_txid 为零且 empty_history 为真。此时依据是持久删除审计与重建互斥。必须正数 owner-gen、整个 scope 仅含代次及可选 own.json，写前复查。原 Owner 存在时要求代次相等、存活的后继租约、无特批的 v3 封存，允许旧正常停机留下的双空进度表，部分进度仍拒绝。缺链分支仍要求完整归档。无 Owner 时按独立的单调代次设置退役上界，仅条件创建。未知结果仅允许显式 resolve，仍缺失时用同代无退役的释放记录占位，阻止迟到创建。保留预览指纹、持久命名空间保护与单次条件写。不得据此退役存在应用或含 LTX 的正常代次。

后台首次检查和此后每五分钟也检查不足 8 MiB 的副本文件，正常大文件仍每 30 秒检查。仅回收经验证的帧，调度与重试数据的持久化规则不变。

### 2026-12-17 原生静态资源增量传输

控制面 GET /v1/control/releases 加 asset_manifest=1 时声明 asset_upload=zip-v1，仅读取本 namespace 和 Worker 当前激活版本已 seal 的清单。旧调用保持原格式。POST /v1/control/assets/batch 使用同一管理面认证和 namespace 授权，接受 ZIP 内的 batch.json 路径清单及以 SHA256 命名的 STORE 数据。缺失的数据只能从该 Worker 当前已封存版本按 SHA256 和长度校验后在区域内复制。每批最多 128 个目标、展开数据最多 64 MiB，最多 8 个并发文件操作。沿用每路径上传排他、条件写、回执和捕获，未知写结果保持排他。批次成功仅代表暂存。发布前仍按原有协议在整个 token 排他下并发回读完整清单，核对字节数和 SHA256，等待全部在途读取结束后才能解除排他。无新增持久格式、共享引用或 GC 根。
