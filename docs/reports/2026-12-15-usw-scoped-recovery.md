# USW 重启恢复与 ADR-316 验证

## 生产恢复

时间均为北京时间。12 月 15 日 11:35:29，agent-1 启动归档。应急版本仅把单次启动恢复预算从 15 分钟延长到 2 小时。12:35:58，旧会话的持久进度和覆盖序号均为 352179，与 follower 的封口序号相等，状态为 sealed。单次耗时约 60 分 29 秒。序号代表日志记录，不能换算为相同比例的剩余时间。

12:36，两台 agent、两个 DO runtime 和两个 user runtime 已就绪。App 98 的 firebase-auth-session 空 JSON 探测从 502 恢复到预期的 400 FIREBASE_ID_TOKEN_REQUIRED，证明请求已进入函数参数校验。未使用真实登录凭证。12:37，两个 agent 各有一个可用 follower，均出现 fleet 提交，Cron 成功计数为 4，App 140 有 D1 和 R2 成功调用。线上跑的是应急恢复流程。以下架构修订尚未发布。

12:38:28 复查时两台 agent 的 upload-spool 均为 0，fleet 提交分别为 38 和 42，Cron 成功计数合计 15。App 74 有 KV 成功调用。12:36:20 后两台 agent 未再出现 Queue reconciliation 或 Cron pass 失败，未投递测试消息。agent-0 仍有 purge: retained 告警，清理任务报告当前节点不持有 owner。App 98 再次返回预期校验错误，请求 ID 为 `900ae03de8c7d4f4a402cd2835ae4d9c`。

## 本地验证

- main 基线 7e06ef18 上通过 make build、make vet、make test。peer、recovery、owner 通过 race 测试。
- scripts/e2e/session-recovery.sh 分别使用本地文件桶和 Redis 协调运行。两次均验证缺少原盘时节点可就绪、受影响的 KV 读取失败、同名空盘无法代替原盘、回接原盘后 80 条已确认数据和控制注册信息读回、两个旧会话最终封存、暂停超过 TTL 的旧进程恢复执行后退出。
- 单独在 35df7821 上应用恢复改动，owner、peer、recovery、server、cmd/cell-agent 和文件桶双进程测试通过。未在生产执行故障注入。
- TestSealedIndexLargeSession 使用 352179 条小型合成记录，稀疏目标只存在于末尾。首次索引和查询约 527 ms，复用约 56 µs，两次均只需一页。这一结果不包括网络、实际 PVC、COS 和 SQLite 恢复耗时。
- TestScopedTakeoverBeforeArchive 验证单个 scope 可以先恢复，另一个 scope 留给后台，局部重试不推进整会话检查点。清理接管覆盖封口与读取故障、退休资源隔离和其余写入完整恢复。

## 发布时核查

重新确认线上版本和变更范围，单独安排发布。使用同一组持久卷做预演，检查新 session、原 follower 身份、目标 cell 首读、后台归档及回收。后台失败时读取持久 node-log 正文，发现索引中的旧记录可能没有进度。超过索引内存预算时会回到顺序读取，大量同一 cell 的未归档写入仍会增加该 cell 的接管耗时。同步 upload-spool 重放保留为启动前置条件。

## 旧 Cron 缺链的只读核验

12 月 9 日两次命名空间删除均在 14:33:59 发起。控制审计显示 Commerce 在 14:44:18、Pay 在 14:41:55 出现 purge.done。当前活跃 app 中没有这两个命名空间。旧版缺少 430fbb18 中的 Cron 退役处理。两个 owner 都指向 agent-1 的原会话 1796534011688342056，退役水位为零。检查时该会话已经封存，原记录没有特批跳过恢复，后继租约有效。

| Scope | 代次 | COS 现存 L0 范围 | 对象数 |
|---|---:|---|---:|
| vwork-plugin-unipay-commerce/__cron__/r-c0bb73032b368679 | 10 | 62477–62497 | 21 |
| vwork-plugin-unipay-pay/__cron__/r-8d9f82f969f2a5e6 | 7 | 47297–47318 | 22 |

按指定代和最新代规划恢复，均缺失精确前序。结合已完成的命名空间删除，这些增量与清理后旧会话尾段再次上传的情况一致。没有恢复已删除业务的需求，也没有可用于补造前序数据的证据。agent-0 仍保留约 591 MiB 的封存日志，存在 reclaim-pending 标记。日志还可能混有其他 scope，不能手动移除。

## 发布后补录步骤

生产暂未执行。先核对版本，所有写者、接管者与副本回收者都要支持 430fbb18 的 Cron 退役语义，并使用带 ADR-316 补录功能的版本。发布前保存对应旧卷日志备份与校验值，记录 owner 和原会话封存证明。若存在暂时不可达的原盘或其他未确认的写入，保留原始数据。

在控制 owner 的管理地址使用平台管理员身份，逐条预览。

```sh
cellhive gc retired-cron vwork-plugin-unipay-commerce/__cron__/r-c0bb73032b368679
cellhive gc retired-cron vwork-plugin-unipay-pay/__cron__/r-8d9f82f969f2a5e6
```

分别核对 scope、代次、原会话、首个 TXID 和对应的 purge.done 任务。授权后，对该条原命令追加 `--apply <该次预览的 fingerprint>`。每条单独进行。请求超时或结果不明时只重新预览，禁止自动重发。成功后只读预览返回 retired_epoch。核验 Commerce 为 10、Pay 为 7，且没有更高代次被覆盖。若重新预览仍有指纹或提示冲突，重新检查控制 owner、代次及清理记录。

若预览返回 `pending_operation`，同一命名空间保持不可重建。核对 scope 和操作号后在原命令追加 `--resolve <pending_operation>`，仅核对或取消在途退役并释放本次保护。再次预览核对 retired_epoch，未退役须另行预览确认。下文旧补丁不包含并发重建保护。

观察 follower 后台压缩，在其他 scope 都有独立覆盖与内容证明后才可清理旧文件。保留封口标记。若仍有其他 scope 无法验证，保留其记录和后缀并独立调查。命令不删除对象，不修改全局归档进度，也不重启服务。

## USW 独立补丁验证

`cellhive-usw-35df7821-recovery.patch` 面向干净的 `35df7821f2efd64ae9fd601aa8f336f5236c3d88`，包含 Cron 退役修复 430fbb18 的 Go 改动、启动与按 scope 接管、历史凭证补录以及测试。它不包含临时 2 小时启动超时改动。补丁 SHA-256 为 `4012ff43e40d962417e0ff42609a4075619d40a3793a23e79f05bcb3bbe15b8d`。已用干净源码重新应用并对比测试目录。

在该独立基线上，owner、peer、recovery、nodelog、replica、server、purge、control、cell-agent 和 cellhive CLI 测试均通过。文件桶与 Redis 协调两种双进程测试均读回 80 条已确认写入。TestRetiredCronMixedRollover 使用同样的两组首 TXID 与代次，封存并标记延迟回收。仅有两个 Cron 的凭证时仍保留未验证的 KV，补齐真实 KV 后才回收并继续拒绝旧会话写入。TestCronBackfillRequiresExactProof 覆盖预览、确认读取、会话未封存、指纹不符、重复应用、owner 竞争、命名空间重建及保留原对象。生产只核验了审计、租约、旧会话、对象范围和退役条件，未执行应用操作。
