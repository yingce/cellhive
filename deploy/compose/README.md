# 本地 Redis 协调栈

`docker-compose.yml` 默认保持对象存储协调；叠加 `docker-compose.local.yml`
后启动独立 Redis，并只给 cell-agent 设置
`CELLHIVE_COORDINATION_BACKEND=redis://redis:6379/0`，同时启用共享调度。
Redis 不映射宿主端口，使用持久卷、AOF `appendfsync always` 和 `noeviction`。
SQLite、LTX 等业务耐久数据仍使用原来的对象存储。

首次初始化（包括从已有对象存储协调切换）必须停止所有旧写入者：

```bash
export CELLHIVE_ROOT_KEY=... # 使用已有值，不要重新生成
dc() { docker compose -f deploy/compose/docker-compose.yml -f deploy/compose/docker-compose.local.yml "$@"; }
# 先构建新镜像，并备份现有配置、数据卷及桶；保留原来的项目名和卷映射。
dc build
dc stop user-runtime do-runtime do-runtime-gated cell-agent
dc up -d redis
dc run --rm --no-deps cell-agent cell-agent coordination-init --offline
dc up -d cell-agent user-runtime do-runtime
```

已有栈若使用其他 Compose 文件、MinIO 配置或外部卷，必须在其有效配置上合并
Redis 服务和 agent 环境变量，不能用默认卷覆盖原映射。
初始化只执行一次；已经 active 时工具会拒绝重新初始化。
后续正常启停使用 `up -d` / `stop`，不要执行 `down -v`。
Redis 卷丢失需离线恢复；不得直接改回 COS 或启动旧版本绕过 binding。
`rpo0` profile 的部署应启动 `do-runtime-gated`，保留原来的 gated 路由。

已有本机实例的合并配置保存为被 Git 忽略的
`deploy/compose/docker-compose.active.local.json`（包含本机凭据，权限 0600）。
对该实例使用其原项目名：

```bash
docker compose -p cellhive-migration-test -f deploy/compose/docker-compose.active.local.json ps
docker compose -p cellhive-migration-test -f deploy/compose/docker-compose.active.local.json up -d
```

该文件保留原 MinIO、卷名、端口及 gated do-runtime 配置，并固定本次本地镜像。
后续源码变更需要重新构建镜像并更新此本机配置；不会自动部署工作区改动。

## 双 agent fleet

叠加 `docker-compose.fleet.yml` 可启动第二个独立卷的 `cell-agent-b`，
两个 agent 都使用 `CELLHIVE_DURABILITY=fleet`，通过 Redis 注册发现对方。
必须配置同一个远程 `CELLHIVE_BUCKET` 和 endpoint/凭据；不能用两个独立的本地桶目录。
peer URL 使用各自的容器 DNS 名称，不能用容器内的 localhost。

```bash
docker compose -f deploy/compose/docker-compose.yml \
  -f deploy/compose/docker-compose.local.yml \
  -f deploy/compose/docker-compose.fleet.yml up -d
```

前述本机 active 配置现已合入双 agent fleet，日常仍使用 active 文件启停。
上述已部署版本缺少 peer 时会回退本地 spool。当前源码的普通 fleet 写要求 follower fsync，缺少确认时失败。两个容器在同一宿主机，不能代表跨机器容灾。

## 本机恢复权威 v3

当前本机 active 配置已更新为 `cellhive:local-recovery-v3-20261124`，binding v3，两个 agent 保持 fleet，epoch GC 周期 `1h`、首次 `1m`。Session 正文与 DO 恢复指针在 Redis；旧桶副本不再更新。不能直接回退旧镜像或 Redis 备份。见 [部署验收](../../docs/reports/2026-11-24-local-recovery-v3.md)。云上版本未随此次本机部署改变。

## 2026-11-24 Redis / 日志优化本机更新

active 配置现固定 `cellhive:local-8fa81f58`（源码 `8fa81f58`）；四业务服务已更新，仍为双 agent fleet 与 recovery authority v3，无数据迁移。KV、Queue 重试、Cron、DO Alarm 和实际失败日志验证通过。日志目前保留在本机 spool，未配置独立 CellHive Vector/OTLP 接收端；两份 Vector 配置已用实际日志隔离重放验证。见 [部署记录](../../docs/reports/2026-11-24-local-redis-logging-review-release.md)。

## Cloudflare Sandbox 1.0 local preview

**Sandbox is disabled by default.** The default Compose stack starts
without OpenSandbox or an OCI Registry. Ordinary Workers and Durable
Objects can run with those settings left empty.

| Deployment mode | What the operator configures |
| --- | --- |
| Managed Sandbox for tenant deployments | OpenSandbox API and an OCI Registry. Set `CELLHIVE_OPENSANDBOX_URL` and `CELLHIVE_OPENSANDBOX_KEY` for execution and image preparation. Configure the Registry host, namespace push credentials, and pull credentials for a private Registry. Use the [managed Registry instructions](#remote-registry-with-stock-wrangler-41710). |
| Local Docker preview for platform admins | OpenSandbox Docker on the same Docker daemon as the CLI. The CLI builds the image on that daemon, so this path needs no Registry. |

### Local Docker preview

Run the OpenSandbox Docker backend on the same Docker daemon as the CLI. Use
its host gateway or ports reachable from the DO runtime for both the lifecycle
server and sandbox port bindings. Configure the lifecycle API with an API key.

In the main Compose file, configure the connection using `CELLHIVE_OPENSANDBOX_URL` (including `/v1`) and
`CELLHIVE_OPENSANDBOX_KEY` in the Compose environment. For two separate
Compose projects, set the URL to the reachable host gateway or join a shared
network. Running the OpenSandbox lifecycle API on a shared network only
covers control operations. The DO runtime must also reach the endpoints
OpenSandbox returns for ports 44772 and 8080.

Install dependencies with `npm ci --prefix examples/sandbox-minimal` and deploy
with `cellhive deploy <namespace> sandbox-minimal --config examples/sandbox-minimal/wrangler.jsonc`.
See the [sandbox-minimal example](../../examples/sandbox-minimal).
The CLI builds the sandbox Dockerfile using the local Docker daemon. Use a
platform admin credential for this shared-daemon workflow with no managed
Registry configured. For namespaced deployment, use the managed Registry flow
below.
The platform uses its existing per-call DO RPC limit for file input and output.

Run `scripts/e2e/sandbox-minimal.sh <worker-url> <host-header> <compose-project>`
against the isolated Compose project to check execution, byte-for-byte file
round trips, DO runtime restart, and destroy. With Docker bridge mode, keep the
published sandbox and execd ports on a network reachable only by the platform.

Choose a sandbox host port range that is free and outside the host's
ephemeral port range. For a non-containerized DO runtime, `make build` produces
`bin/cellhive-sandbox-exec`; point `CELLHIVE_SANDBOX_EXEC` to that Linux binary.

### Self-hosted Registry with Compose

Use the `registry` profile in [`docker-compose.yml`](docker-compose.yml).
It runs Zot 2.1.23 on a private Compose network,
wires the CellHive Registry gateway, and persists images in the project volume
`sandbox-zot-data`. Of the CellHive services, only cell-agent joins the
Registry's private network.

For a new single-host installation, create a platform-only service account
and a namespace mapping. The `htpasswd` command must support bcrypt.

```bash
registry_secrets="$(mktemp -d "${HOME}/.cellhive-registry.XXXXXX")"
export CELLHIVE_SANDBOX_REGISTRY_HOST=registry.example.com
export CELLHIVE_SANDBOX_REGISTRY_UPSTREAM_URL=http://sandbox-registry:5000
export CELLHIVE_SANDBOX_REGISTRY_PULL_USERNAME=cellhive-registry
export CELLHIVE_SANDBOX_REGISTRY_PULL_PASSWORD="$(openssl rand -hex 32)"
export CELLHIVE_SANDBOX_REGISTRY_HTPASSWD_FILE="$registry_secrets/htpasswd"
export CELLHIVE_SANDBOX_REGISTRY_PUSH_FILE="$registry_secrets/push.json"

printf '%s\n' "$CELLHIVE_SANDBOX_REGISTRY_PULL_PASSWORD" |
  htpasswd -iBc "$CELLHIVE_SANDBOX_REGISTRY_HTPASSWD_FILE" "$CELLHIVE_SANDBOX_REGISTRY_PULL_USERNAME"
jq -n --arg ns demo --arg user "$CELLHIVE_SANDBOX_REGISTRY_PULL_USERNAME" \
  '{($ns): {username: $user, password: env.CELLHIVE_SANDBOX_REGISTRY_PULL_PASSWORD}}' \
  > "$CELLHIVE_SANDBOX_REGISTRY_PUSH_FILE"
chmod 600 "$CELLHIVE_SANDBOX_REGISTRY_HTPASSWD_FILE"
chmod 644 "$CELLHIVE_SANDBOX_REGISTRY_PUSH_FILE"

docker compose -f deploy/compose/docker-compose.yml --profile registry up -d
```

The secret directory is mode 0700. The read-only JSON bind mount is readable
by the CellHive container's non-root user. Replace `demo` with the intended
CellHive namespace and retain the configuration for later Compose runs.
Zot's htpasswd backend authenticates the platform account. CellHive
enforces tenant repository permissions on the short-lived credentials that
it issues to Wrangler.

Set up TLS using your ingress and route `https://registry.example.com/v2/` to
`http://cell-agent:8082` on the Compose network. Preserve the original Host
header, including the port if present, and allow the full image upload size.
Both Docker and the OpenSandbox pull node must resolve and trust that HTTPS
endpoint. Use the same hostname for `CLOUDFLARE_CONTAINER_REGISTRY` in the
Wrangler commands below. Compose reuses the OpenSandbox URL and key for
image preparation unless the `CELLHIVE_SANDBOX_PREPARE_URL/KEY` are provided.
This Zot profile supports publishing, digest pulls, and Wrangler image
listing. It disables Wrangler tag deletion and Zot's background garbage
collection. Zot can remove a manifest when its last tag is deleted.
Use a fresh tag for each manual push and retain tags used by Worker versions.
The earlier Distribution 3 example used a separate `sandbox-registry-data`
volume. To migrate images, copy them through the Registry API and keep their
digests before switching published Workers to the new registry storage.

#### Optional Compose HTTPS endpoint

If you use Compose to terminate TLS, also enable the `registry-tls` profile.
The listener binds to `127.0.0.1:5443` by default and serves
only `/v2/`, preserving the Registry Host header and streaming Docker uploads.

```bash
export CELLHIVE_SANDBOX_REGISTRY_HOST=localhost:5443
export CELLHIVE_SANDBOX_REGISTRY_TLS_CERT_FILE=/absolute/path/to/registry-fullchain.pem
export CELLHIVE_SANDBOX_REGISTRY_TLS_KEY_FILE=/absolute/path/to/registry-key.pem

docker compose -f deploy/compose/docker-compose.yml \
  --profile registry --profile registry-tls up -d
```

Use a certificate matching the Registry hostname and trusted by Wrangler,
Docker and the OpenSandbox pull nodes. For access from other machines, set
`CELLHIVE_SANDBOX_REGISTRY_TLS_BIND` to the desired host address and optionally
set `CELLHIVE_SANDBOX_REGISTRY_TLS_PORT`. Include the port in both
`CELLHIVE_SANDBOX_REGISTRY_HOST` and `CLOUDFLARE_CONTAINER_REGISTRY` when using
a port other than 443. Keep the Wrangler admin API on its separately configured
endpoint.

### Remote Registry with stock Wrangler 4.171.0

Use an OCI Registry reachable by the machine running Wrangler and by
OpenSandbox. Grant each namespace a Registry push account restricted to
`<namespace>/*`. Mount a secret JSON file on cell-agent with this shape:

```json
{"demo":{"username":"demo-publisher","password":"<registry credential>"}}
```

Configure cell-agent with `CELLHIVE_SANDBOX_REGISTRY_HOST` (host and optional
port, without scheme or path), `CELLHIVE_SANDBOX_REGISTRY_PUSH_FILE` (path
inside cell-agent), `CELLHIVE_SANDBOX_PREPARE_URL` (OpenSandbox API base
including `/v1`) and `CELLHIVE_SANDBOX_PREPARE_KEY`. The agent must also reach
the execd endpoint returned by OpenSandbox. For a private registry, set
`CELLHIVE_SANDBOX_REGISTRY_PULL_USERNAME` and
`CELLHIVE_SANDBOX_REGISTRY_PULL_PASSWORD` on cell-agent and do-runtime, and
set the same Registry host on both. The push account's permissions and expiry
are enforced by the Registry when Wrangler connects to it directly. With
the CellHive Registry gateway enabled, CellHive returns a short-lived
credential scoped to the requested namespace and pull/push permissions.
Docker stores that gateway credential. The gateway uses the configured
namespace account to authenticate to the upstream Registry with Basic auth.

```bash
export CLOUDFLARE_API_BASE_URL=https://cellhive-admin.example.com/client/v4
export CLOUDFLARE_API_TOKEN='<CellHive namespace JWT>'
export CLOUDFLARE_ACCOUNT_ID=demo
export CLOUDFLARE_CONTAINER_REGISTRY=registry.example.com

npm ci --prefix examples/sandbox-minimal
cd examples/sandbox-minimal
npx --yes wrangler@4.171.0 deploy --config wrangler.jsonc
```

The managed image must stay in the namespace's Registry path. The compatibility
API accepts only digest references for the remote Sandbox publish path. Keep
digests referenced by active and rollback versions in the Registry.

#### Manage applications, instances and image tags

Use the same Wrangler environment as for deployment.

```bash
npx --yes wrangler@4.171.0 containers list --json
npx --yes wrangler@4.171.0 containers info <application-id>
npx --yes wrangler@4.171.0 containers instances <application-id> --json
npx --yes wrangler@4.171.0 containers registries list
npx --yes wrangler@4.171.0 containers images list
npx --yes wrangler@4.171.0 containers images delete <image-name>:<tag>
```

Application queries read the active Worker configuration. The application list
and instance queries use the OpenSandbox management API configured on cell-agent.
Instances created before management labels were added can reconnect as before.
Management queries show instances created with those labels.
Application-level deletion and SSH are outside this preview. The Sandbox SDK
continues to provide explicit destruction for an individual sandbox.

With the gateway configured, `containers registries credentials --pull` or
`--push` requests a short-lived credential for the managed host. The default
is 15 minutes. Wrangler uses the same endpoint for Docker login during deploy
and standalone `containers push`. The registry list shows the managed registry
available to the authenticated namespace.

For image commands and temporary Docker credentials, route HTTPS requests for `/v2/` on the configured Registry
host to the cell-agent admin listener and preserve the original Host header.
Set `CELLHIVE_SANDBOX_REGISTRY_UPSTREAM_URL` on cell-agent to an internal Registry
origin such as `http://registry:5000`. Configure Registry authentication and
repository scope on that upstream. The upstream must allow the per-namespace
credentials to read the catalog and the tags of their own repositories.
For Distribution, configure relative upload URLs
(`REGISTRY_HTTP_RELATIVEURLS=true`) so Docker keeps using the public endpoint.

For an external Registry deployment, set
`CELLHIVE_SANDBOX_REGISTRY_UNTAG=true` in the cell-agent service environment
only with an upstream that supports tag-only deletion. The main Compose
example sets this to `false` for Zot. Distribution 3 supports it with
`REGISTRY_STORAGE_DELETE_ENABLED=true`. Keep direct access to the upstream behind
the operator boundary so tenants use the managed endpoint. CellHive rejects
deletion when a retained Worker version references the tag or its digest.
Wrangler may print a garbage-collection warning after a successful untag.
The operator controls layer collection and must preserve digests needed for
active and rollback versions.
