# Cloudflare Sandbox 1.0 on CellHive

Status as of 2026-12-04 is a locally verified preview. The [`examples/sandbox-minimal`](../../../examples/sandbox-minimal) Worker
using SDK 1.0.3 passed on OpenSandbox Docker 1.1.0 in an isolated Compose
project. The upstream Wrangler JSONC configuration can be deployed via
`cellhive deploy --config` with local Docker or stock Wrangler 4.171.0
with a managed OCI Registry. The latter verifies a digest-pinned image in
OpenSandbox before activating the Worker version.

The first acceptance target is the upstream Sandbox 1.0 minimal example on an
isolated single-host Compose stack. Its Worker calls a CellHive Durable Object
that owns a `ctx.container` attachment. The DO runtime owns the OpenSandbox
service URL and key. The existing platform DO base class attaches a Container
API implementation through a DO-scoped host RPC capability. This uses the
existing workerd fork binary. Only configured DO classes receive the attachment.

OpenSandbox provisions the image and enforces resource and network policy. Its
command API returns text events. The Cloudflare file helpers run sandbox-shim
and require raw stdout and writable stdin while the command runs. A small
process service inside each sandbox supplies byte-preserving stdio. The process
service runs inside the same isolation boundary as user code and receives no
CellHive or OpenSandbox control-plane credentials. The first version covers
process execution without PTY, binary files through the official SDK, stable
binding across DO reload, and explicit destroy. The local Docker profile maps the six Cloudflare named instance types to their
CPU and memory limits, with `lite` as the default. Cloudflare disk limits and
custom instance types are outside this revision. It renews
the provider expiration when the DO configures a timeout or starts another
process. Files crossing the Worker-to-DO RPC boundary share the bounded JSON
envelope, which leaves approximately 6 MiB for raw binary data.

The deployment version records container configuration by DO class. Local
Dockerfile builds tag the resulting image by its image ID on the Docker daemon
shared with OpenSandbox. Cross-process DO RPC buffers file values up to the
existing bounded JSON envelope. Between the DO runtime and the sandbox, the
process relay preserves binary stdin and stdout. The attachment identity uses the stable DO storage scope
and instance generation. A DO reload reconnects to the existing instance; stale
capabilities cannot destroy replacement instances. Reconcile ambiguous create
responses before retrying. Sandbox process/filesystem durability follows
container lifetime and is separate from SQLite and bucket durability.

Verification includes an in-container stdin/stdout round trip with invalid
UTF-8 and a nonzero exit, then the upstream example with real OpenSandbox:
start, exec, file PUT/GET, DO runtime restart, read the same file, destroy.

Stock Wrangler 4.171.0 can query active Container applications and list
their labelled OpenSandbox instances. The application ID is derived from the
namespace, Worker and DO storage identity. CellHive checks provider labels
against the requested namespace and application before returning an instance.
Existing attachments can reconnect without those labels.

Wrangler's image commands call the Registry directly. The optional CellHive
Registry gateway provides its catalog and tag deletion contract with
five-minute namespace credentials. Deployment and runtime pull traffic
continues to use the Registry's own accounts. The gateway accepts only tag
deletion, requires an upstream with tag-only removal, and checks the
corresponding tag and digest against retained Worker versions before
removing a tag. Registry operators manage layer garbage collection separately.
