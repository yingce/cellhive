# Sandbox minimal

This Worker runs commands and reads or writes files in a Linux sandbox
attached to a Durable Object. Run it against an isolated CellHive stack with
the OpenSandbox Docker backend. The example accepts commands from its callers,
so keep its test route private. [Compose setup](../../deploy/compose/README.md#cloudflare-sandbox-10-local-preview)

From the CellHive repository root, with the CLI configured for your local stack:

```bash
npm ci --prefix examples/sandbox-minimal
cellhive deploy demo sandbox-minimal --config examples/sandbox-minimal/wrangler.jsonc
cellhive domain add demo sandbox.example.test
cellhive route add demo sandbox.example.test sandbox-minimal
scripts/e2e/sandbox-minimal.sh http://127.0.0.1:8081 sandbox.example.test
```

Pass the isolated Compose project name as the last argument to also verify
that restarting `do-runtime` reconnects to the same sandbox.

For a remote OpenSandbox backend, stock Wrangler 4.171.0 can build and push
the same example after the administrator configures a managed Registry.
[Remote deployment](../../deploy/compose/README.md#remote-registry-with-stock-wrangler-41710)

The example requests `instance: "lite"`. Other supported names are `basic`
and `standard-1` through `standard-4`. OpenSandbox Docker applies the
Cloudflare CPU and memory limits when it creates the sandbox.
[Cloudflare instance types](https://developers.cloudflare.com/containers/platform/limits/#instance-types)

The Worker, Dockerfile, and Wrangler config come from the Apache-2.0 licensed
Cloudflare Sandbox SDK example. [Pinned upstream source](https://github.com/cloudflare/sandbox-sdk/tree/61cac81b53334b314e4a4daf04486b9cee9b65c2/examples/minimal)
