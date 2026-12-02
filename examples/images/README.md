# Images Binding

This Worker demonstrates image info, resizing, overlays, and the hosted-image lifecycle. Run it against the real CellHive runtime in an isolated test namespace. These demo routes expose uploads, listings, signing, and deletion without application authentication. Use a private test listener, or add your own authorization before exposing the routes publicly.

The configuration declares `images.binding = "IMAGES"`. The hosted library is scoped to the namespace, so this example needs no separate image resource. `cellhive dev` (Miniflare) currently lacks this binding.

## Deploy to a local CellHive stack

Run from the repository root with the CellHive CLI configured for your local cell-agent. Put `esbuild` on your PATH or set `CELLHIVE_ESBUILD` to its executable path. Start user-runtime with `CELLHIVE_IMAGES_PUBLIC_URL=http://127.0.0.1:8081` for the signed delivery and direct upload requests below. Use the same runtime address for the `base` shell variable. Requests to that address under `/_cellhive/images/ticket` must reach user-runtime.

```bash
cellhive app create images-demo
cellhive domain add images-demo images.example.test
cellhive deploy images-demo images --config examples/images/wrangler.jsonc --route images.example.test

base=http://127.0.0.1:8081
host='Host: images.example.test'
# Create a 1×1 PNG fixture. Requires Python 3.
python3 -c 'from pathlib import Path; Path("sample.png").write_bytes(bytes.fromhex("89504e470d0a1a0a0000000d4948445200000001000000010802000000907753de0000000c49444154789c63f8cfc0000003010100c9fe92ef0000000049454e44ae426082"))'
curl -fsS -H "$host" --data-binary @sample.png "$base/info"
curl -fsS -H "$host" --data-binary @sample.png "$base/transform" -o resized.webp
```

The transform returns a 256×256 WebP with a red overlay. For the text overlay, set `vars.FONT_URL` in [wrangler.jsonc](wrangler.jsonc) to a TTF, OTF or WOFF URL reachable under the Worker's outbound policy and redeploy.

## Store, read, and delete an image

The shell commands use `jq` to extract the generated image ID and delivery URL.

```bash
id=$(curl -fsS -H "$host" --data-binary @sample.png "$base/images" | jq -er .id)
curl -fsS -H "$host" "$base/images"
curl -fsS -H "$host" "$base/images/$id"
signed=$(curl -fsS -H "$host" "$base/images/$id/signed" | jq -er .url)
curl -fsS "$signed" -o hosted.png

curl -fsS -H "$host" -X DELETE "$base/images/$id"
curl -sS -o /dev/null -w '%{http_code}\n' "$signed"  # 404 while the ticket is still within its TTL
```

The `DELETE` route calls `env.IMAGES.hosted.image(id).delete()`. Your application decides when the image is no longer referenced. Deletion removes it from the hosted library and invalidates existing delivery links. CellHive's storage retention and GC policy determines when historical bytes can be reclaimed.

## Upload from a client

```bash
reservation=$(curl -fsS -H "$host" -X POST "$base/direct")
direct=$(jq -er .uploadURL <<< "$reservation")
direct_id=$(jq -er .id <<< "$reservation")
curl -fsS -F 'file=@sample.png' "$direct"
curl -fsS -H "$host" "$base/images/$direct_id"
curl -fsS -H "$host" -X DELETE "$base/images/$direct_id"
```

The example reserves a one-use upload URL with a default 30-minute TTL. Future uploads on the same namespace can clean up expired reservations.

[中文绑定说明](../../docs/bindings.md#images本地实现) · [English binding guide](../../docs/en/bindings.md#images-local-implementation)
