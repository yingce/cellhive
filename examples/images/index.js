// One-pixel PNG used as the mark in the top-left corner of the output.
const mark = Uint8Array.fromHex(
  "89504e470d0a1a0a0000000d4948445200000001000000010802000000907753de0000000c49444154789c63f8cfc0000003010100c9fe92ef0000000049454e44ae426082",
);

export default {
  async fetch(request, { IMAGES, FONT_URL }) {
    const { pathname } = new URL(request.url);
    const method = request.method;
    if (method === "POST" && ["/info", "/transform", "/images"].includes(pathname)) {
      if (!request.body) return new Response("Send an image in the request body", { status: 400 });
      if (pathname === "/info") return Response.json(await IMAGES.info(request.body));
      if (pathname === "/images") {
        const image = await IMAGES.hosted.upload(request.body, { requireSignedURLs: true });
        return Response.json(image, { status: 201 });
      }
      const image = IMAGES.input(request.body)
        .transform({ width: 256, height: 256, fit: "cover" })
        .draw(IMAGES.input(new Blob([mark]).stream()).transform({ width: 16, height: 16, fit: "squeeze" }),
          { left: 8, top: 8, opacity: 0.75 });
      if (FONT_URL) {
        image.draw(IMAGES.text("CellHive", { font: { url: FONT_URL }, size: 20, color: "white" }),
          { left: 8, bottom: 8 });
      }
      return (await image.output({ format: "image/webp", quality: 85 })).response();
    }
    if (pathname === "/images" && method === "GET") {
      return Response.json(await IMAGES.hosted.list({ limit: 10 }));
    }
    if (pathname === "/direct" && method === "POST") {
      return Response.json(await IMAGES.hosted.createDirectUpload({ requireSignedURLs: true }));
    }
    const match = /^\/images\/([a-f0-9-]+)(?:\/(signed))?$/.exec(pathname);
    if (match) {
      const image = IMAGES.hosted.image(match[1]);
      if (match[2] && method === "GET") {
        if (!await image.details()) return new Response(null, { status: 404 });
        return Response.json({ url: await image.signedUrl({ variant: "public", expiresIn: 300 }) });
      }
      if (!match[2] && method === "GET") {
        const details = await image.details();
        return Response.json(details, { status: details ? 200 : 404 });
      }
      if (!match[2] && method === "DELETE") {
        const deleted = await image.delete();
        return Response.json({ deleted }, { status: deleted ? 200 : 404 });
      }
    }
    return new Response(null, { status: 404 });
  },
};
