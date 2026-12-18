// Looks like Enterprise (serves connection.json) but has no client library.
Bun.serve({
  hostname: "127.0.0.1",
  port: Number(process.argv[2] ?? 10098),
  fetch: (req) =>
    new URL(req.url).pathname === "/iris/connection.json"
      ? new Response("{}")
      : new Response("nope", { status: 404 }),
});
