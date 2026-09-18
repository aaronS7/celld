const port = Number(process.env.REPORT_PORT ?? 5173);
if (!Number.isInteger(port) || port < 5000 || port > 9000) {
  throw new Error("REPORT_PORT must be an integer from 5000 to 9000");
}
const routes: Record<string, string> = {
  "/": "index.html",
  "/index.html": "index.html",
  "/implementation": "implementation.html",
  "/implementation.html": "implementation.html",
  "/styles.css": "styles.css",
  "/app.js": "app.js",
  "/evidence.json": "evidence.json",
};
const server = Bun.serve({
  hostname: "0.0.0.0",
  port,
  async fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === "/health") return Response.json({ ok: true });
    if (!["GET", "HEAD"].includes(request.method)) {
      return new Response("Method not allowed", { status: 405, headers: { Allow: "GET, HEAD" } });
    }
    const name = routes[path];
    if (!name) return new Response("Not found", { status: 404 });
    const file = Bun.file(new URL(`./public/${name}`, import.meta.url));
    if (!(await file.exists())) return new Response("Not found", { status: 404 });
    return new Response(request.method === "HEAD" ? null : file, {
      headers: {
        "Content-Type": file.type,
        "Cache-Control": "no-cache",
        "X-Content-Type-Options": "nosniff",
        "Content-Security-Policy": "default-src 'self'; style-src 'self'; script-src 'self'; img-src 'self' data:; connect-src 'self'; base-uri 'none'",
      },
    });
  },
});
console.log(`celld comparison report listening on http://0.0.0.0:${server.port}`);
