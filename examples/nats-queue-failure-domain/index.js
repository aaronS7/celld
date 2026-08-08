export default {
  async queue(batch) {
    for (const message of batch.messages) {
      const body = message.body;
      if (!body?.id || !body?.oracleUrl)
        throw new Error("invalid test message");
      if (Number(body.beforeEffectMs) > 0)
        await scheduler.wait(Math.min(Number(body.beforeEffectMs), 20_000));
      const effect = await fetch(`${body.oracleUrl}/effect`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ id: body.id, attempts: message.attempts }),
      });
      if (!effect.ok) throw new Error(`oracle returned HTTP ${effect.status}`);
      if (Number(body.afterEffectMs) > 0)
        await scheduler.wait(Math.min(Number(body.afterEffectMs), 20_000));
      if (Number(body.failUntilAttempt) >= message.attempts)
        throw new Error("injected handler failure");
    }
  },

  async fetch(request, env) {
    const url = new URL(request.url);

    if (request.method === "POST" && url.pathname === "/enqueue") {
      const body = await request.json();
      if (!body?.id || !body?.oracleUrl)
        return Response.json({ error: "id and oracleUrl are required" }, { status: 400 });
      try {
        const queue = body.queue === "backlog" ? env.BACKLOG : env.TASKS;
        await queue.send(body, { idempotencyKey: body.id });
        return Response.json({ id: body.id, acknowledged: true }, { status: 202 });
      } catch (error) {
        if (!(error instanceof QueueError)) throw error;
        return Response.json({
          id: body.id,
          acknowledged: false,
          ambiguous: error.code === "QUEUE_TIMEOUT",
          code: error.code,
          retryable: error.retryable,
        }, { status: 503 });
      }
    }

    if (request.method === "GET" && url.pathname === "/")
      return Response.json({ test: "celld queue failure-domain workload" });
    return Response.json({ error: "not found" }, { status: 404 });
  },
};
