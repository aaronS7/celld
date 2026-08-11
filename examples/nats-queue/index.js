// This array only makes the local, one-worker demo observable. It is not
// durable state. Real jobs should write idempotently to their database or a
// Durable Object before returning a successful response.
const processed = [];

export default {
  async queue(batch) {
    const delayMs = Math.max(0, ...batch.messages.map((message) =>
      Number(message.body?.input?.sleepUntilAttempt || 0) >= message.attempts
        ? Number(message.body?.input?.sleepMs || 0)
        : 0));
    if (delayMs > 0) {
      console.log("delaying queue batch", `${delayMs}ms`);
      await scheduler.wait(delayMs);
    }
    for (const message of batch.messages) {
      if (Number(message.body?.input?.failUntilAttempt || 0) >= message.attempts) {
        message.retry();
        continue;
      }
      console.log("processing", message.id, message.body,
        `attempt=${message.attempts}`);
      processed.push({
        id: message.id,
        attempts: message.attempts,
        body: message.body,
      });
    }
  },

  async fetch(request, env) {
    const url = new URL(request.url);

    if (request.method === "POST" && url.pathname === "/enqueue") {
      const input = await request.json();
      const job = {
        jobId: crypto.randomUUID(),
        createdAt: new Date().toISOString(),
        input,
      };
      await env.TASKS.send(job);
      return Response.json({ queued: true, job }, { status: 202 });
    }

    if (request.method === "POST" && url.pathname === "/enqueue-batch") {
      const inputs = await request.json();
      if (!Array.isArray(inputs))
        return new Response("Expected a JSON array", { status: 400 });
      await env.TASKS.sendBatch(inputs.map((input) => ({
        body: { jobId: crypto.randomUUID(), input },
      })));
      return Response.json({ queued: inputs.length }, { status: 202 });
    }

    if (request.method === "POST" && url.pathname === "/enqueue-idempotent") {
      const { idempotencyKey, input } = await request.json();
      const job = { jobId: `idempotent:${idempotencyKey}`, input };
      try {
        await env.TASKS.send(job, { idempotencyKey });
      } catch (error) {
        if (error instanceof QueueError) {
          return Response.json({
            accepted: false,
            name: error.name,
            code: error.code,
            retryable: error.retryable,
            message: error.message,
          }, { status: 503 });
        }
        if (!(error instanceof TypeError)) throw error;
        return Response.json({ name: error.name, message: error.message },
          { status: 400 });
      }
      return Response.json({ accepted: true, job }, { status: 202 });
    }

    if (request.method === "POST" &&
        url.pathname === "/enqueue-idempotent-batch") {
      const inputs = await request.json();
      if (!Array.isArray(inputs))
        return new Response("Expected a JSON array", { status: 400 });
      try {
        await env.TASKS.sendBatch(inputs.map((entry, index) => ({
          body: {
            jobId: `idempotent-batch:${entry.idempotencyKey ?? index}`,
            input: entry.input,
          },
          ...(entry.idempotencyKey === undefined ? {} : {
            idempotencyKey: entry.idempotencyKey,
          }),
        })));
      } catch (error) {
        if (!(error instanceof TypeError)) throw error;
        return Response.json({ name: error.name, message: error.message },
          { status: 400 });
      }
      return Response.json({ accepted: inputs.length }, { status: 202 });
    }

    // A producer-only queue used by the hardening demo to prove that a full
    // backlog rejects new work without deleting old work or affecting TASKS.
    if (request.method === "POST" && url.pathname === "/enqueue-backlog") {
      try {
        await env.BACKLOG.send(await request.json());
        return Response.json({ queued: true }, { status: 202 });
      } catch (error) {
        if (error instanceof QueueError) {
          return Response.json({
            name: error.name,
            code: error.code,
            retryable: error.retryable,
            message: error.message,
          }, { status: 503 });
        }
        throw error;
      }
    }

    // A consumer-backed TTL queue used to prove that expiry creates a durable
    // DLQ terminal record instead of relying on silent broker max-age deletion.
    if (request.method === "POST" && url.pathname === "/enqueue-expiring") {
      const input = await request.json();
      await env.EXPIRING.send({
        jobId: crypto.randomUUID(),
        createdAt: new Date().toISOString(),
        input,
      });
      return Response.json({ queued: true }, { status: 202 });
    }

    if (request.method === "GET" && url.pathname === "/processed")
      return Response.json(processed);

    return Response.json({
      usage: {
        enqueue: "POST /enqueue with a JSON body",
        enqueueBatch: "POST /enqueue-batch with a JSON array",
        enqueueIdempotent:
          "POST /enqueue-idempotent with idempotencyKey and input",
        enqueueIdempotentBatch:
          "POST /enqueue-idempotent-batch with idempotencyKey and input entries",
        enqueueBacklog: "POST /enqueue-backlog with a JSON body",
        enqueueExpiring: "POST /enqueue-expiring with a JSON body",
        localDemoResults: "GET /processed",
      },
    });
  },
};
