const observations = new Map();

function record(batch, message) {
  let value = observations.get(message.body.key);
  if (!value) {
    value = { attempts: [], observedAt: [], shapes: [] };
    observations.set(message.body.key, value);
  }
  value.attempts.push(message.attempts);
  value.observedAt.push(Date.now());
  value.shapes.push({
    queue: batch.queue,
    timestampIsDate: message.timestamp instanceof Date,
    batchFrozen: Object.isFrozen(batch),
    messagesFrozen: Object.isFrozen(batch.messages),
    messageFrozen: Object.isFrozen(message),
  });
  return value;
}

export default {
  queue(batch, _env, ctx) {
    for (const message of batch.messages) {
      if (message.body?.mode === "sync-throw" && message.attempts === 1) {
        record(batch, message);
        throw new Error("intentional synchronous handler throw");
      }
    }
    return (async () => {
      let throwAfterDecisions = false;
      for (const message of batch.messages) {
        const body = message.body || {};
        const value = record(batch, message);
        switch (body.mode) {
        case "explicit-ack-then-throw":
          message.ack();
          throwAfterDecisions = true;
          break;
        case "explicit-retry-then-throw":
          if (message.attempts === 1) {
            message.retry();
            throwAfterDecisions = true;
          }
          break;
        case "delayed-retry":
          if (message.attempts === 1) message.retry({ delaySeconds: 1 });
          break;
        case "wait-until-rejection":
          if (message.attempts === 1)
            ctx.waitUntil(Promise.reject(new Error("intentional waitUntil rejection")));
          break;
        case "ack-before-wait-until-rejection":
          message.ack();
          if (message.attempts === 1)
            ctx.waitUntil(Promise.reject(new Error("ignored after explicit ACK")));
          break;
        case "precedence":
          if (message.attempts === 1) {
            message.retry();
            batch.ackAll();
          } else {
            message.ack();
            batch.retryAll();
          }
          break;
        case "invalid-delay":
          try {
            message.retry({ delaySeconds: 0 });
          } catch (error) {
            value.validationError = error.name;
          }
          message.ack();
          break;
        case "mixed-ack":
          message.ack();
          break;
        case "mixed-retry":
          if (message.attempts === 1) message.retry();
          break;
        case "mixed-throw":
          if (message.attempts === 1) throwAfterDecisions = true;
          break;
        }
      }
      if (throwAfterDecisions) throw new Error("intentional handler failure");
    })();
  },

  async fetch(request, env) {
    const url = new URL(request.url);
    if (request.method === "POST" && url.pathname === "/send") {
      const body = await request.json();
      await env.TASKS.send(body);
      return Response.json({ queued: body.key }, { status: 202 });
    }
    if (request.method === "POST" && url.pathname === "/send-batch") {
      const bodies = await request.json();
      await env.TASKS.sendBatch(bodies.map((body) => ({ body })));
      return Response.json({ queued: bodies.length }, { status: 202 });
    }
    if (request.method === "GET" && url.pathname === "/status")
      return Response.json(Object.fromEntries(observations));
    return Response.json({ nativeQueueCompatibility: true });
  },
};
