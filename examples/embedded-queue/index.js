const RESULTS_NAME = "embedded-queue-results";

function results(env) {
  return env.RESULTS.getByName(RESULTS_NAME);
}

export class EmbeddedQueueResults {
  constructor(ctx) {
    this.ctx = ctx;
    const sql = ctx.storage.sql;
    sql.exec(`CREATE TABLE IF NOT EXISTS observed (
      sequence INTEGER PRIMARY KEY AUTOINCREMENT,
      effect_key TEXT NOT NULL,
      attempts INTEGER NOT NULL,
      message_id TEXT NOT NULL
    )`);
    sql.exec(`CREATE TABLE IF NOT EXISTS effects (
      effect_key TEXT PRIMARY KEY,
      attempts INTEGER NOT NULL,
      body_json TEXT NOT NULL
    )`);
    sql.exec(`CREATE TABLE IF NOT EXISTS allowed (
      effect_key TEXT PRIMARY KEY
    )`);
  }

  async fetch(request) {
    const url = new URL(request.url);
    if (request.method === "POST" && url.pathname === "/observe") {
      const input = await request.json();
      this.ctx.storage.sql.exec(`INSERT INTO observed
        (effect_key, attempts, message_id) VALUES (?, ?, ?)`,
      input.effectKey, input.attempts, input.id);
      const allowed = this.ctx.storage.sql.exec(`SELECT 1 AS found FROM allowed
        WHERE effect_key = ?`, input.effectKey).toArray()[0] != null;
      return Response.json({ allowed });
    }
    if (request.method === "POST" && url.pathname === "/complete") {
      const input = await request.json();
      this.ctx.storage.sql.exec(`INSERT OR IGNORE INTO effects
        (effect_key, attempts, body_json) VALUES (?, ?, ?)`,
      input.effectKey, input.attempts, JSON.stringify(input.body));
      return Response.json({ completed: true });
    }
    if (request.method === "POST" && url.pathname === "/allow") {
      const { effectKey } = await request.json();
      this.ctx.storage.sql.exec(`INSERT OR IGNORE INTO allowed(effect_key) VALUES (?)`, effectKey);
      return Response.json({ allowed: true });
    }
    if (request.method === "GET" && url.pathname === "/results") {
      const observed = this.ctx.storage.sql.exec(`SELECT effect_key, attempts, message_id
        FROM observed ORDER BY sequence`).toArray().map((row) => ({
        effectKey: row.effect_key,
        attempts: Number(row.attempts),
        id: row.message_id,
      }));
      const effects = Object.fromEntries(this.ctx.storage.sql.exec(`SELECT effect_key,
        attempts, body_json FROM effects`).toArray().map((row) => [row.effect_key, {
        attempts: Number(row.attempts),
        body: JSON.parse(row.body_json),
      }]));
      return Response.json({ observed, effects });
    }
    return Response.json({ error: "not found" }, { status: 404 });
  }
}

function queueError(error) {
  if (!(error instanceof QueueError)) throw error;
  return Response.json({
    code: error.code,
    retryable: error.retryable,
    message: error.message,
  }, { status: 503 });
}

async function send(binding, input) {
  try {
    await binding.send(input.body, input.key == null
      ? undefined : { idempotencyKey: input.key });
    return Response.json({ queued: true }, { status: 202 });
  } catch (error) {
    return queueError(error);
  }
}

export default {
  async queue(batch, env) {
    for (const message of batch.messages) {
      const body = message.body || {};
      const effectKey = String(body.effectKey || message.id);
      const observation = await results(env).fetch("https://results.celld.invalid/observe", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ effectKey, attempts: message.attempts, id: message.id }),
      }).then((response) => response.json());
      const delay = Number(body.delayMs || 0);
      if (delay > 0 && Number(body.delayUntilAttempt || Infinity) >= message.attempts)
        await scheduler.wait(delay);
      if ((body.poison && !observation.allowed) ||
          Number(body.failUntilAttempt || 0) >= message.attempts) {
        message.retry();
        continue;
      }
      await results(env).fetch("https://results.celld.invalid/complete", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ effectKey, attempts: message.attempts, body }),
      });
      if (Number(body.delayAfterEffectMs || 0) > 0 &&
          Number(body.delayAfterEffectUntilAttempt || Infinity) >= message.attempts)
        await scheduler.wait(Number(body.delayAfterEffectMs));
    }
  },

  async fetch(request, env) {
    const url = new URL(request.url);

    if (request.method === "POST" && url.pathname === "/send")
      return send(env.TASKS, await request.json());
    if (request.method === "POST" && url.pathname === "/send-backlog")
      return send(env.BACKLOG, await request.json());
    if (request.method === "POST" && url.pathname === "/send-tiny")
      return send(env.TINY, await request.json());
    if (request.method === "POST" && url.pathname === "/send-batch") {
      const messages = await request.json();
      try {
        await env.TASKS.sendBatch(messages.map((message) => ({
          body: message.body,
          idempotencyKey: message.key,
        })));
        return Response.json({ queued: messages.length }, { status: 202 });
      } catch (error) {
        return queueError(error);
      }
    }
    if (request.method === "POST" && url.pathname.startsWith("/allow/")) {
      return results(env).fetch("https://results.celld.invalid/allow", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ effectKey: decodeURIComponent(url.pathname.slice(7)) }),
      });
    }
    if (url.pathname.startsWith("/control/")) {
      const action = url.pathname.slice("/control/".length);
      const queue = url.searchParams.get("queue") || "tasks";
      return env.EMBEDDED_CONTROL.fetch(
        `https://embedded-queue.celld.invalid/${action}?queue=${encodeURIComponent(queue)}`,
        {
          method: request.method,
          headers: { "content-type": "application/json" },
          body: request.method === "POST" ? await request.text() : undefined,
        },
      );
    }
    if (request.method === "GET" && url.pathname === "/results")
      return results(env).fetch("https://results.celld.invalid/results");
    return Response.json({ ok: true });
  },
};
