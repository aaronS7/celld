const DEDUPE_MS = 10 * 60 * 1000;

class QueueFailure extends Error {
  constructor(code, message, retryable = true) {
    super(message);
    this.code = code;
    this.retryable = retryable;
  }
}

function json(value, status = 200) {
  return Response.json(value, { status });
}

function configuration(env) {
  return JSON.parse(env.CELLD_EMBEDDED_CONFIG);
}

function leaseMs(env) {
  return Number(configuration(env).leaseMs);
}

function queuePolicy(env, queue) {
  const policy = configuration(env).queues[queue];
  if (!policy) throw new QueueFailure("QUEUE_CONFIGURATION", `unknown queue ${queue}`, false);
  return policy;
}

function quota(total, shard, shards) {
  const base = Math.floor(total / shards);
  return base + (shard < total % shards ? 1 : 0);
}

function shardLimits(policy, shard) {
  const bytes = quota(policy.maxBytes, shard, policy.shards);
  const messages = quota(policy.maxMessages, shard, policy.shards);
  return {
    primaryBytes: Math.floor(bytes / 2),
    dlqBytes: bytes - Math.floor(bytes / 2),
    primaryMessages: Math.floor(messages / 2),
    dlqMessages: messages - Math.floor(messages / 2),
  };
}

function shardFor(key, count) {
  let hash = 2166136261;
  for (const byte of new TextEncoder().encode(key)) {
    hash ^= byte;
    hash = Math.imul(hash, 16777619);
  }
  return (hash >>> 0) % count;
}

function shardName(env, queue, shard) {
  return `${configuration(env).namespace}/${queue}#${shard}`;
}

function configurationName(env, queue) {
  return `${configuration(env).namespace}/${queue}#configuration`;
}

function failureResponse(error) {
  if (error instanceof QueueFailure) {
    const status = error.code === "QUEUE_FULL" ? 507 : 503;
    return json({ code: error.code, message: error.message, retryable: error.retryable }, status);
  }
  return json({ code: "QUEUE_UNAVAILABLE", message: String(error), retryable: true }, 503);
}

async function shardRequest(env, queue, shard, path, input) {
  const target = env.SHARDS.getByName(shardName(env, queue, shard));
  const request = input === undefined
    ? `https://embedded-queue.celld.invalid${path}?queue=${encodeURIComponent(queue)}&shard=${shard}`
    : new Request(`https://embedded-queue.celld.invalid${path}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ ...input, queue, shard }),
    });
  const response = await target.fetch(request);
  return { shard, ok: response.ok, status: response.status, value: await response.json() };
}

function shardResults(queue, results) {
  const failed = results.find((result) => !result.ok);
  if (!failed) return json({ queue, results: results.map((result) => result.value) });
  return json({
    queue,
    shard: failed.shard,
    code: failed.value.code || "QUEUE_UNAVAILABLE",
    message: failed.value.message || `queue ${queue} shard operation failed`,
    retryable: failed.value.retryable !== false,
    results: results.map((result) => result.value),
  }, failed.status >= 400 ? failed.status : 503);
}

export default {
  async fetch(request, env) {
    try {
      const url = new URL(request.url);
      if (request.method === "GET" && url.pathname === "/health") {
        const config = configuration(env);
        return json({ ok: true, schemaVersion: config.schemaVersion });
      }
      if (request.method === "POST" && url.pathname === "/validate") {
        const config = configuration(env);
        const results = [];
        for (const [queue, policy] of Object.entries(config.queues)) {
          const response = await env.SHARDS.getByName(configurationName(env, queue)).fetch(
            new Request("https://embedded-queue.celld.invalid/configure", {
              method: "POST",
              headers: { "content-type": "application/json" },
              body: JSON.stringify({
                namespace: config.namespace,
                queue,
                shards: policy.shards,
                schemaVersion: config.schemaVersion,
              }),
            }),
          );
          const result = await response.json();
          if (!response.ok)
            throw new QueueFailure(result.code, result.message, result.retryable);
          results.push(result);
        }
        return json({ validated: results.length, queues: results });
      }
      if (request.method === "GET" && url.pathname === "/snapshot") {
        const config = configuration(env);
        const queues = [];
        for (const [queue, policy] of Object.entries(config.queues)) {
          const results = await Promise.all(Array.from({ length: policy.shards }, (_, shard) =>
            shardRequest(env, queue, shard, "/status")));
          const failed = results.find((result) => !result.ok);
          if (failed)
            throw new QueueFailure(failed.value.code || "QUEUE_UNAVAILABLE",
              failed.value.message || `queue ${queue} status failed`,
              failed.value.retryable !== false);
          queues.push({ queue, shards: results.map((result) => result.value) });
        }
        return json({ queues });
      }
      const queue = url.searchParams.get("queue");
      if (!queue) throw new QueueFailure("QUEUE_CONFIGURATION", "queue is required", false);
      const policy = queuePolicy(env, queue);
      if (request.method === "POST" && url.pathname === "/enqueue") {
        const input = await request.json();
        const groups = new Map();
        for (const message of input.messages || []) {
          const shard = shardFor(message.id, policy.shards);
          if (!groups.has(shard)) groups.set(shard, []);
          groups.get(shard).push(message);
        }
        let accepted = 0;
        let deduplicated = 0;
        for (const [shard, messages] of groups) {
          const response = await env.SHARDS.getByName(shardName(env, queue, shard)).fetch(
            new Request("https://embedded-queue.celld.invalid/enqueue", {
              method: "POST",
              headers: { "content-type": "application/json" },
              body: JSON.stringify({ queue, shard, messages }),
            }),
          );
          const result = await response.json();
          if (!response.ok)
            throw new QueueFailure(result.code, result.message, result.retryable);
          accepted += Number(result.accepted);
          deduplicated += Number(result.deduplicated);
        }
        return json({ accepted, deduplicated });
      }
      if (request.method === "GET" && url.pathname === "/status") {
        const results = await Promise.all(Array.from({ length: policy.shards }, (_, shard) =>
          shardRequest(env, queue, shard, "/status")));
        const failed = results.find((result) => !result.ok);
        if (failed) return shardResults(queue, results);
        return json({ queue, shards: results.map((result) => result.value) });
      }
      if (request.method === "POST" && ["/pause", "/resume", "/redrive"].includes(url.pathname)) {
        const input = await request.json().catch(() => ({}));
        const results = await Promise.all(Array.from({ length: policy.shards }, (_, shard) =>
          shardRequest(env, queue, shard, url.pathname, input)));
        return shardResults(queue, results);
      }
      return json({ error: "not found" }, 404);
    } catch (error) {
      return failureResponse(error);
    }
  },
};

export class CelldEmbeddedQueueShard {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
    const sql = ctx.storage.sql;
    sql.exec(`CREATE TABLE IF NOT EXISTS queue_meta (
      singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
      namespace TEXT NOT NULL,
      queue TEXT NOT NULL,
      shard INTEGER NOT NULL,
      shard_count INTEGER NOT NULL,
      message_count INTEGER NOT NULL DEFAULT 0,
      message_bytes INTEGER NOT NULL DEFAULT 0,
      dlq_count INTEGER NOT NULL DEFAULT 0,
      dlq_bytes INTEGER NOT NULL DEFAULT 0,
      paused_ingress INTEGER NOT NULL DEFAULT 0,
      paused_delivery INTEGER NOT NULL DEFAULT 0,
      last_error TEXT
    )`);
    sql.exec(`CREATE TABLE IF NOT EXISTS queue_messages (
      sequence INTEGER PRIMARY KEY AUTOINCREMENT,
      message_id TEXT NOT NULL UNIQUE,
      payload_json TEXT NOT NULL,
      payload_bytes INTEGER NOT NULL,
      enqueued_ms INTEGER NOT NULL,
      available_ms INTEGER NOT NULL,
      expires_ms INTEGER,
      attempts INTEGER NOT NULL DEFAULT 0,
      state TEXT NOT NULL,
      lease_generation INTEGER NOT NULL DEFAULT 0,
      lease_expires_ms INTEGER
    )`);
    sql.exec(`CREATE INDEX IF NOT EXISTS queue_messages_ready
      ON queue_messages(state, available_ms, sequence)`);
    sql.exec(`CREATE INDEX IF NOT EXISTS queue_messages_leased
      ON queue_messages(state, lease_expires_ms)`);
    sql.exec(`CREATE TABLE IF NOT EXISTS queue_dlq (
      message_id TEXT PRIMARY KEY,
      source_sequence INTEGER NOT NULL,
      payload_json TEXT NOT NULL,
      payload_bytes INTEGER NOT NULL,
      enqueued_ms INTEGER NOT NULL,
      attempts INTEGER NOT NULL,
      failed_ms INTEGER NOT NULL,
      failure_kind TEXT NOT NULL,
      failure_status INTEGER,
      failure_detail TEXT NOT NULL
    )`);
    sql.exec(`CREATE TABLE IF NOT EXISTS queue_dedupe (
      message_id TEXT PRIMARY KEY,
      expires_ms INTEGER NOT NULL
    )`);
    sql.exec(`CREATE INDEX IF NOT EXISTS queue_dedupe_expiry
      ON queue_dedupe(expires_ms)`);
    sql.exec(`CREATE TABLE IF NOT EXISTS queue_configuration (
      singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
      namespace TEXT NOT NULL,
      queue TEXT NOT NULL,
      shard_count INTEGER NOT NULL,
      schema_version INTEGER NOT NULL
    )`);
  }

  async fetch(request) {
    try {
      const url = new URL(request.url);
      if (request.method === "POST" && url.pathname === "/configure")
        return await this.configure(await request.json());
      if (request.method === "POST" && url.pathname === "/enqueue")
        return await this.enqueue(await request.json());
      if (request.method === "GET" && url.pathname === "/status")
        return await this.status(url.searchParams.get("queue"),
          Number(url.searchParams.get("shard")));
      if (request.method === "POST" && url.pathname === "/pause")
        return await this.pause(await request.json());
      if (request.method === "POST" && url.pathname === "/resume")
        return await this.resume(await request.json());
      if (request.method === "POST" && url.pathname === "/redrive")
        return await this.redrive(await request.json());
      return json({ error: "not found" }, 404);
    } catch (error) {
      return failureResponse(error);
    }
  }

  meta(sql = this.ctx.storage.sql) {
    return sql.exec(`SELECT * FROM queue_meta WHERE singleton = 1`).toArray()[0];
  }

  async configure(input) {
    const result = await this.ctx.storage.transaction(async (txn) => {
      txn.sql.exec(`INSERT OR IGNORE INTO queue_configuration
        (singleton, namespace, queue, shard_count, schema_version)
        VALUES (1, ?, ?, ?, ?)`, input.namespace, input.queue,
      input.shards, input.schemaVersion);
      const current = txn.sql.exec(`SELECT * FROM queue_configuration
        WHERE singleton = 1`).one();
      if (current.namespace !== input.namespace || current.queue !== input.queue ||
          Number(current.shard_count) !== Number(input.shards) ||
          Number(current.schema_version) !== Number(input.schemaVersion))
        return { failure: ["QUEUE_CONFIGURATION",
          `queue ${input.queue} requires an explicit shard migration`, false] };
      return { queue: input.queue, shards: Number(current.shard_count) };
    });
    if (result.failure) throw new QueueFailure(...result.failure);
    return json(result);
  }

  policy(queue) {
    return queuePolicy(this.env, queue);
  }

  validateMeta(sql, queue, shard, policy) {
    const namespace = configuration(this.env).namespace;
    sql.exec(`INSERT OR IGNORE INTO queue_meta
      (singleton, namespace, queue, shard, shard_count)
      VALUES (1, ?, ?, ?, ?)`, namespace, queue, shard, policy.shards);
    const meta = this.meta(sql);
    if (meta.namespace !== namespace || meta.queue !== queue ||
        Number(meta.shard) !== Number(shard) ||
        Number(meta.shard_count) !== Number(policy.shards))
      throw new QueueFailure("QUEUE_CONFIGURATION", "queue shard identity changed", false);
    return meta;
  }

  async enqueue(input) {
    const policy = this.policy(input.queue);
    const limits = shardLimits(policy, Number(input.shard));
    const now = Date.now();
    const encoded = (input.messages || []).map((message) => {
      const payload = JSON.stringify(message.body);
      return {
        id: message.id,
        payload,
        bytes: new TextEncoder().encode(payload).byteLength,
      };
    });
    const result = await this.ctx.storage.transaction(async (txn) => {
      txn.sql.exec(`DELETE FROM queue_dedupe WHERE expires_ms <= ?`, now);
      const meta = this.validateMeta(txn.sql, input.queue, input.shard, policy);
      if (Number(meta.paused_ingress))
        return { failure: ["QUEUE_PAUSED", `queue ${input.queue} ingress is paused`, true] };
      if (meta.last_error === "DLQ_FULL")
        return { failure: ["QUEUE_FULL", `queue ${input.queue} DLQ reserve is full`, true] };
      const fresh = [];
      const freshIds = new Set();
      for (const message of encoded) {
        if (freshIds.has(message.id)) continue;
        const exists = txn.sql.exec(`SELECT 1 AS found FROM queue_messages
          WHERE message_id = ? UNION ALL SELECT 1 FROM queue_dlq WHERE message_id = ?
          UNION ALL SELECT 1 FROM queue_dedupe WHERE message_id = ? LIMIT 1`,
        message.id, message.id, message.id).toArray()[0];
        if (!exists) {
          fresh.push(message);
          freshIds.add(message.id);
        }
      }
      const bytes = fresh.reduce((total, message) => total + message.bytes, 0);
      if (Number(meta.message_count) + fresh.length > limits.primaryMessages ||
          Number(meta.message_bytes) + bytes > limits.primaryBytes)
        return { failure: ["QUEUE_FULL", `queue ${input.queue} shard is full`, true] };
      const expires = policy.maxAgeMs == null ? null : now + policy.maxAgeMs;
      for (const message of fresh) {
        txn.sql.exec(`INSERT INTO queue_messages
          (message_id, payload_json, payload_bytes, enqueued_ms, available_ms,
           expires_ms, state) VALUES (?, ?, ?, ?, ?, ?, 'ready')`,
        message.id, message.payload, message.bytes, now, now, expires);
      }
      if (fresh.length) {
        txn.sql.exec(`UPDATE queue_meta SET message_count = message_count + ?,
          message_bytes = message_bytes + ? WHERE singleton = 1`, fresh.length, bytes);
        let due = expires;
        if (policy.consumer && !Number(meta.paused_delivery)) {
          const ready = txn.sql.exec(`SELECT COUNT(*) AS count,
            MIN(enqueued_ms) AS oldest FROM queue_messages
            WHERE state = 'ready' AND available_ms <= ?`, now).one();
          due = Number(ready.count) >= policy.consumer.maxBatchSize
            ? now
            : Number(ready.oldest) + policy.consumer.maxBatchTimeoutMs;
        }
        if (due != null) {
          const current = await txn.getAlarm();
          if (current == null || Number(current) > due) await txn.setAlarm(due);
        }
      }
      return { accepted: fresh.length, deduplicated: encoded.length - fresh.length };
    });
    if (result.failure) throw new QueueFailure(...result.failure);
    return json(result);
  }

  async alarm() {
    const now = Date.now();
    const lease = leaseMs(this.env);
    const claimed = await this.ctx.storage.transaction(async (txn) => {
      txn.sql.exec(`DELETE FROM queue_dedupe WHERE expires_ms <= ?`, now);
      const meta = this.meta(txn.sql);
      if (!meta) return [];
      const policy = this.policy(meta.queue);
      const expired = txn.sql.exec(`SELECT COUNT(*) AS count,
        COALESCE(SUM(payload_bytes), 0) AS bytes FROM queue_messages
        WHERE expires_ms IS NOT NULL AND expires_ms <= ?`, now).one();
      if (Number(expired.count)) {
        txn.sql.exec(`DELETE FROM queue_messages
          WHERE expires_ms IS NOT NULL AND expires_ms <= ?`, now);
        txn.sql.exec(`UPDATE queue_meta SET message_count = message_count - ?,
          message_bytes = message_bytes - ? WHERE singleton = 1`,
        expired.count, expired.bytes);
      }
      txn.sql.exec(`UPDATE queue_messages SET state = 'ready', available_ms = ?,
        lease_expires_ms = NULL WHERE state = 'leased' AND lease_expires_ms <= ?`, now, now);
      if (!policy.consumer || Number(meta.paused_delivery)) return [];
      const rows = txn.sql.exec(`SELECT sequence, message_id, payload_json,
        enqueued_ms, attempts, lease_generation FROM queue_messages
        WHERE state = 'ready' AND available_ms <= ? ORDER BY sequence LIMIT ?`,
      now, policy.consumer.maxBatchSize).toArray();
      for (const row of rows) {
        row.attempts = Number(row.attempts) + 1;
        row.lease_generation = Number(row.lease_generation) + 1;
        txn.sql.exec(`UPDATE queue_messages SET state = 'leased', attempts = ?,
          lease_generation = ?, lease_expires_ms = ?
          WHERE sequence = ? AND state = 'ready'`,
        row.attempts, row.lease_generation, now + lease, row.sequence);
      }
      if (rows.length) await txn.setAlarm(now + lease);
      return rows;
    });
    if (!claimed.length) {
      await this.scheduleNext();
      return;
    }
    await this.ctx.storage.sync();
    const meta = this.meta();
    const policy = this.policy(meta.queue);
    const outcome = await this.dispatch(meta.queue, policy.consumer, claimed);
    if (!outcome.transportFailure)
      await this.settle(meta.queue, Number(meta.shard), policy, claimed, outcome);
    await this.scheduleNext();
  }

  async dispatch(queue, consumer, rows) {
    const lease = leaseMs(this.env);
    const messages = rows.map((row) => ({
      id: row.message_id,
      timestamp: Number(row.enqueued_ms),
      attempts: Number(row.attempts),
      body: JSON.parse(row.payload_json),
    }));
    const delivery = this.env[consumer.binding].dispatch({ queue, messages }).then(
      (outcome) => ({ done: true, outcome }),
      (error) => ({ done: true, error }),
    );
    while (true) {
      let timer;
      const renewal = new Promise((resolve) => {
        timer = setTimeout(() => resolve({ done: false }), Math.floor(lease / 3));
      });
      const result = await Promise.race([
        delivery,
        renewal,
      ]);
      if (result.done) {
        clearTimeout(timer);
        if (result.error)
          return { transportFailure: true, detail: String(result.error) };
        if (!this.validOutcome(messages, result.outcome))
          return { transportFailure: true, detail: "invalid native queue result" };
        return result.outcome;
      }
      if (!await this.renew(rows))
        return { transportFailure: true, detail: "queue lease was fenced" };
    }
  }

  validOutcome(messages, outcome) {
    if (!outcome || typeof outcome.ok !== "boolean" ||
        !Array.isArray(outcome.explicitAcks) ||
        !Array.isArray(outcome.explicitRetries)) return false;
    const ids = new Set(messages.map((message) => message.id));
    const decisions = new Set();
    for (const id of outcome.explicitAcks) {
      if (!ids.has(id) || decisions.has(id)) return false;
      decisions.add(id);
    }
    for (const retry of outcome.explicitRetries) {
      if (!retry || !ids.has(retry.id) || decisions.has(retry.id)) return false;
      if (retry.delaySeconds !== undefined &&
          (!Number.isInteger(retry.delaySeconds) || retry.delaySeconds < 1 ||
           retry.delaySeconds > 86400)) return false;
      decisions.add(retry.id);
    }
    return decisions.size <= messages.length;
  }

  async renew(rows) {
    const expires = Date.now() + leaseMs(this.env);
    return this.ctx.storage.transaction(async (txn) => {
      let renewed = 0;
      for (const row of rows) {
        const update = txn.sql.exec(`UPDATE queue_messages SET lease_expires_ms = ?
          WHERE sequence = ? AND state = 'leased' AND lease_generation = ?`,
        expires, row.sequence, row.lease_generation);
        renewed += update.rowsWritten;
      }
      if (renewed === rows.length) await txn.setAlarm(expires);
      return renewed === rows.length;
    });
  }

  async settle(queue, shard, policy, rows, outcome) {
    const now = Date.now();
    const limits = shardLimits(policy, shard);
    const acknowledgements = new Set(outcome.explicitAcks);
    const retries = new Map(outcome.explicitRetries.map(
      (retry) => [retry.id, retry.delaySeconds]));
    await this.ctx.storage.transaction(async (txn) => {
      const meta = this.meta(txn.sql);
      for (const claimed of rows) {
        const row = txn.sql.exec(`SELECT * FROM queue_messages WHERE sequence = ?
          AND state = 'leased' AND lease_generation = ?`,
        claimed.sequence, claimed.lease_generation).toArray()[0];
        if (!row) continue;
        const explicitlyAcknowledged = acknowledgements.has(row.message_id);
        const explicitlyRetried = retries.has(row.message_id);
        const acknowledged = explicitlyAcknowledged ||
          (!explicitlyRetried && outcome.ok);
        if (acknowledged) {
          txn.sql.exec(`INSERT OR REPLACE INTO queue_dedupe(message_id, expires_ms)
            VALUES (?, ?)`, row.message_id, now + DEDUPE_MS);
          txn.sql.exec(`DELETE FROM queue_messages WHERE sequence = ?`, row.sequence);
          txn.sql.exec(`UPDATE queue_meta SET message_count = message_count - 1,
            message_bytes = message_bytes - ? WHERE singleton = 1`, row.payload_bytes);
        } else if (Number(row.attempts) > policy.consumer.maxRetries) {
          if (Number(meta.dlq_count) + 1 > limits.dlqMessages ||
              Number(meta.dlq_bytes) + Number(row.payload_bytes) > limits.dlqBytes) {
            txn.sql.exec(`UPDATE queue_meta SET last_error = 'DLQ_FULL' WHERE singleton = 1`);
            txn.sql.exec(`UPDATE queue_messages SET state = 'ready', available_ms = ?,
              lease_expires_ms = NULL WHERE sequence = ?`, now + 30_000, row.sequence);
            continue;
          }
          txn.sql.exec(`INSERT INTO queue_dlq
            (message_id, source_sequence, payload_json, payload_bytes, enqueued_ms,
             attempts, failed_ms, failure_kind, failure_status, failure_detail)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
          row.message_id, row.sequence, row.payload_json, row.payload_bytes,
          row.enqueued_ms, row.attempts, now,
          explicitlyRetried ? "explicit_retry" :
            String(outcome.failureKind || "handler_error"),
          null, String(outcome.failureDetail ||
            (explicitlyRetried ? "queue handler explicitly retried the message" :
              "queue handler failed")).slice(0, 512));
          txn.sql.exec(`DELETE FROM queue_messages WHERE sequence = ?`, row.sequence);
          txn.sql.exec(`UPDATE queue_meta SET message_count = message_count - 1,
            message_bytes = message_bytes - ?, dlq_count = dlq_count + 1,
            dlq_bytes = dlq_bytes + ? WHERE singleton = 1`,
          row.payload_bytes, row.payload_bytes);
        } else {
          const requested = retries.get(row.message_id);
          const delay = explicitlyRetried
            ? (requested === undefined ? 0 : requested * 1000)
            : Math.min(30_000, 250 * 2 ** Math.min(Number(row.attempts) - 1, 7));
          txn.sql.exec(`UPDATE queue_messages SET state = 'ready', available_ms = ?,
            lease_expires_ms = NULL WHERE sequence = ?`, now + delay, row.sequence);
        }
      }
    });
  }

  async scheduleNext() {
    const meta = this.meta();
    if (!meta) return this.ctx.storage.deleteAlarm();
    const policy = this.policy(meta.queue);
    const ready = policy.consumer && !Number(meta.paused_delivery)
      ? this.ctx.storage.sql.exec(`SELECT MIN(available_ms) AS due FROM queue_messages
          WHERE state = 'ready'`).one().due : null;
    const leased = this.ctx.storage.sql.exec(`SELECT MIN(lease_expires_ms) AS due
      FROM queue_messages WHERE state = 'leased'`).one().due;
    const expiry = this.ctx.storage.sql.exec(`SELECT MIN(expires_ms) AS due
      FROM queue_messages WHERE expires_ms IS NOT NULL`).one().due;
    const dedupe = this.ctx.storage.sql.exec(`SELECT MIN(expires_ms) AS due
      FROM queue_dedupe`).one().due;
    const due = [ready, leased, expiry, dedupe].filter((value) => value != null).map(Number);
    if (due.length) await this.ctx.storage.setAlarm(Math.min(...due));
    else await this.ctx.storage.deleteAlarm();
  }

  async pause(options) {
    const policy = this.policy(options.queue);
    const ingress = options.ingress !== false;
    const delivery = options.delivery !== false;
    await this.ctx.storage.transaction(async (txn) => {
      this.validateMeta(txn.sql, options.queue, options.shard, policy);
      txn.sql.exec(`UPDATE queue_meta SET paused_ingress = ?, paused_delivery = ?
        WHERE singleton = 1`, ingress ? 1 : 0, delivery ? 1 : 0);
    });
    await this.scheduleNext();
    return json({ ingress, delivery });
  }

  async resume(options) {
    const policy = this.policy(options.queue);
    const ingress = options.ingress !== false;
    const delivery = options.delivery !== false;
    await this.ctx.storage.transaction(async (txn) => {
      this.validateMeta(txn.sql, options.queue, options.shard, policy);
      txn.sql.exec(`UPDATE queue_meta SET
        paused_ingress = CASE WHEN ? THEN 0 ELSE paused_ingress END,
        paused_delivery = CASE WHEN ? THEN 0 ELSE paused_delivery END
        WHERE singleton = 1`, ingress ? 1 : 0, delivery ? 1 : 0);
    });
    if (delivery) await this.ctx.storage.setAlarm(Date.now());
    else await this.scheduleNext();
    const meta = this.meta();
    return json({
      ingress: Boolean(meta.paused_ingress),
      delivery: Boolean(meta.paused_delivery),
    });
  }

  async redrive(options) {
    const meta = this.meta();
    if (!meta) return json({ redriven: 0 });
    const policy = this.policy(meta.queue);
    const limits = shardLimits(policy, Number(meta.shard));
    const rows = this.ctx.storage.sql.exec(`SELECT * FROM queue_dlq
      ORDER BY failed_ms LIMIT ?`, Math.min(Number(options.limit || 100), 1000)).toArray();
    let redriven = 0;
    await this.ctx.storage.transaction(async (txn) => {
      let current = this.meta(txn.sql);
      const recoveringDlq = current.last_error === "DLQ_FULL";
      for (const row of rows) {
        if (Number(current.message_count) + 1 > limits.primaryMessages ||
            Number(current.message_bytes) + Number(row.payload_bytes) > limits.primaryBytes)
          break;
        txn.sql.exec(`INSERT INTO queue_messages
          (message_id, payload_json, payload_bytes, enqueued_ms, available_ms,
           attempts, state) VALUES (?, ?, ?, ?, ?, 0, 'ready')`,
        row.message_id, row.payload_json, row.payload_bytes, row.enqueued_ms, Date.now());
        txn.sql.exec(`DELETE FROM queue_dlq WHERE message_id = ?`, row.message_id);
        txn.sql.exec(`UPDATE queue_meta SET message_count = message_count + 1,
          message_bytes = message_bytes + ?, dlq_count = dlq_count - 1,
          dlq_bytes = dlq_bytes - ?, last_error = NULL WHERE singleton = 1`,
        row.payload_bytes, row.payload_bytes);
        redriven += 1;
        current = this.meta(txn.sql);
      }
      if (redriven) {
        const now = Date.now();
        if (recoveringDlq)
          txn.sql.exec(`UPDATE queue_messages SET available_ms = ?
            WHERE state = 'ready' AND available_ms > ?`, now, now);
        await txn.setAlarm(now);
      }
    });
    return json({ redriven });
  }

  async status(queue, shard) {
    const meta = this.meta();
    if (!meta) return json({
      queue,
      shard,
      empty: true,
      messages: 0,
      bytes: 0,
      readyMessages: 0,
      leasedMessages: 0,
      attempts: 0,
      dlqMessages: 0,
      dlqBytes: 0,
      pausedIngress: false,
      pausedDelivery: false,
      oldestAgeMs: null,
      lastError: null,
      nextAlarmMs: await this.ctx.storage.getAlarm(),
    });
    const states = this.ctx.storage.sql.exec(`SELECT state, COUNT(*) AS count,
      COALESCE(SUM(payload_bytes), 0) AS bytes,
      MIN(CASE WHEN state = 'ready' THEN enqueued_ms END) AS oldest
      FROM queue_messages GROUP BY state`).toArray();
    const summary = this.ctx.storage.sql.exec(`SELECT
      COALESCE(SUM(attempts), 0) AS attempts,
      MIN(enqueued_ms) AS oldest FROM queue_messages`).one();
    const stateCount = (name) => Number(states.find((state) => state.state === name)?.count || 0);
    return json({
      queue: meta.queue,
      shard: Number(meta.shard),
      messages: Number(meta.message_count),
      bytes: Number(meta.message_bytes),
      dlqMessages: Number(meta.dlq_count),
      dlqBytes: Number(meta.dlq_bytes),
      readyMessages: stateCount("ready"),
      leasedMessages: stateCount("leased"),
      attempts: Number(summary.attempts),
      pausedIngress: Boolean(meta.paused_ingress),
      pausedDelivery: Boolean(meta.paused_delivery),
      oldestAgeMs: summary.oldest == null ? null : Date.now() - Number(summary.oldest),
      lastError: meta.last_error,
      states,
      nextAlarmMs: await this.ctx.storage.getAlarm(),
    });
  }
}
