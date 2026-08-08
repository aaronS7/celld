const OUTBOX_BATCH = 100;
const OUTBOX_LIMIT = 10_000;
const OUTBOX_BYTES_LIMIT = 64 * 1024 * 1024;
const INBOX_LEASE_MS = 30_000;
const RECONCILE_RETRY_MS = 5_000;
const RECONCILE_SAFETY_MS = 60_000;
const REGISTRATION_SETTLE_MS = 60_000;
const PUBLISHED_REDRIVE_MS = 60_000;
const OUTBOX_RETENTION_MS = 7 * 24 * 60 * 60 * 1000;
const INBOX_RETENTION_MS = 30 * 24 * 60 * 60 * 1000;

function json(body, status = 200) {
  return Response.json(body, { status });
}

function route(env, workflowId, path, init) {
  return env.WORKFLOWS.getByName(workflowId).fetch(
    new Request(`https://workflow.celld.invalid${path}`, init),
  );
}

export default {
  async queue(batch, env) {
    for (const message of batch.messages) {
      const event = message.body;
      if (!event || event.schemaVersion !== 1 || !event.workflowId) {
        message.retry();
        continue;
      }
      const response = await route(env, event.workflowId, "/events", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(event),
      });
      if (!response.ok) message.retry();
    }
  },

  async fetch(request, env) {
    const url = new URL(request.url);

    if (request.method === "GET" && url.pathname === "/reconciler/status")
      return env.RECONCILER.getByName("global").fetch(
        "https://reconciler.celld.invalid/status");

    const workflowId = url.searchParams.get("workflowId");
    if (!workflowId) return json({ error: "workflowId is required" }, 400);
    if (request.method === "POST" && url.pathname === "/jobs")
      return route(env, workflowId, "/jobs", request);
    if (request.method === "POST" && url.pathname === "/reconcile")
      return route(env, workflowId, "/reconcile", request);
    if (request.method === "POST" && url.pathname === "/reconcile-overdue")
      return route(env, workflowId, "/reconcile-overdue", request);
    if (request.method === "POST" && url.pathname === "/failpoint")
      return route(env, workflowId, "/failpoint", request);
    if (request.method === "POST" && url.pathname === "/events")
      return route(env, workflowId, "/events", request);
    if (request.method === "POST" && url.pathname === "/expire-lease")
      return route(env, workflowId, "/expire-lease", request);
    if (request.method === "POST" && url.pathname === "/republish") {
      await env.TASKS.send(await request.json());
      return json({ published: true });
    }
    if (request.method === "GET" && url.pathname.startsWith("/jobs/"))
      return route(env, workflowId, url.pathname, request);
    if (request.method === "GET" && url.pathname.startsWith("/outbox/"))
      return route(env, workflowId, url.pathname, request);
    if (request.method === "GET" && url.pathname === "/status")
      return route(env, workflowId, "/status", request);
    return json({ error: "not found" }, 404);
  },
};

export class Workflow {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
    const sql = ctx.storage.sql;
    sql.exec(`CREATE TABLE IF NOT EXISTS jobs (
      job_id TEXT PRIMARY KEY,
      version INTEGER NOT NULL,
      status TEXT NOT NULL,
      input_json TEXT NOT NULL,
      result_json TEXT,
      attempt_token TEXT,
      lease_expires_ms INTEGER,
      created_at_ms INTEGER NOT NULL,
      updated_at_ms INTEGER NOT NULL
    )`);
    sql.exec(`CREATE TABLE IF NOT EXISTS queue_outbox (
      event_id TEXT PRIMARY KEY,
      job_id TEXT NOT NULL,
      job_version INTEGER NOT NULL,
      payload_json TEXT NOT NULL,
      payload_bytes INTEGER NOT NULL,
      state TEXT NOT NULL,
      attempts INTEGER NOT NULL DEFAULT 0,
      next_attempt_ms INTEGER NOT NULL,
      created_at_ms INTEGER NOT NULL,
      published_at_ms INTEGER,
      last_error_class TEXT
    )`);
    sql.exec(`CREATE INDEX IF NOT EXISTS queue_outbox_due
      ON queue_outbox(state, next_attempt_ms, created_at_ms)`);
    sql.exec(`CREATE INDEX IF NOT EXISTS queue_outbox_job_state
      ON queue_outbox(job_id, state, published_at_ms)`);
    sql.exec(`CREATE TABLE IF NOT EXISTS queue_inbox (
      event_id TEXT PRIMARY KEY,
      job_id TEXT NOT NULL,
      job_version INTEGER NOT NULL,
      state TEXT NOT NULL,
      attempt_token TEXT,
      lease_expires_ms INTEGER,
      created_at_ms INTEGER NOT NULL,
      completed_at_ms INTEGER
      ,deliveries INTEGER NOT NULL DEFAULT 1
    )`);
    sql.exec(`CREATE INDEX IF NOT EXISTS queue_inbox_lease
      ON queue_inbox(state, lease_expires_ms)`);
    sql.exec(`CREATE INDEX IF NOT EXISTS jobs_status_lease
      ON jobs(status, lease_expires_ms)`);
    sql.exec(`CREATE TABLE IF NOT EXISTS workflow_failpoints (
      name TEXT PRIMARY KEY
    )`);
  }

  async fetch(request) {
    const url = new URL(request.url);
    if (request.method === "POST" && url.pathname === "/jobs")
      return this.createJob(await request.json());
    if (request.method === "POST" && url.pathname === "/events")
      return this.processEvent(await request.json());
    if (request.method === "POST" && url.pathname === "/reconcile")
      return this.reconcile(await request.json());
    if (request.method === "POST" && url.pathname === "/reconcile-overdue")
      return this.reconcileOverdue();
    if (request.method === "POST" && url.pathname === "/failpoint")
      return this.setFailpoint(await request.json());
    if (request.method === "POST" && url.pathname === "/expire-lease")
      return this.expireLease(await request.json());
    if (request.method === "GET" && url.pathname.startsWith("/jobs/"))
      return this.getJob(decodeURIComponent(url.pathname.slice(6)));
    if (request.method === "GET" && url.pathname.startsWith("/outbox/"))
      return this.getOutbox(decodeURIComponent(url.pathname.slice(8)));
    if (request.method === "GET" && url.pathname === "/status")
      return this.status();
    return json({ error: "not found" }, 404);
  }

  async createJob(input) {
    await this.ensureReconciler();
    const now = Date.now();
    const jobId = crypto.randomUUID();
    const eventId = `${jobId}:ready:v1`;
    const payload = {
      schemaVersion: 1,
      eventId,
      eventType: "job.ready",
      workflowId: this.ctx.id.name,
      jobId,
      jobVersion: 1,
      input,
    };
    const payloadJson = JSON.stringify(payload);
    const payloadBytes = new TextEncoder().encode(payloadJson).byteLength;
    const skipAlarm = this.consumeFailpoint("skip_alarm");
    await this.ctx.storage.transaction(async (txn) => {
      const totals = txn.sql.exec(`SELECT COUNT(*) AS count,
        COALESCE(SUM(payload_bytes), 0) AS bytes FROM queue_outbox
        WHERE state = 'pending'`).one();
      if (Number(totals.count) >= OUTBOX_LIMIT ||
          Number(totals.bytes) + payloadBytes > OUTBOX_BYTES_LIMIT)
        throw new Error("workflow outbox is full");
      txn.sql.exec(`INSERT INTO jobs
        (job_id, version, status, input_json, created_at_ms, updated_at_ms)
        VALUES (?, 1, 'queued', ?, ?, ?)`,
      jobId, JSON.stringify(input), now, now);
      txn.sql.exec(`INSERT INTO queue_outbox
        (event_id, job_id, job_version, payload_json, payload_bytes,
         state, next_attempt_ms, created_at_ms)
        VALUES (?, ?, 1, ?, ?, 'pending', ?, ?)`,
      eventId, jobId, payloadJson, payloadBytes, now, now);
      if (!skipAlarm) await txn.setAlarm(now);
    });
    return json({ jobId, eventId, status: "queued" }, 202);
  }

  async alarm() {
    await this.ctx.storage.setAlarm(Date.now() + 1_000);
    const events = this.ctx.storage.sql.exec(`SELECT event_id, payload_json,
      attempts FROM queue_outbox WHERE state = 'pending' AND next_attempt_ms <= ?
      ORDER BY created_at_ms LIMIT ?`, Date.now(), OUTBOX_BATCH).toArray();
    for (const event of events) {
      if (this.consumeFailpoint("before_publish"))
        throw new Error("injected failure before outbox publish");
      try {
        await this.env.TASKS.send(JSON.parse(event.payload_json), {
          idempotencyKey: event.event_id,
        });
        if (this.consumeFailpoint("after_publish"))
          throw new Error("injected failure after outbox publish");
        this.ctx.storage.sql.exec(`UPDATE queue_outbox
          SET state = 'published', published_at_ms = ?, last_error_class = NULL
          WHERE event_id = ? AND state = 'pending'`, Date.now(), event.event_id);
      } catch (error) {
        const attempts = Number(event.attempts) + 1;
        const delay = Math.min(30_000, 250 * 2 ** Math.min(attempts - 1, 7));
        this.ctx.storage.sql.exec(`UPDATE queue_outbox SET attempts = ?,
          next_attempt_ms = ?, last_error_class = ? WHERE event_id = ?`,
        attempts, Date.now() + delay, error instanceof QueueError
          ? error.code : "DISPATCH_ERROR", event.event_id);
      }
    }
    this.collectGarbage();
    await this.scheduleNextAlarm();
  }

  async processEvent(event) {
    if (this.hasFailpoint("hold_events"))
      return json({ error: "workflow event processing is held" }, 503);
    const now = Date.now();
    const token = crypto.randomUUID();
    const claim = await this.ctx.storage.transaction(async (txn) => {
      const existing = txn.sql.exec(`SELECT state, lease_expires_ms
        FROM queue_inbox WHERE event_id = ?`, event.eventId).toArray()[0];
      if (existing)
        txn.sql.exec(`UPDATE queue_inbox SET deliveries = deliveries + 1
          WHERE event_id = ?`, event.eventId);
      if (existing?.state === "completed") return "completed";
      if (existing?.state === "processing" &&
          Number(existing.lease_expires_ms) > now) return "busy";
      const job = txn.sql.exec(`SELECT status, version FROM jobs
        WHERE job_id = ?`, event.jobId).toArray()[0];
      if (!job || Number(job.version) !== Number(event.jobVersion))
        return "obsolete";
      if (job.status === "completed") {
        txn.sql.exec(`INSERT INTO queue_inbox
          (event_id, job_id, job_version, state, created_at_ms, completed_at_ms)
          VALUES (?, ?, ?, 'completed', ?, ?)
          ON CONFLICT(event_id) DO UPDATE SET state = 'completed', completed_at_ms = ?`,
        event.eventId, event.jobId, event.jobVersion, now, now, now);
        return "completed";
      }
      txn.sql.exec(`INSERT INTO queue_inbox
        (event_id, job_id, job_version, state, attempt_token,
         lease_expires_ms, created_at_ms, deliveries)
        VALUES (?, ?, ?, 'processing', ?, ?, ?, 1)
        ON CONFLICT(event_id) DO UPDATE SET state = 'processing',
          attempt_token = excluded.attempt_token,
          lease_expires_ms = excluded.lease_expires_ms`,
      event.eventId, event.jobId, event.jobVersion,
      token, now + INBOX_LEASE_MS, now);
      txn.sql.exec(`UPDATE jobs SET status = 'running', attempt_token = ?,
        lease_expires_ms = ?, updated_at_ms = ?
        WHERE job_id = ? AND version = ?`,
      token, now + INBOX_LEASE_MS, now, event.jobId, event.jobVersion);
      return "claimed";
    });
    if (claim === "busy") return json({ error: "event lease is active" }, 503);
    if (claim !== "claimed") return json({ duplicate: claim === "completed" });

    if (Number(event.input?.delayMs) > 0)
      await new Promise((resolve) => setTimeout(resolve,
        Math.min(Number(event.input.delayMs), 20_000)));
    const result = { processed: event.input, eventId: event.eventId };
    const completedAt = Date.now();
    const committed = await this.ctx.storage.transaction(async (txn) => {
      const jobUpdate = txn.sql.exec(`UPDATE jobs SET status = 'completed',
        result_json = ?, attempt_token = NULL, lease_expires_ms = NULL,
        updated_at_ms = ? WHERE job_id = ? AND version = ? AND attempt_token = ?`,
      JSON.stringify(result), completedAt, event.jobId, event.jobVersion, token);
      const inboxUpdate = txn.sql.exec(`UPDATE queue_inbox SET state = 'completed',
        completed_at_ms = ?, attempt_token = NULL, lease_expires_ms = NULL
        WHERE event_id = ? AND attempt_token = ?`,
      completedAt, event.eventId, token);
      return jobUpdate.rowsWritten === 1 && inboxUpdate.rowsWritten === 1;
    });
    if (!committed) return json({ error: "event lease was fenced" }, 503);
    await this.scheduleNextAlarm();
    if (event.input?.failAfterCommitOnce &&
        this.consumeFailpoint(`after_commit:${event.eventId}`, true))
      return json({ error: "injected response loss after commit" }, 503);
    return json({ completed: true });
  }

  async getJob(jobId) {
    const row = this.ctx.storage.sql.exec(`SELECT job_id, version, status,
      input_json, result_json, created_at_ms, updated_at_ms FROM jobs
      WHERE job_id = ?`, jobId).toArray()[0];
    if (!row) return json({ error: "job not found" }, 404);
    return json({
      jobId: row.job_id,
      version: Number(row.version),
      status: row.status,
      input: JSON.parse(row.input_json),
      result: row.result_json ? JSON.parse(row.result_json) : null,
      createdAtMs: Number(row.created_at_ms),
      updatedAtMs: Number(row.updated_at_ms),
    });
  }

  getOutbox(eventId) {
    const row = this.ctx.storage.sql.exec(`SELECT event_id, job_id, state,
      attempts, next_attempt_ms, published_at_ms, last_error_class
      FROM queue_outbox WHERE event_id = ?`, eventId).toArray()[0];
    return row ? json(row) : json({ error: "outbox event not found" }, 404);
  }

  async status() {
    const outbox = this.ctx.storage.sql.exec(`SELECT state, COUNT(*) AS count,
      COALESCE(SUM(payload_bytes), 0) AS bytes,
      MIN(CASE WHEN state = 'pending' THEN created_at_ms END) AS oldest
      FROM queue_outbox GROUP BY state`).toArray();
    const inbox = this.ctx.storage.sql.exec(`SELECT state, COUNT(*) AS count
      FROM queue_inbox GROUP BY state`).toArray();
    const delivery = this.ctx.storage.sql.exec(`SELECT COALESCE(SUM(deliveries), 0)
      AS deliveries FROM queue_inbox`).one();
    const attempts = this.ctx.storage.sql.exec(`SELECT COALESCE(SUM(attempts), 0)
      AS attempts FROM queue_outbox`).one();
    const oldest = outbox.find((row) => row.state === "pending")?.oldest;
    const changes = this.ctx.storage.sql.exec(`SELECT total_changes() AS count`).one();
    return json({
      cellScope: `Workflow:${this.ctx.id.toString()}`,
      sqliteChanges: Number(changes.count),
      outbox,
      inbox,
      inboxDeliveries: Number(delivery.deliveries),
      outboxAttempts: Number(attempts.attempts),
      oldestPendingAgeMs: oldest == null ? null : Date.now() - Number(oldest),
      nextAlarmMs: await this.ctx.storage.getAlarm(),
    });
  }

  async reconcile(options) {
    if (options.redrivePublished !== true)
      return json({ error: "redrivePublished=true is required" }, 400);
    const update = this.ctx.storage.sql.exec(`UPDATE queue_outbox SET
      state = 'pending', next_attempt_ms = ?, last_error_class = 'RECONCILE'
      WHERE state = 'published' AND job_id IN
        (SELECT job_id FROM jobs WHERE status != 'completed')`, Date.now());
    await this.ctx.storage.setAlarm(Date.now());
    return json({ redriven: update.rowsWritten });
  }

  async reconcileOverdue() {
    const now = Date.now();
    const expired = this.ctx.storage.sql.exec(`UPDATE jobs SET status = 'queued',
      attempt_token = NULL, lease_expires_ms = NULL, updated_at_ms = ?
      WHERE status = 'running' AND lease_expires_ms <= ?`, now, now);
    const redriven = this.ctx.storage.sql.exec(`UPDATE queue_outbox SET
      state = 'pending', next_attempt_ms = ?, last_error_class = 'OVERDUE'
      WHERE state = 'published' AND job_id IN
        (SELECT job_id FROM jobs WHERE status = 'queued')
      AND published_at_ms <= ?`, now, now - PUBLISHED_REDRIVE_MS);
    const missing = this.ctx.storage.sql.exec(`SELECT job_id, version, input_json,
      created_at_ms FROM jobs WHERE status = 'queued' AND NOT EXISTS
        (SELECT 1 FROM queue_outbox WHERE queue_outbox.job_id = jobs.job_id)`).toArray();
    for (const job of missing) {
      const eventId = `${job.job_id}:ready:v${job.version}`;
      const payload = JSON.stringify({
        schemaVersion: 1,
        eventId,
        eventType: "job.ready",
        workflowId: this.ctx.id.name,
        jobId: job.job_id,
        jobVersion: Number(job.version),
        input: JSON.parse(job.input_json),
      });
      this.ctx.storage.sql.exec(`INSERT OR IGNORE INTO queue_outbox
        (event_id, job_id, job_version, payload_json, payload_bytes,
         state, next_attempt_ms, created_at_ms)
        VALUES (?, ?, ?, ?, ?, 'pending', ?, ?)`, eventId, job.job_id,
      job.version, payload, new TextEncoder().encode(payload).byteLength,
      now, job.created_at_ms);
    }
    const next = this.nextDeliveryDeadline();
    let alarmRearmed = false;
    if (next != null) {
      const current = await this.ctx.storage.getAlarm();
      const repaired = expired.rowsWritten || redriven.rowsWritten || missing.length;
      const target = repaired ? Math.min(next, now) : next;
      if (current == null || Number(current) > target) {
        await this.ctx.storage.setAlarm(target);
        alarmRearmed = true;
      }
    }
    const active = this.ctx.storage.sql.exec(`SELECT COUNT(*) AS count FROM jobs
      WHERE status != 'completed'`).one();
    return json({
      expiredLeases: expired.rowsWritten,
      redriven: redriven.rowsWritten,
      recreatedIntent: missing.length,
      alarmRearmed,
      active: Number(active.count) > 0,
      nextCheckMs: Number(active.count) > 0
        ? Math.min(next ?? now + RECONCILE_SAFETY_MS,
          now + RECONCILE_SAFETY_MS)
        : null,
    });
  }

  async setFailpoint(options) {
    if (!["before_publish", "after_publish", "skip_alarm", "hold_events"]
      .includes(options.name))
      return json({ error: "unknown failpoint" }, 400);
    if (options.enabled === false) {
      this.ctx.storage.sql.exec(`DELETE FROM workflow_failpoints WHERE name = ?`,
        options.name);
      return json({ cleared: options.name });
    }
    this.ctx.storage.sql.exec(`INSERT OR IGNORE INTO workflow_failpoints(name)
      VALUES (?)`, options.name);
    return json({ armed: options.name });
  }

  expireLease(options) {
    const inbox = this.ctx.storage.sql.exec(`UPDATE queue_inbox
      SET lease_expires_ms = 0 WHERE event_id = ? AND state = 'processing'`,
    options.eventId);
    const job = this.ctx.storage.sql.exec(`UPDATE jobs SET lease_expires_ms = 0
      WHERE job_id = ? AND status = 'running'`, options.jobId);
    return json({ inbox: inbox.rowsWritten, job: job.rowsWritten });
  }

  hasFailpoint(name) {
    return this.ctx.storage.sql.exec(`SELECT 1 AS present FROM workflow_failpoints
      WHERE name = ?`, name).toArray().length !== 0;
  }

  consumeFailpoint(name, armIfMissing = false) {
    const existing = this.ctx.storage.sql.exec(`SELECT name FROM workflow_failpoints
      WHERE name = ?`, name).toArray()[0];
    if (!existing && armIfMissing) {
      this.ctx.storage.sql.exec(`INSERT INTO workflow_failpoints(name) VALUES (?)`, name);
      return true;
    }
    if (!existing) return false;
    this.ctx.storage.sql.exec(`DELETE FROM workflow_failpoints WHERE name = ?`, name);
    return true;
  }

  async scheduleNextAlarm() {
    const delivery = this.nextDeliveryDeadline();
    const outbox = this.ctx.storage.sql.exec(`SELECT MIN(published_at_ms + ?) AS due
      FROM queue_outbox WHERE state = 'published' AND published_at_ms IS NOT NULL
      AND job_id IN (SELECT job_id FROM jobs WHERE status = 'completed')`,
    OUTBOX_RETENTION_MS).one();
    const inbox = this.ctx.storage.sql.exec(`SELECT MIN(completed_at_ms + ?) AS due
      FROM queue_inbox WHERE state = 'completed' AND completed_at_ms IS NOT NULL`,
    INBOX_RETENTION_MS).one();
    const due = [delivery, outbox.due, inbox.due]
      .filter((value) => value != null).map(Number);
    if (due.length === 0) await this.ctx.storage.deleteAlarm();
    else await this.ctx.storage.setAlarm(Math.min(...due));
  }

  nextDeliveryDeadline() {
    const pending = this.ctx.storage.sql.exec(`SELECT MIN(next_attempt_ms) AS due
      FROM queue_outbox WHERE state = 'pending'`).one();
    const leases = this.ctx.storage.sql.exec(`SELECT MIN(lease_expires_ms) AS due
      FROM jobs WHERE status = 'running' AND lease_expires_ms IS NOT NULL`).one();
    const published = this.ctx.storage.sql.exec(`SELECT MIN(published_at_ms + ?) AS due
      FROM queue_outbox WHERE state = 'published' AND published_at_ms IS NOT NULL
      AND job_id IN (SELECT job_id FROM jobs WHERE status = 'queued')`,
    PUBLISHED_REDRIVE_MS).one();
    const due = [pending.due, leases.due, published.due]
      .filter((value) => value != null).map(Number);
    return due.length === 0 ? null : Math.min(...due);
  }

  collectGarbage() {
    const now = Date.now();
    this.ctx.storage.sql.exec(`DELETE FROM queue_outbox WHERE state = 'published'
      AND published_at_ms < ? AND job_id IN
        (SELECT job_id FROM jobs WHERE status = 'completed')`,
    now - OUTBOX_RETENTION_MS);
    this.ctx.storage.sql.exec(`DELETE FROM queue_inbox WHERE state = 'completed'
      AND completed_at_ms < ?`, now - INBOX_RETENTION_MS);
  }

  async ensureReconciler() {
    const response = await this.env.RECONCILER.getByName("global").fetch(
      new Request("https://reconciler.celld.invalid/register", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ workflowId: this.ctx.id.name }),
      }));
    if (!response.ok) throw new Error("workflow reconciler registration failed");
  }
}

export class WorkflowReconciler {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
    ctx.storage.sql.exec(`CREATE TABLE IF NOT EXISTS workflows (
      workflow_id TEXT PRIMARY KEY,
      registered_at_ms INTEGER NOT NULL,
      next_check_ms INTEGER NOT NULL,
      last_attempt_ms INTEGER,
      last_success_ms INTEGER,
      last_error_class TEXT
    )`);
    ctx.storage.sql.exec(`CREATE TABLE IF NOT EXISTS reconciler_state (
      key TEXT PRIMARY KEY,
      value INTEGER NOT NULL
    )`);
  }

  async fetch(request) {
    const url = new URL(request.url);
    if (request.method === "POST" && url.pathname === "/register") {
      const { workflowId } = await request.json();
      if (typeof workflowId !== "string" || workflowId.length === 0)
        return json({ error: "workflowId is required" }, 400);
      const now = Date.now();
      this.ctx.storage.sql.exec(`INSERT INTO workflows
        (workflow_id, registered_at_ms, next_check_ms)
        VALUES (?, ?, ?) ON CONFLICT(workflow_id) DO UPDATE SET
        registered_at_ms = excluded.registered_at_ms,
        next_check_ms = MIN(next_check_ms, excluded.next_check_ms)`,
      workflowId, now, now);
      await this.ctx.storage.setAlarm(now);
      return json({ registered: workflowId });
    }
    if (request.method === "GET" && url.pathname === "/status")
      return this.status();
    return json({ error: "not found" }, 404);
  }

  async alarm() {
    const now = Date.now();
    await this.ctx.storage.setAlarm(now + RECONCILE_SAFETY_MS);
    this.ctx.storage.sql.exec(`INSERT INTO reconciler_state(key, value)
      VALUES ('alarm_runs', 1) ON CONFLICT(key) DO UPDATE SET value = value + 1`);
    const workflows = this.ctx.storage.sql.exec(`SELECT workflow_id, registered_at_ms
      FROM workflows
      WHERE next_check_ms <= ? ORDER BY next_check_ms LIMIT 100`, now).toArray();
    for (const workflow of workflows) {
      let errorClass = null;
      let state = null;
      try {
        const response = await this.env.WORKFLOWS.getByName(workflow.workflow_id).fetch(
          new Request("https://workflow.celld.invalid/reconcile-overdue", {
            method: "POST",
          }));
        if (response.ok) state = await response.json();
        else errorClass = "HTTP_STATUS";
      } catch {
        errorClass = "DISPATCH_ERROR";
      }
      if (errorClass != null) {
        this.ctx.storage.sql.exec(`UPDATE workflows SET last_attempt_ms = ?,
          last_error_class = ?, next_check_ms = ? WHERE workflow_id = ?`,
        now, errorClass, now + RECONCILE_RETRY_MS, workflow.workflow_id);
      } else if (state.active) {
        const next = Math.max(now + 1_000, Number(state.nextCheckMs));
        this.ctx.storage.sql.exec(`UPDATE workflows SET last_attempt_ms = ?,
          last_success_ms = ?, last_error_class = NULL, next_check_ms = ?
          WHERE workflow_id = ?`, now, now, next, workflow.workflow_id);
      } else if (now - Number(workflow.registered_at_ms) < REGISTRATION_SETTLE_MS) {
        this.ctx.storage.sql.exec(`UPDATE workflows SET last_attempt_ms = ?,
          last_success_ms = ?, last_error_class = NULL, next_check_ms = ?
          WHERE workflow_id = ?`, now, now,
        Number(workflow.registered_at_ms) + REGISTRATION_SETTLE_MS,
        workflow.workflow_id);
      } else {
        this.ctx.storage.sql.exec(`DELETE FROM workflows WHERE workflow_id = ?`,
          workflow.workflow_id);
      }
    }
    const next = this.ctx.storage.sql.exec(`SELECT MIN(next_check_ms) AS due
      FROM workflows`).one();
    if (next.due == null) await this.ctx.storage.deleteAlarm();
    else await this.ctx.storage.setAlarm(Number(next.due));
  }

  async status() {
    const summary = this.ctx.storage.sql.exec(`SELECT COUNT(*) AS workflows,
      SUM(CASE WHEN last_error_class IS NOT NULL THEN 1 ELSE 0 END) AS errors,
      MIN(last_success_ms) AS oldest_success FROM workflows`).one();
    const runs = this.ctx.storage.sql.exec(`SELECT value FROM reconciler_state
      WHERE key = 'alarm_runs'`).toArray()[0];
    return json({
      workflows: Number(summary.workflows),
      errors: Number(summary.errors || 0),
      alarmRuns: Number(runs?.value || 0),
      oldestSuccessAgeMs: summary.oldest_success == null
        ? null : Date.now() - Number(summary.oldest_success),
      nextAlarmMs: await this.ctx.storage.getAlarm(),
    });
  }
}
