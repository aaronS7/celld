// A deliberately small in-memory benchmark Worker. Run it with
// run-benchmark.sh, which fixes CELLD_WORKERS=1 so every request observes this
// process-local state. This state is instrumentation, not application storage.
const runs = new Map();

const round = (value) => Math.round(value * 1000) / 1000;

function percentile(sorted, fraction) {
  if (sorted.length === 0) return null;
  const index = Math.min(sorted.length - 1,
    Math.floor(fraction * sorted.length));
  return round(sorted[index]);
}

function summarize(samples) {
  if (samples.length === 0) return null;
  const sorted = [...samples].sort((a, b) => a - b);
  const total = sorted.reduce((sum, value) => sum + value, 0);
  return {
    samples: sorted.length,
    min: round(sorted[0]),
    mean: round(total / sorted.length),
    p50: percentile(sorted, 0.50),
    p95: percentile(sorted, 0.95),
    p99: percentile(sorted, 0.99),
    max: round(sorted[sorted.length - 1]),
  };
}

function boundedInteger(value, name, fallback, minimum, maximum) {
  const number = value === undefined ? fallback : Number(value);
  if (!Number.isInteger(number) || number < minimum || number > maximum) {
    throw new RangeError(`${name} must be an integer from ${minimum} to ${maximum}`);
  }
  return number;
}

function newRun(runId, expected) {
  return {
    runId,
    expected,
    uniqueSequences: new Set(),
    deliveries: 0,
    duplicates: 0,
    batches: 0,
    batchSizes: [],
    deliveryLatenciesMs: [],
    publishStartedAtMs: Date.now(),
    publishCompletedAtMs: null,
    firstReceivedAtMs: null,
    lastReceivedAtMs: null,
    completedAtMs: null,
  };
}

function runStatus(run) {
  const unique = run.uniqueSequences.size;
  const handlerWindowMs = run.firstReceivedAtMs === null ||
      run.lastReceivedAtMs === null
    ? null
    : run.lastReceivedAtMs - run.firstReceivedAtMs;
  return {
    runId: run.runId,
    expected: run.expected,
    unique,
    deliveries: run.deliveries,
    duplicates: run.duplicates,
    complete: unique >= run.expected,
    batches: run.batches,
    batchSize: summarize(run.batchSizes),
    handlerWindowMs,
    handlerMessagesPerSecond: handlerWindowMs > 0
      ? round(unique * 1000 / handlerWindowMs)
      : null,
    deliveryLatencyMs: summarize(run.deliveryLatenciesMs),
    publishStartedAtMs: run.publishStartedAtMs,
    publishCompletedAtMs: run.publishCompletedAtMs,
    firstReceivedAtMs: run.firstReceivedAtMs,
    lastReceivedAtMs: run.lastReceivedAtMs,
    completedAtMs: run.completedAtMs,
  };
}

function consumeBatch(batch) {
  const receivedAtMs = Date.now();
  const perRun = new Map();
  for (const message of batch.messages) {
    const body = message.body;
    if (body?.benchmarkVersion !== 1 || typeof body.runId !== "string")
      continue;
    let run = runs.get(body.runId);
    if (!run) {
      run = newRun(body.runId, Number(body.expectedCount) || 1);
      runs.set(body.runId, run);
    }
    run.deliveries++;
    if (run.uniqueSequences.has(body.sequence)) {
      run.duplicates++;
    } else {
      run.uniqueSequences.add(body.sequence);
      run.deliveryLatenciesMs.push(receivedAtMs - body.queuedAtMs);
    }
    run.firstReceivedAtMs ??= receivedAtMs;
    run.lastReceivedAtMs = receivedAtMs;
    perRun.set(body.runId, (perRun.get(body.runId) || 0) + 1);
    if (run.uniqueSequences.size >= run.expected && run.completedAtMs === null)
      run.completedAtMs = receivedAtMs;
  }
  for (const [runId, size] of perRun) {
    const run = runs.get(runId);
    run.batches++;
    run.batchSizes.push(size);
  }
}

async function publishBenchmark(request, env) {
  let options;
  try {
    options = await request.json();
  } catch (error) {
    return Response.json({ error: `invalid JSON: ${error.message}` },
      { status: 400 });
  }

  try {
    const target = options.target ?? "acks";
    const targetBindings = {
      acks: "BENCH_ACKS",
      work: "BENCH_WORK",
      work1: "BENCH_WORK_1",
      work10: "BENCH_WORK_10",
    };
    if (!(target in targetBindings))
      throw new RangeError("target must be `acks`, `work`, `work1`, or `work10`");
    const count = boundedInteger(options.count, "count", 100, 1, 100000);
    const batchSize = boundedInteger(options.batchSize,
      "batchSize", 1, 1, 100);
    const concurrency = boundedInteger(options.concurrency,
      "concurrency", 1, 1, 64);
    const payloadBytes = boundedInteger(options.payloadBytes,
      "payloadBytes", 256, 0, 32768);
    const runId = String(options.runId || crypto.randomUUID());
    if (runId.length > 128)
      throw new RangeError("runId must contain at most 128 characters");

    const binding = env[targetBindings[target]];
    if (!binding)
      throw new Error(`queue binding ${targetBindings[target]} is unavailable`);
    const run = target === "acks" ? null : newRun(runId, count);
    if (run) runs.set(runId, run);

    const padding = "x".repeat(payloadBytes);
    const operationCount = Math.ceil(count / batchSize);
    const operationLatenciesMs = [];
    let nextOperation = 0;
    const started = performance.now();

    const publisher = async () => {
      while (true) {
        const operation = nextOperation++;
        if (operation >= operationCount) return;
        const first = operation * batchSize;
        const last = Math.min(count, first + batchSize);
        const queuedAtMs = Date.now();
        const bodies = [];
        for (let sequence = first; sequence < last; sequence++) {
          bodies.push({
            benchmarkVersion: 1,
            runId,
            sequence,
            expectedCount: count,
            queuedAtMs,
            padding,
          });
        }
        const operationStarted = performance.now();
        if (batchSize === 1) {
          await binding.send(bodies[0]);
        } else {
          await binding.sendBatch(bodies.map((body) => ({ body })));
        }
        operationLatenciesMs.push(performance.now() - operationStarted);
      }
    };

    const publishers = [];
    for (let index = 0; index < Math.min(concurrency, operationCount); index++)
      publishers.push(publisher());
    await Promise.all(publishers);

    const durationMs = performance.now() - started;
    if (run) run.publishCompletedAtMs = Date.now();
    return Response.json({
      runId,
      target,
      count,
      payloadBytes,
      batchSize,
      concurrency,
      operations: operationCount,
      durationMs: round(durationMs),
      messagesPerSecond: durationMs > 0
        ? round(count * 1000 / durationMs)
        : null,
      operationAckMs: summarize(operationLatenciesMs),
    });
  } catch (error) {
    return Response.json({ error: error.message }, { status: 400 });
  }
}

export default {
  queue(batch) {
    consumeBatch(batch);
  },

  async fetch(request, env) {
    const url = new URL(request.url);

    // Preserved only so the pre-native binary can be used as a same-VM
    // benchmark control. Current celld never emits this request.
    if (url.hostname === "queue.celld.invalid" &&
        request.headers.get("celld-event") === "queue") {
      const batch = await request.json();
      consumeBatch({ ...batch, messages: batch.messages.map((message) => ({
        ...message,
        timestamp: new Date(message.timestamp),
      })) });
      return Response.json({ processed: batch.messages.length });
    }

    if (request.method === "POST" && url.pathname === "/benchmark/publish")
      return publishBenchmark(request, env);

    // The external high-resolution probe uses the same method, connection,
    // JSON parsing, and response shape without touching a queue. Subtracting
    // this distribution estimates the queue binding's contribution.
    if (request.method === "POST" && url.pathname === "/benchmark/noop") {
      await request.json();
      return Response.json({ ok: true });
    }

    if (request.method === "GET" && url.pathname === "/benchmark/status") {
      const run = runs.get(url.searchParams.get("runId"));
      return run
        ? Response.json(runStatus(run))
        : Response.json({ error: "unknown runId" }, { status: 404 });
    }

    return Response.json({
      benchmark: "celld queue bindings",
      publish: "POST /benchmark/publish",
      noop: "POST /benchmark/noop",
      status: "GET /benchmark/status?runId=...",
    });
  },
};
