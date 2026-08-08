# LLM summary queue to JSONL

This celld Worker exposes `POST /work`. It accepts a JSON object, summarizes it
through the documented exe.dev LLM integration, persists the enriched record
to a celld queue, and appends the consumed record to a JSONL file.

The current Luna model exposed by the integration is `gpt-5.6-luna` (there is
no `gpt-6-luna` in the live model list). Luna's Responses API currently
requires list-form `input`, `store: false`, and `stream: true`; `index.js`
parses the resulting SSE stream.

celld Workers intentionally have no filesystem authority. The queue consumer
therefore calls `jsonl-sink.py`, a loopback-only sidecar that owns the file.
It fsyncs each line before responding and deduplicates by `workId`, including
after restart. If celld cannot reach the sink, the message is retried and can
eventually enter the queue DLQ rather than being acknowledged and lost.

## Run it

The VM must have the default `llm` integration attached. Verify that with:

```sh
curl https://llm.int.exe.xyz/v1/models | jq '.data[].id'
```

Then run from the repository root:

```sh
cargo build -p celld
./examples/llm-queue-jsonl/run-demo.sh
```

The demo starts temporary local NATS and celld processes, calls `/work`, waits
for the consumer, and prints the appended record. It also verifies HTTP input
validation, a confirmed JetStream consumer ACK, and idempotent handling of a
duplicate delivery. JSONL accumulates at:

```text
/home/exedev/llm-queue-output/work.jsonl
```

Override it with `JSONL_OUTPUT_FILE=/absolute/path/work.jsonl`. The runner does
not truncate an existing file.

A manual request looks like:

```sh
curl -X POST http://127.0.0.1:19687/work \
  -H 'content-type: application/json' \
  -d '{"customer":"Acme","orders":3,"status":"healthy"}'
```

The HTTP response is returned only after the LLM response and JetStream
persistence ACK. File append happens asynchronously through the queue.

## Deployment boundary

`wrangler.jsonc` declares the producer, consumer, capacity, gateway URL, model,
and sink URL. Replace `JSONL_SINK_TOKEN` for a non-demo deployment and keep the
sink bound to a private interface.

This local-file design is appropriate for one celld node. With multiple celld
consumer nodes, a loopback sink produces one file per node. Use a single
private sink service or durable database if all consumers must append to one
global log. The queue is at least once; the sink's `workId` deduplication makes
the append idempotent, but the file itself is not replicated by celld or NATS.
