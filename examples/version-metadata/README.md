# Version metadata

This Worker logs the same celld binary metadata through both supported binding
names when its isolate starts:

- `env.CELLD_VERSION_METADATA` is always present.
- `env.CF_VERSION_METADATA` is the Cloudflare-compatible alias configured by
  `version_metadata.binding` in `wrangler.jsonc`.

Deploy it like the other examples:

```sh
celld deploy . --bucket s3://my-cells-bucket
```

After a node loads the deployment, its logs include output like this (the
version, commit, and timestamp depend on the celld binary):

```text
INFO cell_console: env.CELLD_VERSION_METADATA {"id":"0.1.0+g9b21a50e4c17","tag":"v0.1.0","timestamp":"2026-08-08T14:21:09.000Z"}
INFO cell_console: env.CF_VERSION_METADATA {"id":"0.1.0+g9b21a50e4c17","tag":"v0.1.0","timestamp":"2026-08-08T14:21:09.000Z"}
```

An HTTP request returns both values and confirms they are the same frozen
object inside the isolate:

```json
{
  "celld": {
    "id": "0.1.0+g9b21a50e4c17",
    "tag": "v0.1.0",
    "timestamp": "2026-08-08T14:21:09.000Z"
  },
  "cloudflare": {
    "id": "0.1.0+g9b21a50e4c17",
    "tag": "v0.1.0",
    "timestamp": "2026-08-08T14:21:09.000Z"
  },
  "sameObject": true,
  "frozen": true
}
```

Cloudflare uses this object for Worker deployment metadata. celld deliberately
uses the same shape for the binary hosting the isolate, so deploying Worker
code alone does not change these values.
