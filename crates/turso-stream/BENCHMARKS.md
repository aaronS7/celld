# Pack codec benchmarks

Run the complete Criterion matrix with an optimized build:

```sh
cargo bench -p celld-turso-stream --bench pack_codec
```

Save a named baseline and compare a later run on the same machine:

```sh
cargo bench -p celld-turso-stream --bench pack_codec -- --save-baseline before
cargo bench -p celld-turso-stream --bench pack_codec -- --baseline before
```

The suite reports logical-byte throughput for encoding, full decoding, staged
footer/index verification, and exact chunk verification/decompression. Lookup
cases report latency. Setup lines named `pack_codec metric` report logical and
encoded byte counts; `encoded_over_logical` is the encoded-size compression
ratio. Benchmark paths start with `pack_codec/v1`, allowing a future codec
version to run the same case matrix under a sibling prefix.

Performance results are observational and are not CI thresholds. For a result
intended for comparison, record the CPU model and governor, physical/virtual
machine type, allocated vCPUs and memory, operating system, `rustc -Vv`, Git
revision and dirty state, Cargo profile, and whether other workloads were
present. Run the matrix three times after one warm-up run and report the three
Criterion estimates rather than selecting only the fastest run. Baselines are
meaningful only when that metadata and the host remain equivalent.

CI only smoke-runs benchmark code paths without timing gates:

```sh
cargo bench -p celld-turso-stream --bench pack_codec -- --test
```
