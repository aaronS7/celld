# Pack v1 fuzzing

Compile the fuzz workspace with:

```sh
cargo check --manifest-path crates/turso-stream/fuzz/Cargo.toml --all-targets
```

Seed a manual libFuzzer campaign directly from the versioned golden fixture
directory:

```sh
cd crates/turso-stream
cargo fuzz run decode_pack_v1 tests/fixtures/turso-stream-v1
```

The target exercises complete-object, fixed-header, footer, unverified-index,
manifest-bound layout, and exact chunk parsers. Normal `cargo test` retains a
bounded deterministic mutation suite so CI does not require `cargo-fuzz`.
