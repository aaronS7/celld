# TursoStream v1 golden fixtures

These files freeze the canonical metadata and binary pack contracts established
by TS-001 and TS-002. `base.tsp` is a complete three-page snapshot at commit 10;
`delta-11.tsp` updates pages two and three; `delta-12.tsp` updates page one. The
manifest contains their real object hashes, roots, byte ranges, page summaries,
and newest page-one locator.

The binary object SHA-256 values are `099dc3d260b1083628f9bd89377d4c2c0afee53d755e0a4a1e7ba1045dbe373e`,
`e8c9a20996d526bb45355d23cd0d6e82d18a8174b9b01d1fb97975265326f759`,
and `3ac432d73380098a01b8b396b153498fc9dc03ad5b7eba738f26da62a29f9d0e`.
`manifest.json` has SHA-256
`bac80e2b5f6a93dd5078a582638039759a1432148248e9f335f0c9d266c59616`;
`head.json` names that hash and its derived object key. Tests decode and
deterministically re-encode every file byte-for-byte. Regenerate intentionally
with `cargo run -p celld-turso-stream --example generate_v1_fixtures`; an
incompatible wire change belongs in a new versioned fixture directory.
