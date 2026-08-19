# TursoStream pack format v1

All integers are unsigned big-endian. Byte ranges are half-open
`[offset, offset + length)`. Reserved bytes must be zero. A pack is a 256-byte
header, one or more independently compressed LZ4-frame chunks, three contiguous
index sections, and a 256-byte trailer.

## Fixed header (256 bytes)

| Offset | Bytes | Field |
| ---: | ---: | --- |
| 0 | 8 | Magic `TSPACK01` |
| 8 | 2 | Format version (`1`) |
| 10 | 2 | Header size (`256`) |
| 12 | 4 | Flags; bit 0 means collapsed history |
| 16 | 4 | SQLite page size |
| 20 | 1 | Kind: base `1`, delta `2` |
| 21 | 1 | Reserved |
| 22 | 2 | Database-ID byte length |
| 24 | 16 | Generation |
| 40 | 8 | Minimum commit sequence |
| 48 | 8 | Maximum commit sequence |
| 56 | 8 | Stored page-version count |
| 64 | 4 | Commit count |
| 68 | 4 | Chunk count |
| 72 | 184 | UTF-8 database ID followed by zero padding |

## Decoded page record

Each chunk expands to complete fixed-size records.

| Offset | Bytes | Field |
| ---: | ---: | --- |
| 0 | 8 | Commit sequence |
| 8 | 8 | WAL frame number or snapshot ordinal |
| 16 | 4 | One-based page number |
| 20 | 4 | Database size in pages after the commit |
| 24 | 8 | Reserved |
| 32 | `page_size` | SQLite page bytes |

The decoded record size is therefore `32 + page_size`.

## Index sections

Every section begins with a 16-byte header: eight-byte magic, two-byte entry
size, two reserved bytes, and a four-byte entry count.

| Section | Magic | Entry bytes | Entry fields |
| --- | --- | ---: | --- |
| Page versions | `TSPPAGE1` | 40 | page number (4), chunk ID (4), commit sequence (8), frame number (8), decoded record offset (4), reserved (4), pack record ordinal (8) |
| Commits | `TSPCMIT1` | 40 | commit sequence (8), first frame (8), last frame (8), first record ordinal (8), stored record count (4), database size in pages (4) |
| Chunks | `TSPCHNK1` | 96 | chunk ID (4), codec ID (1), reserved (3), compressed offset (8), compressed length (8), decoded size (4), record count (4), first record ordinal (8), first commit (8), last commit (8), compressed SHA-256 (32), reserved (8) |

Page versions are sorted by `(page, commit, frame)`. Commits, chunks, record
ordinals, decoded offsets, and compressed ranges are contiguous. Base packs
must index exactly one occurrence of every page in
`1..=database_size_pages`.

## Fixed trailer (256 bytes)

| Offset | Bytes | Field |
| ---: | ---: | --- |
| 0 | 8 | Magic `TSPTRLR1` |
| 8 | 2 | Format version (`1`) |
| 10 | 2 | Trailer size (`256`) |
| 12 | 4 | Flags |
| 16 | 4 | SQLite page size |
| 20 | 1 | Pack kind |
| 21 | 3 | Reserved |
| 24 | 8 | Complete object size |
| 32 | 16 | Page-index offset and length |
| 48 | 16 | Commit-directory offset and length |
| 64 | 16 | Chunk-directory offset and length |
| 80 | 8 | Minimum commit sequence |
| 88 | 8 | Maximum commit sequence |
| 96 | 8 | Stored page-version count |
| 104 | 4 | Commit count |
| 108 | 4 | Chunk count |
| 112 | 32 | Header SHA-256 |
| 144 | 32 | Combined-index SHA-256 |
| 176 | 32 | Pack root SHA-256 |
| 208 | 16 | Generation |
| 224 | 32 | SHA-256 of the UTF-8 database ID |

## Hash domains

| Digest | Input |
| --- | --- |
| Object SHA-256 | Every byte in the complete pack |
| Header SHA-256 | The exact 256-byte header |
| Index SHA-256 | Page, commit, and chunk sections concatenated in that order |
| Chunk SHA-256 | Exact compressed LZ4-frame bytes |
| Pack root | SHA-256 of `TursoStream pack root v1\0`, trailer bytes `0..176`, then trailer bytes `208..256` |

The manifest stores both the complete-object digest and pack root. The root is
the staged-read trust anchor: it commits to lineage, header and index digests,
and the per-chunk digests carried by the index.

## Reader limits

| Resource | v1 limit |
| --- | ---: |
| Encoded object | 64 MiB |
| Aggregate decoded records | 64 MiB |
| Combined index | 16 MiB |
| One encoded chunk | 512 KiB |
| One decoded chunk | 256 KiB |
| Configured chunk target | 64, 128, or 256 KiB range (inclusive) |
| SQLite page size | Power of two from 512 through 65,536 bytes |

A v1 manifest names one complete base pack. Initial snapshots must therefore
fit the 64 MiB aggregate decoded-record limit, including the 32-byte record
header for every page; preparation rejects larger images before reading pages.

Readers checked-multiply record count by record size before decompression,
check the sum of declared chunk decoded sizes, and require exact-size LZ4
output. Preserve mode requires at least one stored page in each commit;
collapsed mode retains commit/frame/database-size metadata even when a commit
has no surviving stored pages.

## Staged verification

| Stage | Fetch | State and checks |
| ---: | --- | --- |
| 1 | Final 256 bytes | `PackFooterV1::decode_for_ref` matches object size, lineage, ranges, counts, and root to a `PackRefV1`, producing `VerifiedPackFooterV1`. |
| 2 | `verified_footer.index_range()` | `decode_index` verifies the index hash, directory structure, aggregate limit, base coverage, and actual minimum/maximum pages against the same reference, producing `VerifiedPackLayoutV1`. |
| 3 | No bytes | Look up a page version and obtain its exact compressed range from the verified layout. |
| 4 | One compressed range | `VerifiedPackLayoutV1::decode_chunk` verifies compressed length and hash, bounded decompression, record count, page locator, commit metadata, and reserved bytes. |

Complete-object decoding uses the same index/layout validation. The explicitly
named `decode_unverified` header, footer, and index parsers exist for diagnostics
and fuzzing; callers performing staged reads should use the verified state
transition above.
