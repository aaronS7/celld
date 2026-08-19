use std::{
    fs,
    panic::catch_unwind,
    path::{Path, PathBuf},
    str,
};

use celld_turso_stream::format::{
    decode_pack_v1, decode_pack_v1_for_ref, encode_pack_v1, ByteRangeV1, CommitSeq, DatabaseId,
    FormatError, Generation, HeadV1, ManifestV1, ManifestV1Params, ObjectKey, PackCommitV1,
    PackKindV1, PackOptionsV1, PackPageV1, PackRefV1, PackRefV1Params, PackV1Params, PageLocatorV1,
    Revision, Sha256Hash, MAX_CHUNK_COMPRESSED_BYTES_V1, MAX_CHUNK_UNCOMPRESSED_BYTES_V1,
    MAX_DELTA_PACKS_V1, MAX_HEAD_BYTES_V1, MAX_INDEX_BYTES_V1, MAX_MANIFEST_BYTES_V1,
    MAX_PACK_BYTES_V1,
};

const GENERATION: &str = "0123456789abcdef0123456789abcdef";
const MANIFEST: &[u8] = include_bytes!("fixtures/turso-stream-v1/manifest.json");
const HEAD: &[u8] = include_bytes!("fixtures/turso-stream-v1/head.json");
const BASE_PACK: &[u8] = include_bytes!("fixtures/turso-stream-v1/base.tsp");
const DELTA_11_PACK: &[u8] = include_bytes!("fixtures/turso-stream-v1/delta-11.tsp");
const DELTA_12_PACK: &[u8] = include_bytes!("fixtures/turso-stream-v1/delta-12.tsp");

fn database_id() -> DatabaseId {
    DatabaseId::parse("tenant-a").expect("test database ID is valid")
}

fn generation() -> Generation {
    Generation::parse(GENERATION).expect("test generation is valid")
}

fn hash(byte: u8) -> Sha256Hash {
    Sha256Hash::from_bytes([byte; 32])
}

#[derive(Clone, Copy)]
struct PageSummary {
    minimum: u32,
    maximum: u32,
    versions: u64,
}

const fn pages(minimum: u32, maximum: u32, versions: u64) -> PageSummary {
    PageSummary {
        minimum,
        maximum,
        versions,
    }
}

fn pack_for(
    database_id: DatabaseId,
    generation: Generation,
    kind: PackKindV1,
    min_commit_seq: u64,
    max_commit_seq: u64,
    hash_byte: u8,
    pages: PageSummary,
) -> PackRefV1 {
    let sha256 = hash(hash_byte);
    let size_bytes = if kind == PackKindV1::Base {
        16_384
    } else {
        8_192
    };
    let index_range = if kind == PackKindV1::Base {
        ByteRangeV1::new(15_000, 1_128).expect("base index range is valid")
    } else {
        ByteRangeV1::new(7_000, 936).expect("delta index range is valid")
    };
    PackRefV1::new(PackRefV1Params {
        object_key: ObjectKey::pack(&database_id, sha256),
        database_id,
        generation,
        kind,
        min_commit_seq: CommitSeq::new(min_commit_seq),
        max_commit_seq: CommitSeq::new(max_commit_seq),
        sha256,
        root_sha256: sha256,
        size_bytes,
        index_range,
        min_page_number: pages.minimum,
        max_page_number: pages.maximum,
        page_version_count: pages.versions,
    })
    .expect("test pack is valid")
}

fn pack(
    kind: PackKindV1,
    min_commit_seq: u64,
    max_commit_seq: u64,
    hash_byte: u8,
    pages: PageSummary,
) -> PackRefV1 {
    pack_for(
        database_id(),
        generation(),
        kind,
        min_commit_seq,
        max_commit_seq,
        hash_byte,
        pages,
    )
}

fn locator(
    pack_hash_byte: u8,
    commit_seq: u64,
    range: ByteRangeV1,
    uncompressed_size: u32,
    page_offset: u32,
) -> PageLocatorV1 {
    PageLocatorV1::new(
        hash(pack_hash_byte),
        CommitSeq::new(commit_seq),
        range,
        hash(0xaa),
        uncompressed_size,
        page_offset,
    )
    .expect("test page locator is structurally valid")
}

fn valid_manifest_params() -> ManifestV1Params {
    ManifestV1Params {
        database_id: database_id(),
        generation: generation(),
        revision: Revision::new(7),
        commit_seq: CommitSeq::new(12),
        page_size: 4_096,
        database_size_pages: 3,
        base_pack: pack(PackKindV1::Base, 10, 10, 0x11, pages(1, 3, 3)),
        delta_packs: vec![
            pack(PackKindV1::Delta, 12, 12, 0x33, pages(1, 1, 1)),
            pack(PackKindV1::Delta, 11, 11, 0x22, pages(2, 3, 2)),
        ],
        page_one: locator(
            0x33,
            12,
            ByteRangeV1::new(128, 1_024).expect("chunk range is valid"),
            4_096,
            0,
        ),
    }
}

fn valid_manifest() -> ManifestV1 {
    ManifestV1::decode(MANIFEST).expect("golden manifest is valid")
}

fn assert_pack_fixture(reference: &PackRefV1, bytes: &[u8]) {
    let decoded = decode_pack_v1_for_ref(reference, bytes).expect("golden pack decodes for ref");
    assert_eq!(decode_pack_v1(bytes).expect("golden pack decodes"), decoded);
    assert_eq!(decoded.sha256(), reference.sha256());
    let commits = decoded
        .commits()
        .iter()
        .map(|commit| {
            let pages = commit
                .stored_pages()
                .iter()
                .map(|page| {
                    PackPageV1::new(
                        page.frame_number(),
                        page.page_number(),
                        page.bytes().to_vec(),
                    )
                })
                .collect::<celld_turso_stream::format::Result<Vec<_>>>()?;
            PackCommitV1::new(commit.commit_seq(), commit.database_size_pages(), pages)
        })
        .collect::<celld_turso_stream::format::Result<Vec<_>>>()
        .expect("golden commits remain valid encoder inputs");
    let reencoded = encode_pack_v1(PackV1Params {
        database_id: decoded.header().database_id().clone(),
        generation: decoded.header().generation(),
        kind: decoded.header().kind(),
        page_size: decoded.header().page_size(),
        commits,
        options: PackOptionsV1::default().with_history(decoded.header().history()),
    })
    .expect("golden pack re-encodes");
    assert_eq!(reencoded.bytes(), bytes);
    assert_eq!(reencoded.pack_ref().expect("re-encoded ref"), *reference);
}

fn manifest_with_delta_count(delta_count: usize) -> celld_turso_stream::format::Result<ManifestV1> {
    let commit_seq = u64::try_from(delta_count).expect("test count fits u64");
    let newest_hash = u8::try_from(delta_count + 1).expect("test count fits u8");
    let delta_packs = (1..=delta_count)
        .rev()
        .map(|commit| {
            let commit = u64::try_from(commit).expect("test commit fits u64");
            let hash_byte = u8::try_from(commit + 1).expect("test hash byte fits u8");
            pack(PackKindV1::Delta, commit, commit, hash_byte, pages(1, 1, 1))
        })
        .collect();
    ManifestV1::new(ManifestV1Params {
        database_id: database_id(),
        generation: generation(),
        revision: Revision::new(1),
        commit_seq: CommitSeq::new(commit_seq),
        page_size: 4_096,
        database_size_pages: 3,
        base_pack: pack(PackKindV1::Base, 0, 0, 1, pages(1, 3, 3)),
        delta_packs,
        page_one: locator(
            newest_hash,
            commit_seq,
            ByteRangeV1::new(128, 1_024).expect("chunk range is valid"),
            4_096,
            0,
        ),
    })
}

fn replace_once(bytes: &[u8], from: &str, to: &str) -> Vec<u8> {
    str::from_utf8(bytes)
        .expect("fixture is UTF-8")
        .replacen(from, to, 1)
        .into_bytes()
}

fn append_root_field(bytes: &[u8]) -> Vec<u8> {
    assert!(bytes.ends_with(b"}\n"));
    let mut changed = bytes[..bytes.len() - 2].to_vec();
    changed.extend_from_slice(b",\"future_field\":true}\n");
    changed
}

fn decode_changed_head(replacements: &[(&str, &str)]) -> HeadV1 {
    let mut changed = str::from_utf8(HEAD).expect("fixture is UTF-8").to_owned();
    for (from, to) in replacements {
        assert!(changed.contains(from), "HEAD fixture must contain {from:?}");
        changed = changed.replace(from, to);
    }
    HeadV1::decode(changed.as_bytes()).expect("changed HEAD remains self-consistent")
}

fn rust_source_paths(root: &Path) -> Vec<PathBuf> {
    fn visit(directory: &Path, sources: &mut Vec<PathBuf>) {
        let entries = fs::read_dir(directory).expect("format source directory is readable");
        for entry in entries {
            let path = entry.expect("format source entry is readable").path();
            if path.is_dir() {
                visit(&path, sources);
            } else if path.extension().is_some_and(|extension| extension == "rs") {
                sources.push(path);
            }
        }
    }

    let mut sources = Vec::new();
    visit(root, &mut sources);
    sources.sort();
    sources
}

#[test]
fn format_golden_fixtures_round_trip_byte_for_byte() {
    let manifest = ManifestV1::decode(MANIFEST).expect("golden manifest decodes");
    assert_eq!(
        manifest.encode().expect("manifest encodes").bytes(),
        MANIFEST
    );
    assert_eq!(manifest.database_size_bytes(), 12_288);

    assert_pack_fixture(manifest.base_pack(), BASE_PACK);
    assert_pack_fixture(&manifest.delta_packs()[1], DELTA_11_PACK);
    assert_pack_fixture(&manifest.delta_packs()[0], DELTA_12_PACK);
    let newest = decode_pack_v1_for_ref(&manifest.delta_packs()[0], DELTA_12_PACK)
        .expect("newest delta decodes");
    let reencoded_newest = encode_pack_v1(PackV1Params {
        database_id: newest.header().database_id().clone(),
        generation: newest.header().generation(),
        kind: newest.header().kind(),
        page_size: newest.header().page_size(),
        commits: newest
            .commits()
            .iter()
            .map(|commit| {
                PackCommitV1::new(
                    commit.commit_seq(),
                    commit.database_size_pages(),
                    commit
                        .stored_pages()
                        .iter()
                        .map(|page| {
                            PackPageV1::new(
                                page.frame_number(),
                                page.page_number(),
                                page.bytes().to_vec(),
                            )
                            .unwrap()
                        })
                        .collect(),
                )
                .unwrap()
            })
            .collect(),
        options: PackOptionsV1::default(),
    })
    .expect("newest delta re-encodes");
    assert_eq!(
        reencoded_newest.page_one_locator().unwrap(),
        *manifest.page_one()
    );

    let head = HeadV1::decode(HEAD).expect("golden HEAD decodes");
    assert_eq!(head.encode().expect("HEAD encodes").bytes(), HEAD);
    assert_eq!(HeadV1::for_manifest(&manifest).expect("HEAD derives"), head);
    head.validate_manifest(&manifest)
        .expect("decoded manifest matches HEAD");
    assert_eq!(
        head.decode_manifest(MANIFEST)
            .expect("fetched manifest verifies"),
        manifest
    );
    assert_eq!(
        manifest.object_key().expect("manifest key"),
        *head.manifest_key()
    );
}

#[test]
fn format_rejects_unknown_fields_versions_and_noncanonical_json() {
    assert!(matches!(
        ManifestV1::decode(&append_root_field(MANIFEST)),
        Err(FormatError::Json { .. })
    ));
    assert!(matches!(
        HeadV1::decode(&append_root_field(HEAD)),
        Err(FormatError::Json { .. })
    ));

    let nested_unknown = replace_once(
        MANIFEST,
        "\"page_version_count\":3}",
        "\"page_version_count\":3,\"future_field\":true}",
    );
    assert!(matches!(
        ManifestV1::decode(&nested_unknown),
        Err(FormatError::Json { .. })
    ));

    for (bytes, kind) in [(MANIFEST, "manifest"), (HEAD, "HEAD")] {
        let changed = replace_once(bytes, "\"format_version\":1", "\"format_version\":2");
        let error = if kind == "manifest" {
            ManifestV1::decode(&changed).expect_err("unknown manifest version must fail")
        } else {
            HeadV1::decode(&changed).expect_err("unknown HEAD version must fail")
        };
        assert!(matches!(
            error,
            FormatError::UnsupportedVersion {
                found: 2,
                supported: 1,
                ..
            }
        ));
    }

    let huge_version = replace_once(
        MANIFEST,
        "\"format_version\":1",
        "\"format_version\":18446744073709551615",
    );
    assert!(matches!(
        ManifestV1::decode(&huge_version),
        Err(FormatError::UnsupportedVersion {
            found: u64::MAX,
            ..
        })
    ));

    assert!(matches!(
        ManifestV1::decode(&MANIFEST[..MANIFEST.len() - 1]),
        Err(FormatError::NonCanonicalJson { kind: "manifest" })
    ));
    let mut leading_space = vec![b' '];
    leading_space.extend_from_slice(HEAD);
    assert!(matches!(
        HeadV1::decode(&leading_space),
        Err(FormatError::NonCanonicalJson { kind: "HEAD" })
    ));

    let reordered_head = replace_once(
        HEAD,
        "{\"format_version\":1,\"database_id\":\"tenant-a\"",
        "{\"database_id\":\"tenant-a\",\"format_version\":1",
    );
    assert!(matches!(
        HeadV1::decode(&reordered_head),
        Err(FormatError::NonCanonicalJson { kind: "HEAD" })
    ));
}

#[test]
fn format_identifiers_hashes_and_object_keys_are_strict() {
    assert_eq!(
        DatabaseId::parse("a.b-c_9").expect("valid ID").as_str(),
        "a.b-c_9"
    );
    for invalid in ["", "-tenant", "tenant/a", "tenant a", "téntant", "."] {
        assert!(matches!(
            DatabaseId::parse(invalid),
            Err(FormatError::InvalidIdentifier { kind: "database" })
        ));
    }
    assert!(DatabaseId::parse("a".repeat(129)).is_err());

    assert!(matches!(
        Generation::from_bytes([0; 16]),
        Err(FormatError::InvalidIdentifier { kind: "generation" })
    ));
    assert!(Generation::parse(&GENERATION.to_uppercase()).is_err());
    assert!(Generation::parse("01").is_err());
    assert_eq!(generation().to_string(), GENERATION);

    let lowercase_hash = "ab".repeat(32);
    assert_eq!(
        Sha256Hash::parse(&lowercase_hash)
            .expect("valid hash")
            .to_string(),
        lowercase_hash
    );
    assert!(matches!(
        Sha256Hash::parse(&"AB".repeat(32)),
        Err(FormatError::InvalidSha256)
    ));
    assert!(Sha256Hash::parse("00").is_err());

    for invalid in [
        "/absolute",
        "trailing/",
        "double//slash",
        "dot/../segment",
        "dot/./segment",
        "back\\slash",
        "has space",
        "unicodé",
    ] {
        assert!(matches!(
            ObjectKey::parse(invalid),
            Err(FormatError::InvalidObjectKey { .. })
        ));
    }
    assert!(ObjectKey::parse("a".repeat(1_025)).is_err());
    assert_eq!(
        ObjectKey::head(&database_id()).as_str(),
        "databases/tenant-a/HEAD"
    );
    assert_eq!(
        ObjectKey::pack(&database_id(), hash(0xab)).as_str(),
        format!("databases/tenant-a/packs/ab/{}.tsp", "ab".repeat(32))
    );
}

#[test]
fn format_counters_and_ranges_fail_closed_on_overflow() {
    assert!(matches!(
        Revision::MAX.checked_next(),
        Err(FormatError::CounterOverflow {
            counter: "revision"
        })
    ));
    assert!(matches!(
        CommitSeq::MAX.checked_next(),
        Err(FormatError::CounterOverflow {
            counter: "commit sequence"
        })
    ));
    assert_eq!(
        Revision::new(41)
            .checked_next()
            .expect("next revision")
            .get(),
        42
    );
    assert!(ByteRangeV1::new(0, 0).is_err());
    assert!(ByteRangeV1::new(u64::MAX, 1).is_err());
    assert_eq!(
        ByteRangeV1::new(u64::MAX - 1, 1)
            .expect("boundary range")
            .end(),
        u64::MAX
    );

    let base = pack(PackKindV1::Base, u64::MAX, u64::MAX, 1, pages(1, 3, 3));
    let delta = pack(PackKindV1::Delta, u64::MAX, u64::MAX, 2, pages(1, 1, 1));
    let error = ManifestV1::new(ManifestV1Params {
        database_id: database_id(),
        generation: generation(),
        revision: Revision::MAX,
        commit_seq: CommitSeq::MAX,
        page_size: 4_096,
        database_size_pages: 3,
        base_pack: base,
        delta_packs: vec![delta],
        page_one: locator(
            1,
            u64::MAX,
            ByteRangeV1::new(128, 1_024).expect("chunk range"),
            4_096,
            0,
        ),
    })
    .expect_err("commit sequence overflow must fail");
    assert!(matches!(
        error,
        FormatError::CounterOverflow {
            counter: "commit sequence"
        }
    ));
}

#[test]
fn format_manifest_rejects_invalid_page_and_database_sizes() {
    for page_size in [0, 511, 513, 65_537] {
        let mut params = valid_manifest_params();
        params.page_size = page_size;
        assert!(matches!(
            ManifestV1::new(params),
            Err(FormatError::InvalidPageSize { page_size: found }) if found == page_size
        ));
    }

    let mut empty = valid_manifest_params();
    empty.database_size_pages = 0;
    assert!(matches!(
        ManifestV1::new(empty),
        Err(FormatError::InvalidDatabaseSize)
    ));

    let mut minimum = valid_manifest_params();
    minimum.page_size = 512;
    minimum.page_one = locator(
        0x33,
        12,
        ByteRangeV1::new(128, 1_024).expect("chunk range"),
        512,
        0,
    );
    ManifestV1::new(minimum).expect("512-byte pages are valid");

    let mut maximum = valid_manifest_params();
    maximum.page_size = 65_536;
    maximum.page_one = locator(
        0x33,
        12,
        ByteRangeV1::new(128, 1_024).expect("chunk range"),
        65_536,
        0,
    );
    ManifestV1::new(maximum).expect("65536-byte pages are valid");
}

#[test]
fn format_pack_references_reject_invalid_keys_ranges_and_summaries() {
    let sha256 = hash(1);
    let wrong_key = PackRefV1::new(PackRefV1Params {
        database_id: database_id(),
        generation: generation(),
        kind: PackKindV1::Base,
        min_commit_seq: CommitSeq::new(10),
        max_commit_seq: CommitSeq::new(10),
        object_key: ObjectKey::pack(&database_id(), hash(2)),
        sha256,
        root_sha256: sha256,
        size_bytes: 16_384,
        index_range: ByteRangeV1::new(15_000, 1_128).expect("index range"),
        min_page_number: 1,
        max_page_number: 3,
        page_version_count: 3,
    });
    assert!(matches!(
        wrong_key,
        Err(FormatError::ObjectKeyMismatch { object: "pack" })
    ));

    let mut params = PackRefV1Params {
        database_id: database_id(),
        generation: generation(),
        kind: PackKindV1::Base,
        min_commit_seq: CommitSeq::new(10),
        max_commit_seq: CommitSeq::new(10),
        object_key: ObjectKey::pack(&database_id(), sha256),
        sha256,
        root_sha256: sha256,
        size_bytes: 1_000,
        index_range: ByteRangeV1::new(900, 200).expect("standalone range is valid"),
        min_page_number: 1,
        max_page_number: 3,
        page_version_count: 3,
    };
    assert!(matches!(
        PackRefV1::new(params.clone()),
        Err(FormatError::InvalidRange {
            field: "pack index"
        })
    ));

    params.size_bytes = 16_384;
    params.index_range = ByteRangeV1::new(15_000, 1_128).expect("index range");
    params.max_commit_seq = CommitSeq::new(11);
    assert!(matches!(
        PackRefV1::new(params.clone()),
        Err(FormatError::InvalidPack { .. })
    ));

    params.max_commit_seq = CommitSeq::new(10);
    params.page_version_count = 2;
    assert!(matches!(
        PackRefV1::new(params.clone()),
        Err(FormatError::InvalidPack { .. })
    ));

    params.page_version_count = 3;
    params.size_bytes = 0;
    assert!(matches!(
        PackRefV1::new(params),
        Err(FormatError::InvalidPack { .. })
    ));

    let delta_hash = hash(3);
    assert!(matches!(
        PackRefV1::new(PackRefV1Params {
            database_id: database_id(),
            generation: generation(),
            kind: PackKindV1::Delta,
            min_commit_seq: CommitSeq::new(11),
            max_commit_seq: CommitSeq::new(11),
            object_key: ObjectKey::pack(&database_id(), delta_hash),
            sha256: delta_hash,
            root_sha256: delta_hash,
            size_bytes: 8_192,
            index_range: ByteRangeV1::new(7_000, 936).expect("index range"),
            min_page_number: 1,
            max_page_number: 3,
            page_version_count: 1,
        }),
        Err(FormatError::InvalidPack { .. })
    ));
}

#[test]
fn format_manifest_ranges_obey_reader_io_limits() {
    let sha256 = hash(0x55);
    let valid = PackRefV1Params {
        database_id: database_id(),
        generation: generation(),
        kind: PackKindV1::Base,
        min_commit_seq: CommitSeq::new(1),
        max_commit_seq: CommitSeq::new(1),
        object_key: ObjectKey::pack(&database_id(), sha256),
        sha256,
        root_sha256: sha256,
        size_bytes: 16_384,
        index_range: ByteRangeV1::new(15_000, 1_128).unwrap(),
        min_page_number: 1,
        max_page_number: 1,
        page_version_count: 1,
    };

    let mut oversized_object = valid.clone();
    oversized_object.size_bytes = MAX_PACK_BYTES_V1 + 1;
    assert!(matches!(
        PackRefV1::new(oversized_object),
        Err(FormatError::PackLimitExceeded {
            resource: "object",
            ..
        })
    ));

    let mut oversized_index = valid.clone();
    oversized_index.size_bytes = MAX_INDEX_BYTES_V1 + 1 + 512;
    oversized_index.index_range = ByteRangeV1::new(257, MAX_INDEX_BYTES_V1 + 1).unwrap();
    assert!(matches!(
        PackRefV1::new(oversized_index),
        Err(FormatError::PackLimitExceeded {
            resource: "index",
            ..
        })
    ));

    let mut detached_index = valid;
    detached_index.index_range = ByteRangeV1::new(15_000, 1_000).unwrap();
    assert!(matches!(
        PackRefV1::new(detached_index),
        Err(FormatError::InvalidRange {
            field: "pack index"
        })
    ));

    assert!(matches!(
        PageLocatorV1::new(
            sha256,
            CommitSeq::new(1),
            ByteRangeV1::new(256, 1).unwrap(),
            sha256,
            MAX_CHUNK_UNCOMPRESSED_BYTES_V1 + 1,
            0,
        ),
        Err(FormatError::PackLimitExceeded {
            resource: "decoded chunk",
            ..
        })
    ));
    assert!(matches!(
        PageLocatorV1::new(
            sha256,
            CommitSeq::new(1),
            ByteRangeV1::new(256, MAX_CHUNK_COMPRESSED_BYTES_V1 + 1).unwrap(),
            sha256,
            512,
            0,
        ),
        Err(FormatError::PackLimitExceeded {
            resource: "compressed chunk",
            ..
        })
    ));
}

#[test]
fn format_manifest_rejects_wrong_lineage_order_gaps_duplicates_and_depth() {
    let mut wrong_database = valid_manifest_params();
    wrong_database.base_pack = pack_for(
        DatabaseId::parse("other-db").expect("other ID"),
        generation(),
        PackKindV1::Base,
        10,
        10,
        0x11,
        pages(1, 3, 3),
    );
    assert!(matches!(
        ManifestV1::new(wrong_database),
        Err(FormatError::LineageMismatch { .. })
    ));

    let other_generation =
        Generation::parse("fedcba9876543210fedcba9876543210").expect("other generation");
    let mut wrong_generation = valid_manifest_params();
    wrong_generation.base_pack = pack_for(
        database_id(),
        other_generation,
        PackKindV1::Base,
        10,
        10,
        1,
        pages(1, 3, 3),
    );
    assert!(matches!(
        ManifestV1::new(wrong_generation),
        Err(FormatError::LineageMismatch { .. })
    ));

    let mut wrong_kind = valid_manifest_params();
    wrong_kind.base_pack = pack(PackKindV1::Delta, 10, 10, 1, pages(1, 3, 3));
    assert!(matches!(
        ManifestV1::new(wrong_kind),
        Err(FormatError::InvalidPack { .. })
    ));

    let mut gap = valid_manifest_params();
    gap.commit_seq = CommitSeq::new(13);
    gap.delta_packs = vec![
        pack(PackKindV1::Delta, 13, 13, 3, pages(1, 1, 1)),
        pack(PackKindV1::Delta, 11, 11, 2, pages(2, 3, 2)),
    ];
    gap.page_one = locator(
        3,
        13,
        ByteRangeV1::new(128, 1_024).expect("chunk range"),
        4_096,
        0,
    );
    assert!(matches!(
        ManifestV1::new(gap),
        Err(FormatError::InvalidPack { .. })
    ));

    let mut wrong_order = valid_manifest_params();
    wrong_order.delta_packs.swap(0, 1);
    assert!(matches!(
        ManifestV1::new(wrong_order),
        Err(FormatError::InvalidPack { .. })
    ));

    let mut duplicate = valid_manifest_params();
    duplicate.delta_packs = vec![
        pack(PackKindV1::Delta, 12, 12, 2, pages(1, 1, 1)),
        pack(PackKindV1::Delta, 11, 11, 2, pages(2, 3, 2)),
    ];
    duplicate.page_one = locator(
        2,
        12,
        ByteRangeV1::new(128, 1_024).expect("chunk range"),
        4_096,
        0,
    );
    assert!(matches!(
        ManifestV1::new(duplicate),
        Err(FormatError::InvalidPack { .. })
    ));

    let error = manifest_with_delta_count(MAX_DELTA_PACKS_V1 + 1)
        .expect_err("unbounded delta chain must fail");
    assert!(matches!(
        error,
        FormatError::TooManyDeltaPacks {
            actual,
            maximum
        } if actual == MAX_DELTA_PACKS_V1 + 1 && maximum == MAX_DELTA_PACKS_V1
    ));
}

#[test]
fn format_page_one_locator_rejects_unknown_packs_and_invalid_bounds() {
    let mut unknown_pack = valid_manifest_params();
    unknown_pack.page_one = locator(
        9,
        12,
        ByteRangeV1::new(128, 1_024).expect("chunk range"),
        4_096,
        0,
    );
    assert!(matches!(
        ManifestV1::new(unknown_pack),
        Err(FormatError::InvalidPack { .. })
    ));

    let mut wrong_commit = valid_manifest_params();
    wrong_commit.page_one = locator(
        0x11,
        12,
        ByteRangeV1::new(128, 1_024).expect("chunk range"),
        4_096,
        0,
    );
    assert!(matches!(
        ManifestV1::new(wrong_commit),
        Err(FormatError::LineageMismatch { .. })
    ));

    let mut outside_pack = valid_manifest_params();
    outside_pack.page_one = locator(
        0x11,
        10,
        ByteRangeV1::new(16_000, 500).expect("standalone range is valid"),
        4_096,
        0,
    );
    assert!(matches!(
        ManifestV1::new(outside_pack),
        Err(FormatError::InvalidRange {
            field: "page-one chunk"
        })
    ));

    let mut overlapping_index = valid_manifest_params();
    overlapping_index.page_one = locator(
        0x33,
        12,
        ByteRangeV1::new(6_900, 200).expect("standalone range is valid"),
        4_096,
        0,
    );
    assert!(matches!(
        ManifestV1::new(overlapping_index),
        Err(FormatError::InvalidRange {
            field: "page-one chunk"
        })
    ));

    let mut decoded_overflow = valid_manifest_params();
    decoded_overflow.page_one = locator(
        0x33,
        12,
        ByteRangeV1::new(128, 1_024).expect("chunk range"),
        4_096,
        1,
    );
    assert!(matches!(
        ManifestV1::new(decoded_overflow),
        Err(FormatError::InvalidRange {
            field: "page-one decoded bytes"
        })
    ));

    assert!(matches!(
        PageLocatorV1::new(
            hash(1),
            CommitSeq::new(10),
            ByteRangeV1::new(1, 1).expect("range"),
            hash(2),
            0,
            0,
        ),
        Err(FormatError::InvalidPack { .. })
    ));
}

#[test]
fn format_page_one_locator_rejects_pack_without_page_one() {
    let mut params = valid_manifest_params();
    params.page_one = locator(
        0x22,
        11,
        ByteRangeV1::new(128, 1_024).expect("chunk range"),
        4_096,
        0,
    );

    assert!(matches!(
        ManifestV1::new(params),
        Err(FormatError::InvalidPack {
            reason: "page-one locator must reference the newest pack containing page one"
        })
    ));
}

#[test]
fn format_page_one_locator_rejects_stale_page_version() {
    let mut params = valid_manifest_params();
    params.page_one = locator(
        0x11,
        10,
        ByteRangeV1::new(128, 1_024).expect("chunk range"),
        4_096,
        0,
    );

    assert!(matches!(
        ManifestV1::new(params),
        Err(FormatError::InvalidPack {
            reason: "page-one locator must reference the newest pack containing page one"
        })
    ));
}

#[test]
fn format_page_one_locator_accepts_base_when_newer_packs_omit_page_one() {
    let mut params = valid_manifest_params();
    params.commit_seq = CommitSeq::new(11);
    params.delta_packs.remove(0);
    params.page_one = locator(
        0x11,
        10,
        ByteRangeV1::new(128, 1_024).expect("chunk range"),
        4_096,
        0,
    );

    ManifestV1::new(params).expect("base pack still contains the newest page-one version");
}

#[test]
fn format_head_and_manifest_hashes_fail_closed() {
    let actual_hash = Sha256Hash::digest(MANIFEST).to_string();
    let forged_hash = "ee".repeat(32);
    let forged_head_bytes = str::from_utf8(HEAD)
        .expect("fixture is UTF-8")
        .replace(&actual_hash, &forged_hash)
        .into_bytes();
    let forged_head =
        HeadV1::decode(&forged_head_bytes).expect("forged pointer is self-consistent");
    assert!(matches!(
        forged_head.validate_manifest(&valid_manifest()),
        Err(FormatError::HashMismatch { object: "manifest" })
    ));

    let mismatched_key = replace_once(HEAD, &actual_hash, &forged_hash);
    assert!(matches!(
        HeadV1::decode(&mismatched_key),
        Err(FormatError::ObjectKeyMismatch { object: "manifest" })
    ));

    let base_sha256 = valid_manifest().base_pack().sha256().to_string();
    let uppercase_manifest_hash = replace_once(
        MANIFEST,
        &format!("\"sha256\":\"{base_sha256}\""),
        &format!("\"sha256\":\"{}\"", base_sha256.to_uppercase()),
    );
    assert!(matches!(
        ManifestV1::decode(&uppercase_manifest_hash),
        Err(FormatError::InvalidSha256)
    ));

    let mut corrupt_manifest = MANIFEST.to_vec();
    let position = corrupt_manifest
        .iter()
        .position(|byte| *byte == b't')
        .expect("fixture contains a letter t");
    corrupt_manifest[position] = b'x';
    let head = HeadV1::decode(HEAD).expect("golden HEAD");
    assert!(matches!(
        head.decode_manifest(&corrupt_manifest),
        Err(FormatError::HashMismatch { object: "manifest" })
    ));
}

#[test]
fn format_head_rejects_each_manifest_lineage_mismatch() {
    let other_generation = "fedcba9876543210fedcba9876543210";
    let cases = [
        (
            decode_changed_head(&[("tenant-a", "other-db")]),
            "HEAD database ID",
        ),
        (
            decode_changed_head(&[(GENERATION, other_generation)]),
            "HEAD generation",
        ),
        (
            decode_changed_head(&[("\"revision\":7", "\"revision\":8"), ("/7-", "/8-")]),
            "HEAD revision",
        ),
        (
            decode_changed_head(&[("\"commit_seq\":12", "\"commit_seq\":13")]),
            "HEAD commit sequence",
        ),
    ];
    let manifest = valid_manifest();

    for (head, expected_field) in cases {
        assert!(matches!(
            head.validate_manifest(&manifest),
            Err(FormatError::LineageMismatch { field }) if field == expected_field
        ));
    }
}

#[test]
fn format_metadata_size_and_delta_depth_keep_work_bounded() {
    let maximum = manifest_with_delta_count(MAX_DELTA_PACKS_V1)
        .expect("maximum supported delta depth is valid");
    let encoded = maximum.encode().expect("maximum-depth manifest encodes");
    assert!(encoded.bytes().len() < 24 * 1024);
    assert!(encoded.bytes().len() <= MAX_MANIFEST_BYTES_V1);
    assert_eq!(
        ManifestV1::decode(encoded.bytes())
            .expect("maximum-depth manifest decodes")
            .delta_packs()
            .len(),
        MAX_DELTA_PACKS_V1
    );

    let oversized_manifest = vec![b' '; MAX_MANIFEST_BYTES_V1 + 1];
    assert!(matches!(
        ManifestV1::decode(&oversized_manifest),
        Err(FormatError::MetadataTooLarge {
            kind: "manifest",
            actual,
            maximum
        }) if actual == MAX_MANIFEST_BYTES_V1 + 1 && maximum == MAX_MANIFEST_BYTES_V1
    ));
    let oversized_head = vec![b' '; MAX_HEAD_BYTES_V1 + 1];
    assert!(matches!(
        HeadV1::decode(&oversized_head),
        Err(FormatError::MetadataTooLarge {
            kind: "HEAD",
            actual,
            maximum
        }) if actual == MAX_HEAD_BYTES_V1 + 1 && maximum == MAX_HEAD_BYTES_V1
    ));
}

#[test]
fn format_parsers_never_panic_on_arbitrary_bytes() {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    for length in 0..=256 {
        let mut input = vec![0; length];
        for byte in &mut input {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            *byte = state as u8;
        }
        assert!(catch_unwind(|| HeadV1::decode(&input)).is_ok());
        assert!(catch_unwind(|| ManifestV1::decode(&input)).is_ok());
    }
}

#[test]
fn format_source_boundary_has_no_runtime_or_remote_store_imports() {
    let format_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/format");
    let sources = rust_source_paths(&format_root);
    assert!(
        !sources.is_empty(),
        "format module must contain Rust sources"
    );

    for path in sources {
        let source = fs::read_to_string(&path).expect("format source is readable");
        let name = path
            .strip_prefix(&format_root)
            .expect("format source is below format root")
            .display();
        for forbidden in ["turso_core", "object_store", "tokio"] {
            assert!(
                !source.contains(forbidden),
                "format/{name} must not depend on {forbidden}"
            );
        }
    }
}
