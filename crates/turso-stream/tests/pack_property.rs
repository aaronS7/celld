use std::{
    collections::{BTreeMap, BTreeSet},
    panic::catch_unwind,
};

mod support;

use celld_turso_stream::format::{
    decode_pack_v1, decode_pack_v1_for_ref, encode_pack_v1, ByteRangeV1, CommitSeq, DatabaseId,
    DecodedPackCommitV1, FormatError, Generation, ManifestV1, ManifestV1Params, ObjectKey,
    PackCommitV1, PackFooterV1, PackHistoryV1, PackKindV1, PackOptionsV1, PackPageV1, PackRefV1,
    PackRefV1Params, PackV1Params, Revision, DEFAULT_CHUNK_TARGET_BYTES_V1,
    MIN_CHUNK_TARGET_BYTES_V1, PACK_HEADER_SIZE_V1, PACK_TRAILER_SIZE_V1,
};
use proptest::prelude::*;
use support::pack_wire::{
    build_authenticated_pack, build_compact_aggregate_limit_pack, WireCommit, WirePage,
};

const GOLDEN_MANIFEST: &[u8] = include_bytes!("fixtures/turso-stream-v1/manifest.json");
const GOLDEN_BASE: &[u8] = include_bytes!("fixtures/turso-stream-v1/base.tsp");
const GOLDEN_DELTA_11: &[u8] = include_bytes!("fixtures/turso-stream-v1/delta-11.tsp");
const GOLDEN_DELTA_12: &[u8] = include_bytes!("fixtures/turso-stream-v1/delta-12.tsp");

fn database_id() -> DatabaseId {
    DatabaseId::parse("pack-tests").unwrap()
}

fn generation() -> Generation {
    Generation::from_bytes([0x5a; 16]).unwrap()
}

fn page(frame: u64, number: u32, page_size: usize, value: u8) -> PackPageV1 {
    PackPageV1::new(frame, number, vec![value; page_size]).unwrap()
}

fn pack(
    kind: PackKindV1,
    page_size: u32,
    commits: Vec<PackCommitV1>,
    options: PackOptionsV1,
) -> celld_turso_stream::format::EncodedPackV1 {
    encode_pack_v1(PackV1Params {
        database_id: database_id(),
        generation: generation(),
        kind,
        page_size,
        commits,
        options,
    })
    .unwrap()
}

fn object_range(bytes: &[u8], range: ByteRangeV1) -> &[u8] {
    &bytes[range.offset() as usize..range.end() as usize]
}

fn assert_decoded_commit(decoded: &DecodedPackCommitV1, source: &PackCommitV1) {
    assert_eq!(decoded.commit_seq(), source.commit_seq());
    assert_eq!(decoded.database_size_pages(), source.database_size_pages());
    assert_eq!(
        decoded.first_frame_number(),
        source.pages()[0].frame_number()
    );
    assert_eq!(
        decoded.last_frame_number(),
        source.pages().last().unwrap().frame_number()
    );
    assert_eq!(decoded.stored_pages().len(), source.pages().len());
    for (actual, expected) in decoded.stored_pages().iter().zip(source.pages()) {
        assert_eq!(actual.commit_seq(), source.commit_seq());
        assert_eq!(actual.frame_number(), expected.frame_number());
        assert_eq!(actual.page_number(), expected.page_number());
        assert_eq!(actual.bytes(), expected.bytes());
    }
}

#[test]
fn pack_every_sqlite_page_size_round_trips_byte_for_byte() {
    for page_size in [512, 1_024, 2_048, 4_096, 8_192, 16_384, 32_768, 65_536] {
        let commit = PackCommitV1::new(
            CommitSeq::new(7),
            3,
            vec![
                page(11, 1, page_size, 0x11),
                page(12, 2, page_size, 0x22),
                page(13, 3, page_size, 0x33),
            ],
        )
        .unwrap();
        let encoded = pack(
            PackKindV1::Base,
            page_size as u32,
            vec![commit.clone()],
            PackOptionsV1::default(),
        );
        let decoded = decode_pack_v1(encoded.bytes()).unwrap();
        assert_eq!(decoded.commits().len(), 1);
        assert_decoded_commit(&decoded.commits()[0], &commit);
        assert_eq!(decoded.header().page_size(), page_size as u32);
        assert_eq!(decoded.sha256(), encoded.sha256());
        decode_pack_v1_for_ref(&encoded.pack_ref().unwrap(), encoded.bytes()).unwrap();
    }
}

#[test]
fn pack_repeated_pages_and_commit_sizes_round_trip() {
    let commits = vec![
        PackCommitV1::new(
            CommitSeq::new(20),
            4,
            vec![page(100, 2, 4_096, 1), page(101, 4, 4_096, 2)],
        )
        .unwrap(),
        PackCommitV1::new(
            CommitSeq::new(21),
            3,
            vec![
                page(102, 2, 4_096, 3),
                page(103, 2, 4_096, 4),
                page(104, 1, 4_096, 5),
            ],
        )
        .unwrap(),
    ];
    let encoded = pack(
        PackKindV1::Delta,
        4_096,
        commits.clone(),
        PackOptionsV1::default(),
    );
    let decoded = decode_pack_v1(encoded.bytes()).unwrap();
    assert_eq!(decoded.commits().len(), commits.len());
    for (actual, expected) in decoded.commits().iter().zip(&commits) {
        assert_decoded_commit(actual, expected);
    }

    let versions = decoded.index().page_versions_for(2);
    assert_eq!(versions.len(), 3);
    assert_eq!(
        decoded
            .index()
            .find_page(2, CommitSeq::new(21))
            .unwrap()
            .frame_number(),
        103
    );
    assert_eq!(decoded.index().commits()[1].database_size_pages(), 3);
}

#[test]
fn pack_one_chunk_decodes_from_only_footer_index_and_chunk_ranges() {
    let pages = (1..=40)
        .map(|number| page(number as u64, number, 4_096, number as u8))
        .collect();
    let encoded = pack(
        PackKindV1::Base,
        4_096,
        vec![PackCommitV1::new(CommitSeq::new(9), 40, pages).unwrap()],
        PackOptionsV1::new(MIN_CHUNK_TARGET_BYTES_V1).unwrap(),
    );
    assert!(encoded.index().chunks().len() > 1);

    let bytes = encoded.bytes();
    let trailer_range = PackFooterV1::trailer_range(bytes.len() as u64).unwrap();
    let reference = encoded.pack_ref().unwrap();
    let footer = PackFooterV1::decode_for_ref(
        bytes.len() as u64,
        object_range(bytes, trailer_range),
        &reference,
    )
    .unwrap();
    let layout = footer
        .clone()
        .decode_index(object_range(bytes, footer.index_range()))
        .unwrap();
    let locator = layout.index().find_page(33, CommitSeq::new(9)).unwrap();
    let chunk_id = locator.chunk_id();
    let decoded = layout
        .decode_chunk(
            chunk_id,
            object_range(bytes, layout.chunk_range(chunk_id).unwrap()),
        )
        .unwrap();
    let found = decoded
        .pages()
        .iter()
        .find(|record| record.page_number() == 33)
        .unwrap();
    assert_eq!(found.bytes(), vec![33; 4_096]);
}

#[test]
fn pack_footer_first_verification_binds_manifest_lineage() {
    let encoded = pack(
        PackKindV1::Base,
        512,
        vec![PackCommitV1::new(CommitSeq::new(3), 1, vec![page(1, 1, 512, 9)]).unwrap()],
        PackOptionsV1::default(),
    );
    let reference = encoded.pack_ref().unwrap();
    let wrong_database = DatabaseId::parse("other-database").unwrap();
    let object_key = ObjectKey::pack(&wrong_database, reference.sha256());
    let wrong_reference = PackRefV1::new(PackRefV1Params {
        database_id: wrong_database,
        generation: reference.generation(),
        kind: reference.kind(),
        min_commit_seq: reference.min_commit_seq(),
        max_commit_seq: reference.max_commit_seq(),
        object_key,
        sha256: reference.sha256(),
        root_sha256: reference.root_sha256(),
        size_bytes: reference.size_bytes(),
        index_range: reference.index_range(),
        min_page_number: reference.min_page_number(),
        max_page_number: reference.max_page_number(),
        page_version_count: reference.page_version_count(),
    })
    .unwrap();
    let trailer = PackFooterV1::trailer_range(encoded.bytes().len() as u64).unwrap();
    assert!(matches!(
        PackFooterV1::decode_for_ref(
            encoded.bytes().len() as u64,
            object_range(encoded.bytes(), trailer),
            &wrong_reference,
        ),
        Err(FormatError::LineageMismatch {
            field: "pack trailer"
        })
    ));
}

#[test]
fn pack_verified_index_binding_rejects_a_stale_page_summary() {
    let base = pack(
        PackKindV1::Base,
        512,
        vec![PackCommitV1::new(
            CommitSeq::new(10),
            2,
            vec![page(1, 1, 512, 1), page(2, 2, 512, 2)],
        )
        .unwrap()],
        PackOptionsV1::default(),
    );
    let delta = pack(
        PackKindV1::Delta,
        512,
        vec![PackCommitV1::new(CommitSeq::new(11), 2, vec![page(3, 1, 512, 3)]).unwrap()],
        PackOptionsV1::default(),
    );
    let actual = delta.pack_ref().unwrap();
    let stale_summary = PackRefV1::new(PackRefV1Params {
        database_id: actual.database_id().clone(),
        generation: actual.generation(),
        kind: actual.kind(),
        min_commit_seq: actual.min_commit_seq(),
        max_commit_seq: actual.max_commit_seq(),
        object_key: actual.object_key().clone(),
        sha256: actual.sha256(),
        root_sha256: actual.root_sha256(),
        size_bytes: actual.size_bytes(),
        index_range: actual.index_range(),
        min_page_number: 2,
        max_page_number: 2,
        page_version_count: actual.page_version_count(),
    })
    .unwrap();

    ManifestV1::new(ManifestV1Params {
        database_id: database_id(),
        generation: generation(),
        revision: Revision::new(1),
        commit_seq: CommitSeq::new(11),
        page_size: 512,
        database_size_pages: 2,
        base_pack: base.pack_ref().unwrap(),
        delta_packs: vec![stale_summary.clone()],
        page_one: base.page_one_locator().unwrap(),
    })
    .expect("the stale summary currently makes the base page-one locator look current");

    let trailer = PackFooterV1::trailer_range(delta.bytes().len() as u64).unwrap();
    let footer = PackFooterV1::decode_for_ref(
        delta.bytes().len() as u64,
        object_range(delta.bytes(), trailer),
        &stale_summary,
    )
    .unwrap();
    assert!(matches!(
        footer
            .clone()
            .decode_index(object_range(delta.bytes(), footer.index_range())),
        Err(FormatError::InvalidPackBytes {
            section: "index",
            reason: "page summary does not match the manifest reference"
        })
    ));
}

#[test]
fn pack_aggregate_decoded_limit_is_rejected_while_binding_the_index() {
    let fixture = build_compact_aggregate_limit_pack();
    assert!(fixture.bytes.len() < 256 * 1024);
    let trailer = PackFooterV1::trailer_range(fixture.bytes.len() as u64).unwrap();
    let footer = PackFooterV1::decode_for_ref(
        fixture.bytes.len() as u64,
        object_range(&fixture.bytes, trailer),
        &fixture.reference,
    )
    .unwrap();
    let error = footer
        .clone()
        .decode_index(object_range(&fixture.bytes, footer.index_range()))
        .expect_err("aggregate limit must fail before any chunk is fetched");
    assert!(matches!(
        error,
        FormatError::PackLimitExceeded {
            resource: "decoded pack",
            ..
        }
    ));
    assert!(matches!(
        decode_pack_v1_for_ref(&fixture.reference, &fixture.bytes),
        Err(FormatError::PackLimitExceeded {
            resource: "decoded pack",
            ..
        })
    ));
}

#[test]
fn pack_authenticated_base_with_duplicate_and_missing_pages_is_rejected() {
    let source_pages = vec![page(1, 1, 512, 1), page(2, 1, 512, 2), page(3, 3, 512, 3)];
    let source = PackCommitV1::new(CommitSeq::new(1), 3, source_pages).unwrap();
    assert!(encode_pack_v1(PackV1Params {
        database_id: database_id(),
        generation: generation(),
        kind: PackKindV1::Base,
        page_size: 512,
        commits: vec![source],
        options: PackOptionsV1::default(),
    })
    .is_err());

    let fixture = build_authenticated_pack(
        PackKindV1::Base,
        512,
        vec![WireCommit {
            commit_seq: 1,
            database_size_pages: 3,
            pages: vec![
                WirePage {
                    frame_number: 1,
                    page_number: 1,
                    bytes: vec![1; 512],
                },
                WirePage {
                    frame_number: 2,
                    page_number: 1,
                    bytes: vec![2; 512],
                },
                WirePage {
                    frame_number: 3,
                    page_number: 3,
                    bytes: vec![3; 512],
                },
            ],
        }],
    );
    let trailer = PackFooterV1::trailer_range(fixture.bytes.len() as u64).unwrap();
    let footer = PackFooterV1::decode_for_ref(
        fixture.bytes.len() as u64,
        object_range(&fixture.bytes, trailer),
        &fixture.reference,
    )
    .unwrap();
    assert!(matches!(
        footer
            .clone()
            .decode_index(object_range(&fixture.bytes, footer.index_range())),
        Err(FormatError::InvalidPackBytes {
            section: "index",
            reason: "base pack must index every database page exactly once"
        })
    ));
    for result in [
        decode_pack_v1(&fixture.bytes),
        decode_pack_v1_for_ref(&fixture.reference, &fixture.bytes),
    ] {
        assert!(matches!(
            result,
            Err(FormatError::InvalidPackBytes {
                section: "index",
                reason: "base pack must index every database page exactly once"
            })
        ));
    }
}

#[test]
fn pack_collapse_mode_requires_an_explicit_option_and_drops_superseded_versions() {
    let commits = vec![
        PackCommitV1::new(
            CommitSeq::new(1),
            2,
            vec![page(1, 1, 512, 1), page(2, 2, 512, 2)],
        )
        .unwrap(),
        PackCommitV1::new(
            CommitSeq::new(2),
            2,
            vec![page(3, 1, 512, 3), page(4, 2, 512, 4)],
        )
        .unwrap(),
    ];
    let preserved = pack(
        PackKindV1::Delta,
        512,
        commits.clone(),
        PackOptionsV1::default(),
    );
    assert_eq!(preserved.index().page_versions().len(), 4);

    let options = PackOptionsV1::new(DEFAULT_CHUNK_TARGET_BYTES_V1)
        .unwrap()
        .with_history(PackHistoryV1::Collapse);
    let collapsed = pack(PackKindV1::Delta, 512, commits, options);
    assert_eq!(collapsed.header().history(), PackHistoryV1::Collapse);
    assert_eq!(collapsed.index().page_versions().len(), 2);
    assert_eq!(collapsed.index().commits()[0].record_count(), 0);
    let decoded = decode_pack_v1(collapsed.bytes()).unwrap();
    assert!(decoded.commits()[0].stored_pages().is_empty());
    assert_eq!(decoded.commits()[1].stored_pages().len(), 2);
    assert!(PackCommitV1::new(CommitSeq::new(3), 2, Vec::new()).is_err());
}

#[test]
fn pack_duplicate_commits_offsets_truncation_bad_indexes_and_bit_flips_fail_closed() {
    let duplicate = encode_pack_v1(PackV1Params {
        database_id: database_id(),
        generation: generation(),
        kind: PackKindV1::Delta,
        page_size: 512,
        commits: vec![
            PackCommitV1::new(CommitSeq::new(4), 1, vec![page(1, 1, 512, 1)]).unwrap(),
            PackCommitV1::new(CommitSeq::new(4), 1, vec![page(2, 1, 512, 2)]).unwrap(),
        ],
        options: PackOptionsV1::default(),
    });
    assert!(matches!(
        duplicate,
        Err(FormatError::DuplicateCommit { .. })
    ));

    let encoded = pack(
        PackKindV1::Base,
        512,
        vec![PackCommitV1::new(CommitSeq::new(5), 1, vec![page(1, 1, 512, 7)]).unwrap()],
        PackOptionsV1::default(),
    );
    for length in 0..encoded.bytes().len() {
        assert!(decode_pack_v1(&encoded.bytes()[..length]).is_err());
    }

    let mut overflow = encoded.bytes().to_vec();
    let trailer = overflow.len() - PACK_TRAILER_SIZE_V1;
    overflow[trailer + 32..trailer + 40].copy_from_slice(&u64::MAX.to_be_bytes());
    assert!(decode_pack_v1(&overflow).is_err());

    let mut bad_index = encoded.bytes().to_vec();
    bad_index[encoded.footer().index_range().offset() as usize + 16] ^= 0x40;
    assert!(matches!(
        decode_pack_v1(&bad_index),
        Err(FormatError::HashMismatch {
            object: "pack index"
        })
    ));

    for offset in 0..encoded.bytes().len() {
        let mut changed = encoded.bytes().to_vec();
        changed[offset] ^= 1;
        assert!(
            decode_pack_v1(&changed).is_err(),
            "bit flip at byte {offset} was not detected"
        );
    }
}

#[test]
fn pack_footer_parser_rejects_adversarial_buffers_and_authenticated_mutations() {
    let object_size = GOLDEN_BASE.len() as u64;
    let footer_range = PackFooterV1::trailer_range(object_size).unwrap();
    let footer = object_range(GOLDEN_BASE, footer_range);

    let adversarial = [
        Vec::new(),
        vec![0; PACK_TRAILER_SIZE_V1 - 1],
        vec![0; PACK_TRAILER_SIZE_V1],
        vec![0xff; PACK_TRAILER_SIZE_V1],
        vec![0; PACK_TRAILER_SIZE_V1 + 1],
        GOLDEN_BASE[..PACK_TRAILER_SIZE_V1].to_vec(),
    ];
    for bytes in adversarial {
        let result = catch_unwind(|| PackFooterV1::decode_unverified(object_size, &bytes));
        assert!(
            result.is_ok(),
            "footer parser panicked on {} bytes",
            bytes.len()
        );
        assert!(result.unwrap().is_err());
    }

    for offset in 0..footer.len() {
        let mut changed = footer.to_vec();
        changed[offset] ^= 0x80;
        assert!(
            PackFooterV1::decode_unverified(object_size, &changed).is_err(),
            "authenticated footer mutation at byte {offset} was accepted"
        );
    }
}

#[test]
fn pack_golden_object_mutations_fail_closed_without_panics() {
    let manifest = ManifestV1::decode(GOLDEN_MANIFEST).unwrap();
    let fixtures = [
        (GOLDEN_BASE, manifest.base_pack()),
        (GOLDEN_DELTA_11, &manifest.delta_packs()[1]),
        (GOLDEN_DELTA_12, &manifest.delta_packs()[0]),
    ];
    for (bytes, reference) in fixtures {
        decode_pack_v1_for_ref(reference, bytes).expect("unmodified golden pack is valid");
        for offset in 0..bytes.len() {
            let mut changed = bytes.to_vec();
            changed[offset] ^= 1;
            let result = catch_unwind(|| decode_pack_v1(&changed));
            assert!(result.is_ok(), "full parser panicked at mutation {offset}");
            assert!(
                result.unwrap().is_err(),
                "golden mutation at byte {offset} was accepted"
            );
        }
    }
}

#[test]
fn pack_fixed_fields_are_big_endian_and_ranges_are_absolute() {
    let encoded = pack(
        PackKindV1::Base,
        4_096,
        vec![PackCommitV1::new(CommitSeq::new(0x0102), 1, vec![page(7, 1, 4_096, 1)]).unwrap()],
        PackOptionsV1::default(),
    );
    assert_eq!(&encoded.bytes()[..8], b"TSPACK01");
    assert_eq!(&encoded.bytes()[8..10], &[0, 1]);
    assert_eq!(&encoded.bytes()[16..20], &[0, 0, 0x10, 0]);
    assert_eq!(&encoded.bytes()[40..48], &[0, 0, 0, 0, 0, 0, 1, 2]);
    assert!(encoded.index().chunks()[0].compressed_range().offset() >= PACK_HEADER_SIZE_V1 as u64);
}

#[test]
fn pack_deterministic_histories_cross_every_chunk_target_multiple_times() {
    let source_pages: Vec<_> = (0..320)
        .map(|index| {
            let frame = index as u64 + 1;
            let page_number = index % 160 + 1;
            page(frame, page_number, 4_096, index as u8)
        })
        .collect();
    for chunk_target in [64 * 1024, 128 * 1024, 256 * 1024] {
        for history in [PackHistoryV1::Preserve, PackHistoryV1::Collapse] {
            let encoded = pack(
                PackKindV1::Delta,
                4_096,
                vec![PackCommitV1::new(CommitSeq::new(1), 160, source_pages.clone()).unwrap()],
                PackOptionsV1::new(chunk_target)
                    .unwrap()
                    .with_history(history),
            );
            assert!(encoded.index().chunks().len() > 1);
            let decoded = decode_pack_v1_for_ref(&encoded.pack_ref().unwrap(), encoded.bytes())
                .expect("multi-boundary pack decodes");
            let expected_records = match history {
                PackHistoryV1::Preserve => 320,
                PackHistoryV1::Collapse => 160,
            };
            assert_eq!(decoded.commits()[0].stored_pages().len(), expected_records);
        }
    }
}

fn sqlite_page_size() -> impl Strategy<Value = u32> {
    prop_oneof![
        Just(512),
        Just(1_024),
        Just(2_048),
        Just(4_096),
        Just(8_192),
        Just(16_384),
        Just(32_768),
        Just(65_536),
    ]
}

fn chunk_target() -> impl Strategy<Value = u32> {
    prop_oneof![Just(64 * 1024), Just(128 * 1024), Just(256 * 1024)]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn pack_valid_random_delta_histories_round_trip(
        transactions in prop::collection::vec(
            prop::collection::vec((1u32..=8, any::<u8>()), 1..=4),
            1..=16,
        ),
        page_size in sqlite_page_size(),
        chunk_target in chunk_target(),
        collapse in any::<bool>(),
    ) {
        let mut frame_number = 0u64;
        let commits: Vec<_> = transactions
            .iter()
            .enumerate()
            .map(|(commit_index, transaction)| {
                let pages = transaction
                    .iter()
                    .map(|(page_number, value)| {
                        frame_number += 1;
                        page(
                            frame_number,
                            *page_number,
                            page_size as usize,
                            *value,
                        )
                    })
                    .collect();
                PackCommitV1::new(CommitSeq::new(commit_index as u64 + 1), 8, pages).unwrap()
            })
            .collect();
        let history = if collapse {
            PackHistoryV1::Collapse
        } else {
            PackHistoryV1::Preserve
        };
        let encoded = pack(
            PackKindV1::Delta,
            page_size,
            commits.clone(),
            PackOptionsV1::new(chunk_target).unwrap().with_history(history),
        );
        let decoded = decode_pack_v1(encoded.bytes()).unwrap();
        prop_assert_eq!(decoded.commits().len(), commits.len());

        let retained: BTreeSet<_> = if collapse {
            let mut newest = BTreeMap::new();
            for (commit_index, commit) in commits.iter().enumerate() {
                for (page_index, page) in commit.pages().iter().enumerate() {
                    newest.insert(page.page_number(), (commit_index, page_index));
                }
            }
            newest.into_values().collect()
        } else {
            commits
                .iter()
                .enumerate()
                .flat_map(|(commit_index, commit)| {
                    (0..commit.pages().len()).map(move |page_index| (commit_index, page_index))
                })
                .collect()
        };

        for (commit_index, (actual, source)) in
            decoded.commits().iter().zip(&commits).enumerate()
        {
            prop_assert_eq!(actual.commit_seq(), source.commit_seq());
            prop_assert_eq!(
                actual.database_size_pages(),
                source.database_size_pages()
            );
            prop_assert_eq!(
                actual.first_frame_number(),
                source.pages()[0].frame_number()
            );
            prop_assert_eq!(
                actual.last_frame_number(),
                source.pages().last().unwrap().frame_number()
            );
            let expected: Vec<_> = source
                .pages()
                .iter()
                .enumerate()
                .filter(|(page_index, _)| retained.contains(&(commit_index, *page_index)))
                .map(|(_, page)| page)
                .collect();
            prop_assert_eq!(actual.stored_pages().len(), expected.len());
            for (actual_page, source_page) in actual.stored_pages().iter().zip(expected) {
                prop_assert_eq!(actual_page.commit_seq(), source.commit_seq());
                prop_assert_eq!(actual_page.frame_number(), source_page.frame_number());
                prop_assert_eq!(actual_page.page_number(), source_page.page_number());
                prop_assert_eq!(actual_page.bytes(), source_page.bytes());
            }
        }
    }

    #[test]
    fn pack_arbitrary_objects_never_panic(bytes in prop::collection::vec(any::<u8>(), 0..16_384)) {
        prop_assert!(catch_unwind(|| decode_pack_v1(&bytes)).is_ok());
    }
}
