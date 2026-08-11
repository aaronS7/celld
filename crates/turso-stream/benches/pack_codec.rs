use std::hint::black_box;

use celld_turso_stream::format::{
    decode_pack_v1, encode_pack_v1, CommitSeq, DatabaseId, EncodedPackV1, Generation, PackCommitV1,
    PackFooterV1, PackHistoryV1, PackKindV1, PackOptionsV1, PackPageV1, PackV1Params,
};
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};

const PAGE_SIZE: usize = 4_096;
const BASE_LOGICAL_BYTES: usize = 8 * 1024 * 1024;

#[derive(Clone, Copy)]
enum Payload {
    Compressible,
    PseudoRandom,
}

impl Payload {
    const fn label(self) -> &'static str {
        match self {
            Self::Compressible => "compressible",
            Self::PseudoRandom => "pseudo-random",
        }
    }
}

fn page_bytes(page_size: usize, page_number: u32, salt: u64, payload: Payload) -> Vec<u8> {
    match payload {
        Payload::Compressible => vec![(page_number as u8).wrapping_add(salt as u8); page_size],
        Payload::PseudoRandom => {
            let mut state = salt
                ^ u64::from(page_number).wrapping_mul(0x9e37_79b9_7f4a_7c15)
                ^ 0xd1b5_4a32_d192_ed03;
            let mut bytes = Vec::with_capacity(page_size);
            for _ in 0..page_size {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                bytes.push(state as u8);
            }
            bytes
        }
    }
}

fn pack_page(
    frame_number: u64,
    page_number: u32,
    page_size: usize,
    salt: u64,
    payload: Payload,
) -> PackPageV1 {
    PackPageV1::new(
        frame_number,
        page_number,
        page_bytes(page_size, page_number, salt, payload),
    )
    .unwrap()
}

fn params(
    kind: PackKindV1,
    page_size: u32,
    commits: Vec<PackCommitV1>,
    chunk_target: u32,
    history: PackHistoryV1,
) -> PackV1Params {
    PackV1Params {
        database_id: DatabaseId::parse("pack-codec-benchmark").unwrap(),
        generation: Generation::from_bytes([0x42; 16]).unwrap(),
        kind,
        page_size,
        commits,
        options: PackOptionsV1::new(chunk_target)
            .unwrap()
            .with_history(history),
    }
}

fn base_params(payload: Payload) -> PackV1Params {
    let page_count = BASE_LOGICAL_BYTES / PAGE_SIZE;
    let pages = (1..=page_count)
        .map(|page_number| {
            pack_page(
                page_number as u64,
                page_number as u32,
                PAGE_SIZE,
                0xfeed_face,
                payload,
            )
        })
        .collect();
    params(
        PackKindV1::Base,
        PAGE_SIZE as u32,
        vec![PackCommitV1::new(CommitSeq::new(1), page_count as u32, pages).unwrap()],
        128 * 1024,
        PackHistoryV1::Preserve,
    )
}

fn hot_delta_commits(payload: Payload) -> Vec<PackCommitV1> {
    let mut frame_number = 0u64;
    (0..16)
        .map(|commit_index| {
            let pages = (1..=64)
                .map(|page_number| {
                    frame_number += 1;
                    pack_page(
                        frame_number,
                        page_number,
                        PAGE_SIZE,
                        commit_index + 1,
                        payload,
                    )
                })
                .collect();
            PackCommitV1::new(CommitSeq::new(commit_index + 1), 64, pages).unwrap()
        })
        .collect()
}

fn report_size(case: &str, logical_bytes: usize, encoded: &EncodedPackV1) {
    println!(
        "pack_codec metric case={case} logical_bytes={logical_bytes} encoded_bytes={} encoded_over_logical={:.6}",
        encoded.bytes().len(),
        encoded.bytes().len() as f64 / logical_bytes as f64
    );
}

fn object_range(bytes: &[u8], range: celld_turso_stream::format::ByteRangeV1) -> &[u8] {
    &bytes[range.offset() as usize..range.end() as usize]
}

fn bench_base(c: &mut Criterion) {
    let mut group = c.benchmark_group("pack_codec/v1/base-8mib-page4096-chunk128k");
    group.throughput(Throughput::Bytes(BASE_LOGICAL_BYTES as u64));
    for payload in [Payload::Compressible, Payload::PseudoRandom] {
        let source = base_params(payload);
        let encoded = encode_pack_v1(source.clone()).unwrap();
        report_size(payload.label(), BASE_LOGICAL_BYTES, &encoded);
        group.bench_with_input(
            BenchmarkId::new("encode", payload.label()),
            &source,
            |b, source| {
                b.iter(|| encode_pack_v1(black_box(source.clone())).unwrap());
            },
        );
        group.bench_with_input(
            BenchmarkId::new("full-decode", payload.label()),
            &encoded,
            |b, encoded| {
                b.iter(|| decode_pack_v1(black_box(encoded.bytes())).unwrap());
            },
        );
    }
    group.finish();
}

fn bench_hot_delta(c: &mut Criterion) {
    let logical_bytes = 16 * 64 * PAGE_SIZE;
    let commits = hot_delta_commits(Payload::PseudoRandom);
    let mut group = c.benchmark_group("pack_codec/v1/hot-delta-16x64-page4096-chunk128k");
    group.throughput(Throughput::Bytes(logical_bytes as u64));
    for history in [PackHistoryV1::Preserve, PackHistoryV1::Collapse] {
        let label = match history {
            PackHistoryV1::Preserve => "preserve",
            PackHistoryV1::Collapse => "collapse",
        };
        let source = params(
            PackKindV1::Delta,
            PAGE_SIZE as u32,
            commits.clone(),
            128 * 1024,
            history,
        );
        let encoded = encode_pack_v1(source.clone()).unwrap();
        report_size(label, logical_bytes, &encoded);
        group.bench_with_input(BenchmarkId::new("encode", label), &source, |b, source| {
            b.iter(|| encode_pack_v1(black_box(source.clone())).unwrap());
        });
        group.bench_with_input(
            BenchmarkId::new("full-decode", label),
            &encoded,
            |b, encoded| {
                b.iter(|| decode_pack_v1(black_box(encoded.bytes())).unwrap());
            },
        );
    }
    group.finish();
}

fn bench_footer_and_index(c: &mut Criterion) {
    let encoded = encode_pack_v1(base_params(Payload::PseudoRandom)).unwrap();
    let reference = encoded.pack_ref().unwrap();
    let trailer_range = PackFooterV1::trailer_range(encoded.bytes().len() as u64).unwrap();
    let trailer = object_range(encoded.bytes(), trailer_range);
    let index = object_range(encoded.bytes(), reference.index_range());
    let verified_bytes = trailer.len() + index.len();
    let mut group = c.benchmark_group("pack_codec/v1/staged-layout-verification");
    group.throughput(Throughput::Bytes(verified_bytes as u64));
    group.bench_function("footer-plus-index/pseudo-random", |b| {
        b.iter(|| {
            PackFooterV1::decode_for_ref(
                black_box(encoded.bytes().len() as u64),
                black_box(trailer),
                black_box(&reference),
            )
            .unwrap()
            .decode_index(black_box(index))
            .unwrap()
        });
    });
    group.finish();
}

fn chunk_pack(target: u32, payload: Payload) -> EncodedPackV1 {
    let page_size = 512usize;
    let pages = (1..=600)
        .map(|page_number| {
            pack_page(
                page_number as u64,
                page_number,
                page_size,
                u64::from(target),
                payload,
            )
        })
        .collect();
    encode_pack_v1(params(
        PackKindV1::Delta,
        page_size as u32,
        vec![PackCommitV1::new(CommitSeq::new(1), 600, pages).unwrap()],
        target,
        PackHistoryV1::Preserve,
    ))
    .unwrap()
}

fn bench_chunks(c: &mut Criterion) {
    for target in [64 * 1024, 128 * 1024, 256 * 1024] {
        for payload in [Payload::Compressible, Payload::PseudoRandom] {
            let encoded = chunk_pack(target, payload);
            let reference = encoded.pack_ref().unwrap();
            let trailer_range = PackFooterV1::trailer_range(encoded.bytes().len() as u64).unwrap();
            let verified = PackFooterV1::decode_for_ref(
                encoded.bytes().len() as u64,
                object_range(encoded.bytes(), trailer_range),
                &reference,
            )
            .unwrap();
            let index_range = verified.index_range();
            let layout = verified
                .decode_index(object_range(encoded.bytes(), index_range))
                .unwrap();
            let chunk = layout.index().chunks()[0];
            let compressed = object_range(encoded.bytes(), chunk.compressed_range());
            let mut group = c.benchmark_group(format!(
                "pack_codec/v1/chunk-verify-decompress/target-{}k",
                target / 1024
            ));
            group.throughput(Throughput::Bytes(u64::from(chunk.uncompressed_size())));
            group.bench_function(payload.label(), |b| {
                b.iter(|| {
                    layout
                        .decode_chunk(black_box(chunk.id()), black_box(compressed))
                        .unwrap()
                });
            });
            group.finish();
        }
    }
}

fn bench_lookup(c: &mut Criterion) {
    let version_count = 8_192usize;
    let pages = (0..version_count)
        .map(|index| {
            pack_page(
                index as u64 + 1,
                1,
                512,
                index as u64,
                Payload::Compressible,
            )
        })
        .collect();
    let encoded = encode_pack_v1(params(
        PackKindV1::Delta,
        512,
        vec![PackCommitV1::new(CommitSeq::new(1), 1, pages).unwrap()],
        128 * 1024,
        PackHistoryV1::Preserve,
    ))
    .unwrap();
    let mut group = c.benchmark_group("pack_codec/v1/page-lookup");
    group.bench_function(
        BenchmarkId::new("newest-visible", format!("versions-{version_count}")),
        |b| {
            b.iter(|| {
                encoded
                    .index()
                    .find_page(black_box(1), black_box(CommitSeq::new(1)))
                    .unwrap()
            });
        },
    );
    group.finish();
}

criterion_group!(
    pack_codec,
    bench_base,
    bench_hot_delta,
    bench_footer_and_index,
    bench_chunks,
    bench_lookup
);
criterion_main!(pack_codec);
