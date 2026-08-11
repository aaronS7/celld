use std::io::Write;

use celld_turso_stream::format::{
    ByteRangeV1, CommitSeq, DatabaseId, Generation, ObjectKey, PackKindV1, PackRefV1,
    PackRefV1Params, Sha256Hash, MAX_PACK_UNCOMPRESSED_BYTES_V1, PACK_HEADER_SIZE_V1,
    PACK_RECORD_HEADER_SIZE_V1, PACK_TRAILER_SIZE_V1,
};
use lz4_flex::frame::FrameEncoder;
use sha2::{Digest, Sha256};

const ROOT_DOMAIN: &[u8] = b"TursoStream pack root v1\0";
const PAGE_ENTRY_SIZE: usize = 40;
const COMMIT_ENTRY_SIZE: usize = 40;
const CHUNK_ENTRY_SIZE: usize = 96;

#[derive(Clone)]
pub struct WirePage {
    pub frame_number: u64,
    pub page_number: u32,
    pub bytes: Vec<u8>,
}

#[derive(Clone)]
pub struct WireCommit {
    pub commit_seq: u64,
    pub database_size_pages: u32,
    pub pages: Vec<WirePage>,
}

pub struct AuthenticatedWirePack {
    pub bytes: Vec<u8>,
    pub reference: PackRefV1,
}

#[derive(Clone, Copy)]
struct PageEntry {
    page_number: u32,
    chunk_id: u32,
    commit_seq: u64,
    frame_number: u64,
    record_offset: u32,
    record_index: u64,
}

#[derive(Clone, Copy)]
struct CommitEntry {
    commit_seq: u64,
    first_frame_number: u64,
    last_frame_number: u64,
    first_record_index: u64,
    record_count: u32,
    database_size_pages: u32,
}

struct ChunkEntry {
    id: u32,
    compressed: Vec<u8>,
    uncompressed_size: u32,
    record_count: u32,
    first_record_index: u64,
    first_commit_seq: u64,
    last_commit_seq: u64,
}

struct PackParts {
    kind: PackKindV1,
    page_size: u32,
    pages: Vec<PageEntry>,
    commits: Vec<CommitEntry>,
    chunks: Vec<ChunkEntry>,
}

pub fn build_authenticated_pack(
    kind: PackKindV1,
    page_size: u32,
    commits: Vec<WireCommit>,
) -> AuthenticatedWirePack {
    let record_size = PACK_RECORD_HEADER_SIZE_V1 + page_size as usize;
    let mut pages = Vec::new();
    let mut commit_entries = Vec::new();
    let mut chunks = Vec::new();
    let mut record_index = 0u64;

    for commit in &commits {
        let first_record_index = record_index;
        let mut decoded = Vec::with_capacity(commit.pages.len() * record_size);
        for page in &commit.pages {
            assert_eq!(page.bytes.len(), page_size as usize);
            let record_offset = u32::try_from(decoded.len()).unwrap();
            decoded.extend_from_slice(&commit.commit_seq.to_be_bytes());
            decoded.extend_from_slice(&page.frame_number.to_be_bytes());
            decoded.extend_from_slice(&page.page_number.to_be_bytes());
            decoded.extend_from_slice(&commit.database_size_pages.to_be_bytes());
            decoded.extend_from_slice(&[0; 8]);
            decoded.extend_from_slice(&page.bytes);
            pages.push(PageEntry {
                page_number: page.page_number,
                chunk_id: u32::try_from(chunks.len()).unwrap(),
                commit_seq: commit.commit_seq,
                frame_number: page.frame_number,
                record_offset,
                record_index,
            });
            record_index += 1;
        }
        let mut encoder = FrameEncoder::new(Vec::new());
        encoder.write_all(&decoded).unwrap();
        let compressed = encoder.finish().unwrap();
        chunks.push(ChunkEntry {
            id: u32::try_from(chunks.len()).unwrap(),
            compressed,
            uncompressed_size: u32::try_from(decoded.len()).unwrap(),
            record_count: u32::try_from(commit.pages.len()).unwrap(),
            first_record_index,
            first_commit_seq: commit.commit_seq,
            last_commit_seq: commit.commit_seq,
        });
        commit_entries.push(CommitEntry {
            commit_seq: commit.commit_seq,
            first_frame_number: commit.pages.first().unwrap().frame_number,
            last_frame_number: commit.pages.last().unwrap().frame_number,
            first_record_index,
            record_count: u32::try_from(commit.pages.len()).unwrap(),
            database_size_pages: commit.database_size_pages,
        });
    }

    assemble(PackParts {
        kind,
        page_size,
        pages,
        commits: commit_entries,
        chunks,
    })
}

pub fn build_compact_aggregate_limit_pack() -> AuthenticatedWirePack {
    let page_size = 65_536u32;
    let record_size = PACK_RECORD_HEADER_SIZE_V1 as u64 + u64::from(page_size);
    let record_count = MAX_PACK_UNCOMPRESSED_BYTES_V1 / record_size + 1;
    let records_per_chunk = 3u64;
    let mut pages = Vec::with_capacity(record_count as usize);
    let mut chunks = Vec::new();
    let mut first_record = 0u64;

    while first_record < record_count {
        let count = (record_count - first_record).min(records_per_chunk);
        let chunk_id = u32::try_from(chunks.len()).unwrap();
        for local in 0..count {
            let ordinal = first_record + local;
            pages.push(PageEntry {
                page_number: u32::try_from(ordinal + 1).unwrap(),
                chunk_id,
                commit_seq: 1,
                frame_number: ordinal + 1,
                record_offset: u32::try_from(local * record_size).unwrap(),
                record_index: ordinal,
            });
        }
        chunks.push(ChunkEntry {
            id: chunk_id,
            compressed: vec![chunk_id as u8],
            uncompressed_size: u32::try_from(count * record_size).unwrap(),
            record_count: u32::try_from(count).unwrap(),
            first_record_index: first_record,
            first_commit_seq: 1,
            last_commit_seq: 1,
        });
        first_record += count;
    }

    assemble(PackParts {
        kind: PackKindV1::Delta,
        page_size,
        pages,
        commits: vec![CommitEntry {
            commit_seq: 1,
            first_frame_number: 1,
            last_frame_number: record_count,
            first_record_index: 0,
            record_count: u32::try_from(record_count).unwrap(),
            database_size_pages: u32::try_from(record_count).unwrap(),
        }],
        chunks,
    })
}

fn assemble(mut parts: PackParts) -> AuthenticatedWirePack {
    let database_id = DatabaseId::parse("independent-wire-fixture").unwrap();
    let generation = Generation::from_bytes([0x6b; 16]).unwrap();
    parts
        .pages
        .sort_by_key(|entry| (entry.page_number, entry.commit_seq, entry.frame_number));

    let page_count = parts.pages.len() as u64;
    let commit_count = u32::try_from(parts.commits.len()).unwrap();
    let chunk_count = u32::try_from(parts.chunks.len()).unwrap();
    let min_commit_seq = parts.commits.first().unwrap().commit_seq;
    let max_commit_seq = parts.commits.last().unwrap().commit_seq;

    let mut header = [0; PACK_HEADER_SIZE_V1];
    header[..8].copy_from_slice(b"TSPACK01");
    header[8..10].copy_from_slice(&1u16.to_be_bytes());
    header[10..12].copy_from_slice(&(PACK_HEADER_SIZE_V1 as u16).to_be_bytes());
    header[16..20].copy_from_slice(&parts.page_size.to_be_bytes());
    header[20] = kind_id(parts.kind);
    header[22..24].copy_from_slice(&(database_id.as_str().len() as u16).to_be_bytes());
    header[24..40].copy_from_slice(generation.as_bytes());
    header[40..48].copy_from_slice(&min_commit_seq.to_be_bytes());
    header[48..56].copy_from_slice(&max_commit_seq.to_be_bytes());
    header[56..64].copy_from_slice(&page_count.to_be_bytes());
    header[64..68].copy_from_slice(&commit_count.to_be_bytes());
    header[68..72].copy_from_slice(&chunk_count.to_be_bytes());
    let database_id_end = 72 + database_id.as_str().len();
    header[72..database_id_end].copy_from_slice(database_id.as_str().as_bytes());

    let mut payload = Vec::new();
    let mut compressed_offset = PACK_HEADER_SIZE_V1 as u64;
    let mut chunk_ranges = Vec::with_capacity(parts.chunks.len());
    for chunk in &parts.chunks {
        let range = ByteRangeV1::new(compressed_offset, chunk.compressed.len() as u64).unwrap();
        compressed_offset = range.end();
        chunk_ranges.push(range);
        payload.extend_from_slice(&chunk.compressed);
    }

    let page_section = encode_page_section(&parts.pages);
    let commit_section = encode_commit_section(&parts.commits);
    let chunk_section = encode_chunk_section(&parts.chunks, &chunk_ranges);
    let page_range = ByteRangeV1::new(compressed_offset, page_section.len() as u64).unwrap();
    let commit_range = ByteRangeV1::new(page_range.end(), commit_section.len() as u64).unwrap();
    let chunk_range = ByteRangeV1::new(commit_range.end(), chunk_section.len() as u64).unwrap();
    let index_range =
        ByteRangeV1::new(page_range.offset(), chunk_range.end() - page_range.offset()).unwrap();

    let mut index = Vec::with_capacity(index_range.length() as usize);
    index.extend_from_slice(&page_section);
    index.extend_from_slice(&commit_section);
    index.extend_from_slice(&chunk_section);
    let object_size = chunk_range.end() + PACK_TRAILER_SIZE_V1 as u64;

    let mut trailer = [0; PACK_TRAILER_SIZE_V1];
    trailer[..8].copy_from_slice(b"TSPTRLR1");
    trailer[8..10].copy_from_slice(&1u16.to_be_bytes());
    trailer[10..12].copy_from_slice(&(PACK_TRAILER_SIZE_V1 as u16).to_be_bytes());
    trailer[16..20].copy_from_slice(&parts.page_size.to_be_bytes());
    trailer[20] = kind_id(parts.kind);
    trailer[24..32].copy_from_slice(&object_size.to_be_bytes());
    put_range(&mut trailer, 32, page_range);
    put_range(&mut trailer, 48, commit_range);
    put_range(&mut trailer, 64, chunk_range);
    trailer[80..88].copy_from_slice(&min_commit_seq.to_be_bytes());
    trailer[88..96].copy_from_slice(&max_commit_seq.to_be_bytes());
    trailer[96..104].copy_from_slice(&page_count.to_be_bytes());
    trailer[104..108].copy_from_slice(&commit_count.to_be_bytes());
    trailer[108..112].copy_from_slice(&chunk_count.to_be_bytes());
    trailer[112..144].copy_from_slice(Sha256Hash::digest(&header).as_bytes());
    trailer[144..176].copy_from_slice(Sha256Hash::digest(&index).as_bytes());
    trailer[208..224].copy_from_slice(generation.as_bytes());
    trailer[224..256]
        .copy_from_slice(Sha256Hash::digest(database_id.as_str().as_bytes()).as_bytes());
    let mut root_hasher = Sha256::new();
    root_hasher.update(ROOT_DOMAIN);
    root_hasher.update(&trailer[..176]);
    root_hasher.update(&trailer[208..]);
    let root = Sha256Hash::from_bytes(root_hasher.finalize().into());
    trailer[176..208].copy_from_slice(root.as_bytes());

    let mut bytes = Vec::with_capacity(object_size as usize);
    bytes.extend_from_slice(&header);
    bytes.extend_from_slice(&payload);
    bytes.extend_from_slice(&index);
    bytes.extend_from_slice(&trailer);
    assert_eq!(bytes.len() as u64, object_size);

    let sha256 = Sha256Hash::digest(&bytes);
    let minimum = parts.pages.first().unwrap().page_number;
    let maximum = parts.pages.last().unwrap().page_number;
    let reference = PackRefV1::new(PackRefV1Params {
        database_id: database_id.clone(),
        generation,
        kind: parts.kind,
        min_commit_seq: CommitSeq::new(min_commit_seq),
        max_commit_seq: CommitSeq::new(max_commit_seq),
        object_key: ObjectKey::pack(&database_id, sha256),
        sha256,
        root_sha256: root,
        size_bytes: object_size,
        index_range,
        min_page_number: minimum,
        max_page_number: maximum,
        page_version_count: page_count,
    })
    .unwrap();
    AuthenticatedWirePack { bytes, reference }
}

fn encode_page_section(entries: &[PageEntry]) -> Vec<u8> {
    let mut bytes = section_header(b"TSPPAGE1", PAGE_ENTRY_SIZE, entries.len());
    for entry in entries {
        bytes.extend_from_slice(&entry.page_number.to_be_bytes());
        bytes.extend_from_slice(&entry.chunk_id.to_be_bytes());
        bytes.extend_from_slice(&entry.commit_seq.to_be_bytes());
        bytes.extend_from_slice(&entry.frame_number.to_be_bytes());
        bytes.extend_from_slice(&entry.record_offset.to_be_bytes());
        bytes.extend_from_slice(&0u32.to_be_bytes());
        bytes.extend_from_slice(&entry.record_index.to_be_bytes());
    }
    bytes
}

fn encode_commit_section(entries: &[CommitEntry]) -> Vec<u8> {
    let mut bytes = section_header(b"TSPCMIT1", COMMIT_ENTRY_SIZE, entries.len());
    for entry in entries {
        bytes.extend_from_slice(&entry.commit_seq.to_be_bytes());
        bytes.extend_from_slice(&entry.first_frame_number.to_be_bytes());
        bytes.extend_from_slice(&entry.last_frame_number.to_be_bytes());
        bytes.extend_from_slice(&entry.first_record_index.to_be_bytes());
        bytes.extend_from_slice(&entry.record_count.to_be_bytes());
        bytes.extend_from_slice(&entry.database_size_pages.to_be_bytes());
    }
    bytes
}

fn encode_chunk_section(entries: &[ChunkEntry], ranges: &[ByteRangeV1]) -> Vec<u8> {
    let mut bytes = section_header(b"TSPCHNK1", CHUNK_ENTRY_SIZE, entries.len());
    for (entry, range) in entries.iter().zip(ranges) {
        bytes.extend_from_slice(&entry.id.to_be_bytes());
        bytes.push(1);
        bytes.extend_from_slice(&[0; 3]);
        bytes.extend_from_slice(&range.offset().to_be_bytes());
        bytes.extend_from_slice(&range.length().to_be_bytes());
        bytes.extend_from_slice(&entry.uncompressed_size.to_be_bytes());
        bytes.extend_from_slice(&entry.record_count.to_be_bytes());
        bytes.extend_from_slice(&entry.first_record_index.to_be_bytes());
        bytes.extend_from_slice(&entry.first_commit_seq.to_be_bytes());
        bytes.extend_from_slice(&entry.last_commit_seq.to_be_bytes());
        bytes.extend_from_slice(Sha256Hash::digest(&entry.compressed).as_bytes());
        bytes.extend_from_slice(&[0; 8]);
    }
    bytes
}

fn section_header(magic: &[u8; 8], entry_size: usize, count: usize) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(16 + entry_size * count);
    bytes.extend_from_slice(magic);
    bytes.extend_from_slice(&(entry_size as u16).to_be_bytes());
    bytes.extend_from_slice(&0u16.to_be_bytes());
    bytes.extend_from_slice(&(count as u32).to_be_bytes());
    bytes
}

fn put_range(bytes: &mut [u8], offset: usize, range: ByteRangeV1) {
    bytes[offset..offset + 8].copy_from_slice(&range.offset().to_be_bytes());
    bytes[offset + 8..offset + 16].copy_from_slice(&range.length().to_be_bytes());
}

const fn kind_id(kind: PackKindV1) -> u8 {
    match kind {
        PackKindV1::Base => 1,
        PackKindV1::Delta => 2,
    }
}
