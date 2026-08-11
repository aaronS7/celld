use std::{error::Error, fs, path::PathBuf};

use celld_turso_stream::format::{
    encode_pack_v1, CommitSeq, DatabaseId, Generation, HeadV1, ManifestV1, ManifestV1Params,
    PackCommitV1, PackKindV1, PackOptionsV1, PackPageV1, PackV1Params, Revision,
};

const PAGE_SIZE: usize = 4_096;

fn page(frame_number: u64, page_number: u32, fill: u8) -> PackPageV1 {
    let mut bytes = vec![fill; PAGE_SIZE];
    if page_number == 1 {
        bytes[..16].copy_from_slice(b"SQLite format 3\0");
        bytes[16..18].copy_from_slice(&(PAGE_SIZE as u16).to_be_bytes());
        bytes[18] = 2;
        bytes[19] = 2;
    }
    PackPageV1::new(frame_number, page_number, bytes).unwrap()
}

fn main() -> Result<(), Box<dyn Error>> {
    let output = std::env::args_os()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/turso-stream-v1")
        });
    fs::create_dir_all(&output)?;

    let database_id = DatabaseId::parse("tenant-a")?;
    let generation = Generation::parse("0123456789abcdef0123456789abcdef")?;
    let encode = |kind, commits| {
        encode_pack_v1(PackV1Params {
            database_id: database_id.clone(),
            generation,
            kind,
            page_size: PAGE_SIZE as u32,
            commits,
            options: PackOptionsV1::default(),
        })
    };

    let base = encode(
        PackKindV1::Base,
        vec![PackCommitV1::new(
            CommitSeq::new(10),
            3,
            vec![page(1, 1, 0x11), page(2, 2, 0x12), page(3, 3, 0x13)],
        )?],
    )?;
    let delta_11 = encode(
        PackKindV1::Delta,
        vec![PackCommitV1::new(
            CommitSeq::new(11),
            3,
            vec![page(4, 2, 0x22), page(5, 3, 0x23)],
        )?],
    )?;
    let delta_12 = encode(
        PackKindV1::Delta,
        vec![PackCommitV1::new(
            CommitSeq::new(12),
            3,
            vec![page(6, 1, 0x31)],
        )?],
    )?;

    let manifest = ManifestV1::new(ManifestV1Params {
        database_id,
        generation,
        revision: Revision::new(7),
        commit_seq: CommitSeq::new(12),
        page_size: PAGE_SIZE as u32,
        database_size_pages: 3,
        base_pack: base.pack_ref()?,
        delta_packs: vec![delta_12.pack_ref()?, delta_11.pack_ref()?],
        page_one: delta_12.page_one_locator()?,
    })?;
    let manifest_bytes = manifest.encode()?;
    let head = HeadV1::for_manifest(&manifest)?.encode()?;

    fs::write(output.join("base.tsp"), base.bytes())?;
    fs::write(output.join("delta-11.tsp"), delta_11.bytes())?;
    fs::write(output.join("delta-12.tsp"), delta_12.bytes())?;
    fs::write(output.join("manifest.json"), manifest_bytes.bytes())?;
    fs::write(output.join("head.json"), head.bytes())?;
    Ok(())
}
