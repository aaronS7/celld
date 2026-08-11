#![no_main]

use celld_turso_stream::format::{
    decode_pack_v1, ObjectKey, PackFooterV1, PackHeaderV1, PackIndexV1, PackRefV1, PackRefV1Params,
};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|bytes: &[u8]| {
    let decoded = decode_pack_v1(bytes);

    if bytes.len() >= 256 {
        let _ = PackHeaderV1::decode_unverified(&bytes[..256]);
    }

    if bytes.len() >= 256 {
        let trailer = &bytes[bytes.len() - 256..];
        let declared_size = u64::from_be_bytes(trailer[24..32].try_into().unwrap());
        for object_size in [bytes.len() as u64, declared_size] {
            if let Ok(footer) = PackFooterV1::decode_unverified(object_size, trailer) {
                let range = footer.index_range();
                if let (Ok(start), Ok(end)) = (
                    usize::try_from(range.offset()),
                    usize::try_from(range.end()),
                ) {
                    if let Some(index) = bytes.get(start..end) {
                        let _ = PackIndexV1::decode_unverified(&footer, index);
                    }
                }
            }
        }
    }

    if let Ok(decoded) = decoded {
        let page_versions = decoded.index().page_versions();
        let reference = PackRefV1::new(PackRefV1Params {
            database_id: decoded.header().database_id().clone(),
            generation: decoded.header().generation(),
            kind: decoded.header().kind(),
            min_commit_seq: decoded.header().min_commit_seq(),
            max_commit_seq: decoded.header().max_commit_seq(),
            object_key: ObjectKey::pack(decoded.header().database_id(), decoded.sha256()),
            sha256: decoded.sha256(),
            root_sha256: decoded.footer().root_sha256(),
            size_bytes: bytes.len() as u64,
            index_range: decoded.footer().index_range(),
            min_page_number: page_versions.first().unwrap().page_number(),
            max_page_number: page_versions.last().unwrap().page_number(),
            page_version_count: page_versions.len() as u64,
        })
        .unwrap();
        let trailer = &bytes[bytes.len() - 256..];
        let verified = PackFooterV1::decode_for_ref(bytes.len() as u64, trailer, &reference)
            .expect("a fully decoded pack has a verifiable footer");
        let index_range = verified.index_range();
        let index = &bytes[index_range.offset() as usize..index_range.end() as usize];
        let layout = verified
            .decode_index(index)
            .expect("a fully decoded pack has a verifiable layout");
        for chunk in layout.index().chunks() {
            let range = layout.chunk_range(chunk.id()).unwrap();
            let compressed = &bytes[range.offset() as usize..range.end() as usize];
            layout
                .decode_chunk(chunk.id(), compressed)
                .expect("a fully decoded pack has verifiable chunks");
        }
    }
});
