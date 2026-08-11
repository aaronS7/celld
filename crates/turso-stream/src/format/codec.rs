//! Bounded chunk compression independent of storage transport.

use std::io::{Read, Write};

use lz4_flex::frame::{FrameDecoder, FrameEncoder};

use super::{FormatError, Result};

/// Compression algorithms reserved by pack v1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ChunkCodecV1 {
    /// An independently decodable LZ4 frame.
    Lz4Frame,
}

impl ChunkCodecV1 {
    pub(crate) const LZ4_FRAME_ID: u8 = 1;

    pub(crate) const fn id(self) -> u8 {
        match self {
            Self::Lz4Frame => Self::LZ4_FRAME_ID,
        }
    }

    pub(crate) fn from_id(id: u8) -> Result<Self> {
        match id {
            Self::LZ4_FRAME_ID => Ok(Self::Lz4Frame),
            codec => Err(FormatError::UnsupportedPackCodec { codec }),
        }
    }
}

pub(crate) fn compress(codec: ChunkCodecV1, bytes: &[u8]) -> Result<Vec<u8>> {
    match codec {
        ChunkCodecV1::Lz4Frame => {
            let mut encoder = FrameEncoder::new(Vec::new());
            encoder
                .write_all(bytes)
                .map_err(|_| FormatError::ChunkCompression)?;
            encoder.finish().map_err(|_| FormatError::ChunkCompression)
        }
    }
}

pub(crate) fn decompress_exact(
    codec: ChunkCodecV1,
    bytes: &[u8],
    expected_size: u32,
    maximum_size: u32,
) -> Result<Vec<u8>> {
    if expected_size > maximum_size {
        return Err(FormatError::PackLimitExceeded {
            resource: "decoded chunk",
            actual: u64::from(expected_size),
            maximum: u64::from(maximum_size),
        });
    }

    match codec {
        ChunkCodecV1::Lz4Frame => {
            let mut decoder = FrameDecoder::new(bytes);
            let mut decoded = vec![0; expected_size as usize];
            decoder
                .read_exact(&mut decoded)
                .map_err(|_| FormatError::ChunkDecompression)?;

            let mut extra = [0];
            match decoder.read(&mut extra) {
                Ok(0) => Ok(decoded),
                Ok(_) => Err(FormatError::ChunkSizeMismatch),
                Err(_) => Err(FormatError::ChunkDecompression),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pack_decompression_is_bounded_by_the_directory_size() {
        let compressed = compress(ChunkCodecV1::Lz4Frame, &[7; 2_048]).unwrap();
        assert!(matches!(
            decompress_exact(ChunkCodecV1::Lz4Frame, &compressed, 1_024, 4_096),
            Err(FormatError::ChunkSizeMismatch)
        ));
        assert!(matches!(
            decompress_exact(ChunkCodecV1::Lz4Frame, &compressed, 4_097, 4_096),
            Err(FormatError::PackLimitExceeded { .. })
        ));
    }
}
