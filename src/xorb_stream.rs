//! Builds a xorb's footer from its chunk data as the data arrives, without holding the whole xorb.
//!
//! The result matches `reconstruct_xorb_with_footer` byte for byte: the stored xorb is the
//! first `chunk_bytes` bytes of the input followed by `footer`. Like that function, it stops at
//! a footer an older client may have appended, and ignores everything after it.

use mdb_shard::merklehash::{compute_data_hash, xorb_hash, MerkleHash};
use mdb_shard::xorb_object::byte_grouping::bg4::bg4_regroup;
use mdb_shard::xorb_object::{
    parse_chunk_header, CompressionScheme, XorbChunkHeader, XorbObject, XorbObjectInfoV1, XORB_CHUNK_HEADER_LENGTH,
};
use mdb_shard::CoreError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use crate::verify::pack_chunk_list;

/// Most input accepted: twice the largest xorb the client builds (64 MiB). Keeps the u32
/// offsets in the footer from overflowing on hostile input.
const MAX_INPUT_BYTES: u64 = 128 * 1024 * 1024;
/// Most chunks accepted: eight times the client's limit (8192 per xorb). Bounds the memory the
/// footer needs, since an 8-byte header with no data is a valid (empty) chunk.
const MAX_CHUNKS: usize = 64 * 1024;

#[derive(Default)]
pub struct XorbStreamState {
    /// Bytes received but not yet part of a complete chunk.
    pending: Vec<u8>,
    /// Bytes of complete chunks so far. Everything before this offset is final chunk data.
    chunk_bytes: u64,
    /// Total bytes received.
    received: u64,
    /// A footer was found after the chunks; the rest of the input is ignored.
    footer_seen: bool,
    info: XorbObjectInfoV1,
    chunk_hash_and_size: Vec<(MerkleHash, u64)>,
}

/// Decompresses one chunk as xet-core does, but never produces more than `expected_len + 1`
/// bytes. xet-core decompresses without a limit (BG4-LZ4 even reads the whole frame first), so a
/// small crafted LZ4 chunk could expand ~255x. The header's size is at most MAX_CHUNK_SIZE
/// (parse_chunk_header checks), so this bounds the memory per chunk. One extra byte is allowed
/// so the caller sees that the data is longer than the header says.
fn decompress_bounded(header: &XorbChunkHeader, compressed: &[u8], expected_len: usize) -> Result<Vec<u8>, String> {
    use std::io::Read;

    let lz4 = |input: &[u8]| -> Result<Vec<u8>, String> {
        let mut out = Vec::with_capacity(expected_len);
        lz4_flex::frame::FrameDecoder::new(input)
            .take(expected_len as u64 + 1)
            .read_to_end(&mut out)
            .map_err(|e| format!("failed to decompress chunk: {e}"))?;
        Ok(out)
    };
    match header.get_compression_scheme().map_err(|e| format!("invalid compression scheme: {e:?}"))? {
        CompressionScheme::None => Ok(compressed.to_vec()),
        CompressionScheme::LZ4 => lz4(compressed),
        CompressionScheme::ByteGrouping4LZ4 => Ok(bg4_regroup(&lz4(compressed)?)),
        CompressionScheme::Auto => Err("chunk has compression scheme Auto".to_string()),
    }
}

/// What `finish` returns: the footer to append, the xorb hash, and the packed chunk list
/// (32-byte hash + u32 LE unpacked size per chunk).
pub struct XorbStreamResult {
    pub footer: Vec<u8>,
    pub hash: MerkleHash,
    pub chunk_list: Vec<u8>,
}

impl XorbStreamState {
    pub fn chunk_bytes(&self) -> u64 {
        self.chunk_bytes
    }

    /// Adds the next piece of input and returns the bytes of the chunks it completed: the
    /// final chunk data, in order. Bytes of an incomplete chunk are returned by a later call;
    /// an old footer and anything after it are never returned.
    pub fn feed(&mut self, data: &[u8]) -> Result<Vec<u8>, String> {
        self.received += data.len() as u64;
        if self.received > MAX_INPUT_BYTES {
            return Err(format!("xorb data larger than {MAX_INPUT_BYTES} bytes"));
        }
        if self.footer_seen {
            return Ok(Vec::new());
        }
        // Taken out so chunks can be added while reading from it. After an error the state is
        // not used again: the caller rejects the xorb.
        let mut pending = std::mem::take(&mut self.pending);
        pending.extend_from_slice(data);

        let mut consumed = 0;
        loop {
            let rest = &pending[consumed..];
            if rest.len() < XORB_CHUNK_HEADER_LENGTH {
                break;
            }
            let header_bytes: [u8; XORB_CHUNK_HEADER_LENGTH] = rest[..XORB_CHUNK_HEADER_LENGTH].try_into().unwrap();
            let header = match parse_chunk_header(header_bytes) {
                Ok(h) => h,
                Err(CoreError::ChunkHeaderParse) => {
                    self.footer_seen = true;
                    break;
                },
                Err(e) => return Err(format!("invalid chunk header: {e:?}")),
            };
            let chunk_len = XORB_CHUNK_HEADER_LENGTH + header.get_compressed_length() as usize;
            if rest.len() < chunk_len {
                break;
            }
            self.add_chunk(&header, &rest[XORB_CHUNK_HEADER_LENGTH..chunk_len])?;
            consumed += chunk_len;
        }

        // Hand back the buffer itself, cut to the completed chunks: no copy of the chunk data.
        // Only an incomplete chunk's bytes (at most one chunk) are copied, to wait for the rest.
        if !self.footer_seen {
            self.pending = pending.split_off(consumed);
        }
        pending.truncate(consumed);
        Ok(pending)
    }

    fn add_chunk(&mut self, header: &XorbChunkHeader, compressed: &[u8]) -> Result<(), String> {
        if self.chunk_hash_and_size.len() >= MAX_CHUNKS {
            return Err(format!("xorb has more than {MAX_CHUNKS} chunks"));
        }
        let expected_len = header.get_uncompressed_length() as usize;
        let data = decompress_bounded(header, compressed, expected_len)?;
        // As xet-core's downloader requires: a chunk whose header states another size uploads
        // (the hash covers only the data) but could never be downloaded.
        if data.len() != expected_len {
            return Err(format!("chunk decompresses to {} bytes, its header says {expected_len}", data.len()));
        }
        let chunk_hash = compute_data_hash(&data);
        let chunk_len = (XORB_CHUNK_HEADER_LENGTH + compressed.len()) as u32;

        let info = &mut self.info;
        let overflow = || "xorb offsets exceed the footer's 32-bit range".to_string();
        let boundary = info.chunk_boundary_offsets.last().copied().unwrap_or(0).checked_add(chunk_len).ok_or_else(overflow)?;
        let unpacked = (info.unpacked_chunk_offsets.last().copied().unwrap_or(0) as u64 + data.len() as u64)
            .try_into()
            .map_err(|_| overflow())?;
        info.chunk_hashes.push(chunk_hash);
        info.chunk_boundary_offsets.push(boundary);
        info.unpacked_chunk_offsets.push(unpacked);
        self.chunk_hash_and_size.push((chunk_hash, data.len() as u64));
        self.chunk_bytes += chunk_len as u64;
        Ok(())
    }

    pub fn finish(mut self) -> Result<XorbStreamResult, String> {
        if !self.pending.is_empty() {
            return Err(format!("xorb data ends inside a chunk ({} trailing bytes)", self.pending.len()));
        }
        let hash = xorb_hash(&self.chunk_hash_and_size);
        self.info.xorb_hash = hash;
        self.info.num_chunks = self.chunk_hash_and_size.len() as u32;
        self.info.fill_in_boundary_offsets();

        let chunk_list =
            pack_chunk_list(&self.chunk_hash_and_size.iter().map(|(h, s)| (*h, *s as u32)).collect::<Vec<_>>());
        let mut footer = Vec::new();
        XorbObject::serialize_given_info(&mut footer, self.info).map_err(|e| format!("failed to write footer: {e:?}"))?;
        Ok(XorbStreamResult { footer, hash, chunk_list })
    }
}

/// Python wrapper. Feed the xorb in pieces of any size, store what each `feed()` returns, then
/// append the footer from `finish()`.
#[pyclass]
pub struct XorbStreamVerifier {
    state: Option<XorbStreamState>,
}

impl XorbStreamVerifier {
    fn state(&mut self) -> PyResult<&mut XorbStreamState> {
        self.state
            .as_mut()
            .ok_or_else(|| PyErr::new::<pyo3::exceptions::PyValueError, _>("finish() was already called"))
    }
}

#[pymethods]
impl XorbStreamVerifier {
    #[new]
    fn new() -> Self {
        Self {
            state: Some(XorbStreamState::default()),
        }
    }

    /// Adds the next piece of the xorb and returns the bytes of the chunks it completed (see
    /// `XorbStreamState::feed`); only those may be stored. Raises ValueError on malformed data.
    fn feed(&mut self, py: Python<'_>, data: &[u8]) -> PyResult<PyObject> {
        let state = self.state()?;
        let completed = py
            .allow_threads(|| state.feed(data))
            .map_err(PyErr::new::<pyo3::exceptions::PyValueError, _>)?;
        Ok(PyBytes::new(py, &completed).into())
    }

    #[getter]
    fn chunk_bytes(&mut self) -> PyResult<u64> {
        Ok(self.state()?.chunk_bytes())
    }

    /// Returns `(footer, xorb_hash_hex, chunk_list)`. Raises ValueError if the data ends inside a chunk.
    fn finish(&mut self, py: Python<'_>) -> PyResult<(PyObject, String, PyObject)> {
        let state = self
            .state
            .take()
            .ok_or_else(|| PyErr::new::<pyo3::exceptions::PyValueError, _>("finish() was already called"))?;
        let result = py
            .allow_threads(|| state.finish())
            .map_err(PyErr::new::<pyo3::exceptions::PyValueError, _>)?;
        Ok((
            PyBytes::new(py, &result.footer).into(),
            result.hash.hex(),
            PyBytes::new(py, &result.chunk_list).into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use mdb_shard::xorb_object::{reconstruct_xorb_with_footer, Chunk, RawXorbData, SerializedXorbObject};

    use super::*;
    use crate::verify::chunk_list_from_xorb_footer;

    /// A xorb serialized as the client does, with or without its own footer.
    fn client_xorb(n_chunks: u8, with_footer: bool) -> Vec<u8> {
        // Mix compressible and random-looking chunks so both compressed and raw chunks appear.
        let chunks: Vec<Chunk> = (0..n_chunks)
            .map(|i| {
                let data: Vec<u8> = if i % 2 == 0 {
                    vec![i; 3000 + i as usize * 100]
                } else {
                    (0..5000u32).map(|j| (j.wrapping_mul(2654435761) >> (i % 7)) as u8).collect()
                };
                Chunk::new(Bytes::from(data))
            })
            .collect();
        let raw = RawXorbData::from_chunks(&chunks, vec![0]);
        SerializedXorbObject::from_xorb(raw, with_footer, "lz4", 16).unwrap().serialized_data
    }

    /// Streams `data` in pieces; returns the concatenated `feed` output and the result.
    fn stream(data: &[u8], piece: usize) -> Result<(Vec<u8>, XorbStreamResult), String> {
        let mut state = XorbStreamState::default();
        let mut completed = Vec::new();
        for p in data.chunks(piece.max(1)) {
            completed.extend(state.feed(p)?);
        }
        assert_eq!(completed.len() as u64, state.chunk_bytes());
        Ok((completed, state.finish()?))
    }

    fn assert_matches_reconstruct(data: &[u8], piece: usize) {
        let mut expected = Vec::new();
        let (_, expected_hash) = reconstruct_xorb_with_footer(&mut expected, data).unwrap();

        let (mut stored, result) = stream(data, piece).unwrap();
        stored.extend_from_slice(&result.footer);

        assert_eq!(stored, expected);
        assert_eq!(result.hash, expected_hash);
        assert_eq!(
            result.chunk_list,
            pack_chunk_list(&chunk_list_from_xorb_footer(&expected).unwrap())
        );
    }

    #[test]
    fn matches_reconstruct_for_any_piece_size() {
        let data = client_xorb(9, false);
        for piece in [1, 7, 8, 9, 100, 4096, data.len(), data.len() + 1] {
            assert_matches_reconstruct(&data, piece);
        }
    }

    #[test]
    fn ignores_a_client_footer() {
        let with_footer = client_xorb(6, true);
        let without = client_xorb(6, false);
        assert!(with_footer.len() > without.len());
        for piece in [1, 13, 4096] {
            assert_matches_reconstruct(&with_footer, piece);
            let (completed, _) = stream(&with_footer, piece).unwrap();
            assert_eq!(completed, without);
        }
    }

    #[test]
    fn empty_input_matches_reconstruct() {
        assert_matches_reconstruct(&[], 1);
    }

    #[test]
    fn data_ending_inside_a_chunk_fails() {
        let data = client_xorb(4, false);
        assert!(stream(&data[..data.len() - 1], 100).is_err());
        assert!(stream(&data[..3], 100).is_err());
        // reconstruct_xorb_with_footer rejects the same inputs.
        assert!(reconstruct_xorb_with_footer(&mut Vec::new(), &data[..data.len() - 1]).is_err());
        assert!(reconstruct_xorb_with_footer(&mut Vec::new(), &data[..3]).is_err());
    }

    #[test]
    fn invalid_header_fails() {
        let mut data = client_xorb(3, false);
        data[0] = 99; // chunk header version too high
        assert!(stream(&data, 64).is_err());
    }

    #[test]
    fn chunk_bytes_never_covers_a_partial_chunk() {
        let data = client_xorb(5, false);
        let mut state = XorbStreamState::default();
        let mut fed = 0usize;
        let mut completed = Vec::new();
        for p in data.chunks(1000) {
            completed.extend(state.feed(p).unwrap());
            fed += p.len();
            // Only whole chunks come out, and always a prefix of the input.
            assert!(completed.len() <= fed);
            assert_eq!(completed[..], data[..completed.len()]);
        }
        assert_eq!(completed, data);
    }

    /// A client xorb (no footer) of `n_chunks` chunks of up to 128 KiB, compressed with
    /// `policy` the way xet-core's upload does it. Data mixes text, float arrays and noise, so
    /// every compression scheme gets used under "auto".
    fn client_xorb_with(n_chunks: usize, policy: &str) -> SerializedXorbObject {
        let chunks: Vec<Chunk> = (0..n_chunks)
            .map(|i| {
                let len = 64 * 1024 + (i * 7919) % (64 * 1024);
                let data: Vec<u8> = match i % 3 {
                    0 => b"scenario,region,variable,unit,2020,2030\n".iter().cycle().take(len).copied().collect(),
                    1 => (0..len / 4).flat_map(|j| (j as f32 * 0.001).to_le_bytes()).collect(),
                    _ => (0..len as u32).map(|j| (j.wrapping_mul(2654435761) >> 13) as u8).collect(),
                };
                Chunk::new(Bytes::from(data))
            })
            .collect();
        let raw = RawXorbData::from_chunks(&chunks, vec![0]);
        SerializedXorbObject::from_xorb(raw, false, policy, 4).unwrap()
    }

    #[test]
    fn stored_xorb_passes_xet_core_validation_for_every_compression() {
        for policy in ["none", "lz4", "bg4-lz4", "auto"] {
            let xorb = client_xorb_with(40, policy);
            for piece in [1000, 1024 * 1024] {
                let (mut stored, result) = stream(&xorb.serialized_data, piece).unwrap();
                // The server names the xorb exactly as the client did.
                assert_eq!(result.hash, xorb.hash, "{policy}");
                let footer_start = stored.len();
                stored.extend_from_slice(&result.footer);
                // xet-core's own check: reads every chunk through the footer, recomputes the hash.
                let validated = XorbObject::validate_xorb_object(&mut std::io::Cursor::new(&stored), &xorb.hash).unwrap();
                assert!(validated.is_some(), "{policy}: footer rejected by validate_xorb_object");
                assert_eq!(validated.unwrap().info.num_chunks, 40);

                // The validator is strict: one wrong chunk hash in the footer is rejected.
                // Footer layout: ident (7), version (1), xorb hash (32), hash-section ident (7),
                // version (1), chunk count (4), then the chunk hashes.
                let mut bad = stored.clone();
                bad[footer_start + 52] ^= 1;
                let rejected = XorbObject::validate_xorb_object(&mut std::io::Cursor::new(&bad), &xorb.hash);
                assert!(!matches!(rejected, Ok(Some(_))), "{policy}: corrupted footer was accepted");
            }
        }
    }

    #[test]
    fn altered_chunk_data_changes_the_hash() {
        let xorb = client_xorb_with(10, "lz4");
        let mut data = xorb.serialized_data.clone();
        let last = data.len() - 1;
        data[last] ^= 1; // inside the last chunk's data (none-compressed noise or lz4 literal)
        match stream(&data, 4096) {
            Ok((_, result)) => assert_ne!(result.hash, xorb.hash),
            Err(_) => {}, // or the chunk no longer decompresses: rejected either way
        }
    }

    #[test]
    fn holds_at_most_one_incomplete_chunk() {
        let xorb = client_xorb_with(60, "lz4"); // about 5 MiB
        let longest_chunk = {
            let mut prev = 0;
            let mut longest = 0;
            for (_, end) in xorb_chunk_ends(&xorb.serialized_data) {
                longest = longest.max(end - prev);
                prev = end;
            }
            longest
        };
        let mut state = XorbStreamState::default();
        for piece in xorb.serialized_data.chunks(1024 * 1024) {
            state.feed(piece).unwrap();
            // Whatever the piece size, only an incomplete chunk is kept between calls.
            assert!(state.pending.len() < longest_chunk, "{} >= {longest_chunk}", state.pending.len());
        }
        assert!(state.pending.is_empty());
    }

    /// (index, end offset) of each serialized chunk, from xet-core's own reconstruction.
    fn xorb_chunk_ends(data: &[u8]) -> Vec<(usize, usize)> {
        let mut out = Vec::new();
        let (obj, _) = reconstruct_xorb_with_footer(&mut Vec::new(), data).unwrap();
        for (i, end) in obj.info.chunk_boundary_offsets.iter().enumerate() {
            out.push((i, *end as usize));
        }
        out
    }

    /// One serialized chunk: header (version 0, compressed length, scheme, stated size) + data.
    fn raw_chunk(scheme: u8, compressed: &[u8], stated_len: u32) -> Vec<u8> {
        let mut out = vec![0u8];
        out.extend_from_slice(&(compressed.len() as u32).to_le_bytes()[..3]);
        out.push(scheme);
        out.extend_from_slice(&stated_len.to_le_bytes()[..3]);
        out.extend_from_slice(compressed);
        out
    }

    fn lz4_frame(data: &[u8]) -> Vec<u8> {
        use std::io::Write;
        let mut enc = lz4_flex::frame::FrameEncoder::new(Vec::new());
        enc.write_all(data).unwrap();
        enc.finish().unwrap()
    }

    #[test]
    fn decompression_bomb_is_refused_for_lz4_and_bg4() {
        // 48 MiB of zeros compress to under 256 KiB (a valid compressed size); the header claims 128 KiB.
        let bomb = lz4_frame(&vec![0u8; 48 * 1024 * 1024]);
        assert!(bomb.len() <= 2 * 128 * 1024, "{}", bomb.len()); // fits a valid header
        for scheme in [1u8, 2u8] {
            let mut state = XorbStreamState::default();
            let err = state.feed(&raw_chunk(scheme, &bomb, 128 * 1024)).unwrap_err();
            assert!(err.contains("header says"), "scheme {scheme}: {err}");
        }
    }

    #[test]
    fn chunk_whose_header_states_another_size_is_refused() {
        let data = vec![7u8; 5000];
        for (scheme, compressed) in [(0u8, data.clone()), (1u8, lz4_frame(&data))] {
            for stated in [4999u32, 5001] {
                let mut state = XorbStreamState::default();
                let err = state.feed(&raw_chunk(scheme, &compressed, stated)).unwrap_err();
                assert!(err.contains("header says"), "scheme {scheme}, stated {stated}: {err}");
            }
            // The right size is accepted.
            let mut state = XorbStreamState::default();
            assert_eq!(state.feed(&raw_chunk(scheme, &compressed, 5000)).unwrap().len(), 8 + compressed.len());
        }
    }

    #[test]
    fn too_many_chunks_fails() {
        // Zero bytes parse as empty chunks: 8 bytes each.
        let mut state = XorbStreamState::default();
        let err = state.feed(&vec![0u8; (MAX_CHUNKS + 1) * XORB_CHUNK_HEADER_LENGTH]).unwrap_err();
        assert!(err.contains("chunks"), "{err}");
    }

    #[test]
    fn input_over_the_size_limit_fails() {
        let mut state = XorbStreamState::default();
        state.footer_seen = true; // skip parsing; only the size counts
        let piece = vec![0u8; 1024 * 1024];
        let mut result = Ok(Vec::new());
        for _ in 0..=(MAX_INPUT_BYTES / piece.len() as u64) {
            result = state.feed(&piece);
            if result.is_err() {
                break;
            }
        }
        assert!(result.unwrap_err().contains("larger than"));
    }
}
