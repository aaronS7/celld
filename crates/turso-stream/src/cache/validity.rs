use std::{
    collections::{HashMap, HashSet},
    fs::File,
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

use crate::format::Sha256Hash;

use super::{io_error, CacheError, CacheIdentity, Result};

const MAGIC: &[u8; 8] = b"TSCMAP01";
const VERSION: u32 = 1;
const HEADER_PREFIX_LEN: usize = 72;
const DIGEST_LEN: usize = 32;
const RECORD_BODY_LEN: usize = 40;
const RECORD_LEN: usize = RECORD_BODY_LEN + DIGEST_LEN;
const MAX_DATABASE_ID_BYTES: usize = 128;
const MAX_REPLAY_RECORDS: u64 = 8 * 1024 * 1024;
const COMPACT_MIN_RECORDS: u64 = 4_096;

#[derive(Debug)]
pub(super) struct ValidityFile {
    file: File,
    path: PathBuf,
    header: Vec<u8>,
    header_len: u64,
    valid: HashMap<u32, ValidPage>,
    local_missing: HashSet<u32>,
    record_count: u64,
    recovery_logical_page_count: u32,
    logical_page_count: u32,
    remote_page_limit: u32,
    needs_parent_sync: bool,
}

impl ValidityFile {
    pub(super) fn open(
        mut file: File,
        path: PathBuf,
        identity: &CacheIdentity,
        file_page_count: u32,
        fresh_view: bool,
    ) -> Result<Self> {
        let expected_header = encode_header(identity);
        let file_len = file
            .metadata()
            .map_err(|source| io_error("inspect validity journal", &path, source))?
            .len();

        let (header_len, fail_closed, replace_snapshot) = if file_len == 0 {
            (expected_header.len() as u64, !fresh_view, true)
        } else {
            match read_header(&mut file, identity) {
                Ok(header_len) if file_len == header_len => (header_len, true, true),
                Ok(header_len) => (header_len, false, false),
                Err(HeaderError::Corrupt) => (expected_header.len() as u64, true, true),
                Err(HeaderError::Unsupported(version)) => {
                    return Err(CacheError::UnsupportedValidityVersion { version });
                }
                Err(HeaderError::Identity(field)) => {
                    return Err(CacheError::IdentityMismatch { field });
                }
                Err(HeaderError::Io(source)) => {
                    return Err(io_error("read validity header", &path, source));
                }
            }
        };

        let recovery_logical_page_count = identity.initial_page_count().max(file_page_count);
        let mut validity = Self {
            file,
            path,
            header: expected_header,
            header_len,
            valid: HashMap::new(),
            local_missing: HashSet::new(),
            record_count: 0,
            recovery_logical_page_count,
            logical_page_count: if fail_closed {
                recovery_logical_page_count
            } else {
                identity.initial_page_count()
            },
            remote_page_limit: if fail_closed {
                0
            } else {
                identity.initial_page_count()
            },
            needs_parent_sync: false,
        };
        if replace_snapshot {
            validity.compact()?;
        } else {
            validity.replay(file_page_count)?;
        }
        validity.needs_parent_sync = true;
        validity.sync_pending_parent()?;
        Ok(validity)
    }

    pub(super) fn get(&self, page_number: u32) -> Option<Sha256Hash> {
        self.valid.get(&page_number).map(|page| page.sha256)
    }

    pub(super) fn is_local(&self, page_number: u32) -> bool {
        self.valid
            .get(&page_number)
            .is_some_and(|page| page.origin == PageOrigin::Local)
            || self.local_missing.contains(&page_number)
    }

    pub(super) const fn logical_page_count(&self) -> u32 {
        self.logical_page_count
    }

    pub(super) const fn remote_page_limit(&self) -> u32 {
        self.remote_page_limit
    }

    pub(super) fn commit_local_pages(&mut self, pages: &[(u32, Sha256Hash)]) -> Result<()> {
        self.commit_pages_with_origin(pages, PageOrigin::Local)
    }

    pub(super) fn commit_remote_pages(&mut self, pages: &[(u32, Sha256Hash)]) -> Result<()> {
        if let Some(&(page_number, _)) = pages
            .iter()
            .find(|&&(page_number, _)| self.is_local(page_number))
        {
            return Err(CacheError::RemoteHydrationOverLocal { page_number });
        }
        self.commit_pages_with_origin(pages, PageOrigin::Remote)
    }

    fn commit_pages_with_origin(
        &mut self,
        pages: &[(u32, Sha256Hash)],
        origin: PageOrigin,
    ) -> Result<()> {
        if pages.is_empty() {
            return Ok(());
        }
        let records = pages
            .iter()
            .map(|&(page_number, sha256)| Record::valid(page_number, sha256, origin))
            .collect::<Vec<_>>();
        self.append(&records)?;
        for &(page_number, sha256) in pages {
            self.valid.insert(page_number, ValidPage { sha256, origin });
            self.local_missing.remove(&page_number);
        }
        if let Some(largest_page) = pages.iter().map(|&(page_number, _)| page_number).max() {
            self.logical_page_count = self.logical_page_count.max(largest_page);
        }
        Ok(())
    }

    pub(super) fn invalidate(&mut self, page_number: u32) -> Result<()> {
        let local = self.is_local(page_number);
        self.append(&[Record::invalidate(page_number)])?;
        self.valid.remove(&page_number);
        if local {
            self.local_missing.insert(page_number);
        } else {
            self.local_missing.remove(&page_number);
        }
        Ok(())
    }

    pub(super) fn truncate(&mut self, page_count: u32) -> Result<()> {
        self.append(&[Record::truncate(page_count)])?;
        self.apply_truncate(page_count);
        Ok(())
    }

    pub(super) fn sync(&mut self) -> Result<()> {
        self.sync_pending_parent()?;
        self.file
            .sync_data()
            .map_err(|source| io_error("sync validity journal", &self.path, source))?;
        if self.should_compact() {
            self.compact()?;
        }
        Ok(())
    }

    fn replay(&mut self, file_page_count: u32) -> Result<()> {
        let file_len = self
            .file
            .metadata()
            .map_err(|source| io_error("inspect validity journal", &self.path, source))?
            .len();
        let record_bytes = file_len.saturating_sub(self.header_len);
        let complete_records = record_bytes / RECORD_LEN as u64;
        if complete_records > MAX_REPLAY_RECORDS {
            self.reset_fail_closed()?;
            return Ok(());
        }

        self.file
            .seek(SeekFrom::Start(self.header_len))
            .map_err(|source| io_error("seek validity journal", &self.path, source))?;
        let mut last_good = self.header_len;
        let mut pruned = false;
        for _ in 0..complete_records {
            let mut bytes = [0_u8; RECORD_LEN];
            self.file
                .read_exact(&mut bytes)
                .map_err(|source| io_error("read validity journal", &self.path, source))?;
            let Some(record) = Record::decode(&bytes) else {
                break;
            };
            last_good += RECORD_LEN as u64;
            self.record_count += 1;
            match record.kind {
                RecordKind::LocalValid | RecordKind::RemoteValid => {
                    let origin = match record.kind {
                        RecordKind::LocalValid => PageOrigin::Local,
                        RecordKind::RemoteValid => PageOrigin::Remote,
                        _ => unreachable!(),
                    };
                    self.logical_page_count = self.logical_page_count.max(record.page_number);
                    if origin == PageOrigin::Remote && self.is_local(record.page_number) {
                        pruned = true;
                    } else if record.page_number <= file_page_count {
                        self.valid.insert(
                            record.page_number,
                            ValidPage {
                                sha256: record.sha256,
                                origin,
                            },
                        );
                        self.local_missing.remove(&record.page_number);
                    } else {
                        self.valid.remove(&record.page_number);
                        if origin == PageOrigin::Local {
                            self.local_missing.insert(record.page_number);
                        }
                        pruned = true;
                    }
                }
                RecordKind::Invalidate => {
                    let local = self.is_local(record.page_number);
                    self.valid.remove(&record.page_number);
                    if local {
                        self.local_missing.insert(record.page_number);
                    }
                }
                RecordKind::LocalMissing => {
                    self.logical_page_count = self.logical_page_count.max(record.page_number);
                    self.valid.remove(&record.page_number);
                    self.local_missing.insert(record.page_number);
                }
                RecordKind::Truncate => {
                    self.apply_truncate(record.page_number);
                }
                RecordKind::Size => {
                    self.logical_page_count = record.page_number;
                    self.valid
                        .retain(|&page_number, _| page_number <= record.page_number);
                    self.local_missing
                        .retain(|&page_number| page_number <= record.page_number);
                }
            }
        }

        if last_good != file_len {
            self.logical_page_count = self.logical_page_count.max(file_page_count);
            self.remote_page_limit = 0;
            self.compact()?;
        } else if pruned || self.should_compact() {
            self.compact()?;
        }
        Ok(())
    }

    fn append(&mut self, records: &[Record]) -> Result<()> {
        self.sync_pending_parent()?;
        let start = self
            .file
            .seek(SeekFrom::End(0))
            .map_err(|source| io_error("seek validity journal", &self.path, source))?;
        let write_result = (|| -> io::Result<()> {
            for record in records {
                self.file.write_all(&record.encode())?;
            }
            self.file.sync_data()
        })();
        if let Err(source) = write_result {
            self.file
                .set_len(start)
                .and_then(|()| self.file.sync_data())
                .map_err(|rollback| io_error("roll back validity journal", &self.path, rollback))?;
            return Err(io_error("commit validity journal", &self.path, source));
        }
        self.record_count = self.record_count.saturating_add(records.len() as u64);
        Ok(())
    }

    fn should_compact(&self) -> bool {
        let live_records = self.valid.len().saturating_add(self.local_missing.len()) as u64 + 2;
        self.record_count >= COMPACT_MIN_RECORDS
            && self.record_count > live_records.saturating_mul(2).saturating_add(1)
    }

    pub(super) fn compact(&mut self) -> Result<()> {
        self.sync_pending_parent()?;
        let mut pages = self
            .valid
            .iter()
            .map(|(&page, &valid)| (page, valid))
            .collect::<Vec<_>>();
        pages.sort_unstable_by_key(|&(page, _)| page);
        let mut local_missing = self.local_missing.iter().copied().collect::<Vec<_>>();
        local_missing.sort_unstable();

        let mut state = vec![Record::truncate(self.remote_page_limit)];
        if self.logical_page_count != self.remote_page_limit {
            state.push(Record::size(self.logical_page_count));
        }

        let parent = self
            .path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."))
            .to_owned();
        let mut replacement = tempfile::Builder::new()
            .prefix(".pages.map.")
            .suffix(".tmp")
            .tempfile_in(&parent)
            .map_err(|source| io_error("create compacted validity journal", &self.path, source))?;

        let compact_result = (|| -> io::Result<()> {
            let file = replacement.as_file_mut();
            file.write_all(&self.header)?;
            for record in &state {
                file.write_all(&record.encode())?;
            }
            for (page, valid) in &pages {
                file.write_all(&Record::valid(*page, valid.sha256, valid.origin).encode())?;
            }
            for page in &local_missing {
                file.write_all(&Record::local_missing(*page).encode())?;
            }
            file.sync_all()
        })();
        if let Err(source) = compact_result {
            return Err(io_error("compact validity journal", &self.path, source));
        }

        let replacement = replacement
            .persist(&self.path)
            .map_err(|error| io_error("replace validity journal", &self.path, error.error))?;
        self.file = replacement;
        self.header_len = self.header.len() as u64;
        self.record_count = (state.len() + pages.len() + local_missing.len()) as u64;
        self.needs_parent_sync = true;
        self.sync_pending_parent()
    }

    fn reset_fail_closed(&mut self) -> Result<()> {
        self.valid.clear();
        self.local_missing.clear();
        self.record_count = 0;
        self.logical_page_count = self.recovery_logical_page_count;
        self.remote_page_limit = 0;
        self.compact()
    }

    fn sync_pending_parent(&mut self) -> Result<()> {
        if !self.needs_parent_sync {
            return Ok(());
        }
        let parent = self
            .path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        sync_parent_directory(parent)
            .map_err(|source| io_error("sync validity directory", parent, source))?;
        self.needs_parent_sync = false;
        Ok(())
    }

    fn apply_truncate(&mut self, page_count: u32) {
        self.valid
            .retain(|&page_number, _| page_number <= page_count);
        self.local_missing
            .retain(|&page_number| page_number <= page_count);
        self.logical_page_count = page_count;
        self.remote_page_limit = self.remote_page_limit.min(page_count);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PageOrigin {
    Local,
    Remote,
}

#[derive(Debug, Clone, Copy)]
struct ValidPage {
    sha256: Sha256Hash,
    origin: PageOrigin,
}

#[derive(Debug, Clone, Copy)]
enum RecordKind {
    LocalValid,
    RemoteValid,
    Invalidate,
    LocalMissing,
    Truncate,
    Size,
}

#[derive(Debug, Clone, Copy)]
struct Record {
    kind: RecordKind,
    page_number: u32,
    sha256: Sha256Hash,
}

impl Record {
    fn valid(page_number: u32, sha256: Sha256Hash, origin: PageOrigin) -> Self {
        Self {
            kind: match origin {
                PageOrigin::Local => RecordKind::LocalValid,
                PageOrigin::Remote => RecordKind::RemoteValid,
            },
            page_number,
            sha256,
        }
    }

    fn invalidate(page_number: u32) -> Self {
        Self {
            kind: RecordKind::Invalidate,
            page_number,
            sha256: Sha256Hash::from_bytes([0; 32]),
        }
    }

    fn truncate(page_count: u32) -> Self {
        Self {
            kind: RecordKind::Truncate,
            page_number: page_count,
            sha256: Sha256Hash::from_bytes([0; 32]),
        }
    }

    fn local_missing(page_number: u32) -> Self {
        Self {
            kind: RecordKind::LocalMissing,
            page_number,
            sha256: Sha256Hash::from_bytes([0; 32]),
        }
    }

    fn size(page_count: u32) -> Self {
        Self {
            kind: RecordKind::Size,
            page_number: page_count,
            sha256: Sha256Hash::from_bytes([0; 32]),
        }
    }

    fn encode(self) -> [u8; RECORD_LEN] {
        let mut bytes = [0_u8; RECORD_LEN];
        bytes[0] = match self.kind {
            // Kind 1 was previously origin-ambiguous, so it is conservatively local.
            RecordKind::LocalValid => 1,
            RecordKind::Invalidate => 2,
            RecordKind::Truncate => 3,
            RecordKind::Size => 4,
            RecordKind::RemoteValid => 5,
            RecordKind::LocalMissing => 6,
        };
        bytes[4..8].copy_from_slice(&self.page_number.to_le_bytes());
        bytes[8..RECORD_BODY_LEN].copy_from_slice(self.sha256.as_bytes());
        let digest = Sha256Hash::digest(&bytes[..RECORD_BODY_LEN]);
        bytes[RECORD_BODY_LEN..].copy_from_slice(digest.as_bytes());
        bytes
    }

    fn decode(bytes: &[u8; RECORD_LEN]) -> Option<Self> {
        if bytes[1..4] != [0; 3]
            || Sha256Hash::digest(&bytes[..RECORD_BODY_LEN]).as_bytes() != &bytes[RECORD_BODY_LEN..]
        {
            return None;
        }
        let kind = match bytes[0] {
            1 => RecordKind::LocalValid,
            2 => RecordKind::Invalidate,
            3 => RecordKind::Truncate,
            4 => RecordKind::Size,
            5 => RecordKind::RemoteValid,
            6 => RecordKind::LocalMissing,
            _ => return None,
        };
        let page_number = u32::from_le_bytes(bytes[4..8].try_into().ok()?);
        let sha256 = Sha256Hash::from_bytes(bytes[8..RECORD_BODY_LEN].try_into().ok()?);
        match kind {
            RecordKind::LocalValid
            | RecordKind::RemoteValid
            | RecordKind::Invalidate
            | RecordKind::LocalMissing
                if page_number == 0 =>
            {
                return None;
            }
            RecordKind::Invalidate
            | RecordKind::LocalMissing
            | RecordKind::Truncate
            | RecordKind::Size
                if sha256.as_bytes() != &[0; 32] =>
            {
                return None;
            }
            _ => {}
        }
        Some(Self {
            kind,
            page_number,
            sha256,
        })
    }
}

#[derive(Debug)]
enum HeaderError {
    Corrupt,
    Unsupported(u32),
    Identity(&'static str),
    Io(io::Error),
}

fn encode_header(identity: &CacheIdentity) -> Vec<u8> {
    let database_id = identity.database_id().as_str().as_bytes();
    let mut bytes = Vec::with_capacity(HEADER_PREFIX_LEN + database_id.len() + DIGEST_LEN);
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&VERSION.to_le_bytes());
    bytes.extend_from_slice(&identity.page_size().to_le_bytes());
    bytes.extend_from_slice(&identity.initial_page_count().to_le_bytes());
    bytes.extend_from_slice(&(database_id.len() as u16).to_le_bytes());
    bytes.extend_from_slice(&[0; 2]);
    bytes.extend_from_slice(identity.generation().as_bytes());
    bytes.extend_from_slice(identity.manifest_sha256().as_bytes());
    bytes.extend_from_slice(database_id);
    let digest = Sha256Hash::digest(&bytes);
    bytes.extend_from_slice(digest.as_bytes());
    bytes
}

fn read_header(file: &mut File, identity: &CacheIdentity) -> std::result::Result<u64, HeaderError> {
    file.seek(SeekFrom::Start(0)).map_err(HeaderError::Io)?;
    let mut prefix = [0_u8; HEADER_PREFIX_LEN];
    read_exact_header(file, &mut prefix)?;
    if &prefix[..8] != MAGIC || prefix[22..24] != [0; 2] {
        return Err(HeaderError::Corrupt);
    }
    let database_id_len = u16::from_le_bytes(prefix[20..22].try_into().unwrap()) as usize;
    if database_id_len == 0 || database_id_len > MAX_DATABASE_ID_BYTES {
        return Err(HeaderError::Corrupt);
    }
    let mut suffix = vec![0_u8; database_id_len + DIGEST_LEN];
    read_exact_header(file, &mut suffix)?;

    let mut authenticated = Vec::with_capacity(HEADER_PREFIX_LEN + database_id_len);
    authenticated.extend_from_slice(&prefix);
    authenticated.extend_from_slice(&suffix[..database_id_len]);
    if Sha256Hash::digest(&authenticated).as_bytes() != &suffix[database_id_len..] {
        return Err(HeaderError::Corrupt);
    }

    let version = u32::from_le_bytes(prefix[8..12].try_into().unwrap());
    if version != VERSION {
        return Err(HeaderError::Unsupported(version));
    }
    if u32::from_le_bytes(prefix[12..16].try_into().unwrap()) != identity.page_size() {
        return Err(HeaderError::Identity("page size"));
    }
    if u32::from_le_bytes(prefix[16..20].try_into().unwrap()) != identity.initial_page_count() {
        return Err(HeaderError::Identity("initial page count"));
    }
    if &prefix[24..40] != identity.generation().as_bytes() {
        return Err(HeaderError::Identity("generation"));
    }
    if &prefix[40..72] != identity.manifest_sha256().as_bytes() {
        return Err(HeaderError::Identity("manifest hash"));
    }
    if &suffix[..database_id_len] != identity.database_id().as_str().as_bytes() {
        return Err(HeaderError::Identity("database ID"));
    }
    Ok((HEADER_PREFIX_LEN + database_id_len + DIGEST_LEN) as u64)
}

fn read_exact_header(file: &mut File, bytes: &mut [u8]) -> std::result::Result<(), HeaderError> {
    match file.read_exact(bytes) {
        Ok(()) => Ok(()),
        Err(source) if source.kind() == io::ErrorKind::UnexpectedEof => Err(HeaderError::Corrupt),
        Err(source) => Err(HeaderError::Io(source)),
    }
}

#[cfg(unix)]
fn sync_parent_directory(parent: &Path) -> io::Result<()> {
    File::open(parent)?.sync_all()
}

#[cfg(not(unix))]
fn sync_parent_directory(_parent: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{fs::OpenOptions, io::Seek};

    use crate::format::{DatabaseId, Generation};

    use super::*;

    const GENERATION: &str = "1234567890abcdef1234567890abcdef";

    fn identity(page_size: u32, initial_page_count: u32) -> CacheIdentity {
        CacheIdentity::new(
            DatabaseId::parse("validity-unit").unwrap(),
            Generation::parse(GENERATION).unwrap(),
            Sha256Hash::digest(b"validity-manifest"),
            page_size,
            initial_page_count,
        )
        .unwrap()
    }

    fn open_file(path: &std::path::Path) -> File {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .unwrap()
    }

    #[test]
    fn replay_keeps_records_before_a_torn_tail() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("pages.map");
        let identity = identity(512, 4);
        let first = Sha256Hash::digest(b"first");
        let second = Sha256Hash::digest(b"second");

        let mut validity =
            ValidityFile::open(open_file(&path), path.clone(), &identity, 4, true).unwrap();
        validity
            .commit_local_pages(&[(1, first), (2, second)])
            .unwrap();
        drop(validity);

        let mut file = open_file(&path);
        file.seek(SeekFrom::End(0)).unwrap();
        file.write_all(
            &Record::valid(3, Sha256Hash::digest(b"third"), PageOrigin::Local).encode()[..17],
        )
        .unwrap();
        file.sync_data().unwrap();
        drop(file);

        let validity =
            ValidityFile::open(open_file(&path), path.clone(), &identity, 4, false).unwrap();
        assert_eq!(validity.get(1), Some(first));
        assert_eq!(validity.get(2), Some(second));
        assert_eq!(validity.get(3), None);
        assert_eq!(validity.remote_page_limit(), 0);
        drop(validity);

        let validity = ValidityFile::open(open_file(&path), path, &identity, 4, false).unwrap();
        assert_eq!(validity.get(1), Some(first));
        assert_eq!(validity.get(2), Some(second));
        assert_eq!(validity.remote_page_limit(), 0);
    }

    #[test]
    fn replay_discards_a_corrupt_record_and_every_later_record() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("pages.map");
        let identity = identity(512, 4);
        let first = Sha256Hash::digest(b"first");

        let mut validity =
            ValidityFile::open(open_file(&path), path.clone(), &identity, 4, true).unwrap();
        validity
            .commit_local_pages(&[
                (1, first),
                (2, Sha256Hash::digest(b"second")),
                (3, Sha256Hash::digest(b"third")),
            ])
            .unwrap();
        let header_len = validity.header_len;
        drop(validity);

        let mut file = open_file(&path);
        file.seek(SeekFrom::Start(header_len + 2 * RECORD_LEN as u64 + 8))
            .unwrap();
        file.write_all(&[0xff]).unwrap();
        file.sync_data().unwrap();
        drop(file);

        let validity =
            ValidityFile::open(open_file(&path), path.clone(), &identity, 4, false).unwrap();
        assert_eq!(validity.get(1), Some(first));
        assert_eq!(validity.get(2), None);
        assert_eq!(validity.get(3), None);
        assert_eq!(validity.remote_page_limit(), 0);
        drop(validity);

        let validity = ValidityFile::open(open_file(&path), path, &identity, 4, false).unwrap();
        assert_eq!(validity.get(1), Some(first));
        assert_eq!(validity.get(2), None);
        assert_eq!(validity.remote_page_limit(), 0);
    }

    #[test]
    fn authenticated_header_rejects_page_size_and_initial_count_mismatches() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("pages.map");
        drop(
            ValidityFile::open(open_file(&path), path.clone(), &identity(512, 4), 4, true).unwrap(),
        );

        let error = ValidityFile::open(
            open_file(&path),
            path.clone(),
            &identity(1_024, 4),
            4,
            false,
        )
        .unwrap_err();
        assert!(matches!(
            error,
            CacheError::IdentityMismatch { field: "page size" }
        ));

        let error =
            ValidityFile::open(open_file(&path), path, &identity(512, 5), 4, false).unwrap_err();
        assert!(matches!(
            error,
            CacheError::IdentityMismatch {
                field: "initial page count"
            }
        ));
    }

    #[test]
    fn corrupt_header_recovery_persists_zero_remote_eligibility() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("pages.map");
        let identity = identity(512, 8);

        let mut validity =
            ValidityFile::open(open_file(&path), path.clone(), &identity, 8, true).unwrap();
        validity.truncate(3).unwrap();
        validity
            .commit_local_pages(&[(5, Sha256Hash::digest(b"local page five"))])
            .unwrap();
        drop(validity);

        let mut file = open_file(&path);
        file.seek(SeekFrom::Start(0)).unwrap();
        file.write_all(b"X").unwrap();
        file.sync_data().unwrap();
        drop(file);

        let validity =
            ValidityFile::open(open_file(&path), path.clone(), &identity, 5, false).unwrap();
        assert_eq!(validity.remote_page_limit(), 0);
        assert_eq!(validity.logical_page_count(), 8);
        assert_eq!(validity.get(5), None);
        drop(validity);

        let validity = ValidityFile::open(open_file(&path), path, &identity, 8, false).unwrap();
        assert_eq!(validity.remote_page_limit(), 0);
        assert_eq!(validity.logical_page_count(), 8);
    }

    #[test]
    fn empty_or_header_only_existing_journal_fails_closed() {
        let directory = tempfile::tempdir().unwrap();
        let empty_path = directory.path().join("empty-pages.map");
        let identity = identity(512, 8);

        let validity = ValidityFile::open(
            open_file(&empty_path),
            empty_path.clone(),
            &identity,
            5,
            false,
        )
        .unwrap();
        assert_eq!(validity.remote_page_limit(), 0);
        assert_eq!(validity.logical_page_count(), 8);
        drop(validity);
        let validity =
            ValidityFile::open(open_file(&empty_path), empty_path, &identity, 8, false).unwrap();
        assert_eq!(validity.remote_page_limit(), 0);

        let header_path = directory.path().join("header-pages.map");
        let validity = ValidityFile::open(
            open_file(&header_path),
            header_path.clone(),
            &identity,
            0,
            true,
        )
        .unwrap();
        let header_len = validity.header_len;
        assert_eq!(
            std::fs::metadata(&header_path).unwrap().len(),
            header_len + RECORD_LEN as u64
        );
        drop(validity);

        let file = open_file(&header_path);
        file.set_len(header_len).unwrap();
        file.sync_data().unwrap();
        drop(file);
        let validity =
            ValidityFile::open(open_file(&header_path), header_path, &identity, 5, false).unwrap();
        assert_eq!(validity.remote_page_limit(), 0);
        assert_eq!(validity.logical_page_count(), 8);
    }

    #[test]
    fn oversized_journal_reset_persists_zero_remote_eligibility() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("pages.map");
        let identity = identity(512, 8);

        let mut validity =
            ValidityFile::open(open_file(&path), path.clone(), &identity, 8, true).unwrap();
        validity.truncate(3).unwrap();
        validity
            .commit_local_pages(&[(5, Sha256Hash::digest(b"local page five"))])
            .unwrap();
        let header_len = validity.header_len;
        drop(validity);

        let file = open_file(&path);
        file.set_len(header_len + (MAX_REPLAY_RECORDS + 1) * RECORD_LEN as u64)
            .unwrap();
        file.sync_data().unwrap();
        drop(file);

        let validity =
            ValidityFile::open(open_file(&path), path.clone(), &identity, 5, false).unwrap();
        assert_eq!(validity.remote_page_limit(), 0);
        assert_eq!(validity.logical_page_count(), 8);
        drop(validity);

        let validity = ValidityFile::open(open_file(&path), path, &identity, 8, false).unwrap();
        assert_eq!(validity.remote_page_limit(), 0);
    }

    #[test]
    fn orphaned_incomplete_compaction_cannot_replace_the_live_journal() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("pages.map");
        let orphan = directory.path().join(".pages.map.crash.tmp");
        let identity = identity(512, 8);
        let local_hash = Sha256Hash::digest(b"local page above cutoff");

        let mut validity =
            ValidityFile::open(open_file(&path), path.clone(), &identity, 8, true).unwrap();
        validity.truncate(3).unwrap();
        validity.commit_local_pages(&[(5, local_hash)]).unwrap();
        let mut incomplete = open_file(&orphan);
        incomplete.write_all(&validity.header).unwrap();
        incomplete
            .write_all(&Record::truncate(3).encode()[..11])
            .unwrap();
        incomplete.sync_all().unwrap();
        drop(incomplete);
        drop(validity);

        let validity = ValidityFile::open(open_file(&path), path, &identity, 5, false).unwrap();
        assert_eq!(validity.remote_page_limit(), 3);
        assert_eq!(validity.logical_page_count(), 5);
        assert_eq!(validity.get(5), Some(local_hash));
    }

    #[cfg(unix)]
    #[test]
    fn pending_parent_sync_blocks_mutation_until_it_succeeds() {
        let directory = tempfile::tempdir().unwrap();
        let view = directory.path().join("view");
        let moved_view = directory.path().join("moved-view");
        std::fs::create_dir(&view).unwrap();
        let path = view.join("pages.map");
        let identity = identity(512, 4);
        let hash = Sha256Hash::digest(b"blocked mutation");
        let mut validity = ValidityFile::open(open_file(&path), path, &identity, 0, true).unwrap();

        validity.needs_parent_sync = true;
        std::fs::rename(&view, &moved_view).unwrap();
        let error = validity.commit_local_pages(&[(1, hash)]).unwrap_err();
        assert!(matches!(
            error,
            CacheError::Io {
                operation: "sync validity directory",
                ..
            }
        ));
        assert_eq!(validity.get(1), None);

        std::fs::rename(&moved_view, &view).unwrap();
        validity.commit_local_pages(&[(1, hash)]).unwrap();
        assert_eq!(validity.get(1), Some(hash));
        assert!(!validity.needs_parent_sync);
    }

    #[test]
    fn compaction_preserves_remote_cutoff_and_later_local_growth() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("pages.map");
        let identity = identity(512, 8);
        let local_hash = Sha256Hash::digest(b"local page above cutoff");

        let mut validity =
            ValidityFile::open(open_file(&path), path.clone(), &identity, 8, true).unwrap();
        validity.truncate(3).unwrap();
        validity.commit_local_pages(&[(5, local_hash)]).unwrap();
        validity.compact().unwrap();
        drop(validity);

        let validity = ValidityFile::open(open_file(&path), path, &identity, 5, false).unwrap();
        assert_eq!(validity.logical_page_count(), 5);
        assert_eq!(validity.remote_page_limit(), 3);
        assert_eq!(validity.get(5), Some(local_hash));
    }

    #[test]
    fn compaction_preserves_local_missing_provenance() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("pages.map");
        let identity = identity(512, 4);
        let mut validity =
            ValidityFile::open(open_file(&path), path.clone(), &identity, 4, true).unwrap();
        validity
            .commit_local_pages(&[(1, Sha256Hash::digest(b"local"))])
            .unwrap();
        validity
            .commit_remote_pages(&[(2, Sha256Hash::digest(b"remote"))])
            .unwrap();
        validity.invalidate(1).unwrap();
        validity.invalidate(2).unwrap();
        assert!(validity.is_local(1));
        assert!(!validity.is_local(2));
        validity.compact().unwrap();
        drop(validity);

        let validity = ValidityFile::open(open_file(&path), path, &identity, 4, false).unwrap();
        assert_eq!(validity.get(1), None);
        assert_eq!(validity.get(2), None);
        assert!(validity.is_local(1));
        assert!(!validity.is_local(2));
    }
}
