//! Read-only legacy binary cache sidecar index.
//! The original bincode Vec is streamed once, never rewritten. The index has
//! a fixed-width sorted table and a UTF-8 key area; lookup need not load either
//! the complete source cache or the complete index into RAM.
use std::fs::File;
use std::collections::BTreeMap;
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use bincode::Options;
use serde::de::DeserializeOwned;

use crate::common::traits::ResultEntry;
use super::selective::{Selected, LookupStrategy};

const MAGIC: &[u8; 8] = b"KROKIDX2";
const HEADER_BYTES: u64 = 80;
const ENTRY_BYTES: u64 = 52;
const SAMPLE_BYTES: u64 = 64 * 1024;
const MAX_KEY_BYTES: u64 = 256 * 1024;
const MAX_RECORD_BYTES: u64 = 1024 * 1024 * 1024;
const BUFFER_BYTES: usize = 256 * 1024;
const INDEX_PAGE_BYTES: u64 = 64 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
struct SourceStamp {
    bytes: u64,
    modified_secs: u64,
    modified_nanos: u32,
    sample_hash: [u8; 32],
}

impl SourceStamp {
    fn read(file: &mut File) -> io::Result<Self> {
        let metadata = file.metadata()?;
        let modified = metadata.modified()?.duration_since(UNIX_EPOCH)
            .map_err(|e| invalid(e.to_string()))?;
        let bytes = metadata.len();
        let mut hasher = blake3::Hasher::new();
        let count = bytes.min(SAMPLE_BYTES);
        let mut buffer = vec![0; count as usize];
        for offset in [0, bytes.saturating_sub(count) / 2, bytes.saturating_sub(count)] {
            file.seek(SeekFrom::Start(offset))?;
            file.read_exact(&mut buffer)?;
            hasher.update(&offset.to_le_bytes());
            hasher.update(&buffer);
        }
        file.seek(SeekFrom::Start(0))?;
        Ok(Self { bytes, modified_secs: modified.as_secs(), modified_nanos: modified.subsec_nanos(), sample_hash: *hasher.finalize().as_bytes() })
    }
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

fn add(a: u64, b: u64) -> io::Result<u64> {
    a.checked_add(b).ok_or_else(|| invalid("Index offset overflow"))
}

fn multiply(a: u64, b: u64) -> io::Result<u64> {
    a.checked_mul(b).ok_or_else(|| invalid("Index size overflow"))
}

fn read_u64(reader: &mut impl Read) -> io::Result<u64> {
    let mut bytes = [0; 8];
    reader.read_exact(&mut bytes)?;
    Ok(u64::from_le_bytes(bytes))
}

fn read_u32(reader: &mut impl Read) -> io::Result<u32> {
    let mut bytes = [0; 4];
    reader.read_exact(&mut bytes)?;
    Ok(u32::from_le_bytes(bytes))
}

fn index_path(source: &Path) -> io::Result<PathBuf> {
    if source.extension().and_then(|s| s.to_str()) != Some("bin") {
        return Err(invalid("Only legacy .bin caches can be indexed"));
    }
    Ok(source.with_extension("idx"))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RecordLocation {
    pub(crate) offset: u64,
    pub(crate) length: u64,
    pub(crate) size: u64,
    pub(crate) modified: u64,
    record_crc: u32,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct IndexProgress {
    pub(crate) bytes_read: u64,
    pub(crate) total_bytes: u64,
    pub(crate) records: u64,
    pub(crate) total_records: u64,
}

#[derive(Clone, Debug)]
struct Header {
    source: SourceStamp,
    count: u64,
    key_bytes: u64,
}

impl Header {
    fn write(&self, writer: &mut impl Write) -> io::Result<()> {
        let mut bytes = Vec::with_capacity(HEADER_BYTES as usize);
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&self.source.bytes.to_le_bytes());
        bytes.extend_from_slice(&self.source.modified_secs.to_le_bytes());
        bytes.extend_from_slice(&self.source.modified_nanos.to_le_bytes());
        bytes.extend_from_slice(&self.source.sample_hash);
        bytes.extend_from_slice(&self.count.to_le_bytes());
        bytes.extend_from_slice(&self.key_bytes.to_le_bytes());
        writer.write_all(&bytes)?;
        writer.write_all(&crc32fast::hash(&bytes).to_le_bytes())
    }

    fn read(reader: &mut impl Read) -> io::Result<Self> {
        let mut header = [0_u8; HEADER_BYTES as usize - 4];
        reader.read_exact(&mut header)?;
        let checksum = read_u32(reader)?;
        if crc32fast::hash(&header) != checksum {
            return Err(invalid("Legacy index header checksum mismatch; rebuild required"));
        }
        let mut reader = &header[..];
        let mut magic = [0; 8];
        reader.read_exact(&mut magic)?;
        if &magic != MAGIC {
            return Err(invalid("Unsupported legacy index format"));
        }
        let bytes = read_u64(&mut reader)?;
        let modified_secs = read_u64(&mut reader)?;
        let modified_nanos = read_u32(&mut reader)?;
        let mut sample_hash = [0; 32];
        reader.read_exact(&mut sample_hash)?;
        let count = read_u64(&mut reader)?;
        let key_bytes = read_u64(&mut reader)?;
        Ok(Self { source: SourceStamp { bytes, modified_secs, modified_nanos, sample_hash }, count, key_bytes })
    }

    fn key_start(&self) -> io::Result<u64> {
        add(HEADER_BYTES, multiply(self.count, ENTRY_BYTES)?)
    }
}

struct CountReader<R> {
    inner: R,
    position: u64,
    checksum: Option<crc32fast::Hasher>,
}

impl<R: Read> Read for CountReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let size = self.inner.read(buffer)?;
        self.position += size as u64;
        if let Some(checksum) = &mut self.checksum { checksum.update(&buffer[..size]); }
        Ok(size)
    }
}

fn decode<T: DeserializeOwned>(reader: &mut impl Read) -> io::Result<T> {
    bincode::DefaultOptions::new().with_limit(MAX_RECORD_BYTES)
        .deserialize_from(reader).map_err(|e| invalid(e.to_string()))
}

/// Build an index only on explicit request. Progress returns false to cancel.
/// The source is never opened for writing. An old sidecar survives cancellation,
/// corrupt input and unsuccessful replacement. Legacy writer keys are sorted;
/// unexpected unsorted/duplicate keys are rejected rather than silently indexed.
pub(crate) fn build_index<T: DeserializeOwned + ResultEntry>(
    source: &Path,
    mut progress: impl FnMut(IndexProgress) -> bool,
) -> io::Result<u64> {
    let destination = index_path(source)?;
    let parent = destination.parent().ok_or_else(|| invalid("Missing cache parent"))?;
    let mut input = File::open(source)?;
    let stamp = SourceStamp::read(&mut input)?;
    let mut reader = CountReader { inner: BufReader::with_capacity(BUFFER_BYTES, input), position: 0, checksum: None };
    // bincode's default Vec encoding starts with a variable-length u64 count.
    let count: u64 = decode(&mut reader)?;
    if count > stamp.bytes {
        return Err(invalid("Invalid legacy record count"));
    }
    let mut header = Header { source: stamp.clone(), count, key_bytes: 0 };
    let mut temporary = tempfile::NamedTempFile::new_in(parent)?;
    let mut key_file = tempfile::tempfile_in(parent)?;
    {
        let mut table = BufWriter::with_capacity(BUFFER_BYTES, temporary.as_file_mut());
        let mut keys = BufWriter::with_capacity(BUFFER_BYTES, &mut key_file);
        header.write(&mut table)?;
        let mut previous: Option<String> = None;
        for i in 0..count {
            if !progress(IndexProgress { bytes_read: reader.position, total_bytes: stamp.bytes, records: i, total_records: count }) {
                return Err(io::Error::new(io::ErrorKind::Interrupted, "Indexing cancelled"));
            }
            let offset = reader.position;
            reader.checksum = Some(crc32fast::Hasher::new());
            let record: T = decode(&mut reader)?;
            let record_crc = reader.checksum.take().expect("active checksum").finalize();
            let length = reader.position - offset;
            let key = record.get_path().to_str().ok_or_else(|| invalid("Legacy path is not UTF-8"))?;
            if previous.as_ref().is_some_and(|last| last.as_str() >= key) {
                return Err(invalid("Legacy cache keys are not strictly ordered; index was not replaced"));
            }
            let key_len = key.len() as u64;
            if key_len == 0 || key_len > MAX_KEY_BYTES || length == 0 || add(offset, length)? > stamp.bytes {
                return Err(invalid("Invalid legacy record or path length"));
            }
            let mut row = [0_u8; ENTRY_BYTES as usize - 4];
            for (slot, number) in [offset, length, record.get_size(), record.get_modified_date(), header.key_bytes].into_iter().enumerate() {
                row[slot * 8..(slot + 1) * 8].copy_from_slice(&number.to_le_bytes());
            }
            row[40..44].copy_from_slice(&(key_len as u32).to_le_bytes());
            row[44..48].copy_from_slice(&record_crc.to_le_bytes());
            table.write_all(&row)?;
            table.write_all(&row_crc(i, &row, key.as_bytes()).to_le_bytes())?;
            keys.write_all(key.as_bytes())?;
            header.key_bytes = add(header.key_bytes, key_len)?;
            previous = Some(key.to_owned());
        }
        table.flush()?;
        keys.flush()?;
    }
    if reader.position != stamp.bytes {
        return Err(invalid("Unexpected trailing or missing legacy cache bytes"));
    }
    if !progress(IndexProgress { bytes_read: stamp.bytes, total_bytes: stamp.bytes, records: count, total_records: count }) {
        return Err(io::Error::new(io::ErrorKind::Interrupted, "Indexing cancelled"));
    }
    // Check both the original open handle and the current path, catching
    // ordinary in-place modifications or replacement while indexing.
    let mut original = reader.inner.into_inner();
    if SourceStamp::read(&mut original)? != stamp || SourceStamp::read(&mut File::open(source)?)? != stamp {
        return Err(invalid("Legacy cache changed while indexing"));
    }
    key_file.seek(SeekFrom::Start(0))?;
    temporary.as_file_mut().seek(SeekFrom::Start(header.key_start()?))?;
    let mut buffer = vec![0_u8; BUFFER_BYTES];
    loop {
        if !progress(IndexProgress { bytes_read: stamp.bytes, total_bytes: stamp.bytes, records: count, total_records: count }) {
            return Err(io::Error::new(io::ErrorKind::Interrupted, "Indexing cancelled"));
        }
        let n = key_file.read(&mut buffer)?;
        if n == 0 { break; }
        temporary.as_file_mut().write_all(&buffer[..n])?;
    }
    temporary.as_file_mut().seek(SeekFrom::Start(0))?;
    header.write(temporary.as_file_mut())?;
    temporary.as_file().sync_all()?;
    if !progress(IndexProgress { bytes_read: stamp.bytes, total_bytes: stamp.bytes, records: count, total_records: count }) {
        return Err(io::Error::new(io::ErrorKind::Interrupted, "Indexing cancelled before publication"));
    }
    if SourceStamp::read(&mut File::open(source)?)? != stamp { return Err(invalid("Legacy cache changed before index publication")); }
    temporary.persist(&destination).map_err(|e| e.error)?;
    Ok(count)
}

/// Open a validated sidecar and keep its source handle open for indexed reads.
/// Only the header and two small index pages are resident.
pub(crate) struct LegacyIndex {
    index: File,
    source: File,
    source_path: PathBuf,
    header: Header,
}

impl LegacyIndex {
    pub(crate) fn open(source: &Path) -> io::Result<Option<Self>> {
        let destination = index_path(source)?;
        let mut index = match File::open(destination) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let header = Header::read(&mut index)?;
        if index.metadata()?.len() != add(header.key_start()?, header.key_bytes)? {
            return Err(invalid("Legacy index size mismatch"));
        }
        let mut input = File::open(source)?;
        if SourceStamp::read(&mut input)? != header.source {
            return Err(invalid("Legacy index is stale; rebuild required"));
        }
        Ok(Some(Self { index, source: input, source_path: source.to_path_buf(), header }))
    }

    pub(crate) fn count(&self) -> u64 {
        self.header.count
    }

    fn read_index_entry(
        &mut self, index: u64, pages: &mut IndexPages, key: &mut Vec<u8>,
    ) -> io::Result<RecordLocation> {
        if index >= self.header.count {
            return Err(invalid("Invalid index row"));
        }
        let file_bytes = add(self.header.key_start()?, self.header.key_bytes)?;
        let mut entry = [0_u8; ENTRY_BYTES as usize];
        pages.table.read(&mut self.index, file_bytes, add(HEADER_BYTES, multiply(index, ENTRY_BYTES)?)?, &mut entry)?;
        let mut reader = &entry[..];
        let offset = read_u64(&mut reader)?;
        let length = read_u64(&mut reader)?;
        let size = read_u64(&mut reader)?;
        let modified = read_u64(&mut reader)?;
        let key_offset = read_u64(&mut reader)?;
        let key_length = read_u32(&mut reader)? as u64;
        let record_crc = read_u32(&mut reader)?;
        let expected_row_crc = read_u32(&mut reader)?;
        let location = RecordLocation { offset, length, size, modified, record_crc };
        if key_length == 0 || key_length > MAX_KEY_BYTES || add(key_offset, key_length)? > self.header.key_bytes
            || location.length == 0 || location.length > MAX_RECORD_BYTES
            || add(location.offset, location.length)? > self.header.source.bytes {
            return Err(invalid("Invalid legacy index entry"));
        }
        key.resize(key_length as usize, 0);
        pages.keys.read(&mut self.index, file_bytes, add(self.header.key_start()?, key_offset)?, key)?;
        if row_crc(index, &entry[..ENTRY_BYTES as usize - 4], key) != expected_row_crc {
            return Err(invalid("Legacy index row checksum mismatch"));
        }
        Ok(location)
    }

    fn lower_bound(&mut self, key: &str, mut low: u64, pages: &mut IndexPages, scratch: &mut Vec<u8>) -> io::Result<u64> {
        let mut high = self.header.count;
        while low < high {
            let mid = low + (high - low) / 2;
            self.read_index_entry(mid, pages, scratch)?;
            if scratch.as_slice() < key.as_bytes() {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        Ok(low)
    }

    pub(crate) fn lookup(&mut self, key: &str) -> io::Result<Option<RecordLocation>> {
        let mut pages = IndexPages::default();
        let mut scratch = Vec::new();
        let index = self.lower_bound(key, 0, &mut pages, &mut scratch)?;
        if index == self.header.count {
            return Ok(None);
        }
        let location = self.read_index_entry(index, &mut pages, &mut scratch)?;
        Ok((scratch == key.as_bytes()).then_some(location))
    }

    /// Requests are unique, sorted paths and their freshly collected (size, mtime).
    /// Sparse requests use binary search; dense requests merge against the ordered
    /// index. Both share two bounded pages, never a full resident index.
    /// Source reads are sorted by physical offsets and use a single buffered reader.
    pub(crate) fn lookup_batch<T: DeserializeOwned + ResultEntry>(
        &mut self, requests: &BTreeMap<&str, (u64, u64)>,
    ) -> io::Result<Selected<T>> {
        let mut result = Selected::default();
        if requests.is_empty() || self.header.count == 0 {
            return Ok(result);
        }
        let mut pages = IndexPages::default();
        let mut scratch = Vec::new();
        let mut matches = Vec::new();
        // Heuristic only; A9 will benchmark the crossover. Dense scans avoid
        // a binary search for each file. Widely separated sparse queries seek.
        let dense = requests.len() as u64 >= self.header.count.div_ceil(64);
        result.stats.strategy = if dense { LookupStrategy::Merge } else { LookupStrategy::Binary };
        let mut row = 0;
        let mut current: Option<RecordLocation> = None;
        for (&key, &(size, modified)) in requests {
            if dense {
                if current.is_none() && row == 0 {
                    row = self.lower_bound(key, 0, &mut pages, &mut scratch)?;
                }
                while row < self.header.count {
                    if current.is_none() {
                        current = Some(self.read_index_entry(row, &mut pages, &mut scratch)?);
                    }
                    if scratch.as_slice() >= key.as_bytes() {
                        break;
                    }
                    row += 1;
                    current = None;
                }
            } else {
                row = self.lower_bound(key, row, &mut pages, &mut scratch)?;
                current = if row < self.header.count {
                    Some(self.read_index_entry(row, &mut pages, &mut scratch)?)
                } else { None };
            }
            if let Some(location) = current.as_ref().filter(|_| scratch == key.as_bytes()) {
                if location.size == size && location.modified == modified {
                    matches.push((key, location.clone()));
                } else {
                    result.stale.insert(key.to_owned());
                }
                row += 1;
                current = None;
            }
            if row >= self.header.count {
                break;
            }
        }
        result.stats.index_bytes = pages.table.bytes_read + pages.keys.bytes_read;
        matches.sort_unstable_by_key(|(_, location)| location.offset);
        {
            let mut reader = BufReader::with_capacity(BUFFER_BYTES, &mut self.source);
            let mut position = reader.stream_position()?;
            for (key, location) in matches {
                if location.offset < position || location.offset - position > BUFFER_BYTES as u64 {
                    reader.seek(SeekFrom::Start(location.offset))?;
                } else {
                    reader.seek_relative((location.offset - position) as i64)?;
                }
                let mut bounded = CountReader { inner: (&mut reader).take(location.length), position: 0, checksum: Some(crc32fast::Hasher::new()) };
                let record: T = decode(&mut bounded)?;
                verify_record_crc(&location, bounded.checksum.take().expect("active checksum").finalize())?;
                validate_record(key, &location, &record, bounded.position)?;
                position = add(location.offset, location.length)?;
                result.stats.source_bytes += location.length;
                result.stats.records_decoded += 1;
                result.entries.insert(key.to_owned(), record);
            }
        }
        // Detect ordinary concurrent writes/replacements before returning hits.
        // Integration must also prevent concurrent cache writers.
        if SourceStamp::read(&mut self.source)? != self.header.source
            || SourceStamp::read(&mut File::open(&self.source_path)?)? != self.header.source {
            return Err(invalid("Legacy cache changed during selective read"));
        }
        Ok(result)
    }

    /// Exact record retrieval validates the length and entry identity before reuse.
    pub(crate) fn read_record<T: DeserializeOwned + ResultEntry>(&mut self, key: &str, location: &RecordLocation) -> io::Result<T> {
        if location.length == 0 || location.length > MAX_RECORD_BYTES || add(location.offset, location.length)? > self.header.source.bytes {
            return Err(invalid("Invalid legacy record range"));
        }
        self.source.seek(SeekFrom::Start(location.offset))?;
        let mut reader = CountReader { inner: (&mut self.source).take(location.length), position: 0, checksum: Some(crc32fast::Hasher::new()) };
        let record: T = decode(&mut reader)?;
        verify_record_crc(location, reader.checksum.take().expect("active checksum").finalize())?;
        validate_record(key, location, &record, reader.position)?;
        Ok(record)
    }
}

/// Read an unindexed legacy binary one record at a time. Never create an
/// index implicitly and never retain unrelated entries in the scan result.
pub(crate) fn stream_legacy<T: DeserializeOwned + ResultEntry>(
    source: &Path, requests: &BTreeMap<&str, (u64, u64)>,
) -> io::Result<Selected<T>> {
    let mut result = Selected::default();
    if requests.is_empty() { return Ok(result); }
    let mut file = File::open(source)?;
    let stamp = SourceStamp::read(&mut file)?;
    let mut reader = CountReader { inner: BufReader::with_capacity(BUFFER_BYTES, file), position: 0, checksum: None };
    let count: u64 = decode(&mut reader)?;
    if count > stamp.bytes { return Err(invalid("Invalid legacy record count")); }
    for _ in 0..count {
        let entry: T = decode(&mut reader)?;
        if let Some(key) = entry.get_path().to_str() {
            if let Some(&(size, modified)) = requests.get(key) {
                if entry.get_size() == size && entry.get_modified_date() == modified {
                    result.stale.remove(key);
                    result.entries.insert(key.to_owned(), entry);
                } else {
                    result.entries.remove(key);
                    result.stale.insert(key.to_owned());
                }
            }
        }
        result.stats.records_decoded += 1;
    }
    if reader.position != stamp.bytes { return Err(invalid("Unexpected legacy cache length")); }
    result.stats.source_bytes = reader.position;
    let mut file = reader.inner.into_inner();
    if SourceStamp::read(&mut file)? != stamp || SourceStamp::read(&mut File::open(source)?)? != stamp {
        return Err(invalid("Legacy cache changed during streaming read"));
    }
    Ok(result)
}

fn row_crc(row: u64, bytes: &[u8], key: &[u8]) -> u32 {
    let mut checksum = crc32fast::Hasher::new();
    checksum.update(&row.to_le_bytes());
    checksum.update(bytes);
    checksum.update(key);
    checksum.finalize()
}

#[derive(Debug)]
struct RecordChecksumMismatch;

impl std::fmt::Display for RecordChecksumMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Legacy source record checksum mismatch")
    }
}

impl std::error::Error for RecordChecksumMismatch {}

pub(crate) fn source_checksum_failed(error: &io::Error) -> bool {
    error.get_ref().is_some_and(|source| source.is::<RecordChecksumMismatch>())
}

fn verify_record_crc(location: &RecordLocation, actual: u32) -> io::Result<()> {
    if actual != location.record_crc {
        return Err(io::Error::new(io::ErrorKind::InvalidData, RecordChecksumMismatch));
    }
    Ok(())
}

fn validate_record<T: ResultEntry>(key: &str, location: &RecordLocation, record: &T, consumed: u64) -> io::Result<()> {
    if consumed != location.length || record.get_path().to_str() != Some(key)
        || record.get_size() != location.size || record.get_modified_date() != location.modified {
        return Err(invalid("Legacy index record mismatch"));
    }
    Ok(())
}

#[derive(Default)]
struct IndexPage {
    start: u64,
    data: Vec<u8>,
    bytes_read: u64,
}

impl IndexPage {
    fn read(&mut self, file: &mut File, file_bytes: u64, mut offset: u64, mut out: &mut [u8]) -> io::Result<()> {
        if add(offset, out.len() as u64)? > file_bytes {
            return Err(invalid("Index read exceeds file length"));
        }
        while !out.is_empty() {
            let page_start = offset / INDEX_PAGE_BYTES * INDEX_PAGE_BYTES;
            if self.data.is_empty() || self.start != page_start {
                self.start = page_start;
                self.data.resize((file_bytes - page_start).min(INDEX_PAGE_BYTES) as usize, 0);
                file.seek(SeekFrom::Start(page_start))?;
                file.read_exact(&mut self.data)?;
                self.bytes_read += self.data.len() as u64;
            }
            let within = (offset - self.start) as usize;
            let count = out.len().min(self.data.len() - within);
            out[..count].copy_from_slice(&self.data[within..within + count]);
            out = &mut out[count..];
            offset += count as u64;
        }
        Ok(())
    }
}

#[derive(Default)]
struct IndexPages {
    table: IndexPage,
    keys: IndexPage,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    struct Entry {
        path: PathBuf,
        size: u64,
        modified: u64,
        hash: Vec<u8>,
    }

    impl ResultEntry for Entry {
        fn get_path(&self) -> &Path { &self.path }
        fn get_size(&self) -> u64 { self.size }
        fn get_modified_date(&self) -> u64 { self.modified }
    }

    fn entries() -> Vec<Entry> {
        (0..350).map(|i| Entry { path: PathBuf::from(format!("D:/media/{i:04}.jpg")), size: i + 20, modified: i + 1000, hash: vec![i as u8; (i % 60 + 1) as usize] }).collect()
    }

    fn write_source(path: &Path, records: &[Entry]) {
        let writer = BufWriter::new(File::create(path).unwrap());
        bincode::DefaultOptions::new().with_limit(super::super::MEMORY_LIMIT).serialize_into(writer, records).unwrap();
    }

    #[test]
    fn legacy_index_round_trip_without_modifying_source() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("cache.bin");
        let records = entries();
        write_source(&source, &records);
        let original = std::fs::read(&source).unwrap();
        let mut last = 0;
        let count = build_index::<Entry>(&source, |p| {
            assert!(p.bytes_read >= last);
            assert!(p.records <= p.total_records && p.bytes_read <= p.total_bytes);
            last = p.bytes_read;
            true
        }).unwrap();
        assert_eq!(count, records.len() as u64);
        assert_eq!(last, original.len() as u64);
        assert_eq!(std::fs::read(&source).unwrap(), original);
        let mut index = LegacyIndex::open(&source).unwrap().unwrap();
        assert_eq!(index.count(), count);
        for expected in records {
            let key = expected.path.to_str().unwrap();
            let location = index.lookup(key).unwrap().unwrap();
            assert_eq!(index.read_record::<Entry>(key, &location).unwrap(), expected);
        }
        assert!(index.lookup("D:/media/9999.jpg").unwrap().is_none());
    }

    #[test]
    fn cancellation_keeps_previous_sidecar() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("cache.bin");
        write_source(&source, &entries());
        build_index::<Entry>(&source, |_| true).unwrap();
        let previous = std::fs::read(index_path(&source).unwrap()).unwrap();
        let error = build_index::<Entry>(&source, |p| p.records < 10).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Interrupted);
        assert_eq!(std::fs::read(index_path(&source).unwrap()).unwrap(), previous);
    }

    #[test]
    fn stale_and_truncated_indices_are_rejected() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("cache.bin");
        let mut records = entries();
        write_source(&source, &records);
        build_index::<Entry>(&source, |_| true).unwrap();
        records[0].hash.push(12);
        write_source(&source, &records);
        assert!(LegacyIndex::open(&source).is_err());
        build_index::<Entry>(&source, |_| true).unwrap();
        File::options().write(true).open(index_path(&source).unwrap()).unwrap().set_len(HEADER_BYTES).unwrap();
        assert!(LegacyIndex::open(&source).is_err());
    }

    #[test]
    fn corrupt_or_unordered_source_does_not_publish_index() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("cache.bin");
        let mut records = entries();
        records.swap(0, 1);
        write_source(&source, &records);
        assert!(build_index::<Entry>(&source, |_| true).is_err());
        assert!(!index_path(&source).unwrap().exists());
        write_source(&source, &entries());
        let file = File::options().write(true).open(&source).unwrap();
        file.set_len(file.metadata().unwrap().len() - 1).unwrap();
        assert!(build_index::<Entry>(&source, |_| true).is_err());
        assert!(!index_path(&source).unwrap().exists());
    }

    #[test]
    fn empty_cache_and_record_identity_validation() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("cache.bin");
        write_source(&source, &[]);
        assert_eq!(build_index::<Entry>(&source, |_| true).unwrap(), 0);
        assert!(LegacyIndex::open(&source).unwrap().unwrap().lookup("anything").unwrap().is_none());
        let records = entries();
        write_source(&source, &records);
        build_index::<Entry>(&source, |_| true).unwrap();
        let mut index = LegacyIndex::open(&source).unwrap().unwrap();
        let location = index.lookup(records[0].path.to_str().unwrap()).unwrap().unwrap();
        assert!(index.read_record::<Entry>(records[1].path.to_str().unwrap(), &location).is_err());
    }

    #[test]
    fn sparse_batch_matches_full_decode_and_rejects_changed_metadata() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("cache.bin");
        let records = entries();
        write_source(&source, &records);
        build_index::<Entry>(&source, |_| true).unwrap();
        let full: Vec<Entry> = decode(&mut BufReader::new(File::open(&source).unwrap())).unwrap();
        let mut requests = BTreeMap::new();
        for i in [0, 174, 349] {
            let entry = &full[i];
            requests.insert(entry.path.to_str().unwrap(), (entry.size, entry.modified));
        }
        let changed = &full[175];
        requests.insert(changed.path.to_str().unwrap(), (changed.size + 1, changed.modified));
        requests.insert("D:/missing", (0, 0));
        let mut index = LegacyIndex::open(&source).unwrap().unwrap();
        let result = index.lookup_batch::<Entry>(&requests).unwrap();
        assert_eq!(result.stats.strategy, LookupStrategy::Binary);
        assert_eq!(result.entries.len(), 3);
        assert_eq!(result.stale.len(), 1);
        assert!(result.stale.contains(changed.path.to_str().unwrap()));
        assert_eq!(result.stats.records_decoded, 3);
        assert!(result.stats.source_bytes < std::fs::metadata(&source).unwrap().len());
        for i in [0, 174, 349] {
            let entry = &full[i];
            assert_eq!(&result.entries[entry.path.to_str().unwrap()], entry);
        }
    }

    #[test]
    fn dense_batch_crosses_index_pages_and_matches_full_decode() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("cache.bin");
        let records: Vec<Entry> = (0..5000).map(|i| Entry {
            path: PathBuf::from(format!("D:/media/folder/{i:06}.jpg")),
            size: i + 20, modified: i + 1000, hash: vec![i as u8; 40],
        }).collect();
        write_source(&source, &records);
        build_index::<Entry>(&source, |_| true).unwrap();
        let requests: BTreeMap<_, _> = records.iter().skip(200).step_by(3)
            .map(|entry| (entry.path.to_str().unwrap(), (entry.size, entry.modified))).collect();
        let mut index = LegacyIndex::open(&source).unwrap().unwrap();
        let result = index.lookup_batch::<Entry>(&requests).unwrap();
        assert_eq!(result.stats.strategy, LookupStrategy::Merge);
        assert_eq!(result.entries.len(), requests.len());
        assert_eq!(result.stats.records_decoded, requests.len() as u64);
        for entry in records.iter().skip(200).step_by(3) {
            assert_eq!(&result.entries[entry.path.to_str().unwrap()], entry);
        }
        assert!(result.stats.index_bytes < std::fs::metadata(index_path(&source).unwrap()).unwrap().len() * 2);
    }

    #[test]
    fn selective_read_rejects_source_modified_after_open() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("cache.bin");
        let mut records = entries();
        write_source(&source, &records);
        build_index::<Entry>(&source, |_| true).unwrap();
        let mut index = LegacyIndex::open(&source).unwrap().unwrap();
        records[100].hash.push(12);
        write_source(&source, &records);
        let requests = BTreeMap::from([(records[0].path.to_str().unwrap(), (records[0].size, records[0].modified))]);
        assert!(index.lookup_batch::<Entry>(&requests).is_err());
    }

    #[test]
    fn corrupted_index_row_is_rejected_before_lookup() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("cache.bin");
        let records = entries();
        write_source(&source, &records);
        build_index::<Entry>(&source, |_| true).unwrap();
        let mut file = File::options().read(true).write(true).open(index_path(&source).unwrap()).unwrap();
        let row = records.len() as u64 / 2;
        file.seek(SeekFrom::Start(HEADER_BYTES + row * ENTRY_BYTES + 16)).unwrap();
        let mut byte = [0_u8; 1];
        file.read_exact(&mut byte).unwrap();
        file.seek(SeekFrom::Current(-1)).unwrap();
        file.write_all(&[byte[0] ^ 1]).unwrap();
        drop(file);
        let mut index = LegacyIndex::open(&source).unwrap().unwrap();
        assert!(index.lookup(records[row as usize].path.to_str().unwrap()).is_err());
    }

    #[test]
    fn changed_record_payload_detected_even_with_same_identity() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("cache.bin");
        let records = entries();
        write_source(&source, &records);
        build_index::<Entry>(&source, |_| true).unwrap();
        let mut index = LegacyIndex::open(&source).unwrap().unwrap();
        let key = records[150].path.to_str().unwrap();
        let location = index.lookup(key).unwrap().unwrap();
        let mut file = File::options().read(true).write(true).open(&source).unwrap();
        file.seek(SeekFrom::Start(location.offset + location.length - 1)).unwrap();
        let mut byte = [0_u8; 1];
        file.read_exact(&mut byte).unwrap();
        file.seek(SeekFrom::Current(-1)).unwrap();
        file.write_all(&[byte[0] ^ 1]).unwrap();
        file.sync_all().unwrap();
        let error = index.read_record::<Entry>(key, &location).unwrap_err();
        assert!(source_checksum_failed(&error));
    }

    #[test]
    fn cancellation_during_final_index_copy_preserves_previous_sidecar() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("cache.bin");
        write_source(&source, &entries());
        build_index::<Entry>(&source, |_| true).unwrap();
        let old = std::fs::read(index_path(&source).unwrap()).unwrap();
        let mut final_calls = 0;
        let result = build_index::<Entry>(&source, |p| {
            if p.records == p.total_records { final_calls += 1; }
            final_calls < 2
        });
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::Interrupted);
        assert_eq!(std::fs::read(index_path(&source).unwrap()).unwrap(), old);
    }
}
