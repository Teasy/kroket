//! Read-only legacy binary cache sidecar index.
//! The original bincode Vec is streamed once, never rewritten. The index has
//! a fixed-width sorted table and a UTF-8 key area; lookup need not load either
//! the complete source cache or the complete index into RAM.
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use bincode::Options;
use serde::de::DeserializeOwned;

use crate::common::traits::ResultEntry;

const MAGIC: &[u8; 8] = b"KROKIDX1";
const HEADER_BYTES: u64 = 76;
const ENTRY_BYTES: u64 = 44;
const SAMPLE_BYTES: u64 = 64 * 1024;
const MAX_KEY_BYTES: u64 = 256 * 1024;
const MAX_RECORD_BYTES: u64 = 1024 * 1024 * 1024;
const BUFFER_BYTES: usize = 256 * 1024;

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
        writer.write_all(MAGIC)?;
        writer.write_all(&self.source.bytes.to_le_bytes())?;
        writer.write_all(&self.source.modified_secs.to_le_bytes())?;
        writer.write_all(&self.source.modified_nanos.to_le_bytes())?;
        writer.write_all(&self.source.sample_hash)?;
        writer.write_all(&self.count.to_le_bytes())?;
        writer.write_all(&self.key_bytes.to_le_bytes())
    }

    fn read(reader: &mut impl Read) -> io::Result<Self> {
        let mut magic = [0; 8];
        reader.read_exact(&mut magic)?;
        if &magic != MAGIC {
            return Err(invalid("Unsupported legacy index format"));
        }
        let bytes = read_u64(reader)?;
        let modified_secs = read_u64(reader)?;
        let modified_nanos = read_u32(reader)?;
        let mut sample_hash = [0; 32];
        reader.read_exact(&mut sample_hash)?;
        let count = read_u64(reader)?;
        let key_bytes = read_u64(reader)?;
        Ok(Self { source: SourceStamp { bytes, modified_secs, modified_nanos, sample_hash }, count, key_bytes })
    }

    fn key_start(&self) -> io::Result<u64> {
        add(HEADER_BYTES, multiply(self.count, ENTRY_BYTES)?)
    }
}

struct CountReader<R> {
    inner: R,
    position: u64,
}

impl<R: Read> Read for CountReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let size = self.inner.read(buffer)?;
        self.position += size as u64;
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
    let mut reader = CountReader { inner: BufReader::with_capacity(BUFFER_BYTES, input), position: 0 };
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
            let record: T = decode(&mut reader)?;
            let length = reader.position - offset;
            let key = record.get_path().to_str().ok_or_else(|| invalid("Legacy path is not UTF-8"))?;
            if previous.as_ref().is_some_and(|last| last.as_str() >= key) {
                return Err(invalid("Legacy cache keys are not strictly ordered; index was not replaced"));
            }
            let key_len = key.len() as u64;
            if key_len == 0 || key_len > MAX_KEY_BYTES || length == 0 || add(offset, length)? > stamp.bytes {
                return Err(invalid("Invalid legacy record or path length"));
            }
            for number in [offset, length, record.get_size(), record.get_modified_date(), header.key_bytes] {
                table.write_all(&number.to_le_bytes())?;
            }
            table.write_all(&(key_len as u32).to_le_bytes())?;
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
    io::copy(&mut key_file, temporary.as_file_mut())?;
    temporary.as_file_mut().seek(SeekFrom::Start(0))?;
    header.write(temporary.as_file_mut())?;
    temporary.as_file().sync_all()?;
    temporary.persist(&destination).map_err(|e| e.error)?;
    Ok(count)
}

/// Open a validated sidecar and keep its source handle open for indexed reads.
/// Only the header is resident. A6 will add batched lookup in source-offset order.
pub(crate) struct LegacyIndex {
    index: File,
    source: File,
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
        Ok(Some(Self { index, source: input, header }))
    }

    pub(crate) fn count(&self) -> u64 {
        self.header.count
    }

    pub(crate) fn lookup(&mut self, key: &str) -> io::Result<Option<RecordLocation>> {
        let mut low = 0;
        let mut high = self.header.count;
        let mut key_buffer = Vec::new();
        while low < high {
            let mid = low + (high - low) / 2;
            self.index.seek(SeekFrom::Start(add(HEADER_BYTES, multiply(mid, ENTRY_BYTES)?)?))?;
            let mut entry = [0_u8; ENTRY_BYTES as usize];
            self.index.read_exact(&mut entry)?;
            let mut reader = &entry[..];
            let location = RecordLocation {
                offset: read_u64(&mut reader)?,
                length: read_u64(&mut reader)?,
                size: read_u64(&mut reader)?,
                modified: read_u64(&mut reader)?,
            };
            let key_offset = read_u64(&mut reader)?;
            let key_length = read_u32(&mut reader)? as u64;
            if key_length == 0 || key_length > MAX_KEY_BYTES || add(key_offset, key_length)? > self.header.key_bytes
                || location.length == 0 || location.length > MAX_RECORD_BYTES
                || add(location.offset, location.length)? > self.header.source.bytes {
                return Err(invalid("Invalid legacy index entry"));
            }
            self.index.seek(SeekFrom::Start(add(self.header.key_start()?, key_offset)?))?;
            key_buffer.resize(key_length as usize, 0);
            self.index.read_exact(&mut key_buffer)?;
            match key_buffer.as_slice().cmp(key.as_bytes()) {
                std::cmp::Ordering::Less => low = mid + 1,
                std::cmp::Ordering::Greater => high = mid,
                std::cmp::Ordering::Equal => return Ok(Some(location)),
            }
        }
        Ok(None)
    }

    /// Exact record retrieval validates the length and entry identity before reuse.
    pub(crate) fn read_record<T: DeserializeOwned + ResultEntry>(&mut self, key: &str, location: &RecordLocation) -> io::Result<T> {
        if location.length == 0 || location.length > MAX_RECORD_BYTES || add(location.offset, location.length)? > self.header.source.bytes {
            return Err(invalid("Invalid legacy record range"));
        }
        self.source.seek(SeekFrom::Start(location.offset))?;
        let mut reader = CountReader { inner: (&mut self.source).take(location.length), position: 0 };
        let record: T = decode(&mut reader)?;
        if reader.position != location.length || record.get_path().to_str() != Some(key)
            || record.get_size() != location.size || record.get_modified_date() != location.modified {
            return Err(invalid("Legacy index record mismatch"));
        }
        Ok(record)
    }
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
}
