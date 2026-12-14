//! A4: ordered, bounded cache segments. A5 will connect this store to the
//! scan loaders, writers, migration and manual cleaner as one coordinated change.
//! The format is deliberately simple: a JSON manifest, numbered files, and
//! length-prefixed bincode records (the existing entry serialization).
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

use bincode::Options;
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::common::traits::ResultEntry;
use super::selective::{Selected, LookupStrategy};

const MAGIC: &[u8; 8] = b"KROKET01";
const FORMAT_VERSION: u32 = 1;
const MIB: u64 = 1024 * 1024;
pub(crate) const DEFAULT_SEGMENT_BYTES: u64 = 100 * MIB;
const MAX_SEGMENT_BYTES: u64 = 1024 * MIB;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Segment {
    pub(crate) first_key: String,
    pub(crate) last_key: String,
    pub(crate) records: u64,
    pub(crate) bytes: u64,
    pub(crate) crc32: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    file: Option<SegmentFile>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SegmentFile {
    generation: String,
    slot: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Manifest {
    version: u32,
    generation: String,
    pub(crate) segment_limit: u64,
    pub(crate) segments: Vec<Segment>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    checksum: Option<u32>,
}

pub(crate) struct Snapshot {
    root: PathBuf,
    pub(crate) manifest: Manifest,
}

fn configured_limit(value: Option<&str>) -> Result<u64, String> {
    match value {
        None => Ok(DEFAULT_SEGMENT_BYTES),
        Some(value) => {
            let mib = value.parse::<u64>().map_err(|_| "KROKET_CACHE_SEGMENT_MB must be an integer".to_string())?;
            if !(1..=1024).contains(&mib) {
                return Err("KROKET_CACHE_SEGMENT_MB must be between 1 and 1024".to_string());
            }
            Ok(mib * MIB)
        }
    }
}

pub(crate) fn segment_limit_from_env() -> Result<u64, String> {
    if let Ok(value) = std::env::var("KROKET_CACHE_SEGMENT_MB") {
        return configured_limit(Some(&value));
    }
    let Some(config) = crate::common::config_cache_path::try_get_config_cache_path() else { return configured_limit(None); };
    match fs::read_to_string(config.config_folder.join("kroket-segment-size.txt")) {
        Ok(value) => configured_limit(Some(value.trim())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => configured_limit(None),
        Err(error) => Err(format!("Cannot read segment size setting: {error}")),
    }
}

pub fn configured_segment_mib() -> Result<u64, String> {
    segment_limit_from_env().map(|bytes| bytes / MIB)
}

pub fn save_segment_mib(mib: u64) -> Result<(), String> {
    configured_limit(Some(&mib.to_string()))?;
    if std::env::var_os("KROKET_CACHE_SEGMENT_MB").is_some() {
        return Err("KROKET_CACHE_SEGMENT_MB environment override is active; remove it to change the setting.".to_string());
    }
    let config = crate::common::config_cache_path::get_config_cache_path().ok_or("Cache configuration unavailable")?;
    let mut temporary = tempfile::NamedTempFile::new_in(&config.config_folder).map_err(|e| e.to_string())?;
    writeln!(temporary.as_file_mut(), "{mib}").map_err(|e| e.to_string())?;
    temporary.as_file().sync_all().map_err(|e| e.to_string())?;
    temporary.persist(config.config_folder.join("kroket-segment-size.txt")).map_err(|e| e.to_string())?;
    Ok(())
}

fn segment_path(generation: &Path, index: usize) -> PathBuf {
    generation.join(format!("segment-{index:06}.bin"))
}

fn valid_generation(name: &str) -> bool {
    name.starts_with("gen-") && name.len() > 4 && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

fn manifest_checksum(manifest: &Manifest) -> Result<u32, String> {
    let mut unsigned = manifest.clone();
    unsigned.checksum = None;
    serde_json::to_vec(&unsigned).map(|bytes| crc32fast::hash(&bytes)).map_err(|e| e.to_string())
}

fn validate_manifest(manifest: &Manifest) -> Result<(), String> {
    if let Some(expected) = manifest.checksum {
        if manifest_checksum(manifest)? != expected {
            return Err("Cache manifest checksum mismatch".to_string());
        }
    }
    if manifest.version != FORMAT_VERSION {
        return Err(format!("Unsupported cache format {}", manifest.version));
    }
    if !valid_generation(&manifest.generation) {
        return Err("Invalid cache generation name".to_string());
    }
    if !(MAGIC.len() as u64 + 4..=MAX_SEGMENT_BYTES).contains(&manifest.segment_limit) {
        return Err("Invalid segment limit".to_string());
    }
    let mut previous: Option<&str> = None;
    for segment in &manifest.segments {
        if segment.file.as_ref().is_some_and(|file| !valid_generation(&file.generation))
            || segment.records == 0
            || segment.bytes < MAGIC.len() as u64 + 4
            || segment.bytes > manifest.segment_limit
            || segment.first_key > segment.last_key
            || previous.is_some_and(|last| last >= segment.first_key.as_str())
        {
            return Err("Invalid or unordered cache segment".to_string());
        }
        previous = Some(&segment.last_key);
    }
    Ok(())
}

impl Snapshot {
    pub(crate) fn open(root: &Path) -> Result<Option<Self>, String> {
        let file = match File::open(root.join("manifest.json")) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.to_string()),
        };
        let manifest: Manifest = serde_json::from_reader(BufReader::new(file)).map_err(|e| e.to_string())?;
        validate_manifest(&manifest)?;
        Ok(Some(Self { root: root.to_path_buf(), manifest }))
    }

    /// Return the segment whose ordered key range could contain a requested path.
    /// A key in a gap returns None; a key inside a range is not necessarily present.
    pub(crate) fn segment_for_key(&self, key: &str) -> Option<usize> {
        let index = self.manifest.segments.partition_point(|s| s.last_key.as_str() < key);
        self.manifest.segments.get(index).filter(|s| s.first_key.as_str() <= key).map(|_| index)
    }

    fn segment_file_path(&self, index: usize) -> Result<PathBuf, String> {
        let segment = self.manifest.segments.get(index).ok_or("Invalid cache segment index")?;
        let (generation, slot) = segment.file.as_ref().map_or((self.manifest.generation.as_str(), index), |file| (file.generation.as_str(), file.slot));
        Ok(segment_path(&self.root.join(generation), slot))
    }

    /// Validate every active file before permitting reclamation. No file is
    /// removed if the active manifest or any referenced file is damaged.
    pub(crate) fn validate_files(&self) -> Result<BTreeSet<PathBuf>, String> {
        self.validate_files_until(&std::sync::atomic::AtomicBool::new(false))
    }

    fn validate_files_until(&self, stop: &std::sync::atomic::AtomicBool) -> Result<BTreeSet<PathBuf>, String> {
        use std::sync::atomic::Ordering;
        let mut paths = BTreeSet::new();
        for (index, segment) in self.manifest.segments.iter().enumerate() {
            let path = self.segment_file_path(index)?;
            let parent = path.parent().ok_or("Missing segment directory")?;
            if !plain_directory(parent)?
                || !plain_file(&path)?
                || !paths.insert(path.clone()) {
                return Err("Invalid or duplicate active segment path".to_string());
            }
            let mut file = BufReader::with_capacity(256 * 1024, File::open(&path).map_err(|e| e.to_string())?);
            let mut checksum = crc32fast::Hasher::new();
            let mut remaining = segment.bytes;
            let mut buffer = [0_u8; 64 * 1024];
            while remaining != 0 {
                if stop.load(Ordering::Relaxed) { return Err("Reclamation cancelled during validation".to_string()); }
                let n = remaining.min(buffer.len() as u64) as usize;
                file.read_exact(&mut buffer[..n]).map_err(|e| e.to_string())?;
                checksum.update(&buffer[..n]);
                remaining -= n as u64;
            }
            let mut extra = [0_u8; 1];
            if file.read(&mut extra).map_err(|e| e.to_string())? != 0 || checksum.finalize() != segment.crc32 {
                return Err(format!("Active segment checksum mismatch: {}", path.display()));
            }
        }
        Ok(paths)
    }

    /// Visit each requested segment once, and retain only records matching
    /// the current scan. Unselected segments are not opened.
    pub(crate) fn lookup_batch<T: DeserializeOwned + ResultEntry>(
        &self, requests: &BTreeMap<&str, (u64, u64)>,
    ) -> Result<Selected<T>, String> {
        let mut result = Selected::default();
        let selected: BTreeSet<usize> = requests.keys().filter_map(|key| self.segment_for_key(key)).collect();
        result.stats.strategy = LookupStrategy::Segments;
        for index in selected {
            let segment = &self.manifest.segments[index];
            let mut previous: Option<String> = None;
            self.visit_segment::<T>(index, |record| {
                let key = record.get_path().to_str().ok_or("Invalid UTF-8 cache path")?;
                if key < segment.first_key.as_str() || key > segment.last_key.as_str()
                    || previous.as_ref().is_some_and(|last| last.as_str() >= key)
                    || (previous.is_none() && key != segment.first_key) {
                    return Err("Segment path keys disagree with manifest".to_string());
                }
                previous = Some(key.to_owned());
                result.stats.records_decoded += 1;
                if let Some(&(size, modified)) = requests.get(key) {
                    if record.get_size() == size && record.get_modified_date() == modified {
                        result.entries.insert(key.to_owned(), record);
                    } else {
                        result.stale.insert(key.to_owned());
                    }
                }
                Ok(())
            })?;
            if previous.as_deref() != Some(segment.last_key.as_str()) {
                return Err("Segment last path disagrees with manifest".to_string());
            }
            result.stats.segments_read += 1;
            result.stats.source_bytes += segment.bytes;
        }
        Ok(result)
    }

    /// Stream one segment, allocating only a single record buffer. Callers must
    /// discard any partial result if validation or their visitor fails.
    pub(crate) fn visit_segment<T: DeserializeOwned>(
        &self,
        index: usize,
        mut visitor: impl FnMut(T) -> Result<(), String>,
    ) -> Result<(), String> {
        let segment = self.manifest.segments.get(index).ok_or_else(|| "Invalid cache segment index".to_string())?;
        let path = self.segment_file_path(index)?;
        let file = File::open(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        if file.metadata().map_err(|e| e.to_string())?.len() != segment.bytes {
            return Err(format!("Cache segment length mismatch: {}", path.display()));
        }
        let mut reader = BufReader::with_capacity(256 * 1024, file);
        let mut magic = [0_u8; 8];
        reader.read_exact(&mut magic).map_err(|e| e.to_string())?;
        if &magic != MAGIC {
            return Err("Invalid segment header".to_string());
        }
        let mut checksum = crc32fast::Hasher::new();
        checksum.update(&magic);
        let mut remaining = segment.bytes - MAGIC.len() as u64;
        let mut payload = Vec::new();
        for _ in 0..segment.records {
            if remaining < 4 {
                return Err("Truncated cache record header".to_string());
            }
            let mut length = [0_u8; 4];
            reader.read_exact(&mut length).map_err(|e| e.to_string())?;
            checksum.update(&length);
            remaining -= 4;
            let size = u32::from_le_bytes(length) as usize;
            if size as u64 > remaining {
                return Err("Invalid cache record length".to_string());
            }
            payload.clear();
            payload.try_reserve(size).map_err(|e| e.to_string())?;
            payload.resize(size, 0);
            reader.read_exact(&mut payload).map_err(|e| e.to_string())?;
            checksum.update(&payload);
            remaining -= size as u64;
            let record = bincode::DefaultOptions::new().reject_trailing_bytes()
                .deserialize(&payload).map_err(|e| e.to_string())?;
            visitor(record)?;
        }
        if remaining != 0 || checksum.finalize() != segment.crc32 {
            return Err(format!("Cache segment checksum or record count mismatch: {}", path.display()));
        }
        Ok(())
    }
}

struct PendingSegment {
    writer: BufWriter<File>,
    checksum: crc32fast::Hasher,
    first_key: String,
    last_key: String,
    records: u64,
    bytes: u64,
}

impl PendingSegment {
    fn new(path: &Path, key: &str) -> Result<Self, String> {
        let file = File::create(path).map_err(|e| e.to_string())?;
        let mut writer = BufWriter::with_capacity(256 * 1024, file);
        writer.write_all(MAGIC).map_err(|e| e.to_string())?;
        let mut checksum = crc32fast::Hasher::new();
        checksum.update(MAGIC);
        Ok(Self { writer, checksum, first_key: key.to_owned(), last_key: key.to_owned(), records: 0, bytes: MAGIC.len() as u64 })
    }

    fn append(&mut self, key: &str, payload: &[u8]) -> Result<(), String> {
        let length = u32::try_from(payload.len()).map_err(|_| "Cache record too large".to_string())?.to_le_bytes();
        self.writer.write_all(&length).map_err(|e| e.to_string())?;
        self.writer.write_all(payload).map_err(|e| e.to_string())?;
        self.checksum.update(&length);
        self.checksum.update(payload);
        self.last_key.clear();
        self.last_key.push_str(key);
        self.records += 1;
        self.bytes += 4 + payload.len() as u64;
        Ok(())
    }

    fn finish(mut self) -> Result<Segment, String> {
        self.writer.flush().map_err(|e| e.to_string())?;
        self.writer.get_ref().sync_all().map_err(|e| e.to_string())?;
        Ok(Segment { first_key: self.first_key, last_key: self.last_key, records: self.records, bytes: self.bytes, crc32: self.checksum.finalize(), file: None })
    }
}

/// Write ordered, unique path keys. No complete-cache serialization buffer.
/// Build a fresh generation, then atomically replace only its manifest.
/// Failed writes never replace the previous manifest. Older generations are
/// deliberately retained until A5 implements safe reclamation/reader ownership.
pub(crate) fn write_snapshot<'a, T: Serialize + 'a>(
    root: &Path,
    entries: impl IntoIterator<Item = (&'a str, &'a T)>,
    segment_limit: u64,
) -> Result<Manifest, String> {
    if !(MAGIC.len() as u64 + 4..=MAX_SEGMENT_BYTES).contains(&segment_limit) {
        return Err("Invalid cache segment size".to_string());
    }
    fs::create_dir_all(root).map_err(|e| e.to_string())?;
    let generation = tempfile::Builder::new().prefix("gen-").tempdir_in(root).map_err(|e| e.to_string())?;
    let name = generation.path().file_name().and_then(|s| s.to_str()).ok_or_else(|| "Invalid generation name".to_string())?.to_owned();
    let mut manifest = Manifest { version: FORMAT_VERSION, generation: name, segment_limit, segments: Vec::new(), checksum: None };
    manifest.segments = write_segments(generation.path(), 0, entries, segment_limit)?;
    publish_manifest(root, generation, manifest)
}

fn write_segments<'a, T: Serialize + 'a>(
    generation: &Path,
    start_slot: usize,
    entries: impl IntoIterator<Item = (&'a str, &'a T)>,
    segment_limit: u64,
) -> Result<Vec<Segment>, String> {
    let mut segments = Vec::new();
    let mut pending: Option<PendingSegment> = None;
    let mut previous: Option<&str> = None;
    let mut payload = Vec::new();
    for (key, entry) in entries {
        if previous.is_some_and(|last| last >= key) {
            return Err("Cache keys must be strictly ordered and unique".to_string());
        }
        previous = Some(key);
        payload.clear();
        // No extra serialized_size pass: serialize once into a reusable per-record buffer.
        bincode::DefaultOptions::new().serialize_into(&mut payload, entry).map_err(|e| e.to_string())?;
        let record_bytes = 4 + payload.len() as u64;
        if MAGIC.len() as u64 + record_bytes > segment_limit {
            return Err(format!("Record exceeds cache segment limit: {key}"));
        }
        if pending.as_ref().is_some_and(|segment| segment.bytes + record_bytes > segment_limit) {
            segments.push(pending.take().expect("open segment").finish()?);
        }
        if pending.is_none() {
            pending = Some(PendingSegment::new(&segment_path(generation, start_slot + segments.len()), key)?);
        }
        pending.as_mut().expect("open segment").append(key, &payload)?;
    }
    if let Some(segment) = pending {
        segments.push(segment.finish()?);
    }
    Ok(segments)
}

fn publish_manifest(root: &Path, generation: tempfile::TempDir, manifest: Manifest) -> Result<Manifest, String> {
    publish_manifest_with(root, generation, manifest, || Ok(()))
}

fn publish_manifest_with(root: &Path, generation: tempfile::TempDir, mut manifest: Manifest, before_replace: impl FnOnce() -> Result<(), String>) -> Result<Manifest, String> {
    manifest.checksum = Some(manifest_checksum(&manifest)?);
    validate_manifest(&manifest)?;
    #[cfg(unix)]
    File::open(generation.path()).and_then(|file| file.sync_all()).map_err(|e| e.to_string())?;
    let mut temporary = tempfile::NamedTempFile::new_in(root).map_err(|e| e.to_string())?;
    serde_json::to_writer(temporary.as_file_mut(), &manifest).map_err(|e| e.to_string())?;
    temporary.as_file().sync_all().map_err(|e| e.to_string())?;
    before_replace()?;
    // Keep the generation before publishing the pointer. Even an unwind after
    // replacement must not delete the committed generation. A failed persist
    // may leave an unreferenced generation, recoverable by explicit reclamation.
    let _published_path = generation.keep();
    temporary.persist(root.join("manifest.json")).map_err(|e| e.to_string())?;
    #[cfg(unix)]
    if let Err(error) = File::open(root).and_then(|file| file.sync_all()) {
        // The new manifest is already visible; don't report this as rollback.
        log::warn!("Cache manifest committed, but directory sync failed: {error}");
    }
    Ok(manifest)
}

/// Caller holds the per-cache lock. Reuse untouched immutable segment files;
/// only affected key ranges are decoded and rewritten. No legacy file is changed.
pub(crate) fn update_snapshot<T: DeserializeOwned + Serialize + ResultEntry>(
    root: &Path, updates: &BTreeMap<String, &T>, segment_limit: u64,
) -> Result<(), String> {
    if updates.is_empty() {
        return Ok(());
    }
    let Some(old) = Snapshot::open(root)? else {
        write_snapshot(root, updates.iter().map(|(key, entry)| (key.as_str(), *entry)), segment_limit)?;
        return Ok(());
    };
    // Existing segment size stays in force until an explicit maintenance operation.
    let limit = old.manifest.segment_limit;
    let generation = tempfile::Builder::new().prefix("gen-").tempdir_in(root).map_err(|e| e.to_string())?;
    let name = generation.path().file_name().and_then(|s| s.to_str()).ok_or("Invalid generation name")?.to_owned();
    let mut groups: BTreeMap<usize, BTreeMap<&str, &T>> = BTreeMap::new();
    for (key, value) in updates {
        let index = old.manifest.segments.partition_point(|segment| segment.last_key.as_str() < key.as_str());
        groups.entry(index).or_default().insert(key.as_str(), *value);
    }
    let mut manifest = Manifest { version: FORMAT_VERSION, generation: name.clone(), segment_limit: limit, segments: Vec::new(), checksum: None };
    let mut slot = 0;
    for index in 0..=old.manifest.segments.len() {
        if let Some(changes) = groups.remove(&index) {
            let mut old_entries: BTreeMap<String, T> = BTreeMap::new();
            if let Some(segment) = old.manifest.segments.get(index) {
                let mut previous: Option<String> = None;
                old.visit_segment::<T>(index, |record| {
                    let key = record.get_path().to_str().ok_or("Invalid UTF-8 path")?.to_owned();
                    if key < segment.first_key || key > segment.last_key
                        || previous.as_ref().is_some_and(|last| last >= &key)
                        || (previous.is_none() && key != segment.first_key) {
                        return Err("Invalid segment key order".to_string());
                    }
                    previous = Some(key.clone());
                    if !changes.contains_key(key.as_str()) {
                        old_entries.insert(key, record);
                    }
                    Ok(())
                })?;
                if previous.as_deref() != Some(segment.last_key.as_str()) {
                    return Err("Segment last path disagrees with manifest".to_string());
                }
            }
            let mut merged: BTreeMap<&str, &T> = old_entries.iter().map(|(key, entry)| (key.as_str(), entry)).collect();
            merged.extend(changes);
            let mut written = write_segments(generation.path(), slot, merged, limit)?;
            for segment in &mut written {
                segment.file = Some(SegmentFile { generation: name.clone(), slot });
                slot += 1;
            }
            manifest.segments.extend(written);
        } else if let Some(segment) = old.manifest.segments.get(index) {
            let mut segment = segment.clone();
            if segment.file.is_none() {
                segment.file = Some(SegmentFile { generation: old.manifest.generation.clone(), slot: index });
            }
            manifest.segments.push(segment);
        }
    }
    publish_manifest(root, generation, manifest)?;
    Ok(())
}

/// Optional JSON export of the active overlay only. The legacy JSON is untouched.
pub(crate) fn export_json<T: DeserializeOwned + Serialize>(root: &Path) -> Result<(), String> {
    use serde::ser::SerializeSeq;
    let Some(snapshot) = Snapshot::open(root)? else { return Ok(()); };
    let mut temporary = tempfile::NamedTempFile::new_in(root).map_err(|e| e.to_string())?;
    {
        let mut writer = BufWriter::new(temporary.as_file_mut());
        let mut serializer = serde_json::Serializer::new(&mut writer);
        let mut sequence = serde::Serializer::serialize_seq(&mut serializer, None).map_err(|e| e.to_string())?;
        for index in 0..snapshot.manifest.segments.len() {
            snapshot.visit_segment::<T>(index, |record| sequence.serialize_element(&record).map_err(|e| e.to_string()))?;
        }
        sequence.end().map_err(|e| e.to_string())?;
        writer.flush().map_err(|e| e.to_string())?;
    }
    temporary.as_file().sync_all().map_err(|e| e.to_string())?;
    temporary.persist(root.join("overlay.json")).map_err(|e| e.to_string())?;
    Ok(())
}

fn not_reparse(metadata: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if metadata.file_attributes() & 0x400 != 0 { return false; }
    }
    !metadata.file_type().is_symlink()
}

fn plain_directory(path: &Path) -> Result<bool, String> {
    let metadata = fs::symlink_metadata(path).map_err(|e| e.to_string())?;
    Ok(not_reparse(&metadata) && metadata.file_type().is_dir())
}

fn plain_file(path: &Path) -> Result<bool, String> {
    let metadata = fs::symlink_metadata(path).map_err(|e| e.to_string())?;
    Ok(not_reparse(&metadata) && metadata.file_type().is_file())
}

/// Delete only unreferenced, regular segment files with the exact generated
/// filename pattern. Caller holds the logical cache lock. Never recurse into
/// symlinks or delete arbitrary files, legacy cache files, or sidecar indexes.
pub(crate) fn reclaim_obsolete(
    root: &Path, stop: &std::sync::atomic::AtomicBool,
) -> Result<(usize, u64), String> {
    use std::sync::atomic::Ordering;
    if !plain_directory(root)? { return Err("Cache root is not a plain directory".to_string()); }
    let Some(snapshot) = Snapshot::open(root)? else { return Ok((0, 0)); };
    if snapshot.manifest.checksum.is_none() {
        return Err("Unsigned old manifest: refusing reclamation until the store has been verified and updated".to_string());
    }
    let active = snapshot.validate_files_until(stop)?;
    let mut removed = 0;
    let mut bytes = 0;
    for item in fs::read_dir(root).map_err(|e| e.to_string())? {
        if stop.load(Ordering::Relaxed) { break; }
        let item = item.map_err(|e| e.to_string())?;
        if !plain_directory(&item.path())?
            || !item.file_name().to_str().is_some_and(valid_generation) {
            continue;
        }
        for file in fs::read_dir(item.path()).map_err(|e| e.to_string())? {
            if stop.load(Ordering::Relaxed) { break; }
            let file = file.map_err(|e| e.to_string())?;
            if !plain_file(&file.path())? || active.contains(&file.path()) { continue; }
            let name = file.file_name();
            let valid = name.to_str().and_then(|s| s.strip_prefix("segment-")).and_then(|s| s.strip_suffix(".bin"))
                .is_some_and(|digits| digits.len() >= 6 && digits.bytes().all(|b| b.is_ascii_digit()));
            if !valid { continue; }
            // Check the header too, so similarly named unrelated files survive.
            let mut input = File::open(file.path()).map_err(|e| e.to_string())?;
            let mut magic = [0_u8; 8];
            if input.read_exact(&mut magic).is_err() || &magic != MAGIC { continue; }
            let size = input.metadata().map_err(|e| e.to_string())?.len();
            drop(input);
            fs::remove_file(file.path()).map_err(|e| e.to_string())?;
            removed += 1;
            bytes += size;
        }
        // Only empty directories are eligible, never recursively remove a tree.
        if item.file_name().to_str() != Some(snapshot.manifest.generation.as_str()) {
            let _ = fs::remove_dir(item.path());
        }
    }
    Ok((removed, bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn records() -> BTreeMap<String, Vec<u8>> {
        (0..30).map(|i| (format!("D:/folder/{i:03}"), vec![i as u8; 41])).collect()
    }

    fn write_records(root: &Path, entries: &BTreeMap<String, Vec<u8>>, limit: u64) -> Result<Manifest, String> {
        write_snapshot(root, entries.iter().map(|(key, value)| (key.as_str(), value)), limit)
    }

    #[test]
    fn configuration() {
        assert_eq!(configured_limit(None).unwrap(), 100 * MIB);
        assert_eq!(configured_limit(Some("50")).unwrap(), 50 * MIB);
        assert!(configured_limit(Some("0")).is_err());
        assert!(configured_limit(Some("1025")).is_err());
        assert!(configured_limit(Some("bad")).is_err());
    }

    #[test]
    fn bounded_segments_roundtrip_and_key_lookup() {
        let temp = tempfile::tempdir().unwrap();
        let entries = records();
        let limit = 128;
        let manifest = write_records(temp.path(), &entries, limit).unwrap();
        assert!(manifest.segments.len() > 1);
        assert_eq!(manifest.segments.iter().map(|s| s.records).sum::<u64>(), entries.len() as u64);
        assert!(manifest.segments.iter().all(|s| s.bytes <= limit));
        let snapshot = Snapshot::open(temp.path()).unwrap().unwrap();
        let mut actual = Vec::new();
        for index in 0..manifest.segments.len() {
            let path = segment_path(&temp.path().join(&manifest.generation), index);
            assert_eq!(fs::metadata(path).unwrap().len(), manifest.segments[index].bytes);
            snapshot.visit_segment(index, |record: Vec<u8>| { actual.push(record); Ok(()) }).unwrap();
        }
        assert_eq!(actual, entries.values().cloned().collect::<Vec<_>>());
        let index = snapshot.segment_for_key("D:/folder/017").unwrap();
        let mut values = Vec::new();
        snapshot.visit_segment(index, |record: Vec<u8>| { values.push(record); Ok(()) }).unwrap();
        assert!(values.contains(&entries["D:/folder/017"]));
        assert!(snapshot.segment_for_key("Z:/other").is_none());
    }

    #[test]
    fn failed_write_preserves_previous_generation() {
        let temp = tempfile::tempdir().unwrap();
        let entries = records();
        let original = write_records(temp.path(), &entries, 128).unwrap();
        let oversized = vec![0_u8; 500];
        assert!(write_snapshot(temp.path(), [("D:/oversized", &oversized)], 128).is_err());
        let small = vec![1_u8; 5];
        assert!(write_snapshot(temp.path(), [("b", &small), ("a", &small)], 128).is_err());
        let snapshot = Snapshot::open(temp.path()).unwrap().unwrap();
        assert_eq!(snapshot.manifest.generation, original.generation);
        let mut count = 0;
        for index in 0..snapshot.manifest.segments.len() {
            snapshot.visit_segment(index, |_: Vec<u8>| { count += 1; Ok(()) }).unwrap();
        }
        assert_eq!(count, entries.len());
    }

    #[test]
    fn replacement_and_empty_snapshot() {
        let temp = tempfile::tempdir().unwrap();
        assert!(Snapshot::open(temp.path()).unwrap().is_none());
        let first = write_records(temp.path(), &records(), 128).unwrap();
        let empty = BTreeMap::new();
        let second = write_records(temp.path(), &empty, 128).unwrap();
        assert_ne!(first.generation, second.generation);
        assert!(Snapshot::open(temp.path()).unwrap().unwrap().manifest.segments.is_empty());
        assert!(temp.path().join(first.generation).exists());
    }

    #[test]
    fn corrupted_segment_does_not_block_reading_unrelated_segment() {
        let temp = tempfile::tempdir().unwrap();
        let entries = records();
        let manifest = write_records(temp.path(), &entries, 128).unwrap();
        let path = segment_path(&temp.path().join(&manifest.generation), 0);
        let mut data = fs::read(&path).unwrap();
        let last = data.last_mut().unwrap();
        *last ^= 1;
        fs::write(&path, data).unwrap();
        let snapshot = Snapshot::open(temp.path()).unwrap().unwrap();
        assert!(snapshot.visit_segment(0, |_: Vec<u8>| Ok(())).is_err());
        assert!(snapshot.visit_segment(1, |_: Vec<u8>| Ok(())).is_ok());
        fs::write(path, MAGIC).unwrap();
        assert!(snapshot.visit_segment(0, |_: Vec<u8>| Ok(())).is_err());
    }

    #[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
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

    #[test]
    fn selective_segments_skip_unrelated_files_and_detect_stale_records() {
        let directory = tempfile::tempdir().unwrap();
        let records: Vec<Entry> = (0..60).map(|i| Entry {
            path: PathBuf::from(format!("D:/files/{i:03}")),
            size: 100 + i, modified: 200 + i, hash: vec![i as u8; 60],
        }).collect();
        let pairs: Vec<_> = records.iter().map(|entry| (entry.path.to_str().unwrap(), entry)).collect();
        let manifest = write_snapshot(directory.path(), pairs, 400).unwrap();
        let snapshot = Snapshot::open(directory.path()).unwrap().unwrap();
        let a = &records[2];
        let b = &records[3];
        let c = &records[48];
        let requests = BTreeMap::from([
            (a.path.to_str().unwrap(), (a.size, a.modified)),
            (b.path.to_str().unwrap(), (b.size + 1, b.modified)),
            (c.path.to_str().unwrap(), (c.size, c.modified)),
            ("Z:/missing", (0, 0)),
        ]);
        let wanted: BTreeSet<_> = requests.keys().filter_map(|key| snapshot.segment_for_key(key)).collect();
        let unrelated = (0..manifest.segments.len()).find(|i| !wanted.contains(i)).unwrap();
        let unrelated_file = segment_path(&directory.path().join(&manifest.generation), unrelated);
        fs::remove_file(unrelated_file).unwrap();
        let selected = snapshot.lookup_batch::<Entry>(&requests).unwrap();
        assert_eq!(selected.entries.len(), 2);
        assert_eq!(&selected.entries[a.path.to_str().unwrap()], a);
        assert_eq!(&selected.entries[c.path.to_str().unwrap()], c);
        assert!(selected.stale.contains(b.path.to_str().unwrap()));
        assert_eq!(selected.stats.segments_read, wanted.len() as u64);
        assert!(selected.stats.source_bytes < manifest.segments.iter().map(|s| s.bytes).sum());
        let needed = *wanted.iter().next().unwrap();
        fs::remove_file(segment_path(&directory.path().join(&manifest.generation), needed)).unwrap();
        assert!(snapshot.lookup_batch::<Entry>(&requests).is_err());
    }

    #[test]
    fn update_reuses_unrelated_segment_files() {
        let directory = tempfile::tempdir().unwrap();
        let entries: Vec<Entry> = (0..50).map(|i| Entry {
            path: PathBuf::from(format!("D:/files/{i:03}")), size: i, modified: 10, hash: vec![0; 60],
        }).collect();
        write_snapshot(directory.path(), entries.iter().map(|entry| (entry.path.to_str().unwrap(), entry)), 400).unwrap();
        let before = Snapshot::open(directory.path()).unwrap().unwrap();
        let untouched = before.segment_file_path(0).unwrap();
        let changed = Entry { path: entries[40].path.clone(), size: 500, modified: 20, hash: vec![1; 60] };
        let new = Entry { path: PathBuf::from("Z:/new"), size: 1, modified: 20, hash: vec![2; 60] };
        let updates = BTreeMap::from([(changed.path.to_str().unwrap().to_owned(), &changed), (new.path.to_str().unwrap().to_owned(), &new)]);
        update_snapshot(directory.path(), &updates, 400).unwrap();
        let after = Snapshot::open(directory.path()).unwrap().unwrap();
        assert_eq!(untouched, after.segment_file_path(0).unwrap());
        let requests = BTreeMap::from([
            (entries[0].path.to_str().unwrap(), (entries[0].size, entries[0].modified)),
            (changed.path.to_str().unwrap(), (changed.size, changed.modified)),
            (new.path.to_str().unwrap(), (new.size, new.modified)),
        ]);
        let selected = after.lookup_batch::<Entry>(&requests).unwrap();
        assert_eq!(selected.entries.len(), 3);
        assert_eq!(&selected.entries[changed.path.to_str().unwrap()], &changed);
        assert_eq!(&selected.entries[new.path.to_str().unwrap()], &new);
    }

    #[test]
    fn reclaim_only_unreferenced_valid_segment_files() {
        use std::sync::atomic::AtomicBool;
        let temp = tempfile::tempdir().unwrap();
        let entries = records();
        let first = write_records(temp.path(), &entries, 128).unwrap();
        let old = temp.path().join(&first.generation);
        fs::write(old.join("keep.txt"), b"not ours").unwrap();
        let second = write_records(temp.path(), &entries, 128).unwrap();
        let stop = AtomicBool::new(false);
        let active = Snapshot::open(temp.path()).unwrap().unwrap();
        let paths = active.validate_files().unwrap();
        let (count, _) = reclaim_obsolete(temp.path(), &stop).unwrap();
        assert_eq!(count, first.segments.len());
        assert!(old.join("keep.txt").exists());
        assert!(paths.iter().all(|path| path.is_file()));
        assert!(temp.path().join(second.generation).is_dir());
    }

    #[test]
    fn damaged_active_segment_blocks_all_reclamation() {
        use std::sync::atomic::AtomicBool;
        let temp = tempfile::tempdir().unwrap();
        let entries = records();
        let first = write_records(temp.path(), &entries, 128).unwrap();
        let second = write_records(temp.path(), &entries, 128).unwrap();
        let old = segment_path(&temp.path().join(first.generation), 0);
        let damaged = segment_path(&temp.path().join(second.generation), 0);
        fs::write(damaged, b"broken").unwrap();
        assert!(reclaim_obsolete(temp.path(), &AtomicBool::new(false)).is_err());
        assert!(old.is_file());
    }

    #[test]
    fn valid_json_manifest_bit_change_blocks_reclamation() {
        use std::sync::atomic::AtomicBool;
        let temp = tempfile::tempdir().unwrap();
        let entries = records();
        let first = write_records(temp.path(), &entries, 128).unwrap();
        write_records(temp.path(), &entries, 128).unwrap();
        let old = segment_path(&temp.path().join(first.generation), 0);
        let manifest_path = temp.path().join("manifest.json");
        let mut value: serde_json::Value = serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
        value["segment_limit"] = serde_json::json!(256);
        fs::write(&manifest_path, serde_json::to_vec(&value).unwrap()).unwrap();
        assert!(reclaim_obsolete(temp.path(), &AtomicBool::new(false)).is_err());
        assert!(old.is_file());
    }

    #[test]
    fn cancelled_reclamation_keeps_obsolete_generation() {
        use std::sync::atomic::AtomicBool;
        let temp = tempfile::tempdir().unwrap();
        let entries = records();
        let first = write_records(temp.path(), &entries, 128).unwrap();
        write_records(temp.path(), &entries, 128).unwrap();
        let old = segment_path(&temp.path().join(first.generation), 0);
        assert!(reclaim_obsolete(temp.path(), &AtomicBool::new(true)).is_err());
        assert!(old.is_file());
    }

    #[test]
    fn simulated_disk_full_at_manifest_commit_preserves_active_files() {
        let temp = tempfile::tempdir().unwrap();
        let entries = records();
        let first = write_records(temp.path(), &entries, 128).unwrap();
        let before = fs::read(temp.path().join("manifest.json")).unwrap();
        let generation = tempfile::Builder::new().prefix("gen-").tempdir_in(temp.path()).unwrap();
        let name = generation.path().file_name().unwrap().to_str().unwrap().to_owned();
        let segments = write_segments(generation.path(), 0, entries.iter().map(|(key, value)| (key.as_str(), value)), 128).unwrap();
        let manifest = Manifest { version: FORMAT_VERSION, generation: name, segment_limit: 128, segments, checksum: None };
        let result = publish_manifest_with(temp.path(), generation, manifest, || Err("simulated disk-full failure before manifest replacement".to_string()));
        assert!(result.is_err());
        assert_eq!(fs::read(temp.path().join("manifest.json")).unwrap(), before);
        let active = Snapshot::open(temp.path()).unwrap().unwrap();
        assert_eq!(active.manifest.generation, first.generation);
        assert_eq!(active.validate_files().unwrap().len(), first.segments.len());
    }
}
