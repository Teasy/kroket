//! A7 normal scan overlay: immutable legacy source + writable segmented records.
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::BufReader;
use std::path::{Path, PathBuf};

use serde::{Serialize, de::{DeserializeOwned, SeqAccess, Visitor}};
use crate::common::traits::ResultEntry;
use super::{legacy_index, segmented};

pub(crate) fn root_for(source: &Path) -> PathBuf {
    let mut name = source.as_os_str().to_os_string();
    name.push(".segments");
    PathBuf::from(name)
}

/// Serialize normal readers/writers and maintenance for this logical cache.
/// The OS releases this advisory lock if the process exits.
pub(crate) fn lock_cache(source: &Path) -> Result<File, String> {
    let root = root_for(source);
    fs::create_dir_all(&root).map_err(|e| e.to_string())?;
    let lock = OpenOptions::new().read(true).write(true).create(true).truncate(false)
        .open(root.join("cache.lock")).map_err(|e| e.to_string())?;
    lock.lock().map_err(|e| e.to_string())?;
    Ok(lock)
}

fn exists(path: &Path) -> Result<bool, String> {
    path.try_exists().map_err(|e| e.to_string())
}

fn stream_json<T: DeserializeOwned + ResultEntry>(
    path: &Path, requests: &BTreeMap<&str, (u64, u64)>,
) -> Result<BTreeMap<String, T>, String> {
    struct Select<'a, 'b, T> {
        requests: &'a BTreeMap<&'b str, (u64, u64)>,
        marker: std::marker::PhantomData<T>,
    }
    impl<'de, T: DeserializeOwned + ResultEntry> Visitor<'de> for Select<'_, '_, T> {
        type Value = BTreeMap<String, T>;
        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("legacy JSON cache array")
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut result = BTreeMap::new();
            while let Some(entry) = seq.next_element::<T>()? {
                if let Some(key) = entry.get_path().to_str() {
                    if let Some(&(size, modified)) = self.requests.get(key) {
                        if entry.get_size() == size && entry.get_modified_date() == modified {
                            result.insert(key.to_owned(), entry);
                        } else {
                            result.remove(key);
                        }
                    }
                }
            }
            Ok(result)
        }
    }
    let file = File::open(path).map_err(|e| e.to_string())?;
    let mut reader = serde_json::Deserializer::from_reader(BufReader::new(file));
    let result = serde::de::Deserializer::deserialize_seq(&mut reader, Select::<T> {
        requests, marker: std::marker::PhantomData,
    }).map_err(|e| e.to_string())?;
    reader.end().map_err(|e| e.to_string())?;
    Ok(result)
}

pub(crate) fn load<T: DeserializeOwned + ResultEntry>(
    source: &Path, requests: &BTreeMap<&str, (u64, u64)>,
) -> Result<(BTreeMap<String, T>, Vec<String>), String> {
    if requests.is_empty() { return Ok((BTreeMap::new(), Vec::new())); }
    let _lock = lock_cache(source)?;
    let mut warnings = Vec::new();
    let mut selected = match segmented::Snapshot::open(&root_for(source))? {
        Some(snapshot) => snapshot.lookup_batch::<T>(requests)?,
        None => Default::default(),
    };
    log::debug!("Overlay selective lookup: {:?}", selected.stats);
    let missing: BTreeMap<_, _> = requests.iter()
        .filter(|(key, _)| !selected.entries.contains_key(**key) && !selected.stale.contains(**key))
        .map(|(&key, &metadata)| (key, metadata)).collect();
    if missing.is_empty() { return Ok((selected.entries, warnings)); }
    if exists(source)? {
        let indexed = match legacy_index::LegacyIndex::open(source) {
            Ok(Some(mut index)) => match index.lookup_batch::<T>(&missing) {
                Ok(result) => Some(result),
                Err(error) if legacy_index::source_checksum_failed(&error) => {
                    // A verified index row proves a selected source payload no longer
                    // matches the indexed bytes. Do not trust those bytes via streaming.
                    warnings.push(format!("Legacy cache record integrity failure; recalculating requested files: {error}"));
                    return Ok((selected.entries, warnings));
                }
                Err(error) => {
                    warnings.push(format!("Legacy index lookup failed, streaming original cache instead: {error}"));
                    None
                }
            },
            Ok(None) => None,
            Err(error) => {
                warnings.push(format!("Legacy index unavailable, streaming original cache instead: {error}"));
                None
            }
        };
        let legacy = match indexed {
            Some(result) => Ok(result),
            None => legacy_index::stream_legacy::<T>(source, &missing),
        };
        match legacy {
            Ok(result) => {
                log::debug!("Legacy selective lookup: {:?}", result.stats);
                selected.entries.extend(result.entries);
            }
            Err(error) => warnings.push(format!("Legacy cache could not be read: {error}")),
        }
    } else {
        let json = source.with_extension("json");
        if exists(&json)? {
            match stream_json::<T>(&json, &missing) {
                Ok(entries) => selected.entries.extend(entries),
                Err(error) => warnings.push(format!("Legacy JSON cache could not be read: {error}")),
            }
        }
    }
    Ok((selected.entries, warnings))
}

/// Save only freshly computed records. No cache hits are copied from legacy.
/// A failed update leaves the active manifest and legacy files untouched.
pub(crate) fn save<'a, T: DeserializeOwned + Serialize + ResultEntry + 'a>(
    source: &Path, entries: impl IntoIterator<Item = &'a T>, minimum_size: u64, json: bool,
) -> Result<usize, String> {
    let updates: BTreeMap<String, &T> = entries.into_iter().filter(|entry| entry.get_size() >= minimum_size)
        .filter_map(|entry| entry.get_path().to_str().map(|key| (key.to_owned(), entry))).collect();
    if updates.is_empty() { return Ok(0); }
    let _lock = lock_cache(source)?;
    let root = root_for(source);
    segmented::update_snapshot(&root, &updates, segmented::segment_limit_from_env()?)?;
    if json {
        segmented::export_json::<T>(&root)?;
    }
    Ok(updates.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bincode::Options;
    use serde::Deserialize;

    #[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
    struct Entry { path: PathBuf, size: u64, modified: u64, hash: String }
    impl ResultEntry for Entry {
        fn get_path(&self) -> &Path { &self.path }
        fn get_size(&self) -> u64 { self.size }
        fn get_modified_date(&self) -> u64 { self.modified }
    }
    fn entry(path: &str, size: u64, modified: u64, hash: &str) -> Entry {
        Entry { path: path.into(), size, modified, hash: hash.into() }
    }

    #[test]
    fn legacy_unchanged_overlay_precedence_and_stale_shadowing() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("cache.bin");
        let legacy = vec![entry("D:/a", 10, 1, "old"), entry("D:/b", 20, 1, "legacy")];
        let bytes = bincode::DefaultOptions::new().serialize(&legacy).unwrap();
        fs::write(&source, &bytes).unwrap();
        let changed = entry("D:/a", 11, 2, "new");
        let added = entry("D:/c", 30, 1, "added");
        assert_eq!(save(&source, [&changed, &added], 0, true).unwrap(), 2);
        assert_eq!(fs::read(&source).unwrap(), bytes);
        assert!(!source.with_extension("idx").exists());
        assert!(!source.with_extension("json").exists());
        let requests = BTreeMap::from([("D:/a", (11, 2)), ("D:/b", (20, 1)), ("D:/c", (30, 1))]);
        let (hits, _) = load::<Entry>(&source, &requests).unwrap();
        assert_eq!(hits.len(), 3);
        assert_eq!(hits["D:/a"].hash, "new");
        assert_eq!(hits["D:/b"].hash, "legacy");
        let stale = BTreeMap::from([("D:/a", (10, 1))]);
        assert!(load::<Entry>(&source, &stale).unwrap().0.is_empty());
        legacy_index::build_index::<Entry>(&source, |_| true).unwrap();
        assert_eq!(load::<Entry>(&source, &requests).unwrap().0, hits);
        assert_eq!(fs::read(&source).unwrap(), bytes);
        let exported: Vec<Entry> = serde_json::from_reader(File::open(root_for(&source).join("overlay.json")).unwrap()).unwrap();
        assert_eq!(exported.len(), 2);
    }

    #[test]
    fn json_only_cache_and_new_records_without_migration() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("cache.bin");
        let json = source.with_extension("json");
        let old = entry("D:/old", 10, 1, "old");
        let bytes = serde_json::to_vec(&[&old]).unwrap();
        fs::write(&json, &bytes).unwrap();
        let new = entry("D:/new", 20, 2, "new");
        save(&source, [&new], 0, false).unwrap();
        let requests = BTreeMap::from([("D:/old", (10, 1)), ("D:/new", (20, 2))]);
        assert_eq!(load::<Entry>(&source, &requests).unwrap().0.len(), 2);
        assert_eq!(fs::read(json).unwrap(), bytes);
        assert!(!source.exists());
    }

    #[test]
    fn failed_overlay_update_leaves_legacy_and_active_manifest_unchanged() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("cache.bin");
        let legacy = vec![entry("D:/old", 10, 1, "legacy")];
        let original = bincode::DefaultOptions::new().serialize(&legacy).unwrap();
        fs::write(&source, &original).unwrap();
        let first = entry("D:/new", 20, 2, "new");
        let root = root_for(&source);
        segmented::write_snapshot(&root, [("D:/new", &first)], 128).unwrap();
        let manifest = fs::read(root.join("manifest.json")).unwrap();
        let too_big = entry("D:/new", 21, 3, &"x".repeat(1024));
        assert!(save(&source, [&too_big], 0, false).is_err());
        assert_eq!(fs::read(&source).unwrap(), original);
        assert_eq!(fs::read(root.join("manifest.json")).unwrap(), manifest);
        let requests = BTreeMap::from([("D:/old", (10, 1)), ("D:/new", (20, 2))]);
        let (hits, _) = load::<Entry>(&source, &requests).unwrap();
        assert_eq!(hits.len(), 2);
        assert_eq!(hits["D:/new"], first);
    }

    #[test]
    fn corrupt_sidecar_falls_back_without_rewriting_legacy() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("cache.bin");
        let old = entry("D:/old", 10, 1, "original");
        let bytes = bincode::DefaultOptions::new().serialize(&vec![&old]).unwrap();
        fs::write(&source, &bytes).unwrap();
        legacy_index::build_index::<Entry>(&source, |_| true).unwrap();
        fs::write(source.with_extension("idx"), b"corrupted sidecar").unwrap();
        let requests = BTreeMap::from([("D:/old", (10, 1))]);
        let (hits, warnings) = load::<Entry>(&source, &requests).unwrap();
        assert_eq!(hits["D:/old"], old);
        assert!(!warnings.is_empty());
        assert_eq!(fs::read(&source).unwrap(), bytes);
        assert_eq!(fs::read(source.with_extension("idx")).unwrap(), b"corrupted sidecar");
    }

    #[test]
    fn corrupted_active_overlay_never_falls_back_to_older_record() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("cache.bin");
        let old = entry("D:/same", 10, 1, "legacy");
        let bytes = bincode::DefaultOptions::new().serialize(&vec![&old]).unwrap();
        fs::write(&source, &bytes).unwrap();
        let new = entry("D:/same", 11, 2, "newer");
        save(&source, [&new], 0, false).unwrap();
        fs::write(root_for(&source).join("manifest.json"), b"invalid manifest").unwrap();
        assert!(load::<Entry>(&source, &BTreeMap::from([("D:/same", (10, 1))])).is_err());
        assert_eq!(fs::read(&source).unwrap(), bytes);
    }

    #[test]
    fn overlapping_writers_preserve_both_updates() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("cache.bin");
        let old = entry("D:/old", 10, 1, "legacy");
        let bytes = bincode::DefaultOptions::new().serialize(&vec![&old]).unwrap();
        fs::write(&source, &bytes).unwrap();
        let a = entry("D:/a", 11, 2, "a");
        let b = entry("D:/b", 12, 3, "b");
        let barrier = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            let barrier = &barrier;
            let source = &source;
            scope.spawn(move || { barrier.wait(); save(source, [&a], 0, false).unwrap(); });
            scope.spawn(move || { barrier.wait(); save(source, [&b], 0, false).unwrap(); });
        });
        let requests = BTreeMap::from([("D:/old", (10, 1)), ("D:/a", (11, 2)), ("D:/b", (12, 3))]);
        assert_eq!(load::<Entry>(&source, &requests).unwrap().0.len(), 3);
        assert_eq!(fs::read(&source).unwrap(), bytes);
    }
}
