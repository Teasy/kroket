//! Reproducible synthetic cache benchmark. Each phase runs in its own process
//! so the Windows runner can measure peak working set independently.
use super::{legacy_index, overlay, segmented, MEMORY_LIMIT};
use crate::common::traits::ResultEntry;
use bincode::Options;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct Entry {
    path: PathBuf,
    size: u64,
    modified: u64,
    payload: String,
}
impl ResultEntry for Entry {
    fn get_path(&self) -> &Path { &self.path }
    fn get_size(&self) -> u64 { self.size }
    fn get_modified_date(&self) -> u64 { self.modified }
}
fn key(i: u64) -> String { format!("D:/synthetic/{i:012}.bin") }
fn entry(i: u64, payload: usize) -> Entry {
    Entry { path: key(i).into(), size: 1000 + i, modified: 1_700_000_000 + i,
        payload: format!("{i:016x}{}", "a".repeat(payload - 16)) }
}
fn verify(hits: &BTreeMap<String, Entry>, requests: &BTreeMap<&str, (u64, u64)>, payload: usize) {
    assert_eq!(hits.len(), requests.len());
    for (&path, &(size, modified)) in requests {
        let hit = &hits[path];
        assert_eq!(hit.get_path().to_str(), Some(path));
        assert_eq!((hit.size, hit.modified), (size, modified));
        assert_eq!(*hit, entry(size - 1000, payload));
    }
}
#[test]
#[ignore = "explicit benchmark phase, uses generated disk fixtures"]
fn benchmark_phase() {
    let root = PathBuf::from(std::env::var_os("KROKET_BENCH_ROOT").expect("benchmark root"));
    let phase = std::env::var("KROKET_BENCH_PHASE").unwrap();
    let mib: u64 = std::env::var("KROKET_BENCH_MIB").unwrap().parse().unwrap();
    let payload: usize = std::env::var("KROKET_BENCH_PAYLOAD").unwrap_or_else(|_| "1024".into()).parse().unwrap();
    assert!(payload >= 16);
    let sample_size = bincode::DefaultOptions::new().serialized_size(&entry(1_000_000, payload)).unwrap();
    let count = mib * 1024 * 1024 / sample_size;
    let source = root.join("cache.bin");
    let start = Instant::now();
    assert!(count >= 2);
    if phase == "generate" {
        fs::create_dir_all(&root).unwrap();
        let mut writer = BufWriter::with_capacity(256 * 1024, File::create(&source).unwrap());
        // Exactly the legacy variable-length Vec encoding, without a resident Vec.
        bincode::DefaultOptions::new().serialize_into(&mut writer, &count).unwrap();
        for i in 0..count { bincode::DefaultOptions::new().serialize_into(&mut writer, &entry(i, payload)).unwrap(); }
        writer.flush().unwrap();
        writer.get_ref().sync_all().unwrap();
    } else if phase == "index" {
        assert_eq!(legacy_index::build_index::<Entry>(&source, |_| true).unwrap(), count);
    } else if phase == "overlay_seed" {
        let entries: Vec<_> = (0..count.min(120_000)).map(|i| entry(i, payload)).collect();
        assert_eq!(overlay::save(&source, &entries, 0, false).unwrap(), entries.len());
    } else if phase == "overlay_update" {
        let mut changed = entry(10, payload);
        changed.modified += 100;
        let added = entry(count + 10, payload);
        assert_eq!(overlay::save(&source, [&changed, &added], 0, false).unwrap(), 2);
        let requests = BTreeMap::from([(changed.path.to_str().unwrap(), (changed.size, changed.modified)), (added.path.to_str().unwrap(), (added.size, added.modified))]);
        let (hits, warnings) = overlay::load::<Entry>(&source, &requests).unwrap();
        assert!(warnings.is_empty());
        assert_eq!(hits[changed.path.to_str().unwrap()], changed);
        assert_eq!(hits[added.path.to_str().unwrap()], added);
        assert!(overlay::load::<Entry>(&source, &BTreeMap::from([(changed.path.to_str().unwrap(), (changed.size, changed.modified - 100))])).unwrap().0.is_empty());
    } else {
        let query = std::env::var("KROKET_BENCH_QUERY").unwrap_or_else(|_| "small".into());
        let scope_count = if phase == "segmented" { count.min(120_000) } else { count };
        let n = if query == "dense" { (scope_count / 10).max(1) } else { 1000.min(scope_count / 2) };
        let keys: Vec<_> = (0..n).map(|i| key(if query == "scattered" || query == "dense" { i * scope_count / n } else { scope_count / 3 + i })).collect();
        let requests: BTreeMap<_, _> = keys.iter().enumerate().map(|(i,k)| {
            let i = i as u64;
            let index = if query == "scattered" || query == "dense" { i * scope_count / n } else { scope_count / 3 + i };
            (k.as_str(), (1000 + index, 1_700_000_000 + index))
        }).collect();
        let started = Instant::now();
        let (hits, logical_bytes, index_bytes, decoded) = match phase.as_str() {
            "baseline" => {
                let records: Vec<Entry> = bincode::DefaultOptions::new().with_limit(MEMORY_LIMIT)
                    .deserialize_from(BufReader::new(File::open(&source).unwrap())).unwrap();
                assert_eq!(records.len() as u64, count);
                let all: BTreeMap<_, _> = records.into_iter().map(|e| (e.path.to_str().unwrap().to_owned(), e)).collect();
                let hits = requests.keys().map(|&k| (k.to_owned(), all[k].clone())).collect();
                (hits, fs::metadata(&source).unwrap().len(), 0, count)
            }
            "stream" => {
                let r = legacy_index::stream_legacy::<Entry>(&source, &requests).unwrap();
                (r.entries, r.stats.source_bytes, r.stats.index_bytes, r.stats.records_decoded)
            }
            "indexed" => {
                let mut idx = legacy_index::LegacyIndex::open(&source).unwrap().unwrap();
                let r = idx.lookup_batch::<Entry>(&requests).unwrap();
                (r.entries, r.stats.source_bytes, r.stats.index_bytes, r.stats.records_decoded)
            }
            "segmented" => {
                // Only select keys in the seeded overlay, not the legacy-only range.
                let selected = segmented::Snapshot::open(&overlay::root_for(&source)).unwrap().unwrap();
                let r = selected.lookup_batch::<Entry>(&requests).unwrap();
                (r.entries, r.stats.source_bytes, r.stats.index_bytes, r.stats.records_decoded)
            }
            _ => panic!("Unknown phase {phase}"),
        };
        let elapsed = started.elapsed().as_secs_f64();
        verify(&hits, &requests, payload);
        println!("KROKET_BENCH phase={phase} query={query} requested={} hits={} seconds={elapsed:.6} logical_bytes={logical_bytes} index_page_bytes={index_bytes} decoded={decoded}", requests.len(), hits.len());
    }
    println!("KROKET_BENCH_RESULT phase={phase} fixture_mib={mib} payload={payload} source_bytes={} records={count} total_seconds={:.6}", fs::metadata(&source).unwrap().len(), start.elapsed().as_secs_f64());
}
