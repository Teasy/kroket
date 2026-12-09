# Kroket segmented cache (A4)

A4 adds and tests the storage engine only. Existing cache readers, writers and manual cleanup remain on the legacy format until A5 integrates all three. No existing user cache is converted or removed by A4.

## Layout

Each logical cache (hash type, prehash, image parameters, video parameters, etc.) has its own directory. Example:

```
cache_duplicates_blake3_120.bin.segments/
    manifest.json
    gen-<unique-id>/
        segment-000000.bin
        segment-000001.bin
        ...
```

The manifest identifies the active generation, format version, segment size limit and an ordered list of first/last path keys, number of records, actual bytes and CRC32 per segment. Segment filenames are derived from their index. Segment data begins with the 8-byte magic KROKET01, followed by records, each a little-endian u32 payload length and a bincode-serialized existing entry. No compression, SQL or extra dependency. The limit defaults to 100 MiB and the engine exposes KROKET_CACHE_SEGMENT_MB (1–1024 MiB); this setting is not active in the application until integration. No individual file exceeds the configured limit, including its header. Oversized individual records produce an error rather than disappearing.

The writer serializes each record once using a reusable buffer and buffered output, flushing and syncing each segment before replacing the manifest. An interrupted or failed write cannot replace the active manifest before all its segments have been written. A failed save is not an automatic request to delete or rebuild existing caches. Previous generations remain intact in A4; A5 must handle safe reclamation and recovery before enabling the writer in production. The reader opens one segment at a time, validates length, record count, magic and CRC32, and supports binary search of the key ranges. Visitors must discard partial results on error.

## A5 integration

- Normalize path keys consistently for Windows and keep the existing metadata validity checks.
- Import legacy binary/JSON caches without destructive conversion; preserve the old cache until the new snapshot has been verified.
- Use the segment index for scan-local lookup and preserve unrelated records without loading their contents into RAM.
- Merge/update affected ranges without rewriting unrelated segments; account for new keys in gaps and changed/removed keys.
- Coordinate normal save, manual cleanup, JSON export and cache size accounting with the segmented store.
- Handle corrupt or interrupted snapshots conservatively, and reclaim old generations safely. Never silently replace unreadable caches with incomplete results.
- Measure peak working set and throughput with large realistic caches and compare against the existing implementation.

## Build checkpoints

Pushes run core regression tests. Windows executable generation is opt-in via manual workflow dispatch or a commit message containing [build-exe]. Releases still use the stable filename kroket.exe and a versioned Git tag.
