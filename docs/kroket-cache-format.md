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

## Revised A5: legacy cache sidecar index

No automatic migration. Existing binary caches remain unchanged; later batches use them as a read-only base and store new or modified records in the segmented cache. Index creation is explicitly requested by the user; A5 implements the engine, not a GUI or startup hook.

For each legacy cache.bin the sidecar is cache.idx. A single streaming pass decodes the bincode vector one record at a time, using a buffered counting reader. There is no whole-cache deserialization or in-memory index table. Two temporary files hold the fixed-width table and UTF-8 key area; the completed sidecar is synced and atomically replaces any previous sidecar. The source file is never opened for writing. Cancellation, decode failure, invalid ordering or source modification leaves the old index unchanged.

Layout (little-endian):
- 76-byte header: KROKIDX1, source length, source modification seconds and nanoseconds, BLAKE3 sample fingerprint, record count, key-area size.
- 44 bytes per record: source offset, record length, original file size, original file modification date, key offset, key length.
- Concatenated UTF-8 path keys.

The existing binary writer emits records sorted by path keys (BTreeMap). The indexer checks strict ordering and rejects unexpected unsorted or duplicate paths rather than publishing an incorrect index. A6 must handle such sources conservatively; JSON-only legacy caches continue on the legacy path for now. A5 implements binary search directly in the sidecar and exact bounded record reads that check path, size, date and consumed length. The source stamp uses the file's metadata plus samples at the beginning, middle and end, not a full-file digest; it detects ordinary rewrites, not all possible same-size same-timestamp mutations. Concurrent writers must be excluded in A6/A7. A6 will add batched lookups and coalesced source reads in offset order, and A7 will add overlay precedence and safe cache updates. A8 will add user-driven indexing, progress and cancellation controls. No application startup, original cache format, cleaner or thumbnail behavior is changed by A5.

## Release publication guard

A3 compiled and passed tests, but GitHub denied the release creation with HTTP 403 after the development branch advanced to A4. A2 had the same contents:write permission and published successfully. The exact GitHub authorization decision is not observable from the job logs. GitHub documents workflow-file authorization restrictions on release target commits. At executable checkpoints, a separate early job reserves a versioned lightweight tag for the exact build SHA while it is still the branch tip. Existing tags are accepted only if they resolve to that SHA; never force-update a tag. The publishing job rechecks the tag and uses gh release create --verify-tag without --target, only after compile and tests pass. A failed reservation cannot publish a release but does not prevent the build from producing an Actions artifact. The connection currently does not expose a direct tag-creation tool. If GitHub rejects the reservation, an authorized Git client can create the exact tag and the failed jobs can be retried. Source-only commits still skip tag reservation, executable build and publication. The next release checkpoint is A9; this change does not create an A5 release.

## A6: selective retrieval

Legacy indexed reads now accept a sorted set of exact paths and their current (size, modification date). Sparse requests use binary search with a monotonic lower bound; dense requests use an ordered merge. A pair of reusable 64 KiB index pages limits resident index data; matching record offsets are sorted before reading the legacy cache through one 256 KiB buffered reader. Stale records are reported separately from missing records. Retrieved records must match their indexed path, size, date, and encoded length. Source metadata and sample fingerprint are rechecked before returning results. The dense/sparse threshold (one request per 64 index entries) is provisional and subject to A9 measurement.

Segmented cache retrieval selects segment IDs using the manifest ranges, visits each selected segment once, validates its CRC and key ordering/range, and retains only requested current records. Missing or damaged unrelated segments do not affect a selective read. A damaged selected segment returns an error rather than incomplete success. This is segment-level lookup, not yet per-record random access in new segments.

Lookup counters report index-page bytes fetched, logical source bytes decoded or selected segment lengths, decoded records and selected segments. These are not physical disk I/O counters and exclude read-ahead and source fingerprint samples. A7 must integrate these readers with the overlay, prevent concurrent cache writers, preserve unrelated cache contents, and distinguish stale records from missing ones. A6 adds no automatic index creation, migration or normal scan/save changes.

## A7: normal scan integration

All scan cache consumers using the generalized path and size split functions use the overlay first, then the legacy index or a read-only streaming binary/JSON fallback. A stale overlay entry shadows the corresponding legacy entry. A missing or stale legacy index never triggers an automatic rebuild. Unrelated legacy records are never collected into the scan results. New/changed successfully calculated entries alone are saved to segmented storage; cached hits are not copied. Duplicate prehash/full-hash and all generalized path consumers save fresh results before merging cached results. The legacy public serialization functions remain available for compatibility and tests, but normal scan paths no longer call them.

Each logical cache has an advisory OS file lock for normal overlay reads/writes and existing manual legacy cleaning. Unmodified segment files remain referenced directly by the new manifest; only ranges with updates are loaded and rewritten. Updates are bounded to one existing segment's deserialized records at a time, plus the fresh scan entries and small manifest/index structures. The default remains 100 MiB. Superseded generations are retained for now; A8 must implement safe manual reclamation, overlay-aware cleanup, index management and size accounting. The existing manual cleaner still acts on legacy binary caches only; explicit legacy cleaning can invalidate a sidecar, which will subsequently fall back to streaming. JSON export, when explicitly enabled, writes a separate overlay.json of active new records only, not the original legacy JSON. No automatic migration or index generation occurs. The UI for index creation/configuration follows in A8. Older applications that ignore the advisory lock must not run against the same cache concurrently.

## A8 preparation: low disk space warning

During GUI scans, check available space on the actual cache directory's filesystem at scan start (within the one-second UI timer interval) and every 60 seconds thereafter. Windows uses GetDiskFreeSpaceExW; Unix uses statvfs. A single background worker query at a time avoids blocking the UI. A dedicated warning dialog shows the cache folder and remaining space when less than 1 GiB is available. It is shown once per low-space episode per scan and rearms after a successful check at or above the threshold. The scan is not automatically stopped, and no caches are deleted. Failed checks are logged, not treated as zero bytes. Results arriving after the scan ends or a different scan starts are ignored. The warning is advisory, not a guarantee against disk-full write errors; atomic save safeguards remain necessary. Only the cache volume is checked, not read-only scan source volumes. GUI unit tests cover threshold/rearming and a real filesystem query. [check-gui] triggers these tests without publishing an executable.

## A8: manual cache control panel

Settings > Cache now offers manual Build indexes, Reclaim segments, and explicitly labelled legacy record cleaning. Index creation selects supported binary cache types (including video-audio fingerprints), reports per-file record progress, accepts cancellation, and uses the per-cache advisory lock. Index construction preserves source bytes and prior valid indexes on failure/cancellation. JSON-only sources remain read-only streaming inputs. Reclamation verifies the CRC and length of every active segment before deleting any obsolete segment files; it only removes regular unreferenced files with the generated name and magic header and never recursively deletes directories. Existing active records, including stale shadowing entries, are retained. Legacy cleaning explicitly modifies the original binary; normal scanning never does. Per-record segmented cleanup/tombstones and full reclamation fault injection are deferred to A8.1: dropping a stale overlay entry without a tombstone could resurrect a legacy record. Size accounting includes indexes, manifests and obsolete segments. The segment size setting is persisted atomically in the config directory, ranges from 1 to 1024 MiB, applies to new stores only, and respects the existing environment override. Reclamation checks cancellation between files, not within the CRC verification of a single segment. New GUI labels are English pending localization.

## A8.1: independent integrity audit

Source review found that the original sidecar only checked metadata and record identity, not the actual serialized payload, and final sidecar copying lacked cancellation checks. The revised KROKIDX2 format adds CRC32 to the header, each row (including its position and path key), and each source record. A corrupt sidecar is rejected and the read-only source can be streamed instead; a confirmed source-record checksum mismatch disables legacy reuse for that batch, rather than trusting the damaged bytes. V1 indexes are obsolete and can be rebuilt manually; no original source is rewritten. Cancellation is checked during final key copying and before atomic publication. Source fingerprints remain sampled, not a complete-file cryptographic validation on every scan; the original unindexed format has no per-record checksum. Manifest publication now checksums the manifest itself; reclamation refuses unsigned manifests, corrupt active segments, and reparse-point/symlink paths within the store. Cancellation is checked during active file validation. The audit adds corruption, cancellation, fallback, concurrent writers, and manifest-integrity tests. Existing records that shadow legacy data are deliberately retained; destructive per-record overlay cleanup is not enabled without a validated persistent tombstone design. No real user cache was accessed, and power-loss/disk-full OS fault injection and large-scale benchmarks remain to be verified. The final EXE is gated on A8.1 and A8.2 tests.

## A8.2: cooperative Pause / Resume and audit regression fixes

Pause uses the existing scan stop token as identity and parks workers at shared cancellation checkpoints with a condition variable. Resume wakes them without dropping state or restarting. Stop sets cancellation and wakes all paused workers; direct atomic cancellation by existing callers is also observed within the bounded wait. The GUI retains Stop, shows Pause/Resume during scanning only, and resets pause at scan start/end. Progress and low-space monitoring remain independent. Full duplicate hashing checks before each read, preserving the hasher and byte position. Directory traversal, prehashing and other tools using the common cancellation helper also pause at their existing checkpoints. Cache I/O, individual external decodes, sorting, and other stretches with no shared checkpoint may continue to completion before pausing; UI says Pause requested rather than implying all workers have acknowledged it. No persistent resume or checkpoint guarantee is introduced. Tests cover isolated pause tokens, waking on Stop, and an actual file hash. A8/A8.1 previous CI failed because standalone cache tests lacked global configuration and three new fixtures serialized fixed arrays instead of legacy variable-length vectors. The optional config lookup and corrected fixtures address these observed failures; index completion progress is also throttled. All changes must pass the Windows regression and GUI build checks before A9.
