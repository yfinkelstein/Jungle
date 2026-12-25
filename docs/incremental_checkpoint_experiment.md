# Incremental checkpoint recovery experiment

On Linux, run `ctest -R '^(witnessed_flush_test|delta_flush_test)$' -V`.
The two tests share the same binary. Only `--delta` runs the incremental
experiment. It creates two fresh two-partition Jungle stores for each
interval, writes only that interval with explicit local sequence numbers,
and never copies predecessor files. The original mode remains the full-copy
control. Neither changes the API, configuration, or automatic workers.

## What is durable in the fixture

A single coordinator owns publication. The local redo file and witness 6
are synchronized first. For a candidate named by its end position H, the
writer scans the fixture redo prefix to derive independent local floors.
Only effects after the parent enter the new stores. A new store receives
both insertions and physical tombstones even when the deleted key lives
in an older generation. Both databases have changes in every interval tested.

1. Finish checked document and index flushes, close, then sync the new
   files and directories child first. Include both manifests and backups,
   log metadata, tables, and Bloom files.
2. Write and sync a receipt containing H, parent H, document floor, and
   index floor. Sync the generation directory and its parent.
3. Reject stale parents and unwitnessed cuts. Check the expected table
   inventory before opening. In a fresh process reopen the chain with
   Jungle read-only handles. Verify every interval's floors, physical keys,
   versions, and partition counts against redo. For each expected point,
   search newest first. Only a metadata miss permits fallback. A tombstone
   ends the search. Diagnostic logs can still grow on read-only open.
4. Sync NEXT containing H, rename it over CURRENT in the same directory,
   then sync the directory before completion. CURRENT alone selects a chain.
   A failed final directory sync would leave publication uncertain. Keep
   both roots and resolve the selector on recovery before reclaiming either.

The test exits without closing after an index partition Bloom sync failure.
It reopens 2 with complete candidates on disk, exits immediately before
renaming 3, and checks that 2 is still selected. After a durable rename
and child exit it reopens 3, including inherited c and the deletion of
red/p. It rejects a completed 2 to 4 sibling, installs 3 to 4 with c deleted,
rejects a missing index partition at 6, restores it, and verifies reinserted
c at 6. The original pair at 2 can still be read independently.

This is a local process-loss experiment. It does not exercise power loss,
Raft, concurrent apply, compaction, range reads, or retention. The fixture
uses trusted text receipts, fixed file names, serialized unique attempts,
and a redo oracle. A real installer needs durable attempt identity, bounded
parsing and integrity checks, explicit presence checks before any recovery
open, and strict failure propagation. No pruning decision follows from this test.

## Why an older manifest cannot freeze mutable tables

* In `src/table_manifest.cc`, `TableManifest::store` overwrites the primary
  then copies its latest contents to backup. Entries carry file numbers,
  L0 hash and status or higher-level minimum keys, and checkpoint mappings.
  Loading opens each named file and loads mappings. It does not select a
  specific immutable ForestDB head for every entry. It also ignores the
  result of `TableFile::load`.
* In `src/table_file.cc`, the ForestDB configuration permits block reuse
  when configured and sets `num_keeping_headers` to 10. In ForestDB
  510a2f19, `src/superblock.cc` tests that header window, size, and stale
  ratio before reuse. A header window gives no durable lease for an
  arbitrarily old selector. Live snapshot handles do not survive restart.
* `TableFile::create` removes an existing name. `TableMgr::removeStaleFiles`
  removes unlisted numbers on writable open. `TableInfo::done` can destroy
  the file after removal and the last owner. Protect previous inventories
  from all three paths before sharing storage across generations.

## Smallest bounded integration to try next

Use one active inventory plus one in-flight successor per database, with
at most one frozen predecessor and one new L0 per partition. For each
changed partition reserve a fresh noncolliding file number, build a new
table with the checked batch writer off the live manifest, and keep
unchanged table numbers shared and immutable. In the candidate inventory
only, represent the old normal as a frozen source and the new table as
the sole normal. `TableMgr::get` and `setBatchHash` both prefer the
smallest normal number. Simply adding another normal can hide updates.
The current compact-source status also authorizes compaction, so exclude
ordinary compaction and purge during staging and selection. A source flag
alone gives no retention guarantee.

Serialize a separate versioned manifest and backup per database. Bind
their identities, parent generation, both local floors, and H in the
shard selector. Verify all output and directory barriers before replacing
that selector. Under the publication lock compare the parent again, swap
the selected inventory and invalidate `latestDirectory` together. Existing
`SnapTableList` readers must retain their images. Rebuild the selected
inventory before startup cleanup. Preserve file numbers referenced by
selected, staged, and retained roots as well as live snapshots.

Before a third run accumulates, compact into fresh outputs under the same
publication protocol or apply backpressure. Preserve deletes until every
older overlapping source is covered. A replaced root releases only its
exclusive files after durable supersession and reader drain. Shared
files stay pinned. Budget disk for old and new changed partitions plus
compaction scratch and any long-lived readers. The fixture instead retains
all intervals and has linear worst-case point lookup and open-handle cost.
On the small two-store workload the four new table and four Bloom files
totaled 729120 to 737312 logical bytes per candidate, including 524320
Bloom bytes. These are file lengths, excluding manifests and logs, not
device write measurements.
