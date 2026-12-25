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

## Bounded two-inventory follow-up

The separate Linux static test `bounded_inventory_test` exercises one
specific transition, H=2 to H=3. The fixed local redo deletes document p
and index entry red/p. Each store has one affected partition and one
inherited partition. This fixture uses a single serialized coordinator.
It never opens a selected DB for writes and starts no background flush or
compaction workers.

* In each private candidate directory copy only DB metadata and the
  primary table manifest. Hard-link files 0 and 1 and their Bloom files.
  Use a read-only unregistered table manager to load the candidate,
  skipping startup cleanup and partition adjustment. Freeze the affected
  normal as compact source in this private manifest. Reject a partition
  already containing a second run. Issue file 2 and check name availability
  before creating it. Write the delete through checked TableFile::setBatch,
  then attach it as the sole normal for that hash and store the manifest.
* Initialize a fresh empty log with start sequence 4. At this revision
  LogMgr::init sets flushed before synced. LogFile::setFlushedSeqNum
  silently skips that assignment when sync is unset. The builder alone
  left getLastFlushedSeqNum returning INVALID_SEQNUM. For this private
  output verify synced=3, set flushed=3 and last flushed log=0, then store
  the log manifest. Never infer coverage this way on a live or recovered DB.
* Sync candidate files and directories. Reopen both stores, checking
  actual table numbers and hashes, sequence floors, point lookups and
  ordered key iteration. Pin old snapshots, compare the parent, sync NEXT,
  rename over CURRENT and sync the parent directory. Verify that repeating
  the completion fails. Check old snapshots after selection and a fresh
  reopen of the new pair. Only then release old names. A further reopen
  must still succeed. Hard links model retained file ownership. A real
  shared file namespace would instead pin file numbers across retained
  manifests, startup cleanup and snapshot lifetimes.
* Inject the final Bloom sync failure independently in each store and
  exit the child without close. In both cases H=2 must reopen. All eight
  shared table and Bloom files are compared byte for byte to the original
  and checked for inode equality before dropping the old directory.
  The two new tables and Bloom files together occupied 368656 logical
  bytes on this fixture. This excludes metadata and diagnostic logs.

The static baseline uses test-only linker wrappers around fdb_open and
open because the underlying file manager requests O_RDWR even for
read-only handles. The fixture checks matching descriptors by inode in
/proc/self/fd. A separate run linked the experimental ForestDB b577173
shared library and defined USE_IMMUTABLE_FDB to request its immutable
open explicitly. That library opens its own descriptors outside the
executable's open wrapper. Linux syscall tracing confirmed read-only
predecessor opens in that run.

This is an offline proof of one bounded transition using Jungle's actual
reader and manifest code. The fixture assumes trusted metadata, fixed
paths and equal local floors, without same-position retries. It does not
switch a running manager, test concurrent apply, compact a second run,
or prove power-loss safety. Ordinary compaction must remain excluded
until its source ownership, replacement publication and cleanup are
coordinated with retained inventories.

## Foreground apply during staging

The Linux `overlap_apply_test` runs the bounded fixture with `--overlap`.
The immutable baseline covers H=2. A separate ordinary Jungle pair holds
the active memtables, populated from the same redo through H=3. The sole
foreground writer updates p and changes its index entry. Between complete
write sets it captures document and index snapshots at local sequences
3 and 4. The live maximum must be sampled during that pause because
`DB::getMaxSeqNum` delegates to the live log manager even on a snapshot.

The test binary uses the checker friendship to access the snapshot's
pinned log files. The worker checks the snapshot bounds and gathers a
contiguous suffix above each store's H=2 floor via `getLogsToFlush`. The
list contains borrowed record pointers. A snapshot remains open until
the worker joins. The fixture forbids overwrite, purge, automatic flush,
and compaction during this interval.

After staging the new document table, the worker holds both index record
pointers and waits. The foreground writer reverses the update at H=4.
Document sequence 4 appends to the current segment and index sequences
5 and 6 rotate to the next segment. Point reads check the captured and
latest versions, including opposing tombstones. Sequence lookups beyond
the captured bounds must miss. On resumption the worker gathers the same
pinned index interval again, checks pointer identity, and writes the
original borrowed records into the new index table. The candidate has
one fresh L0 per store. Both views are checked again after join.

The process releases the snapshot pins and exits without closing the
disposable foreground pair. The segment trace therefore covers apply
and staging only. The parent persists the private outputs, reopens the
old selection and verifies the candidate's keys, versions, physical
counts, inventory size and floors in a fresh process. It selects H=3 and
repeats those checks. This demonstrates progress across a parked job.
It does not exercise simultaneous storage calls, live inventory adoption,
durable foreground recovery, or production Raft replay.

## One live serving DB adopts one prepared L0

The Linux `live_adoption_test` exercises `--live` on the same bounded
test binary. It uses one writable DB throughout foreground apply and
adoption. The H=2 root and the prepared H=3 root remain private recovery
inventories. A disposable working directory links the H=2 table and
Bloom inodes and receives separate mutable metadata and the initial
header and marker segment. Its writable open sees the complete matching
inventory. Unselected files live outside its startup cleanup namespace.

The single foreground writer inserts a new key on p's partition and
pins H=3. The worker code borrows that effect, builds a fresh L0 off
the working manifest, and preserves both inherited partitions. A later
foreground change to c reaches sequence 4. This test intentionally syncs
the ordinary foreground WAL as a control. Production serving must avoid
both its payload and metadata. The test disables automatic log flushing,
background table and log maintenance, and live compaction. Table sources
and the completed output are opened with the fixture's immutable guards.

The installer syncs and reopens the candidate, verifies its values and
flush floor and loads the fresh file against the existing live TableMgr.
It pins a snapshot after that load because TableFile::updateSnapshot
also invalidates the cached directory. A separate thread starts an
ordinary prefix query on p and parks inside its table callback.

1. Check the parent and witness. Sync and rename the selector, then sync
   its directory. The selected root is the sole recovery source. On any
   later failed handoff stop serving and reopen it. The fixture exercises
   the successful handoff only.
2. Hold L0Lock and change the previous normal to compact source in the
   live manifest. TableManifest::getTablesByHash includes both statuses.
   In this intermediate state verify the live log has no p, and read p,
   the new key and the suffix through normal point queries. The foreground
   log still covers every new effect. No file has been removed.
3. Attach the prepared normal via TableManifest::addTableFile. It locks
   directoryLock and invalidates latestDirectory. Verify that an existing
   pin still has two images and a new pin has three. Let the original
   prefix callback finish. A raw manifest pointer swap would be unsafe
   because ordinary point and prefix readers do not take directoryLock
   and the old manifest destructor deletes its table objects.
4. Retire only through sequence 3 with the existing purge-only path.
   Verify that the new key now misses in LogMgr and succeeds in the
   ordinary DB lookup. Check the later effect directly at log sequence 4,
   both earlier snapshot views, and a subsequent write at sequence 5.
   Release pins, close the DB, remove the working directory, and reopen
   both recovery inventories independently with their original floors.

This is an additive, single-partition publication under a serialized
installer. It keeps the existing live manifest and all its table objects.
The disposable working manifest is never a restart target. This proof
does not establish atomic multi-partition publication, reclamation of
replaced runs, production WAL bypass, concurrent compaction, or replay
of the foreground suffix after restart.
