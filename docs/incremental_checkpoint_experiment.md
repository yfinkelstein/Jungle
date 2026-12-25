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

## A registered DB with a resident foreground log

The Linux `resident_adoption_test` runs `bounded_inventory_test --resident`.
Only the test's checker factory assembles the handle. It creates an actual
DB, initializes private tables with cleanup and compaction disabled,
verifies both partition numbers, every expected value and local sequence,
and binds a pathless LogMgr to the same parent, table manager and config.
DBMgr registers the result and owns its ordinary close path. The DB uses
normal point, prefix, snapshot and single-record write methods. There is
no new public opener or automatic activation. This test relies on the
immutable descriptor controls described above.

### Disk safeguard

The fixture exclusively creates each DB directory, `base/docs` and
`next/docs`. Before writing or linking DB or table metadata it writes
`.jungle-resident` directly inside that directory. The exact contents
are the 16 ASCII bytes `external-redo-v1` followed by one LF byte. It
syncs that file, the DB directory and its containing directory. A root
under construction stays private until the normal candidate barriers and
selector replace described above. The initial CURRENT is installed after
the baseline is complete.

Ordinary DB::open checks this reserved filename with lstat before
registry lookup. An existing entry, even a malformed marker, or any error
other than ENOENT fails closed. This adds one metadata probe per ordinary
open on unmarked paths. The group opener rejects a registered individual
DB and otherwise delegates to DB::open. Both entry points are tested with
regular and log-only configurations before attachment, while registered
and after close. The checker requires the exact marker payload. Neither
its existence nor its contents authorize a cut. CURRENT selects the root,
and the separate retained local redo and per-key oracle validate it.
Older binaries, marker deletion, and concurrent directory replacement are
outside this experiment. There is no migration protocol or cross-process
writer exclusion.

### Handoff and replay

The fixed local redo witness contains five document effects. Before
attaching, the factory checks the complete redo prefix and an independent
test budget of at most three effects above the floor. This count provides
no byte budget or production backpressure. For automatic sequence assignment
the bound check reuses the already pinned tail under the writer mutex.
External admission of a complete write set is still the caller's job.

The H=2 base is built directly with TableMgr. The candidate writes the
single H=3 change without creating a log section. Inspection reopens it
through the same private factory. After the durable selector and live
insertion, the test checks the selected position, manager identity,
old floor, active tail, and exact physical effect in both the live log and
adopted table. Only this handoff advances volatile coverage of the head
through 3. Generic sync, in-place flush and purge-only calls fail. Sequence
4 stays in the original memtable. Sequence 5 rotates to a second resident
file. Sequence 6 is rejected. Closing discards dirty effects without
flushing. A fresh process verifies both roots, then reads CURRENT and
replays only effects 4 and 5 against H=3, checking values and sequences.
This covers one store, one added run and a trusted local witness. No
production Raft integration, general retirement protocol or power-loss
claim follows.

### File activity

Run `tests/jungle/trace_resident_adoption.sh /path/to/bounded_inventory_test`
from scratch space with Linux strace and Python 3. The script retains
per-process descriptor traces and checks the ordinary WAL positive control.
The following results used immutable ForestDB b577173. Counts span seed,
staging, selection, dirty close, reopen and replay. Bytes sum successful
write and kernel-copy results, including repeated offsets and backup files.
Sync counts include successful file fsync and fdatasync operations.
Directory barriers, external redo, witness and diagnostics are separate.

| File class | Resident bytes | Resident syncs | Ordinary bytes | Ordinary syncs |
|---|---:|---:|---:|---:|
| Table data | 199628 | 11 | 199628 | 11 |
| Bloom | 786480 | 11 | 786480 | 11 |
| Table manifests | 640 | 10 | 720 | 10 |
| DB manifests | 168 | 6 | 280 | 8 |
| Mode markers | 34 | 4 | 0 | 0 |
| Selector | 2 | 2 | 2 | 2 |
| Serving segments | 0 | 0 | 287 | 8 |
| Log manifests | 0 | 0 | 1785 | 28 |

The resident trace also contained zero serving log path operations.
This comparison checks I/O coverage. The ordinary control has a private
working directory and no external suffix replay. Its byte difference
cannot predict workload speed or device write amplification.

## One recovery selector for two resident stores

Run `bounded_inventory_test --resident-pair` or CTest `resident_pair_test`.
The standalone Linux fixture registers real resident Jungle document and
index handles. It simulates a fixed catalog, complete retained redo and
a local committed prefix of 4. It does not link NativeRedoApply, NuRaft,
or a NativeCommitFrontier. The replay contract requires a verified
origin no later than the witness and every effect in (origin, witness].
The fixture has no no-op slots. A missing entry fails verification.

| Logical position | Document sequence | Index sequence | Role |
|---|---:|---:|---|
| 2 | 2 | 2 | Original root |
| 3 | 3 | 4 | Sealed update with an index delete and insert |
| 4 | 4 | 6 | Committed reversal while the staging worker holds index pointers |
| 5 | — | — | Speculative insert excluded from both stores |

The single writer pins both stores between logical sets. A worker stages
documents and parks before writing the index. The writer applies 4 and
checks the sealed snapshots. The worker then checks pointer stability and
finishes the index. Both H=2 and H=3 snapshot pairs survive the selector
change and H=4 stays visible to live reads. Dirty close drops the tail.
The live DBs retain the old table inventories. This tests atomic restart
selection only. It neither publishes two live table directories together
nor retires a log prefix.

A child exits after document preparation or after both verified stores
are durable but before selector replacement. Each time a fresh process
recovers both stores from H=2 plus 3 and 4. A successful installation
replaces CURRENT once and syncs the directory. Recovery now uses H=3 plus
4 alone. Each recovery checks local floors, maxima, values, tombstones
and absence of the speculative keys. Separate processes reject half a
document table, half an index Bloom, partial index and DB manifests,
an incorrect index floor in the common receipt, a witness behind the
cut and redo ending immediately before 4. The fixture restores each
faulted file in turn and verifies both stores again. The predecessor
table and Bloom bytes must remain unchanged.

The receipt lists primary file lengths for a fixed layout. It cannot
authenticate contents, prove catalog identity or detect every same-size
corruption. The fixture rereads the full redo prefix for its oracle.
Production witness binding, offset-based replay, admission backpressure,
concurrent installers, compaction, retention and power loss are open.

### Paired cost

Each successful staged pair adds two L0 data files and two Bloom files.
With immutable ForestDB b577173d the new files were 53,248 bytes of
table and 131,080 bytes of Bloom per store. Eight inherited data and
Bloom names are hard links. A single receipt and selector cover six
tables and six Blooms across both stores. Receipt verification scales
with inventory size and the independent oracle scales with redo length.
The test uses two snapshot pairs and one staging worker.

Run `tests/jungle/trace_resident_adoption.sh /path/to/bounded_inventory_test --resident-pair`
for the complete fault matrix. The installation columns isolate the
successful selector process and its staging worker using the per-thread
traces with the NEXT rename and the corresponding fresh table creation.
Writes include kernel copies. Syncs exclude directory barriers. Full
totals also include seed, interrupted candidates and deliberate partial
file replacements. No serving log path appeared in any trace.

| File class | Install writes | Install bytes | Install syncs | Full bytes | Full syncs |
|---|---:|---:|---:|---:|---:|
| Tables | 123 | 141368 | 10 | 642074 | 41 |
| Blooms | 8 | 524320 | 10 | 2424980 | 41 |
| Table manifests | 46 | 576 | 8 | 2196 | 36 |
| DB manifests | 4 | 112 | 4 | 518 | 22 |
| Mode markers | 2 | 34 | 4 | 119 | 16 |
| Pair receipt | 1 | 486 | 1 | 1816 | 4 |
| Selector | 1 | 1 | 1 | 2 | 2 |
| Serving segments | 0 | 0 | 0 | 0 | 0 |
| Log manifests | 0 | 0 | 0 | 0 | 0 |
| Synthetic redo | 0 | 0 | 0 | 197 | 3 |
| Simulated witness | 0 | 0 | 0 | 3 | 3 |

The synthetic redo and witness totals include the original harness
fixture before the paired workload replaces it. These numbers do not
measure Raft I/O, device amplification or throughput.

## In-process paired adoption under the Native checkpoint owner

The Linux `native_live_pair` test module runs in a dedicated Catch process.
Build it explicitly alongside `bounded_inventory_test` with the static PIC
Jungle build and the immutable ForestDB candidate. Set
`NATIVE_RESIDENT_PAIR_MODULE` and `NATIVE_RESIDENT_PAIR_HELPER` to their
absolute paths and select `[native_live_pair]` in the matching private
MonstorDB test build. Run on a local filesystem with one fixture per
process. The module uses its own Jungle registry, wrapped opens and private
relative table paths. The Native reference engine and Raft WAL keep their
existing libraries, directories and durability policy.

The foreground owner admits only witnessed physical effects. A single
worker borrows the pinned append arrays and calls the existing partition
writer for each touched L0, including the original table and Bloom barriers.
It parks after documents and before LSI materialization. Native captures
Raft slot 4 and commits slot 5 inside the checkpoint's pre-sync callback.
A denied LSI floor leaves the previous selector intact. The matching cut
binds document sequence 3 and LSI sequence 4 to slot 4 while live readers
already see document sequence 4 and LSI sequence 6.

One installer changes the two in-memory directories sequentially. A reader
atomically acquires one shared pair of pinned snapshots. A worker entering
between the insertions sees the previous pair with two images per store,
even when the installer observes three document images and two index
images. The worker sees all of slot 5 through the pinned resident tail.
It retains that pair across publication. The oldest pin still sees the
original slot 3 values.

A complete install captures and checks both new snapshots before replacing
CURRENT. The installer publishes their handle only after the selector
barrier succeeds. A subsequent reader sees three images per store.
Volatile coverage advances after earlier readers release their snapshots
and both physical prefixes compare equal.

The failure control asks the real index manifest to insert into an absent
level. The rejection leaves the document directory changed in memory.
Readers continue to obtain the prior snapshot pair. Neither coverage
floor moves. The owner closes this generation and discards its unselected
work. A fresh verifier checks the original selector against the retained
slot 3 certificate, ignores the abandoned candidate, and replays through
slot 5. The successful cut needs only slot 5. Both paths run with fresh
sequence skiplists and append arrays and exclude speculative slot 6.

The continuation control takes the same rejection before selection or
retirement. The single installer checks both prior heads and the current
selector, removes the new document run from its live manifest, and restores
the two predecessor statuses under their respective L0 writer locks.
It leaves the allocated file number consumed. The oldest snapshot and
the readers admitted during and after rejection keep their original pins.
The fixture stops on an unexpected physical inventory.

The same Native owner then commits slot 6, changing document c from teal
to amber. The two resident log ceilings advance only after the decision.
The next published pair contains document sequence 5, index sequence 8,
a tombstone for teal/c and an insertion for amber/c. The selected cut
remains at slot 3. Both sequence index implementations recover slots 4
through 6 from the retained projection. The Native reference engine
replays slots 5 and 6 above its own slot 4 checkpoint. All exclude slot 7.

This fixed workload requires two partitions, one new table per store,
a bounded first segment and no compaction. The Native reference checkpoint
remains independently durable. The shared reader token covers this private
fixture only. Arbitrary cuts, retirement with long-lived concurrent readers,
failures after selector replacement, quorum failover and power
loss still need separate qualification. The fixture grants no authority
to prune the Raft WAL or replace the production storage owner.
