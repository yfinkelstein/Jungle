# Write-ahead log design

Each Jungle memtable has a corresponding write-ahead log (WAL) segment. A
mutation inserts a record into the active memtable. A sync serializes the
pending records into the corresponding segment in sequence-number order.
Table-backed databases later merge log records into ForestDB table files.
A [log-only database](log_store_mode.md) stores its records in the WAL
segments, with memtables serving as the in-memory indexes.
[Memtable serialization](../src/memtable.cc#L1268) · [Log-file append](../src/log_file.cc#L501)

## Segment and record format

Segment names have the form `log<prefix>_<file-number>`, for example
`log0000_00000001`. The file starts with eight magic bytes
`aa bb cc dd ee ff ab cc` followed by the four-byte format version `1`.
A stream of records, markers, and optional direct-I/O alignment padding
follows the 12-byte header. The Jungle framing uses big-endian integers.
[Segment naming and header](../src/log_file.cc#L77) · [Integer encoding](../src/endian_encode.h#L86)

| Record field | Size | Content |
| --- | ---: | --- |
| Flags | 8 bytes | The first byte is `0x00` for a record. The low nibble identifies a put (`0`), delete (`1`), or command (`2`). Bit `0x10` marks a compressed value. |
| Header CRC32 | 4 bytes | Covers the serialized sequence number and length fields. |
| Sequence number | 8 bytes | The Jungle sequence of the mutation. |
| Key length | 4 bytes | Size of the stored key. |
| Metadata length | 4 bytes | Size of the stored application metadata. |
| Stored value length | 4 bytes | Size of the value bytes in this record. |
| Original value length | 4 bytes when compressed | Size of the value after decompression. |
| Payload CRC32 | 4 bytes | Covers the stored key, metadata, and value bytes in that order. |
| Key, metadata, value | Variable | The three application byte strings, concatenated in that order. |

The record has 36 bytes of fixed framing, or 40 bytes if compressed. A delete
is represented by a record with the delete flag. For example, an application
can store consensus records as values and use its log indexes as Jungle
sequence numbers. The application owns the encoding inside those values.
[Flag encoding](../src/memtable.cc#L170) · [Record writer](../src/memtable.cc#L1332) · [Record reader](../src/memtable.cc#L801)

Flush and checkpoint markers each contain eight bytes of flags followed by
an eight-byte sequence number. The flush marker starts with `0x01` and
records the memtable's `syncedSeqNum` when the marker is written. The
checkpoint marker starts with `0x02` and carries the requested checkpoint
sequence. The flush marker is written before the optional file `fsync`.
The separate log manifest records the active segment numbers and per-segment
sequence boundaries, including the minimum, last flushed, and last synced
sequence. [Markers](../src/memtable.cc#L1494) · [Manifest layout](../src/log_manifest.cc#L787)

## When sync runs

| Trigger | What happens |
| --- | --- |
| `DB::sync(false)` | Append pending memtable records and update the log bookkeeping. The call skips file `fsync`. |
| `DB::sync(true)` | Append pending records, `fsync` the relevant WAL files, then store the log manifest as configured. One call can cover records in several segments and issue several file `fsync`s. |
| `DB::flushLogsAsync()` with `syncOnly` | Queue a WAL sync on a flusher worker. `callFsync` selects whether it also calls `fsync`. Pending requests for the same database can share a worker run. The worker wakes on submission or after the requested delay. |
| `DB::checkpoint()` | Add a checkpoint marker at the database's current sequence and run sync with the supplied `call_fsync` option. |
| Writable database close | Jungle attempts a final `sync(true)` after draining active sync and flush work. |

An embedding application chooses when its writes need a sync and can group
several writes behind one call. `getLastSyncedSeqNum()` tracks the sync
boundary even after `sync(false)`. To use that boundary as a durability
check, the caller must also establish that a successful `sync(true)` covered
it. [Sync implementation](../src/log_mgr.cc#L1267) · [Async submission](../src/jungle.cc#L504) · [Request coalescing](../src/flusher.cc#L38) · [Close](../src/log_mgr.cc#L2154)

## Rollover, table flush, and log retention

- **Rollover** creates a new memtable and WAL segment when the current pair
  reaches the configured entry or size limit. The default Jungle limits
  are 16,384 entries and 4 MiB. The next sync can append pending records to
  both the old and new segments. [Defaults](../include/libjungle/db_config.h#L135) · [Rollover](../src/log_mgr.cc#L502)
- **Table flush** merges records from the log section into ForestDB-backed
  tables in a table-backed database. The general flusher wakes by default
  every 500 ms to check whether eligible databases have passed the configured
  thresholds. The defaults are a sequence gap of 65,536 or a segment gap of
  16 since the last table flush. If `flusherAutoSync` is enabled, an automatic
  flush first runs `sync(false)`. It is disabled by default, so the normal
  background table flush can take records directly from memtables beyond the
  last WAL sync. [Flusher defaults](../include/libjungle/db_config.h#L693) · [Eligibility](../src/log_mgr.cc#L2061) · [Flush worker](../src/flusher.cc#L216)
- **Log retention** depends on the database mode. In a table-backed database,
  a successful table flush can make older WAL segments eligible for removal
  after their references drain. Log-only databases are excluded from automatic
  table flushing. Their explicit `flushLogs()` call acts as log compaction
  through a supplied sequence boundary. Evicting an idle log-only memtable
  frees its memory, and the WAL segment can reconstruct it on demand.
  [Log-only mode](log_store_mode.md) · [Flush API](../src/jungle.cc#L490)
