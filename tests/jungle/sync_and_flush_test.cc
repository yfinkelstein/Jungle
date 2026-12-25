/************************************************************************
Copyright 2017-2019 eBay Inc.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
**************************************************************************/

#include "jungle_test_common.h"
#include "log_mgr.h"

#include <algorithm>
#include <chrono>
#include <future>
#include <list>
#include <vector>

#include <stdio.h>

#ifdef __linux__
#include <atomic>
#include <dlfcn.h>
#include <filesystem>
#include <signal.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>

/** Coordinate one interrupted 12-byte log header write in a private POSIX database. */
struct HeldHeader {
    /** Signal when the maintenance thread enters the header write. */
    std::promise<void> entered;
    /** Release after observing concurrent foreground progress or the bounded timeout. */
    std::promise<void> release;
};

/** Non-owning interception scope on the test's single sync thread only. */
static thread_local HeldHeader* held_header = nullptr;

/** Scope a manifest fault to one foreground flush in the current test thread. */
enum class ManifestFault { None, Shrink, Write, Sync, BackupShrink, BackupSync };
/** Active only during a single synchronous flush. */
static thread_local ManifestFault manifest_fault = ManifestFault::None;
/** Count actual injections so a changed system call path fails the test. */
static thread_local unsigned manifest_hits = 0;

/** Identify just the test log inventory, leaving table and data files untouched. */
static bool manifest_fd(int fd, bool backup = false) {
    char path[64], target[4096];
    snprintf(path, sizeof(path), "/proc/self/fd/%d", fd);
    const auto n = readlink(path, target, sizeof(target) - 1);
    if (n < 0) return false;
    target[n] = 0;
    const auto* name = strrchr(target, '/');
    return name && !strcmp(name, backup ? "/log0000_manifest.bak" : "/log0000_manifest");
}

/** Select a single table-stage failure in the isolated synchronous flush below. */
enum class TableFault { None, Gather, WorkerBloom, ArrayBloom, InlineBloom, Commit, Manifest, Backup };
/** All table writers see the injected fault until flushLogs has joined them. */
static std::atomic<TableFault> table_fault{TableFault::None};
/** Distinguish the inline partition from its leased peer. */
static thread_local bool flush_caller = false;
/** Count actual matching calls so a missing interception cannot pass. */
static std::atomic<unsigned> table_hits{0};

/** Match only the selected L0 writer or table inventory during fault injection. */
static bool fail_table_sync(int fd, TableFault fault) {
    char path[64], target[4096];
    snprintf(path, sizeof(path), "/proc/self/fd/%d", fd);
    const auto n = readlink(path, target, sizeof(target) - 1);
    if (n < 0) return false;
    target[n] = 0;
    const auto* name = strrchr(target, '/');
    if (!name) return false;
    if (fault == TableFault::Commit) {
        return !flush_caller && !strncmp(name, "/table0000_", 11) && strlen(name) == 19;
    }
    if (fault == TableFault::Manifest) return !strcmp(name, "/table0000_manifest");
    if (fault == TableFault::Backup) return !strcmp(name, "/table0000_manifest.bak");
    return !strncmp(name, "/table0000_", 11) && n >= 3 && !strcmp(target + n - 3, ".bf") &&
           flush_caller == (fault == TableFault::InlineBloom);
}

/** Reject only the selected log or table operation and forward all other syncs. */
extern "C" int fsync(int fd) {
    using Sync = int (*)(int);
    static auto real_sync = reinterpret_cast<Sync>(dlsym(RTLD_NEXT, "fsync"));
    const auto fault = table_fault.load();
    if (fault != TableFault::None && fail_table_sync(fd, fault)) {
        ++table_hits;
        errno = EIO;
        return -1;
    }
    if ((manifest_fault == ManifestFault::Sync && manifest_fd(fd)) ||
        (manifest_fault == ManifestFault::BackupSync && manifest_fd(fd, true))) {
        ++manifest_hits;
        errno = EIO;
        return -1;
    }
    return real_sync(fd);
}

/** Forward ordinary writes. For the selected header, persist four bytes then fail the remainder. */
extern "C" ssize_t pwrite(int fd, const void* data, size_t size, off_t offset) {
    using Write = ssize_t (*)(int, const void*, size_t, off_t);
    static auto real_write = reinterpret_cast<Write>(dlsym(RTLD_NEXT, "pwrite"));
    if (manifest_fault == ManifestFault::Write && manifest_fd(fd)) {
        if (!manifest_hits++) return real_write(fd, data, size / 2, offset);
        errno = EIO;
        return -1;
    }
    if (held_header && offset == 0 && size == 12) {
        held_header->entered.set_value();
        held_header->release.get_future().wait_for(std::chrono::seconds(10));
        return real_write(fd, data, 4, offset);
    }
    if (held_header && offset == 4 && size == 8) {
        errno = ENOSPC;
        return -1;
    }
    return real_write(fd, data, size, offset);
}

// Fail `ftruncate` while set, to block the rewind of a partial append.
static std::atomic<bool> fail_ftruncate(false);

/** Fail both inventory shrinks, only the backup, or the existing append rewind test. */
extern "C" int ftruncate(int fd, off_t length) {
    using ftruncate_fn = int (*)(int, off_t);
    static ftruncate_fn real_ftruncate =
        reinterpret_cast<ftruncate_fn>(dlsym(RTLD_NEXT, "ftruncate"));
    if ((manifest_fault == ManifestFault::Shrink && manifest_fd(fd)) ||
        ((manifest_fault == ManifestFault::Shrink || manifest_fault == ManifestFault::BackupShrink)
         && manifest_fd(fd, true))) {
        ++manifest_hits;
        errno = EIO;
        return -1;
    }
    if (fail_ftruncate) {
        errno = EIO;
        return -1;
    }
    return real_ftruncate(fd, length);
}
#endif

namespace sync_and_flush_test {

/** Both new and retained serving DBs use arrays through rotation and WAL replay.
 * A rejected capacity change must leave the durable checkpoint intact. */
int append_sequence_recovery_test(bool seed_array) {
    using namespace jungle;
    std::string path;
    TEST_SUITE_PREPARE_PATH(path);
    GlobalConfig global;
    global.numFlusherThreads = 0;
    global.numCompactorThreads = 0;
    CHK_Z(jungle::init(global));
    DBConfig config;
    config.maxEntriesInLogFile = 4;
    DB* db = nullptr;
    CHK_Z(seed_array ? DB::openAppendArray(&db, path, config) : DB::open(&db, path, config));
    CHK_EQ(seed_array, db->hasAppendArray());
    CHK_Z(db->setSN(10, KV("doc", "old")));
    CHK_Z(db->setSN(20, KV("red/doc", "index")));
    uint64_t boundary = 0;
    CHK_Z(db->checkpoint(boundary));
    CHK_EQ(20u, boundary);
    CHK_Z(DB::close(db));

    config.maxEntriesInLogFile = 1;
    CHK_EQ(Status::OUT_OF_RANGE, DB::openAppendArray(&db, path, config).getValue());
    CHK_TRUE(!db);
    config.maxEntriesInLogFile = 4;
    config.deferRotationManifestForExternalRedo = true;
    CHK_Z(DB::openAppendArray(&db, path, config));
    CHK_TRUE(db->hasAppendArray());
    DB* snap = nullptr;
    CHK_Z(db->openSnapshot(&snap, boundary));
    CHK_Z(db->set(KV("doc", "new")));
    CHK_Z(db->del("red/doc"));
    CHK_Z(db->set(KV("blue/doc", "index")));
    CHK_TRUE(db->hasAppendArray());
    CHK_Z(db->sync(true));
    CHK_Z(db->flushLogs(FlushOptions(), 22));
    SizedBuf value;
    SizedBuf::Holder holder(value);
    CHK_Z(snap->get("doc", value));
    CHK_EQ(std::string("old"), value.toString());
    CHK_Z(DB::close(snap));
    CHK_Z(DB::close(db));

    CHK_Z(DB::openAppendArray(&db, path, config));
    CHK_TRUE(db->hasAppendArray());
    CHK_Z(db->getMaxSeqNum(boundary));
    CHK_EQ(23u, boundary);
    CHK_Z(db->set(KV("dirty", "close")));
    CHK_Z(DB::close(db));
    CHK_Z(DB::open(&db, path, config));
    CHK_TRUE(!db->hasAppendArray());
    Record record;
    Record::Holder release(record);
    CHK_Z(db->getRecord(24, record));
    CHK_EQ(std::string("close"), record.kv.value.toString());
    SizedBuf latest;
    SizedBuf::Holder free_latest(latest);
    CHK_Z(db->get("doc", latest));
    CHK_EQ(std::string("new"), latest.toString());
    SizedBuf missing;
    CHK_EQ(Status::KEY_NOT_FOUND, db->get("red/doc", missing).getValue());
    CHK_Z(DB::close(db));
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

/** The same individual writes, direct table cuts and WAL barriers run on both
 * representations. The old snapshot pins all versions across growth and retirement. */
int append_sequence_test(bool array) {
    using namespace jungle;
    std::string path;
    TEST_SUITE_PREPARE_PATH(path);
    GlobalConfig global;
    global.numFlusherThreads = 0;
    global.numCompactorThreads = 0;
    global.numTableWriters = 1;
    CHK_Z(jungle::init(global));
    DBConfig config;
    config.maxEntriesInLogFile = 513;
    config.deferRotationManifestForExternalRedo = true;
    config.numL0Partitions = 2;
    config.maxParallelWritesPerJob = 2;
    config.bloomFilterBitsPerUnit = 10;
    DB* db = nullptr;
    if (array) {
        config.logSectionOnly = true;
        CHK_EQ(Status::INVALID_CONFIG, LogMgr::openFreshArray(&db, path, config).getValue());
        config.logSectionOnly = false;
        config.allowOverwriteSeqNum = true;
        CHK_EQ(Status::INVALID_CONFIG, LogMgr::openFreshArray(&db, path, config).getValue());
        config.allowOverwriteSeqNum = false;
        config.maxEntriesInLogFile = 1u << 30;
        CHK_EQ(Status::INVALID_CONFIG, LogMgr::openFreshArray(&db, path, config).getValue());
        config.maxEntriesInLogFile = 513;
    }
    CHK_Z(array ? LogMgr::openFreshArray(&db, path, config) : DB::open(&db, path, config));
    FlushOptions direct;
    direct.beyondLastSync = true;
    CHK_EQ(Status::LOG_NOT_SYNCED, db->flushLogs(direct).getValue());
    CHK_Z(db->setSN(10, KV("doc", "old")));
    CHK_Z(db->setSN(20, KV("red/doc", "old-index")));
    DB* snap = nullptr;
    CHK_Z(db->openSnapshot(&snap));
    if (array) {
        DB* alias = nullptr;
        CHK_EQ(Status::INVALID_MODE, DB::open(&alias, path, config).getValue());
        CHK_EQ(Status::INVALID_MODE, db->discardDirty(10).getValue());
        CHK_EQ(Status::INVALID_MODE, db->rollback(10).getValue());
        Record command(Record::COMMAND);
        CHK_EQ(Status::INVALID_MODE, db->setRecord(command).getValue());
        CHK_EQ(Status::INVALID_MODE, db->setRecordBatch({command}).getValue());
        Record rec;
        CHK_EQ(Status::SEQINDEX_UNAVAILABLE, db->getRecord(10, rec).getValue());
        CHK_EQ(Status::SEQINDEX_UNAVAILABLE, snap->getRecord(10, rec).getValue());
        Iterator seq;
        CHK_EQ(Status::SEQINDEX_UNAVAILABLE, seq.initSN(db).getValue());
    } else {
        Record rec;
        Record::Holder hold(rec);
        CHK_Z(db->getRecord(10, rec));
    }
    Record effect(Record::DELETION);
    effect.kv.key = SizedBuf("red/doc");
    CHK_Z(db->setRecordByKey(effect));
    effect.type = Record::INSERTION;
    effect.kv = KV("doc", "new");
    CHK_Z(db->setRecordByKey(effect));
    CHK_Z(db->flushLogs(direct, 20));
    uint64_t boundary = 0;
    CHK_Z(db->getLastFlushedSeqNum(boundary));
    CHK_EQ(20u, boundary);

    /** Read only the pinned prefix while the writer grows chunks and rotates. */
    const auto verify_old = [snap]() -> int {
        SizedBuf doc, index;
        SizedBuf::Holder hd(doc), hi(index);
        CHK_Z(snap->get("doc", doc));
        CHK_Z(snap->get("red/doc", index));
        CHK_EQ(std::string("old"), doc.toString());
        CHK_EQ(std::string("old-index"), index.toString());
        return 0;
    };
    /** A real asynchronous reader shares the view, never the active index cursor. */
    auto reads = std::async(std::launch::async, [verify_old]() -> int {
        for (size_t i = 0; i < 500; ++i) {
            if (verify_old()) return -1;
        }
        return 0;
    });
    for (size_t i = 0; i < 509; ++i) {
        CHK_Z(db->set(KV("doc", std::to_string(i))));
    }
    CHK_Z(reads.get());
    if (array) {
        CHK_EQ(Status::INVALID_SEQNUM, db->setSN(20, KV("doc", "bad")).getValue());
    }
    CHK_Z(db->set(KV("blue/doc", "index")));
    DBStats stats;
    CHK_Z(db->getStats(stats));
    CHK_EQ(1u, stats.maxLogIndex);
    CHK_Z(db->flushLogs(direct));
    CHK_Z(db->getLastFlushedSeqNum(boundary));
    CHK_EQ(532u, boundary);
    CHK_Z(verify_old());
    if (array) {
        Record by_seq;
        CHK_EQ(Status::SEQINDEX_UNAVAILABLE, db->getRecord(21, by_seq).getValue());
        CHK_TRUE(db->readColdLog(10, 532).empty());
    }
    Iterator keys;
    CHK_Z(keys.init(snap));
    Record old;
    Record::Holder hold_old(old);
    CHK_Z(keys.get(old));
    CHK_EQ(std::string("doc"), old.kv.key.toString());
    CHK_EQ(std::string("old"), old.kv.value.toString());
    CHK_Z(keys.close());
    CHK_Z(DB::close(snap));

    // WAL sync, checkpoint, and dirty close must still enumerate unflushed slots.
    CHK_Z(db->setSN(700, KV("wal", "synced")));
    CHK_Z(db->checkpoint(boundary));
    CHK_EQ(700u, boundary);
    CHK_Z(db->set(KV("dirty", "close")));
    CHK_Z(DB::close(db));
    CHK_EQ(Status::ALREADY_EXIST, LogMgr::openFreshArray(&db, path, config).getValue());
    CHK_Z(DB::open(&db, path, config));
    CHK_Z(db->getMaxSeqNum(boundary));
    CHK_EQ(701u, boundary);
    for (auto key : {"doc", "blue/doc", "wal", "dirty"}) {
        SizedBuf value;
        SizedBuf::Holder hold(value);
        CHK_Z(db->get(key, value));
        const std::string name(key);
        CHK_EQ(std::string(name == "doc" ? "508" : name == "blue/doc" ? "index" :
                           name == "wal" ? "synced" : "close"), value.toString());
    }
    Record tombstone;
    Record::Holder hold_deleted(tombstone);
    CHK_Z(db->getRecordByKey("red/doc", tombstone, true));
    CHK_TRUE(tombstone.isDel());
    CHK_EQ(21u, tombstone.seqNum);
    Record dirty;
    Record::Holder hold_dirty(dirty);
    CHK_Z(db->getRecord(701, dirty));
    CHK_Z(DB::close(db));
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

#ifdef __linux__
/** A missing lower range must never fall through to retiring all later logs.
 * An upper bound past the tail still flushes the available prefix. */
int table_flush_sparse_range_test() {
    std::string path;
    TEST_SUITE_PREPARE_PATH(path);
    jungle::GlobalConfig global;
    global.numFlusherThreads = 0;
    global.numCompactorThreads = 0;
    CHK_Z(jungle::init(global));
    jungle::DBConfig config;
    config.maxEntriesInLogFile = 1;
    jungle::DB* db = nullptr;
    CHK_Z(jungle::DB::open(&db, path, config));
    CHK_Z(db->setSN(10, jungle::KV("a", "first")));
    CHK_Z(db->setSN(20, jungle::KV("b", "last")));
    CHK_Z(db->sync(true));
    CHK_EQ(jungle::Status::LOG_FILE_NOT_FOUND, db->flushLogs({}, 5).getValue());
    CHK_Z(db->flushLogs({}, 25));
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::DB::open(&db, path, config));
    jungle::SizedBuf value;
    jungle::SizedBuf::Holder hold(value);
    CHK_Z(db->get("a", value));
    CHK_EQ(std::string("first"), value.toString());
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

/** A partial L0 write must leave the previous log boundaries intact. Retry the
 * same range, retire its logs and reopen with the value and tombstone in tables. */
int table_flush_failure_test(TableFault fault) {
    std::string path;
    TEST_SUITE_PREPARE_PATH(path);
    jungle::GlobalConfig global;
    global.numFlusherThreads = 0;
    global.numCompactorThreads = 0;
    global.numTableWriters = 1;
    CHK_Z(jungle::init(global));
    jungle::DBConfig config;
    config.directIoOpt.enabled = false;
    config.maxEntriesInLogFile = 2;
    config.numL0Partitions = 2;
    config.maxParallelWritesPerJob = 2;
    config.bloomFilterBitsPerUnit = 10;
    config.deferRotationManifestForExternalRedo = true;
    jungle::DB* db = nullptr;
    CHK_Z(fault == TableFault::ArrayBloom
              ? jungle::LogMgr::openFreshArray(&db, path, config)
              : jungle::DB::open(&db, path, config));
    CHK_Z(db->set(jungle::KV("a", "old")));
    CHK_Z(db->set(jungle::KV("b", "old")));
    CHK_Z(db->sync(true));
    CHK_Z(db->flushLogs());
    CHK_Z(db->set(jungle::KV("a", "new")));
    CHK_Z(db->del(jungle::SizedBuf("b")));
    CHK_Z(db->set(jungle::KV("c", "tail")));

    jungle::FlushOptions flush;
    // Ask for a specific unsynced segment to exercise a real gather error.
    const bool gather = fault == TableFault::Gather;
    flush.beyondLastSync = !gather;
    table_hits = 0;
    flush_caller = true;
    table_fault = gather ? TableFault::None : fault;
    const auto status = gather ? db->flushLogs(flush, 5) : db->flushLogs(flush);
    table_fault = TableFault::None;
    flush_caller = false;
    CHK_EQ(gather ? 0u : 1u, table_hits.load());
    if (gather) {
        CHK_EQ(jungle::Status::LOG_NOT_SYNCED, status.getValue());
    } else if (fault == TableFault::Commit) {
        CHK_EQ(jungle::Status::FDB_COMMIT_FAIL, status.getValue());
    }
    CHK_FALSE(status.ok());
    uint64_t seq = 0;
    CHK_Z(db->getLastFlushedSeqNum(seq));
    CHK_EQ(2u, seq);
    CHK_Z(db->getLastSyncedSeqNum(seq));
    CHK_EQ(2u, seq);
    CHK_TRUE(TestSuite::exist(path + "/log0000_00000000"));

    flush.beyondLastSync = true;
    CHK_Z(db->flushLogs(flush));
    CHK_Z(db->getLastFlushedSeqNum(seq));
    CHK_EQ(5u, seq);
    CHK_Z(db->getLastSyncedSeqNum(seq));
    CHK_EQ(5u, seq);
    CHK_Z(db->flushLogs(flush));
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::DB::open(&db, path, config));
    jungle::SizedBuf a, b, c;
    jungle::SizedBuf::Holder hold_a(a), hold_b(b), hold_c(c);
    CHK_Z(db->get("a", a));
    CHK_EQ(std::string("new"), a.toString());
    CHK_EQ(jungle::Status::KEY_NOT_FOUND, db->get("b", b).getValue());
    CHK_Z(db->get("c", c));
    CHK_EQ(std::string("tail"), c.toString());
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

/** Verify two durable keys after an interrupted inventory shrink and a quiet retry.
 * No snapshot pins the retired log. Both copies precede close and its implicit sync. */
int manifest_shrink_test(bool deferred, ManifestFault fault) {
    std::string path;
    TEST_SUITE_PREPARE_PATH(path);
    jungle::GlobalConfig global;
    global.numFlusherThreads = 0;
    global.numCompactorThreads = 0;
    CHK_Z(jungle::init(global));
    jungle::DBConfig config;
    config.directIoOpt.enabled = false;
    config.maxEntriesInLogFile = 1;
    config.serializeMultiThreadedLogFlush = true;
    config.deferRotationManifestForExternalRedo = deferred;
    jungle::DB* db = nullptr;
    CHK_Z(jungle::DB::open(&db, path, config));
    CHK_Z(db->set(jungle::KV("a", "first")));
    CHK_Z(db->set(jungle::KV("b", "second")));
    CHK_Z(db->sync(true));
    const auto primary = path + "/log0000_manifest";
    const auto backup = primary + ".bak";
    const auto initial = std::filesystem::file_size(primary);
    jungle::FlushOptions flush;
    flush.beyondLastSync = true;
    manifest_hits = 0;
    manifest_fault = fault;
    const auto status = db->flushLogs(flush);
    manifest_fault = ManifestFault::None;
    const bool backup_only = fault == ManifestFault::BackupShrink || fault == ManifestFault::BackupSync;
    CHK_EQ(backup_only, status.ok());
    // POSIX retries short writes, so the number of injected EIOs is implementation dependent.
    CHK_TRUE(fault == ManifestFault::Write ? manifest_hits > 1 : manifest_hits == 1);
    if (fault != ManifestFault::BackupSync) {
        CHK_EQ(initial, std::filesystem::file_size(backup));
    }
    const auto retired = path + "/log0000_00000000";
    for (unsigned i = 0; i < 1000 && TestSuite::exist(retired); ++i) usleep(10000);
    CHK_FALSE(TestSuite::exist(retired));
    const auto interrupted = path + "_interrupted";
    CHK_Z(TestSuite::copyfile(path, interrupted));
    CHK_Z(db->sync(true));
    CHK_TRUE(std::filesystem::file_size(primary) < initial);
    CHK_EQ(std::filesystem::file_size(primary), std::filesystem::file_size(backup));
    const auto repaired = path + "_repaired";
    CHK_Z(TestSuite::copyfile(path, repaired));
    CHK_Z(jungle::DB::close(db));

    for (const auto& copy : {interrupted, repaired}) {
        // A failed backup may still have valid bytes in the page cache.
        // Ensure it cannot conceal a bad primary in a successful operation.
        if (backup_only || copy == repaired) {
            CHK_TRUE(std::filesystem::remove(copy + "/log0000_manifest.bak"));
        }
        CHK_Z(jungle::DB::open(&db, copy, config));
        for (auto key : {"a", "b"}) {
            jungle::SizedBuf value;
            jungle::SizedBuf::Holder holder(value);
            CHK_Z(db->get(key, value));
            CHK_EQ(std::string(*key == 'a' ? "first" : "second"), value.toString());
        }
        CHK_Z(jungle::DB::close(db));
    }
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

/** Exercise marker rotation, independent puts and reads, failed materialization,
 * old-manifest recovery, and successful retry without additional client traffic. */
int deferred_header_test() {
    std::string path;
    TEST_SUITE_PREPARE_PATH(path);
    jungle::GlobalConfig global;
    global.numFlusherThreads = 0;
    global.numCompactorThreads = 0;
    CHK_Z(jungle::init(global));
    jungle::DBConfig config;
    config.directIoOpt.enabled = false;
    config.deferRotationManifestForExternalRedo = true;
    config.serializeMultiThreadedLogFlush = true;
    config.maxEntriesInLogFile = 1;
    jungle::DB* db = nullptr;
    CHK_Z(jungle::DB::open(&db, path, config));
    CHK_TRUE(TestSuite::exist(path + "/log0000_00000000"));
    CHK_Z(db->set(jungle::KV("key", "before")));
    CHK_Z(db->sync(true));
    CHK_Z(db->set(jungle::KV("\x01", "stamp")));
    const auto header = path + "/log0000_00000001";
    CHK_FALSE(TestSuite::exist(header));

    HeldHeader gate;
    /** Only this worker intercepts its first materialization attempt. */
    auto syncing = std::async(std::launch::async, [&] {
        held_header = &gate;
        auto status = db->sync(true);
        held_header = nullptr;
        return status;
    });
    CHK_TRUE(gate.entered.get_future().wait_for(std::chrono::seconds(5)) == std::future_status::ready);
    CHK_Z(db->set(jungle::KV("key", "after")));
    CHK_FALSE(TestSuite::exist(path + "/log0000_00000002"));
    /** Verify logical contents independently of file numbering. */
    auto verify = [](jungle::DB* reader, const std::string& key, const std::string& expected) {
        jungle::SizedBuf value;
        jungle::SizedBuf::Holder holder(value);
        CHK_Z(reader->get(key, value));
        CHK_EQ(expected, value.toString());
        return 0;
    };
    jungle::DB* snap = nullptr;
    CHK_Z(db->openSnapshot(&snap));
    CHK_Z(verify(snap, "key", "after"));
    CHK_Z(verify(snap, "\x01", "stamp"));
    CHK_Z(jungle::DB::close(snap));
    CHK_TRUE(syncing.wait_for(std::chrono::seconds(0)) == std::future_status::timeout);
    gate.release.set_value();
    CHK_FALSE(syncing.get().ok());
    CHK_EQ(4, std::filesystem::file_size(header));
    uint64_t synced = 0;
    CHK_Z(db->getLastSyncedSeqNum(synced));
    CHK_EQ(1, synced);
    const auto failed = path + "_failed";
    CHK_Z(TestSuite::copyfile(path, failed));
    CHK_Z(db->sync(true));
    CHK_Z(db->getLastSyncedSeqNum(synced));
    CHK_EQ(3, synced);
    // A quiet database can rotate and persist a later stamp without another foreground write.
    CHK_Z(db->set(jungle::KV("\x01", "quiet")));
    CHK_FALSE(TestSuite::exist(path + "/log0000_00000003"));
    CHK_Z(db->sync(true));
    CHK_Z(db->getLastSyncedSeqNum(synced));
    CHK_EQ(4, synced);
    const auto complete = path + "_complete";
    CHK_Z(TestSuite::copyfile(path, complete));
    CHK_Z(jungle::DB::close(db));

    // Both pre-close copies must be readable by the ordinary eager path.
    config.deferRotationManifestForExternalRedo = false;
    CHK_Z(jungle::DB::open(&db, failed, config));
    CHK_Z(verify(db, "key", "before"));
    CHK_FALSE(TestSuite::exist(failed + "/log0000_00000001"));
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::DB::open(&db, complete, config));
    CHK_Z(verify(db, "key", "after"));
    CHK_Z(verify(db, "\x01", "quiet"));
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

/**
 * Force a partial POSIX log write, retry sync,
 * then reopen a copy taken before closing the writer.
 */
int retry_partial_log_sync_in_child(const std::string& path) {
    jungle::GlobalConfig global;
    global.numFlusherThreads = 0;
    CHK_Z(jungle::init(global));
    jungle::DBConfig config;
    config.directIoOpt.enabled = false;
    jungle::DB* db = nullptr;
    CHK_Z(jungle::DB::open(&db, path, config));
    CHK_Z(db->set(jungle::KV("before", "original")));
    CHK_Z(db->sync(true));

    const auto wal_path = std::filesystem::path(path) / "log0000_00000000";
    const auto synced_size = std::filesystem::file_size(wal_path);
    const std::string payload(512, 'x');
    CHK_Z(db->set(jungle::KV("retry", payload)));

    struct rlimit prior_limit;
    CHK_Z(getrlimit(RLIMIT_FSIZE, &prior_limit));
    struct rlimit short_limit = prior_limit;
    short_limit.rlim_cur = synced_size + 32;
    CHK_OK(signal(SIGXFSZ, SIG_IGN) != SIG_ERR);
    uint64_t synced_seq = 0;
    CHK_Z(db->getLastSyncedSeqNum(synced_seq));
    fail_ftruncate = true;
    CHK_Z(setrlimit(RLIMIT_FSIZE, &short_limit));
    const jungle::Status failed_sync = db->sync(true);
    CHK_Z(setrlimit(RLIMIT_FSIZE, &prior_limit));
    CHK_FALSE(failed_sync.ok());

    // While the rewind keeps failing, retry neither appends nor advances sync.
    const auto torn_size = std::filesystem::file_size(wal_path);
    CHK_GT(torn_size, synced_size);
    CHK_FALSE(db->sync(true).ok());
    CHK_EQ(torn_size, std::filesystem::file_size(wal_path));
    uint64_t blocked_seq = 0;
    CHK_Z(db->getLastSyncedSeqNum(blocked_seq));
    CHK_EQ(synced_seq, blocked_seq);
    fail_ftruncate = false;

    CHK_Z(db->sync(true));

    // A checkpoint-only flush failing at its flush marker
    // should write the checkpoint again on retry.
    short_limit.rlim_cur = std::filesystem::file_size(wal_path) + 24;
    uint64_t chk_seq = 0;
    CHK_Z(setrlimit(RLIMIT_FSIZE, &short_limit));
    const jungle::Status failed_chk = db->checkpoint(chk_seq);
    CHK_Z(setrlimit(RLIMIT_FSIZE, &prior_limit));
    CHK_FALSE(failed_chk.ok());
    CHK_Z(db->sync(true));

    const std::string clone = path + "_reopen";
    TestSuite::copyfile(path, clone);
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::DB::open(&db, clone, config));
    jungle::SizedBuf value;
    jungle::SizedBuf::Holder free_value(value);
    CHK_Z(db->get("before", value));
    CHK_EQ(std::string("original"), value.toString());
    value.free();
    CHK_Z(db->get("retry", value));
    CHK_EQ(payload, value.toString());
    std::list<uint64_t> chks;
    CHK_Z(db->getCheckpoints(chks));
    CHK_TRUE(std::find(chks.begin(), chks.end(), chk_seq) != chks.end());
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());
    return 0;
}

/**
 * Isolate the file-size limit, signal disposition and Jungle instance
 * from the main test process.
 */
int retry_partial_log_sync_test() {
    std::string path;
    TEST_SUITE_PREPARE_PATH(path);
    const pid_t child = fork();
    CHK_OK(child >= 0);
    if (child == 0) {
        _exit(retry_partial_log_sync_in_child(path) == 0 ? 0 : 1);
    }
    int child_status = 0;
    CHK_EQ(child, waitpid(child, &child_status, 0));
    CHK_Z(child_status);
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}
#endif

int async_flush_test_cb(size_t* counter,
                        size_t expected_count,
                        jungle::Status s,
                        void* ctx)
{
    CHK_Z(s);

    (*counter)++;
    if (*counter == expected_count) {
        EventAwaiter* ea = reinterpret_cast<EventAwaiter*>(ctx);
        ea->invoke();
    }
    return 0;
}

int async_flush_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    jungle::DB* db;

    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 1;
    g_config.flusherSleepDuration_ms = 1000;
    jungle::init(g_config);

    CHK_Z(jungle::DB::open(&db, filename, config));

    // Set KV pairs.
    int n = 10;
    std::vector<jungle::KV> kv(n);
    CHK_Z(_init_kv_pairs(n, kv, "key", "value"));
    CHK_Z(_set_byseq_kv_pairs(0, n, 0, db, kv));

    // Sync and async flush.
    CHK_Z(db->sync());

    size_t counter = 0;
    size_t expected_count = 5;
    EventAwaiter ea;

    for (size_t ii=0; ii<expected_count; ++ii) {
        CHK_Z( db->flushLogsAsync
                   ( jungle::FlushOptions(),
                     std::bind( async_flush_test_cb,
                                &counter,
                                expected_count,
                                std::placeholders::_1,
                                std::placeholders::_2 ),
                     &ea ) );
    }
    // Wait for handler.
    ea.wait();

    // All callbacks should have been invoked.
    CHK_EQ( expected_count, counter );

    // Get.
    CHK_Z(_get_bykey_check(0, n, db, kv));

    // Invoke async flush and close DB without waiting.
    CHK_Z(db->flushLogsAsync(jungle::FlushOptions(), nullptr, nullptr));

    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());
    _free_kv_pairs(n, kv);

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int async_flush_verbose_test(bool debug_level) {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    jungle::DB* db;

    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 1;
    g_config.flusherSleepDuration_ms = 1000;
    jungle::init(g_config);

    config.logSectionOnly = true;
    CHK_Z(jungle::DB::open(&db, filename, config));

    // Set KV pairs.
    size_t NUM = 1000;
    std::vector<jungle::KV> kv(NUM);
    CHK_Z(_init_kv_pairs(NUM, kv, "key", "value"));

    CHK_EQ(4, db->getLogLevel());
    if (debug_level) {
        db->setLogLevel(5);
        CHK_EQ(5, db->getLogLevel());
    }

    const size_t EXP_COUNT = 11;
    for (size_t ii=0; ii<NUM; ii+=EXP_COUNT) {
        size_t counter = 0;
        EventAwaiter ea;

        size_t upto = std::min(ii+EXP_COUNT, NUM);
        for (size_t jj = ii; jj < upto; ++jj) {
            CHK_Z( db->setSN(jj+1, kv[jj]) );

            jungle::FlushOptions f_opt;
            f_opt.syncOnly = true;
            f_opt.callFsync = false;
            CHK_Z( db->flushLogsAsync
                       ( f_opt,
                         std::bind( async_flush_test_cb,
                                    &counter,
                                    upto - ii,
                                    std::placeholders::_1,
                                    std::placeholders::_2 ),
                         &ea,
                         jj ) );
        }

        // Wait for handler.
        ea.wait();
        // All callbacks should have been invoked.
        CHK_EQ( upto - ii, counter );
    }

    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());
    _free_kv_pairs(NUM, kv);

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int async_flush_verbose_with_delay_test(bool debug_level) {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    jungle::DB* db;

    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 1;
    g_config.flusherSleepDuration_ms = 500;
    jungle::init(g_config);

    config.logSectionOnly = true;
    CHK_Z(jungle::DB::open(&db, filename, config));

    // Set KV pairs.
    size_t NUM = 10000;
    std::vector<jungle::KV> kv(NUM);
    CHK_Z(_init_kv_pairs(NUM, kv, "key", "value"));

    CHK_EQ(4, db->getLogLevel());
    if (debug_level) {
        db->setLogLevel(5);
        CHK_EQ(5, db->getLogLevel());
    }

    TestSuite::Timer timer(1050);
    TestSuite::WorkloadGenerator wg(1000);
    for (size_t ii=0; ii<NUM; ) {
        if (timer.timeout()) break;

        size_t todo = wg.getNumOpsToDo();
        if (!todo) {
            TestSuite::sleep_ms(1);
            continue;
        }

        CHK_Z( db->setSN(ii+1, kv[ii]) );

        jungle::FlushOptions f_opt;
        f_opt.syncOnly = true;
        f_opt.callFsync = false;
        f_opt.execDelayUs = 100*1000;
        CHK_Z( db->flushLogsAsync( f_opt, nullptr, nullptr ) );

        wg.addNumOpsDone(1);
        ii += 1;
    }
    CHK_Z(jungle::DB::close(db));

    // Wait one more second to see if flusher can handle stale request.
    TestSuite::sleep_ms(1000);

    CHK_Z(jungle::shutdown());
    _free_kv_pairs(NUM, kv);

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int flush_beyond_sync_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::DB* db;
    jungle::Status s;

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.maxEntriesInLogFile = 7;
    CHK_Z( jungle::DB::open(&db, filename, config) );

    size_t NUM = 100;
    for (size_t ii=0; ii<NUM; ++ii) {
        std::string key_str = "key" + std::to_string(ii);
        std::string val_str = "val" + std::to_string(ii);
        CHK_Z( db->set( jungle::KV(key_str, val_str) ) );
        if (ii == NUM/2) {
            // Sync logs in the middle.
            CHK_Z( db->sync(false) );
        }
    }

    for (size_t ii=0; ii<NUM; ++ii) {
        TestSuite::setInfo("ii=%zu", ii);
        std::string key_str = "key" + std::to_string(ii);
        jungle::SizedBuf value_out;
        jungle::SizedBuf::Holder h_value_out(value_out);
        std::string value_exp = "val" + std::to_string(ii);
        CHK_Z( db->get( key_str, value_out) );
        CHK_EQ( value_exp, value_out.toString() );
    }

    // Normal flush (upto last sync).
    jungle::FlushOptions f_opt;
    CHK_Z( db->flushLogs(f_opt) );

    // Flush should have done upto the last sync.
    uint64_t seq_num_out = 0;
    CHK_Z( db->getLastFlushedSeqNum(seq_num_out) );
    CHK_EQ(NUM/2 + 1, seq_num_out);

    // Flush beyond sync (upto the latest).
    f_opt.beyondLastSync = true;
    CHK_Z( db->flushLogs(f_opt) );

    // Flush should have done upto the latest.
    CHK_Z( db->getLastFlushedSeqNum(seq_num_out) );
    CHK_EQ(NUM, seq_num_out);

    // Close DB without sync.
    CHK_Z( jungle::DB::close(db) );

    // Reopen.
    CHK_Z( jungle::DB::open(&db, filename, config) );

    // Put more logs.
    for (size_t ii=NUM; ii<NUM+3; ++ii) {
        std::string key_str = "key" + std::to_string(ii);
        std::string val_str = "val" + std::to_string(ii);
        CHK_Z( db->set( jungle::KV(key_str, val_str) ) );
    }

    // Check, all data should exist.
    for (size_t ii=0; ii<NUM+3; ++ii) {
        TestSuite::setInfo("ii=%zu", ii);
        std::string key_str = "key" + std::to_string(ii);
        jungle::SizedBuf value_out;
        jungle::SizedBuf::Holder h_value_out(value_out);
        std::string value_exp = "val" + std::to_string(ii);
        CHK_Z( db->get( key_str, value_out) );
        CHK_EQ( value_exp, value_out.toString() );
    }

    CHK_Z( jungle::DB::close(db) );

    // Free all resources for jungle.
    jungle::shutdown();

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int common_prefix_l1_flush_by_fast_scan_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    jungle::DB* db;

    config.maxEntriesInLogFile = 1000;
    config.bloomFilterBitsPerUnit = 10;
    config.minFileSizeToCompact = 65536;
    CHK_Z(jungle::DB::open(&db, filename, config));

    const size_t NUM = 10000;

    auto get_key = [&](size_t idx) -> std::string {
        std::string key_str;
        if (idx < 2500) {
            key_str = "prefix1_user_transaction_" + TestSuite::lzStr(9, idx);
        } else if (idx < 5000) {
            key_str = "prefix2_user_sessions_2021-01-01_" +
                      TestSuite::lzStr(9, idx);
        } else if (idx < 7500) {
            key_str = "prefix2_user_sessions_2021-01-02_" +
                      TestSuite::lzStr(9, idx);
        } else {
            key_str = "prefix2_user_sessions_2021-01-03_" +
                      TestSuite::lzStr(9, idx);
        }
        return key_str;
    };

    // Insert key-value pair.
    for (size_t ii = 0; ii < NUM; ++ii) {
        size_t idx = ii;
        std::string key_str = get_key(idx);
        std::string val_str = "val" + TestSuite::lzStr(9, idx);
        CHK_Z( db->set( jungle::KV(key_str, val_str) ) );
    }

    auto verify_func = [&](bool verify_new_key) -> int {
        for (size_t ii = 0; ii < NUM; ++ii) {
            TestSuite::setInfo("old key %zu", ii);
            std::string key_str = get_key(ii);;
            std::string val_str = "val" + TestSuite::lzStr(9, ii);

            jungle::SizedBuf value_out;
            jungle::SizedBuf::Holder h(value_out);
            CHK_Z( db->get(key_str, value_out) );
            CHK_EQ(val_str, value_out.toString());
        }

        if (verify_new_key) {
            for (size_t ii = 0; ii < NUM; ++ii) {
                TestSuite::setInfo("new key %zu", ii);
                std::string key_str = "prefix2_user_sessions_2021-01-04_" +
                                      TestSuite::lzStr(9, ii);
                std::string val_str = "val" + TestSuite::lzStr(9, ii);

                jungle::SizedBuf value_out;
                jungle::SizedBuf::Holder h(value_out);
                CHK_Z( db->get(key_str, value_out) );
                CHK_EQ(val_str, value_out.toString());
            }
        }

        return 0;
    };

    // Flush to L0.
    db->sync(false);
    db->flushLogs();

    // Flush to L1 and verify.
    for (size_t ii = 0; ii < config.numL0Partitions; ++ii) {
        CHK_Z( db->compactL0(jungle::CompactOptions(), ii) );
    }
    // Verify keys.
    CHK_Z(verify_func(false));

    // Close and reopen with fast index scan option.
    CHK_Z(jungle::DB::close(db));
    config.fastIndexScan = true;
    CHK_Z(jungle::DB::open(&db, filename, config));

    // Insert new key sets with newer date.
    for (size_t ii = 0; ii < NUM; ++ii) {
        size_t idx = ii;
        std::string key_str = "prefix2_user_sessions_2021-01-04_" +
                              TestSuite::lzStr(9, idx);
        std::string val_str = "val" + TestSuite::lzStr(9, idx);
        CHK_Z( db->set( jungle::KV(key_str, val_str) ) );
    }
    // Flush to L0.
    db->sync(false);
    db->flushLogs();

    // Flush to L1 and verify.
    for (size_t ii = 0; ii < config.numL0Partitions; ++ii) {
        CHK_Z( db->compactL0(jungle::CompactOptions(), ii) );
    }
    // Verify keys, including newly inserted ones.
    CHK_Z(verify_func(true));

    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int log_flush_add_new_file_race_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    jungle::DB* db;

    config.maxEntriesInLogFile = 10;
    CHK_Z(jungle::DB::open(&db, filename, config));

    auto insert_keys = [&](size_t from, size_t to) {
        for (size_t ii = from; ii < to; ++ii) {
            std::string key_str = "key" + TestSuite::lzStr(5, ii);
            std::string val_str = "val" + TestSuite::lzStr(5, ii);
            CHK_Z( db->set( jungle::KV(key_str, val_str) ) );
        }
        return 0;
    };

    CHK_Z( insert_keys(0, 30) );

    EventAwaiter ea_add_new_file;
    EventAwaiter ea_main;
    const size_t WAIT_TIME_MS = 10 * 1000;

    // Enable debugging hook for new log file and log flush.
    jungle::DebugParams dp;
    dp.addNewLogFileCb = [&](const jungle::DebugParams::GenericCbParams& pp) {
        std::thread tt([&]() {
            // Right after adding a new log file and right before
            // pushing a new record to the new file, initiate log flushing.
            jungle::FlushOptions f_opt;
            f_opt.beyondLastSync = true;
            db->flushLogs(f_opt);
        });
        tt.detach();
        ea_add_new_file.wait_ms(WAIT_TIME_MS);
    };
    dp.logFlushCb = [&](const jungle::DebugParams::GenericCbParams& pp) {
        // Right after log flushing, add a few more records.
        ea_add_new_file.invoke();
        insert_keys(31, 35);
        ea_main.invoke();
    };
    jungle::DB::setDebugParams(dp);
    jungle::DB::enableDebugCallbacks(true);

    // Insert one more record, it will trigger above debug callbacks.
    CHK_Z( insert_keys(30, 31) );

    ea_main.wait_ms(WAIT_TIME_MS);

    auto verify = [&](size_t upto) {
        for (size_t ii = 0; ii < upto; ++ii) {
            TestSuite::setInfo("ii=%zu", ii);
            jungle::SizedBuf value_out;
            jungle::SizedBuf::Holder h(value_out);
            std::string key_str = "key" + TestSuite::lzStr(5, ii);
            std::string val_str = "val" + TestSuite::lzStr(5, ii);
            CHK_Z( db->get(jungle::SizedBuf(key_str), value_out) );
            CHK_EQ(val_str, value_out.toString());
        }
        return 0;
    };
    CHK_Z( verify(35) );

    // Flush to L0 and verify.
    do {
        s = db->sync(false);
        if (s.ok()) break;
        TestSuite::sleep_ms(100);
    } while (s == jungle::Status::OPERATION_IN_PROGRESS);
    CHK_Z( s );
    CHK_Z( db->flushLogs() );
    CHK_Z( verify(35) );

    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int serialized_sync_and_flush_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    jungle::DB* db;

    config.serializeMultiThreadedLogFlush = true;
    CHK_Z(jungle::DB::open(&db, filename, config));

    auto insert_keys = [&](size_t from, size_t to) {
        for (size_t ii = from; ii < to; ++ii) {
            std::string key_str = "key" + TestSuite::lzStr(5, ii);
            std::string val_str = "val" + TestSuite::lzStr(5, ii);
            CHK_Z( db->set( jungle::KV(key_str, val_str) ) );
        }
        return 0;
    };

    CHK_Z( insert_keys(0, 10) );

    const size_t WAIT_TIME_MS = 3600 * 1000;
    EventAwaiter ea_main;

    // Enable debugging hook for new log file and log flush.
    jungle::DebugParams dp;
    std::thread* t1(nullptr);
    std::thread* t2(nullptr);
    jungle::Status t1_res(jungle::Status::ERROR), t2_res(jungle::Status::ERROR);
    std::atomic<bool> sync_cb_invoked(false), flush_cb_invoked(false);

    dp.syncCb = [&](const jungle::DebugParams::GenericCbParams& pp) {
        bool exp = false;
        bool des = true;
        // This CB is executed only once, so only 2 threads are racing.
        if (sync_cb_invoked.compare_exchange_strong(exp, des)) {
            t1 = new std::thread([&]() {
                // Let another thread sync simultaneously.
                // This thread should be blocked by the main thread.
                t1_res = db->sync(false);

                // Once it's done, resume the main thread flow.
                ea_main.invoke();
            });
        }
    };

    dp.logFlushCb = [&](const jungle::DebugParams::GenericCbParams& pp) {
        bool exp = false;
        bool des = true;
        // This CB is executed only once, so only 2 threads are racing.
        if (flush_cb_invoked.compare_exchange_strong(exp, des)) {
            t2 = new std::thread([&]() {
                // Let another thread flush simultaneously.
                // This thread should be blocked by the main thread.
                jungle::FlushOptions f_opt;
                t2_res = db->flushLogs(f_opt);

                // Once it's done, resume the main thread flow.
                ea_main.invoke();
            });
        }
    };
    jungle::DB::setDebugParams(dp);
    jungle::DB::enableDebugCallbacks(true);

    // Do sync.
    CHK_Z(db->sync(false));
    ea_main.wait_ms(WAIT_TIME_MS);
    ea_main.reset();
    // Both thread should succeed without `OPERATION_IN_PROGRESS`.
    CHK_Z(t1_res);

    // Do flush.
    jungle::FlushOptions f_opt;
    CHK_Z(db->flushLogs(f_opt));
    ea_main.wait_ms(WAIT_TIME_MS);
    ea_main.reset();
    // Both thread should succeed without `OPERATION_IN_PROGRESS`.
    CHK_Z(t2_res.getValue());

    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());

    if (t1->joinable()) {
        t1->join();
    }
    delete t1;
    if (t2->joinable()) {
        t2->join();
    }
    delete t2;

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int disabling_auto_flush_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    jungle::DB* db1 = nullptr;
    jungle::DB* db2 = nullptr;

    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 1;
    g_config.flusherMinRecordsToTrigger = 100;
    jungle::init(g_config);

    config.maxEntriesInLogFile = 100;
    std::string db1_file = filename + "_db1";
    CHK_Z(jungle::DB::open(&db1, db1_file, config));

    config.autoLogFlush = false;
    std::string db2_file = filename + "_db2";
    CHK_Z(jungle::DB::open(&db2, db2_file, config));

    auto insert_keys = [&](size_t from, size_t to) {
        for (size_t ii = from; ii < to; ++ii) {
            std::string key_str = "key" + TestSuite::lzStr(5, ii);
            std::string val_str = "val" + TestSuite::lzStr(5, ii);
            CHK_Z( db1->set( jungle::KV(key_str, val_str) ) );
            CHK_Z( db2->set( jungle::KV(key_str, val_str) ) );
        }
        return 0;
    };

    CHK_Z( insert_keys(0, 200) );

    // Wait longer than flusher sleep time.
    TestSuite::sleep_ms(g_config.flusherSleepDuration_ms * 2, "wait for flusher..");

    uint64_t db1_flushed_seqnum = 0, db2_flushed_seqnum = 0;
    CHK_Z(db1->getLastFlushedSeqNum(db1_flushed_seqnum));
    CHK_EQ(jungle::Status::INVALID_SEQNUM,
           db2->getLastFlushedSeqNum(db2_flushed_seqnum).getValue());

    CHK_Z(jungle::DB::close(db1));
    CHK_Z(jungle::DB::close(db2));
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int sync_flush_race_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    jungle::DB* db = nullptr;

    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 1;
    g_config.flusherMinRecordsToTrigger = 100;
    jungle::init(g_config);

    config.maxEntriesInLogFile = 10;
    std::string db_file = filename + "_db1";
    CHK_Z(jungle::DB::open(&db, db_file, config));

    auto insert_keys = [&](size_t from, size_t to) {
        for (size_t ii = from; ii < to; ++ii) {
            std::string key_str = "key" + TestSuite::lzStr(5, ii);
            std::string val_str = "val" + TestSuite::lzStr(5, ii);
            CHK_Z( db->set( jungle::KV(key_str, val_str) ) );
        }
        return 0;
    };

    // Write 10 log files.
    CHK_Z( insert_keys(0, 100) );

    // Sync and flush (but 5 files only).
    CHK_Z( db->sync(false) );
    uint64_t last_synced_log_file_num = 0;
    CHK_Z( db->getLastSyncedLogFileNum(last_synced_log_file_num) );

    jungle::FlushOptions f_opt;
    f_opt.beyondLastSync = true;
    f_opt.numFilesLimit = 5;
    CHK_Z( db->flushLogs(f_opt) );

    uint64_t last_synced_log_file_num2 = 0;
    CHK_Z( db->getLastSyncedLogFileNum(last_synced_log_file_num2) );
    CHK_EQ(last_synced_log_file_num, last_synced_log_file_num2);

    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

// Force an older flush to complete after a newer successful sync. The debug
// callback represents a scheduler interleaving without timing-dependent sleeps.
int older_flush_preserves_newer_sync_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);
    jungle::GlobalConfig global;
    global.numFlusherThreads = 0;
    global.numCompactorThreads = 0;
    CHK_Z(jungle::init(global));
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.autoLogFlush = false;
    config.maxEntriesInLogFile = 1000;
    jungle::DB* db = nullptr;
    CHK_Z(jungle::DB::open(&db, filename, config));
    auto insert_keys = [&](size_t first, size_t last) {
        for (size_t i = first; i <= last; ++i) {
            CHK_Z(db->set(jungle::KV("key" + std::to_string(i), "value")));
        }
        return 0;
    };
    CHK_Z(insert_keys(1, 10));
    bool called = false;
    int callback_status = 0;
    uint64_t newer_synced = 0;
    jungle::DebugParams debug;
    debug.logFlushCb = [&](const jungle::DebugParams::GenericCbParams&) {
        if (called) return;
        called = true;
        callback_status = insert_keys(11, 20);
        if (callback_status) return;
        auto status = db->sync(true);
        if (!status) {
            callback_status = -1;
            return;
        }
        status = db->getLastSyncedSeqNum(newer_synced);
        if (!status) callback_status = -1;
    };
    jungle::DB::setDebugParams(debug);
    jungle::DB::enableDebugCallbacks(true);
    jungle::FlushOptions options;
    options.beyondLastSync = true;
    const auto flush_status = db->flushLogs(options);
    jungle::DB::enableDebugCallbacks(false);
    jungle::DB::setDebugParams(jungle::DebugParams{});
    CHK_Z(flush_status);
    CHK_TRUE(called);
    CHK_Z(callback_status);
    CHK_EQ(20, newer_synced);
    uint64_t final_synced = 0;
    CHK_Z(db->getLastSyncedSeqNum(final_synced));
    CHK_EQ(newer_synced, final_synced);

    // Reopen a copy taken before graceful close could sync or flush again.
    const std::string clone_path = filename + "_clone";
    TestSuite::copyfile(filename, clone_path);
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::DB::open(&db, clone_path, config));
    for (size_t i = 1; i <= 20; ++i) {
        jungle::SizedBuf value;
        jungle::SizedBuf::Holder holder(value);
        CHK_Z(db->get("key" + std::to_string(i), value));
        CHK_EQ(std::string("value"), value.toString());
    }
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

// Hold a sync after its captured file was fsynced, then durably flush a
// newly appended file. The old completion must not select the removed file.
int older_sync_preserves_newer_flush_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);
    jungle::GlobalConfig global;
    global.numFlusherThreads = 0;
    global.numCompactorThreads = 0;
    CHK_Z(jungle::init(global));
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.autoLogFlush = false;
    config.maxEntriesInLogFile = 10;
    jungle::DB* db = nullptr;
    CHK_Z(jungle::DB::open(&db, filename, config));
    auto insert_keys = [&](size_t first, size_t last) {
        for (size_t i = first; i <= last; ++i) {
            CHK_Z(db->set(jungle::KV("key" + std::to_string(i), "value")));
        }
        return 0;
    };
    CHK_Z(insert_keys(1, 5));
    CHK_Z(db->sync(true));
    CHK_Z(insert_keys(6, 10));
    bool called = false;
    int callback_status = 0;
    uint64_t newer_file = 0, newer_synced = 0;
    jungle::DebugParams debug;
    debug.afterMemTableFlushCb = [&](const jungle::DebugParams::GenericCbParams&) {
        if (called) return;
        called = true;
        callback_status = insert_keys(11, 20);
        if (callback_status) return;
        jungle::FlushOptions options;
        options.beyondLastSync = true;
        if (!db->flushLogs(options)) {
            callback_status = -1;
            return;
        }
        if (!db->getLastSyncedLogFileNum(newer_file)) {
            callback_status = -1;
            return;
        }
        if (!db->getLastSyncedSeqNum(newer_synced)) callback_status = -1;
    };
    jungle::DB::setDebugParams(debug);
    jungle::DB::enableDebugCallbacks(true);
    const auto sync_status = db->sync(true);
    jungle::DB::enableDebugCallbacks(false);
    jungle::DB::setDebugParams(jungle::DebugParams{});
    CHK_Z(sync_status);
    CHK_TRUE(called);
    CHK_Z(callback_status);
    CHK_EQ(1, newer_file);
    CHK_EQ(20, newer_synced);
    uint64_t final_file = 0, final_synced = 0;
    CHK_Z(db->getLastSyncedLogFileNum(final_file));
    CHK_Z(db->getLastSyncedSeqNum(final_synced));
    CHK_EQ(newer_file, final_file);
    CHK_EQ(newer_synced, final_synced);
    const std::string clone_path = filename + "_clone";
    TestSuite::copyfile(filename, clone_path);
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::DB::open(&db, clone_path, config));
    for (size_t i = 1; i <= 20; ++i) {
        jungle::SizedBuf value;
        jungle::SizedBuf::Holder holder(value);
        CHK_Z(db->get("key" + std::to_string(i), value));
        CHK_EQ(std::string("value"), value.toString());
    }
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

/**
 * Pause a sync after fsync of file 0, before publishing its manifest. A writer
 * must rotate and expose file 1 to a snapshot while the sync is held. The
 * automatic flush path must not retire file 0 until its sync has finished.
 * Reopen a copy made before close to verify the subsequent durable flush.
 */
int deferred_rotation_flush_test(bool serialized) {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);
    jungle::GlobalConfig global;
    global.numFlusherThreads = 0;
    global.numCompactorThreads = 0;
    CHK_Z(jungle::init(global));
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.maxEntriesInLogFile = 2;
    config.deferRotationManifestForExternalRedo = true;
    config.serializeMultiThreadedLogFlush = serialized;
    jungle::DB* db = nullptr;
    CHK_Z(jungle::DB::open(&db, filename, config));
    CHK_Z(db->set(jungle::KV("a", "before")));
    CHK_Z(db->set(jungle::KV("b", "stable")));
    jungle::DB* pinned = nullptr;
    CHK_Z(db->openSnapshot(&pinned));
    /** Validate exact values on pinned snapshots and the reopened image. */
    auto verify = [](jungle::DB* reader, const std::string& key, const std::string& expected) {
        jungle::SizedBuf value;
        jungle::SizedBuf::Holder holder(value);
        CHK_Z(reader->get(key, value));
        CHK_EQ(expected, value.toString());
        return 0;
    };
    jungle::FlushOptions flush;
    flush.beyondLastSync = true;
    jungle::DebugParams debug;
    std::promise<void> held, resume;
    auto released = resume.get_future();
    /** Hold the real sync operation with a bounded wait so lock regressions fail the test. */
    debug.afterMemTableFlushCb = [&](const jungle::DebugParams::GenericCbParams&) {
        held.set_value();
        released.wait_for(std::chrono::seconds(10));
    };
    jungle::DB::setDebugParams(debug);
    jungle::DB::enableDebugCallbacks(true);
    /** Execute the normal checkpoint persistence on a separate thread. */
    auto syncing = std::async(std::launch::async, [db] { return db->sync(true); });
    const auto ready = held.get_future().wait_for(std::chrono::seconds(5));
    CHK_TRUE(ready == std::future_status::ready);
    CHK_Z(db->set(jungle::KV("a", "after")));
    jungle::DB* latest = nullptr;
    CHK_Z(db->openSnapshot(&latest));
    CHK_Z(verify(pinned, "a", "before"));
    CHK_Z(verify(latest, "a", "after"));
    CHK_TRUE(syncing.wait_for(std::chrono::seconds(0)) == std::future_status::timeout);
    // The non-waiting mode reports the admission decision deterministically.
    // In serialized mode let a separate flusher wait for the checkpoint.
    std::future<jungle::Status> waiting;
    jungle::Status overlap;
    if (serialized) {
        /** Use the same beyond-last-sync path as the regular LSM flusher. */
        waiting = std::async(std::launch::async, [db, flush] { return db->flushLogs(flush); });
    } else {
        overlap = db->flushLogs(flush);
    }
    resume.set_value();
    const auto synced = syncing.get();
    jungle::DB::enableDebugCallbacks(false);
    jungle::DB::setDebugParams(jungle::DebugParams{});
    CHK_Z(synced);
    if (serialized) {
        CHK_Z(waiting.get());
    } else {
        CHK_EQ(jungle::Status::OPERATION_IN_PROGRESS, overlap.getValue());
        CHK_Z(db->flushLogs(flush));
    }
    const std::string clone = filename + "_clone";
    // Keep both snapshots pinned until the copy finishes, so retired files cannot disappear mid-copy.
    CHK_Z(TestSuite::copyfile(filename, clone));
    CHK_Z(jungle::DB::close(latest));
    CHK_Z(jungle::DB::close(pinned));
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::DB::open(&db, clone, config));
    CHK_Z(verify(db, "a", "after"));
    CHK_Z(verify(db, "b", "stable"));
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int sync_skip_and_reload_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    jungle::DB* db = nullptr;

    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 1;
    g_config.flusherMinRecordsToTrigger = 100;
    jungle::init(g_config);

    config.maxEntriesInLogFile = 10;
    CHK_Z( jungle::DB::open(&db, filename, config) );

    auto insert_keys = [&](size_t from, size_t to, size_t suffix) {
        for (size_t ii = from; ii < to; ++ii) {
            std::string key_str = "key" + TestSuite::lzStr(5, ii);
            std::string val_str = "val" + TestSuite::lzStr(5, ii) +
                                  "_" + std::to_string(suffix);
            CHK_Z( db->set( jungle::KV(key_str, val_str) ) );
        }
        return 0;
    };

    // Write 2 log files with suffix 1.
    CHK_Z( insert_keys(0, 20, 1) );

    // Sync those 2 files.
    CHK_Z( db->sync(true) );

    // Write 2 more log files with suffix 2.
    CHK_Z( insert_keys(0, 20, 2) );

    // Open a snapshot to avoid file removal.
    jungle::DB* snap = nullptr;
    CHK_Z( db->openSnapshot(&snap) );

    // Flush all 4 files.
    jungle::FlushOptions f_opt;
    f_opt.beyondLastSync = true;
    f_opt.numFilesLimit = 5;
    CHK_Z( db->flushLogs(f_opt) );

    // Write 2 more log files with different keys.
    CHK_Z( insert_keys(20, 40, 1) );
    CHK_Z( db->sync(true) );

    // Verify keys, they should return suffix 2.
    auto verify_keys = [](jungle::DB* db, size_t from, size_t to, size_t suffix) {
        for (size_t ii = from; ii < to; ++ii) {
            std::string key_str = "key" + TestSuite::lzStr(5, ii);
            std::string val_str = "val" + TestSuite::lzStr(5, ii) +
                                  "_" + std::to_string(suffix);
            jungle::SizedBuf value_out;
            jungle::SizedBuf::Holder h(value_out);
            CHK_Z( db->get(key_str, value_out) );
            CHK_EQ(val_str, value_out.toString());
        }
        return 0;
    };
    CHK_Z( verify_keys(db, 0, 20, 2) );

    // Copy file at this moment to mimic crash.
    std::string clone_path = filename + "_clone";
    TestSuite::copyfile(filename, clone_path);

    // Close snaphsot.
    CHK_Z( jungle::DB::close(snap) );

    // Close DB.
    CHK_Z( jungle::DB::close(db) );

    // Open clone.
    jungle::DB* db2 = nullptr;
    CHK_Z( jungle::DB::open(&db2, clone_path, config) );

    // Verify keys again, they should return suffix 2.
    CHK_Z( verify_keys(db2, 0, 20, 2) );

    CHK_Z(jungle::DB::close(db2));
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

}
using namespace sync_and_flush_test;

int main(int argc, char** argv) {
    TestSuite ts(argc, argv);

    ts.doTest("append sequence retained", append_sequence_recovery_test, false);
    ts.doTest("append sequence fresh", append_sequence_recovery_test, true);
    ts.doTest("append sequence control", append_sequence_test, false);
    ts.doTest("append sequence array", append_sequence_test, true);
#ifdef __linux__
    ts.doTest("append sequence failed retry", table_flush_failure_test, TableFault::ArrayBloom);
    ts.doTest("table flush sparse range", table_flush_sparse_range_test);
    ts.doTest("table flush gather failure", table_flush_failure_test, TableFault::Gather);
    ts.doTest("table flush worker commit failure", table_flush_failure_test, TableFault::Commit);
    ts.doTest("table flush worker bloom failure", table_flush_failure_test, TableFault::WorkerBloom);
    ts.doTest("table flush inline bloom failure", table_flush_failure_test, TableFault::InlineBloom);
    ts.doTest("table flush manifest failure", table_flush_failure_test, TableFault::Manifest);
    ts.doTest("table flush backup failure", table_flush_failure_test, TableFault::Backup);
    for (bool deferred : {false, true}) {
        const std::string prefix = deferred ? "manifest shrink recovery deferred " :
                                              "manifest shrink recovery eager ";
        ts.doTest(prefix + "truncate", manifest_shrink_test, deferred, ManifestFault::Shrink);
        ts.doTest(prefix + "write", manifest_shrink_test, deferred, ManifestFault::Write);
        ts.doTest(prefix + "sync", manifest_shrink_test, deferred, ManifestFault::Sync);
        ts.doTest(prefix + "backup truncate", manifest_shrink_test, deferred, ManifestFault::BackupShrink);
        ts.doTest(prefix + "backup sync", manifest_shrink_test, deferred, ManifestFault::BackupSync);
    }
    ts.doTest("deferred header creation and recovery", deferred_header_test);
    ts.doTest("retry partial POSIX log sync", retry_partial_log_sync_test);
#endif
    ts.doTest("async flush test", async_flush_test);
    ts.doTest("async flush verbose test", async_flush_verbose_test,
              TestRange<bool>( {false, true} ) );
    ts.doTest("async flush verbose with delay test",
              async_flush_verbose_with_delay_test,
              TestRange<bool>( { true } ) );
    ts.doTest("flush beyond sync test", flush_beyond_sync_test);
    ts.doTest("common prefix L1 flush by fast scan test",
              common_prefix_l1_flush_by_fast_scan_test);
    ts.doTest("log flush add new file race test", log_flush_add_new_file_race_test);
    ts.doTest("serialized sync and flush test", serialized_sync_and_flush_test);
    ts.doTest("disabling auto flush test", disabling_auto_flush_test);
    ts.doTest("sync flush race test", sync_flush_race_test);
    ts.doTest("older flush preserves newer sync test",
              older_flush_preserves_newer_sync_test);
    ts.doTest("older sync preserves newer flush test",
              older_sync_preserves_newer_flush_test);
    ts.doTest("deferred rotation flush test", deferred_rotation_flush_test,
              TestRange<bool>({false, true}));
    ts.doTest("sync skip and reload test", sync_skip_and_reload_test);

    return 0;
}

