#pragma once
// Linux-only fixture included in the isolated static test binary.
#include "fileops_posix.h"
#include "log_mgr.h"
#include "mutable_table_mgr.h"
#include <cstdarg>
#include <sys/stat.h>

/** Enabled only during the final write of an unpublished output. */
std::atomic<bool> fail_fresh{false};
/** The initial writer runs before the parent freezes any files. */
static bool frozen = false;
/** Reopened outputs are also immutable once staging has completed. */
static bool selected_reader = false;
/** Count actual read-only predecessor opens to guard against a missing wrapper. */
static std::atomic<unsigned> protected_opens{0};

/** Recognize the two immutable L0 files and their Bloom sidecars. */
static bool shared_file(const char* name) {
    const char* file = strrchr(name, '/');
    return frozen && file && (!strcmp(file, "/table0000_00000000") ||
                             !strcmp(file, "/table0000_00000001") ||
                             !strcmp(file, "/table0000_00000000.bf") ||
                             !strcmp(file, "/table0000_00000001.bf") ||
                             (selected_reader && (!strcmp(file, "/table0000_00000002") ||
                                                  !strcmp(file, "/table0000_00000002.bf"))));
}

/** Resolve the unwrapped Linux open through the static test linker. */
extern "C" int __real_open(const char*, int, ...);
/** ForestDB's file manager requests O_RDWR even for a read-only handle.
 * Downgrade at the syscall boundary and verify each descriptor before use. */
extern "C" int __wrap_open(const char* name, int flags, ...) {
    mode_t mode = 0;
    if (flags & O_CREAT) {
        va_list args;
        va_start(args, flags);
        mode = va_arg(args, mode_t);
        va_end(args);
    }
    if (!shared_file(name)) return __real_open(name, flags, mode);
    if (flags & (O_TRUNC | O_APPEND)) _exit(92);
    const int fd = __real_open(name, (flags & ~(O_ACCMODE | O_CREAT)) | O_RDONLY);
    if (fd < 0 || (fcntl(fd, F_GETFL) & O_ACCMODE) != O_RDONLY) _exit(93);
    ++protected_opens;
    return fd;
}

/** Real ForestDB entry point, linked only into the bounded fixture. */
extern "C" fdb_status __real_fdb_open(fdb_file_handle**, const char*, fdb_config*);
/** Request read-only ForestDB semantics before opening a shared source. */
extern "C" fdb_status __wrap_fdb_open(fdb_file_handle** db, const char* name, fdb_config* cfg) {
    if (!shared_file(name)) return __real_fdb_open(db, name, cfg);
    auto ro = *cfg;
    ro.flags = FDB_OPEN_FLAG_RDONLY;
#ifdef USE_IMMUTABLE_FDB
    ro.flags |= FDB_OPEN_FLAG_IMMUTABLE;
#endif
    const auto result = __real_fdb_open(db, name, &ro);
    if (result != FDB_RESULT_SUCCESS) return result;
    // A shared ForestDB library bypasses the static open wrapper. Validate
    // every matching kernel descriptor as well, including aliases by inode.
    struct stat source;
    if (stat(name, &source)) _exit(94);
    bool seen = false;
    for (const auto& file : fs::directory_iterator("/proc/self/fd")) {
        const int fd = std::stoi(file.path().filename().string());
        struct stat opened;
        if (fstat(fd, &opened) || opened.st_dev != source.st_dev ||
            opened.st_ino != source.st_ino) continue;
        if ((fcntl(fd, F_GETFL) & O_ACCMODE) != O_RDONLY) _exit(95);
        seen = true;
    }
    if (!seen) _exit(96);
    return result;
}

/** Private, unregistered table manager. No live manifest or worker sees
 * its updates. The inherited tables stay frozen until the last reader exits. */
class Candidate : public jungle::MutableTableMgr {
public:
    /** A standalone manager has no parent DB and owns its loaded manifest. */
    Candidate() : MutableTableMgr(nullptr) {}

    /** Stage one witnessed delete, rejecting any partition already carrying
     * a frozen source. Only the newly allocated table receives a write. */
    void stage(const jungle::TableMgrOptions& opt, const string& key, bool fail) {
        check(init(opt), "load private inventory");
        require(!isCompactionAllowed() && getNumL0Partitions() == 2, "unsafe stage");
        jungle::Record rec;
        rec.kv.key = jungle::SizedBuf(key);
        rec.type = jungle::Record::DELETION;
        rec.seqNum = 3;
        const auto hash = getKeyHash(rec.kv.key) % 2;
        std::list<jungle::TableInfo*> old;
        check(mani->getL0Tables(hash, old), "get inherited partition");
        const bool eligible = old.size() == 1 && old.front()->isNormal();
        if (eligible) old.front()->setCompactSrc();
        for (auto* table : old) table->done();
        require(eligible, "requires consolidation");
        uint64_t number;
        check(mani->issueTableNumber(number), "reserve file");
        const auto file = jungle::TableFile::getTableFileName(opt.path, 0, number);
        require(number == 2 && !fs::exists(file) && !fs::exists(file + ".bf"), "collision");
        auto output = std::make_unique<jungle::TableFile>(this);
        jungle::TableFileOptions options;
        options.bloomFilterSize = 1024 * 1024;
        check(output->create(0, number, file, opt.fOps, options), "fresh table");
        std::list<jungle::Record*> batch{&rec};
        std::list<uint64_t> checkpoints;
        fail_fresh = fail;
        const auto result = output->setBatch(batch, checkpoints, {}, {}, hash);
        if (fail) {
            require(!result.ok() && faults == 1 && protected_opens >= 2, "expected fresh fault");
            _exit(42);
        }
        check(result, "write changed partition");
        check(mani->addTableFile(0, hash, {}, output.get()), "attach output");
        output.release();
        check(mani->store(true), "persist candidate manifest");
    }
};

/** Isolated builder for an empty log following a verified table cut. */
class CandidateLog : public jungle::LogMgr {
public:
    /** No live DB or log worker references this private inventory. */
    CandidateLog() : LogMgr(nullptr) {}

    /** Initial startSeqnum sets sync after flush, leaving flush unset.
     * Record coverage only on this freshly built, unpublished log. */
    void cover() {
        jungle::LogFileInfoGuard entry(mani->getLogFileInfoP(0));
        require(!entry.empty() && entry.file()->getSyncedSeqNum() == 3, "unseeded floor");
        check(entry.file()->setFlushedSeqNum(3), "set candidate floor");
        mani->setLastFlushedLog(0);
        check(mani->store(true), "store candidate floor");
    }
};

/** Copy private metadata, share only sealed table and Bloom inodes. Seed
 * the empty log from the same local floor as Jungle's offline builder. */
static void stage_store(const string& store, bool fail) {
    const fs::path base = fs::path("base") / store;
    const fs::path dst = fs::path("next") / store;
    require(fs::create_directory(dst), "new store");
    for (auto name : {"db_manifest", "db_manifest.bak", "table0000_manifest"})
        fs::copy_file(base / name, dst / name);
    for (auto n : {"table0000_00000000", "table0000_00000001"}) {
        for (auto suffix : {"", ".bf"}) {
            const string name = string(n) + suffix;
            fs::create_hard_link(base / name, dst / name);
            require(fs::equivalent(base / name, dst / name), "unshared inode");
        }
    }
    jungle::FileOpsPosix ops;
    jungle::DBConfig config;
    config.numL0Partitions = 2;
    config.bloomFilterBitsPerUnit = 10;
    config.directIoOpt.enabled = false;
    config.readOnly = true;
    jungle::TableMgrOptions opt;
    opt.path = dst.string();
    opt.fOps = &ops;
    opt.dbConfig = &config;
    {
        Candidate manager;
        manager.stage(opt, store == "docs" ? "p" : "red/p", fail);
    }
    config.readOnly = false;
    jungle::LogMgrOptions logs;
    logs.path = dst.string();
    logs.fOps = &ops;
    logs.dbConfig = &config;
    logs.startSeqnum = 4;
    CandidateLog log;
    check(log.init(logs), "seed log");
    check(log.sync(), "sync floor");
    log.cover();
    check(log.close(), "close floor");
}

/** Test point and range reads through Jungle, including old snapshot handles. */
static void read_inventory(DB* db, bool index, bool newer) {
    const string changed = index ? "red/p" : "p";
    const string stable = index ? "teal/c" : "c";
    Image expected;
    expected.keys[stable] = {index ? "c" : "teal", 2};
    expected.keys[changed] = {newer ? "-" : (index ? "p" : "red"), newer ? 3 : 1};
    verify_points({db}, expected);
    jungle::Iterator it;
    check(it.init(db, jungle::SizedBuf("a"), jungle::SizedBuf("z")), "open range");
    for (const auto& [key, version] : expected.keys) {
        if (version.first == "-") continue;
        jungle::Record rec;
        jungle::Record::Holder hold(rec);
        check(it.get(rec), "read range");
        require(rec.kv.key.toString() == key && rec.kv.value.toString() == version.first &&
                rec.seqNum == version.second, "wrong range version " + key);
        const auto status = it.next();
        if (newer || key == expected.keys.rbegin()->first)
            require(status == Status::OUT_OF_RANGE, "extra range entry");
        else check(status, "next range");
    }
    check(it.close(), "close range");
}

/** Check the loaded inventory and local sequence before using its data. */
static DB* inspect_store(bool index, bool newer) {
    const fs::path root = newer ? "next" : "base";
    DB* db = open_store(root / (index ? "lsi" : "docs"), true);
    jungle::DBStats stats;
    jungle::DBStatsOptions options;
    options.getTableHierarchy = true;
    check(db->getStats(stats, options), "inspect tables");
    const auto& tables = stats.tableHierarchy.at(0);
    require(tables.size() == (newer ? 3 : 2), "wrong inventory size");
    std::map<uint64_t, uint32_t> mapping;
    for (const auto& table : tables) mapping.emplace(table.tableIdx, table.partitionIdx);
    const auto changed = jungle::get_murmur_hash(jungle::SizedBuf(index ? "red/p" : "p"), 2);
    const auto stable = jungle::get_murmur_hash(jungle::SizedBuf(index ? "teal/c" : "c"), 2);
    require(changed != stable, "fixture does not span both partitions");
    require(mapping.at(0) == 0 && mapping.at(1) == 1 &&
            (!newer || mapping.at(2) == changed), "wrong inventory");
    uint64_t seq = 0;
    check(db->getMaxSeqNum(seq), "local floor");
    require(seq == (newer ? 3 : 2), "wrong floor " + std::to_string(seq));
    check(db->getLastFlushedSeqNum(seq), "flush floor");
    require(seq == (newer ? 3 : 2), "wrong flush floor");
    read_inventory(db, index, newer);
    return db;
}

/** Single installer compares the expected parent before switching both stores. */
static bool select_inventory() {
    if (position("CURRENT") != 2 || position("witness") < 3) return false;
    write_file("NEXT", "3");
    persist("NEXT");
    fs::rename("NEXT", "CURRENT");
    const int fd = open(".", O_RDONLY | O_DIRECTORY);
    require(fd >= 0 && !fsync(fd) && !close(fd), "sync selection");
    return true;
}

/** Verify the new pair before selecting it and hold both old snapshots
 * through publication. Separate directories keep Jungle DB identities distinct. */
static void switch_inventory() {
    DB* old[2]{};
    DB* snapshots[2]{};
    DB* next[2]{};
    for (int i = 0; i < 2; ++i) {
        old[i] = inspect_store(i, false);
        check(old[i]->openSnapshot(&snapshots[i]), "pin predecessor");
        next[i] = inspect_store(i, true);
    }
    require(select_inventory() && !select_inventory(), "selector parent check");
    for (int i = 0; i < 2; ++i) {
        read_inventory(snapshots[i], i, false);
        read_inventory(next[i], i, true);
        check(DB::close(snapshots[i]), "release snapshot");
        check(DB::close(old[i]), "close old");
        check(DB::close(next[i]), "close new");
    }
}

/** Each phase runs in a process with a new ForestDB handle cache. */
enum class Phase { FailDocs, FailIndex, Build, Recover, Select };

/** Run a serialized phase with both maintenance worker pools disabled. */
static void inventory_child(Phase phase) {
    protected_opens = 0;
    selected_reader = phase == Phase::Select || phase == Phase::Recover;
    jungle::GlobalConfig global;
    global.numCompactorThreads = global.numFlusherThreads = 0;
    check(jungle::init(global), "init inventory");
    if (phase == Phase::Recover) {
        const auto h = position("CURRENT");
        require(h == 2 || h == 3, "unexpected selector");
        for (bool i : {false, true}) check(DB::close(inspect_store(i, h == 3)), "close recovery");
    } else if (phase == Phase::Select) {
        switch_inventory();
    } else {
        require(fs::create_directory("next"), "duplicate stage");
        stage_store("docs", phase == Phase::FailDocs);
        stage_store("lsi", phase == Phase::FailIndex);
    }
    check(jungle::shutdown(), "shutdown inventory");
    require(protected_opens >= 4, "missing descriptor guards");
    fprintf(stderr, "phase %d checked %u read-only opens\n", int(phase), protected_opens.load());
}

/** Distinguish injected failures from crashes or failed assertions. */
static void inventory_phase(Phase phase) {
    const auto pid = fork();
    require(pid >= 0, "fork inventory");
    if (!pid) {
        try {
            inventory_child(phase);
            _exit(0);
        } catch (const std::exception& e) {
            fprintf(stderr, "phase %d failed %s\n", int(phase), e.what());
            _exit(1);
        }
    }
    int status;
    const bool fault = phase == Phase::FailDocs || phase == Phase::FailIndex;
    require(waitpid(pid, &status, 0) == pid && WIFEXITED(status) &&
            WEXITSTATUS(status) == (fault ? 42 : 0), "unexpected inventory exit " + std::to_string(status));
}

/** Keep an independent byte oracle for every shared file, only for testing. */
static std::map<fs::path, string> predecessor_bytes() {
    std::map<fs::path, string> result;
    for (const auto& file : fs::recursive_directory_iterator("base")) {
        if (file.path().filename().string().find("table0000_0") != 0) continue;
        std::ifstream in(file.path(), std::ios::binary);
        auto& bytes = result[fs::relative(file.path(), "base")];
        bytes.resize(file.file_size());
        require(bool(in.read(bytes.data(), bytes.size())), "read predecessor");
    }
    require(result.size() == 8, "missing source files");
    return result;
}

/** A bounded two-inventory experiment. Discard failed private outputs only
 * after writer exit. Unlink old names only after both snapshots have drained. */
static void bounded_test() {
    write_file("redo", "1 p - red\n2 c - teal\n3 p red -\n");
    write_file("witness", "3");
    persist(".");
    fs::create_directory("base");
    run("base", 0, 2, Mode::Build);
    write_file("CURRENT", "2");
    persist(".");
    frozen = true;
    const auto oracle = predecessor_bytes();
    for (auto failure : {Phase::FailDocs, Phase::FailIndex}) {
        inventory_phase(failure);
        require(position("CURRENT") == 2 && predecessor_bytes() == oracle, "damaged base");
        inventory_phase(Phase::Recover);
        fs::remove_all("next");
    }
    inventory_phase(Phase::Build);
    persist("next");
    const int fd = open(".", O_RDONLY | O_DIRECTORY);
    require(fd >= 0 && !fsync(fd) && !close(fd), "sync candidate directory");
    inventory_phase(Phase::Recover);
    inventory_phase(Phase::Select);
    require(position("CURRENT") == 3, "selection lost");
    uint64_t fresh = 0;
    for (auto store : {"docs", "lsi"}) {
        for (auto name : {"table0000_00000002", "table0000_00000002.bf"})
            fresh += fs::file_size(fs::path("next") / store / name);
    }
    fprintf(stderr, "fresh tables and Bloom files %llu bytes\n",
            static_cast<unsigned long long>(fresh));
    inventory_phase(Phase::Recover);
    require(predecessor_bytes() == oracle, "changed shared bytes");
    for (const auto& entry : oracle)
        require(fs::equivalent("base" / entry.first, "next" / entry.first), "replaced source");
    fs::remove_all("base");
    inventory_phase(Phase::Recover);
}
