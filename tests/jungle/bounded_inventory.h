#pragma once
// Linux-only fixture included in the isolated static test binary.
#include "db_internal.h"
#include "fileops_posix.h"
#include "log_mgr.h"
#include "mutable_table_mgr.h"
#include <cstdarg>
#include <future>
#include <functional>
#include <sys/stat.h>

/** Select the isolated no-WAL experiment in its own test process. */
static bool resident_case = false;
/** Derive the document oracle from the complete local redo witness. */
static Image documents(unsigned h);

/** Reserve a new private root before writing any DB or table metadata. */
static void mark_resident(const fs::path& path) {
    write_file(path / ".jungle-resident", "external-redo-v1\n");
    persist(path);
    const int parent = open(path.parent_path().c_str(), O_RDONLY | O_DIRECTORY);
    require(parent >= 0 && !fsync(parent) && !close(parent), "sync mode parent");
}

/** Reject normal serving, Raft-style and grouped opens before and after
 * a resident handle is registered. No directory-based mode autodetection. */
static void reject_ordinary(const string& path) {
    for (bool logs : {false, true}) {
        jungle::DBConfig cfg;
        cfg.logSectionOnly = logs;
        DB* db = nullptr;
        jungle::DBGroup* group = nullptr;
        require(!DB::open(&db, path, cfg).ok() && !db, "ordinary open admitted");
        require(!jungle::DBGroup::open(&group, path, cfg).ok() && !group, "group open admitted");
    }
}

/** Bootstrap both frozen nonempty L0 files directly without a LogMgr. */
static void seed_resident(bool index = false) {
    const string path = index ? "base/lsi" : "base/docs";
    require(fs::create_directory(path), "fresh seed");
    mark_resident(path);
    reject_ordinary(path);
    jungle::FileOpsPosix ops;
    jungle::DBManifest meta(&ops);
    check(meta.create(path, path + "/db_manifest"), "create seed manifest");
    check(meta.store(true), "sync seed");
    jungle::DBConfig cfg;
    cfg.numL0Partitions = 2;
    cfg.autoLogFlush = false;
    cfg.directIoOpt.enabled = false;
    cfg.bloomFilterBitsPerUnit = 10;
    jungle::TableMgrOptions opts;
    opts.path = path;
    opts.dbConfig = &cfg;
    opts.fOps = &ops;
    jungle::TableMgr tables(nullptr);
    tables.setLogger(jungle::DBMgr::get()->getLogger());
    check(tables.init(opts), "create seed tables");
    jungle::Record a, b;
    a.kv = index ? jungle::KV("red/p", "p") : jungle::KV("p", "red");
    a.seqNum = 1;
    b.kv = index ? jungle::KV("teal/c", "c") : jungle::KV("c", "teal");
    b.seqNum = 2;
    std::list<jungle::Record*> batch{&a, &b};
    std::list<uint64_t> checkpoints;
    check(tables.setBatch(batch, checkpoints), "seed partition data");
    check(tables.storeManifest(), "store seed inventory");
}

/** Enabled only during the final write of an unpublished output. */
std::atomic<bool> fail_fresh{false};
/** The initial writer runs before the parent freezes any files. */
static bool frozen = false;
/** Reopened outputs are also immutable once staging has completed. */
static std::atomic<bool> selected_reader{false};
/** Count actual read-only predecessor opens to guard against a missing wrapper. */
static std::atomic<unsigned> protected_opens{0};

/** Recognize the two immutable L0 files and their Bloom sidecars. */
static bool shared_file(const char* name) {
    const char* file = strrchr(name, '/');
    if (!frozen || !file || strstr(name, "active/")) return false;
    return (!strcmp(file, "/table0000_00000000") ||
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
    if (resident_case && strstr(name, "log0000_")) _exit(98);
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

    /** Stage a borrowed physical batch, rejecting any partition already carrying
     * a frozen source. Only the newly allocated table receives a write. */
    void stage(const jungle::TableMgrOptions& opt, std::list<jungle::Record*>& batch, bool fail) {
        check(init(opt), "load private inventory");
        require(!isCompactionAllowed() && getNumL0Partitions() == 2, "unsafe stage");
        require(!batch.empty(), "empty partition");
        const auto hash = getKeyHash(batch.front()->kv.key) % 2;
        for (auto* rec : batch)
            require(getKeyHash(rec->kv.key) % 2 == hash, "multiple changed partitions");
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
    void cover(uint64_t floor) {
        jungle::LogFileInfoGuard entry(mani->getLogFileInfoP(0));
        require(!entry.empty() && entry.file()->getSyncedSeqNum() == floor, "unseeded floor");
        check(entry.file()->setFlushedSeqNum(floor), "set candidate floor");
        mani->setLastFlushedLog(0);
        check(mani->store(true), "store candidate floor");
    }
};

/** Share frozen data inodes and copy only the candidate's mutable metadata. */
static void link_inventory(const fs::path& base, const fs::path& dst) {
    require(fs::create_directory(dst), "new store");
    if (resident_case) mark_resident(dst);
    for (auto name : {"db_manifest", "db_manifest.bak", "table0000_manifest"})
        fs::copy_file(base / name, dst / name);
    for (auto n : {"table0000_00000000", "table0000_00000001"}) {
        for (auto suffix : {"", ".bf"}) {
            const string name = string(n) + suffix;
            fs::create_hard_link(base / name, dst / name);
            require(fs::equivalent(base / name, dst / name), "unshared inode");
        }
    }
}

/** Prepare a fresh private table and the corresponding empty log floor. */
static void stage_store(const string& store, bool fail, std::list<jungle::Record*> batch,
                        const fs::path& source = "base") {
    require(!batch.empty(), "missing sealed effects");
    const auto floor = batch.back()->seqNum;
    const fs::path dst = fs::path("next") / store;
    link_inventory(source / store, dst);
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
        manager.stage(opt, batch, fail);
    }
    if (resident_case) return;
    config.readOnly = false;
    jungle::LogMgrOptions logs;
    logs.path = dst.string();
    logs.fOps = &ops;
    logs.dbConfig = &config;
    logs.startSeqnum = floor + 1;
    CandidateLog log;
    check(log.init(logs), "seed log");
    check(log.sync(), "sync floor");
    log.cover(floor);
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
enum class Phase { FailDocs, FailIndex, Build, Recover, Select, Overlap, CheckOverlap, Seed, Adopt, Reopen,
                   PairSeed, PairSplit, PairPrepared, PairSelect, PairRecover, PairArrayRecover, PairReject };

/** Run one private two-store transition or recovery attempt. */
static void pair_phase(Phase phase);

/** One DB lifecycle phase for live L0 adoption. */
static void live_phase(Phase phase);

/** Stage a snapshot while the only foreground writer applies a later set. */
static void overlap_apply();
/** Verify the sealed candidate in a process with a fresh cache. */
static void check_overlap();

/** Run a serialized phase with both maintenance worker pools disabled. */
static void inventory_child(Phase phase) {
    protected_opens = 0;
    selected_reader = phase == Phase::Select || phase == Phase::Recover || phase == Phase::CheckOverlap || phase == Phase::Reopen;
    jungle::GlobalConfig global;
    global.numCompactorThreads = global.numFlusherThreads = 0;
    check(jungle::init(global), "init inventory");
    if (phase >= Phase::PairSeed) {
        pair_phase(phase);
        require(!headers && !markers && !other_bytes, "resident pair wrote segments");
    } else if (phase == Phase::Seed || phase == Phase::Adopt || phase == Phase::Reopen) {
        live_phase(phase);
    } else if (phase == Phase::Overlap) {
        overlap_apply();
    } else if (phase == Phase::CheckOverlap) {
        check_overlap();
    } else if (phase == Phase::Recover) {
        const auto h = position("CURRENT");
        require(h == 2 || h == 3, "unexpected selector");
        for (bool i : {false, true}) check(DB::close(inspect_store(i, h == 3)), "close recovery");
    } else if (phase == Phase::Select) {
        switch_inventory();
    } else {
        require(fs::create_directory("next"), "duplicate stage");
        jungle::Record rec;
        rec.type = jungle::Record::DELETION;
        rec.seqNum = 3;
        rec.kv.key = jungle::SizedBuf("p");
        stage_store("docs", phase == Phase::FailDocs, {&rec});
        rec.kv.key = jungle::SizedBuf("red/p");
        stage_store("lsi", phase == Phase::FailIndex, {&rec});
    }
    check(jungle::shutdown(), "shutdown inventory");
    require(phase == Phase::Seed || phase == Phase::PairSeed || protected_opens >= 4, "missing descriptor guards");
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
    const int expected = fault ? 42 : phase == Phase::PairSplit ? 43 :
                         phase == Phase::PairPrepared ? 44 : phase == Phase::PairReject ? 45 : 0;
    require(waitpid(pid, &status, 0) == pid && WIFEXITED(status) &&
            WEXITSTATUS(status) == expected, "unexpected inventory exit " + std::to_string(status));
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

namespace jungle::checker {
/** Test-only access to snapshot pins using the existing checker friendship.
 * This binary never links the standalone checker tool. */
class Checker {
public:
    /** Create a real registered DB only after validating all physical versions.
     * Single coordinator, fresh paths, fixed two-partition test inventory.
     * Failed initialization releases every partial owner before propagating. */
    static DB* resident(const string& path, unsigned h, bool paired = false, bool index = false,
                        bool live_array = false) {
        std::ifstream marker(path + "/.jungle-resident");
        string mode;
        require(std::getline(marker, mode) && !marker.eof() && mode == "external-redo-v1" &&
                marker.peek() == EOF, "wrong resident mode");
        const auto through = position("witness");
        require((h == 2 || h == 3) && ((live_array && h == 2 && through == 3) ||
                (paired ? through == 4 || through == 5 : through == 5)) &&
                (!live_array || paired) && (!index || paired),
                "wrong fixture receipt");
        Image docs, lsi, tail_docs, tail_lsi;
        replay(0, h, nullptr, nullptr, docs, lsi);
        replay(0, through, nullptr, nullptr, tail_docs, tail_lsi);
        const auto& expected = index ? lsi : docs;
        const auto floor = expected.floor;
        const auto limit = index ? tail_lsi.floor : tail_docs.floor;
        // One index change can require a delete and an insertion.
        require(limit > floor && limit - floor <= (index ? (through == 5 ? 6u : 4u) : 3u), "resident effect budget");
        for (unsigned n = 0; n < h; ++n) {
            const auto name = TableFile::getTableFileName(path, 0, n);
            require(fs::is_regular_file(name) && fs::is_regular_file(name + ".bf"),
                    "missing covered table");
        }
        for (auto name : {"table0000_manifest", "db_manifest"})
            require(fs::is_regular_file(fs::path(path) / name), "missing metadata");
        DB* db = new DB();
        auto* p = db->p;
        auto& cfg = p->dbConfig;
        cfg.readOnly = true;
        try {
            cfg.numL0Partitions = 2;
            cfg.maxEntriesInLogFile = 2;
            cfg.deferRotationManifestForExternalRedo = true;
            cfg.directIoOpt.enabled = false;
            cfg.autoLogFlush = false;
            cfg.bloomFilterBitsPerUnit = 10;
            cfg.useBloomFilterForGet = true;
            p->adjustConfig();
            p->path = path;
            p->fOps = new FileOpsPosix();
            p->mani = new DBManifest(p->fOps);
            check(p->mani->load(path, path + "/db_manifest"), "load DB inventory");
            TableMgrOptions opts;
            opts.path = path;
            opts.dbConfig = &cfg;
            opts.fOps = p->fOps;
            p->tableMgr = new TableMgr(db);
            check(p->tableMgr->init(opts), "load frozen tables");
            require(!p->tableMgr->isCompactionAllowed(), "maintenance allowed");
            TableStats stats;
            TableHierarchy hierarchy;
            check(p->tableMgr->getStats(stats, &hierarchy), "verify receipt");
            require(hierarchy.size() == 1 && hierarchy.at(0).size() == h &&
                    stats.numKvs == floor, "inventory coverage mismatch");
            std::map<uint64_t, uint32_t> actual;
            for (const auto& t : hierarchy.at(0)) actual.emplace(t.tableIdx, t.partitionIdx);
            const auto changed = paired ? get_murmur_hash(SizedBuf(index ? "red/p" : "p"), 2) : 0u;
            require(actual.at(0) == 0 && actual.at(1) == 1 &&
                    (h == 2 || actual.at(2) == changed), "misrouted receipt");
            for (const auto& [key, version] : expected.keys) {
                Record record;
                Record::Holder guard(record);
                record.kv.key = SizedBuf(key);
                check(p->tableMgr->get(nullptr, record, false), "verify sealed key");
                require(record.seqNum == version.second && record.isDel() == (version.first == "-") &&
                        (record.isDel() || record.kv.value.toString() == version.first),
                        "wrong partition contents");
            }
            cfg.readOnly = false;
            p->logMgr = new LogMgr(db);
            check(p->logMgr->initResident(*p->tableMgr, floor, limit, live_array), "bind owner");
            require(p->logMgr->usesAppendArray() == live_array, "wrong resident sequence index");
            check(DBMgr::get()->assignNew(db), "register resident DB");
            return db;
        } catch (...) {
            cfg.readOnly = true;
            p->destroy();
            delete db;
            throw;
        }
    }

    /** Retire just the single installed effect. Only a selected, verified
     * matching table in this DB may cover the pinned head. The two sequence
     * fields are volatile here. No file or recovery receipt is written. */
    static void retireInstalled(DB* db) {
        auto* logs = db->p->logMgr;
        auto* tables = db->p->tableMgr;
        std::lock_guard<std::recursive_mutex> guard(logs->writeMutex);
        uint64_t floor = 0, high = 0;
        require(logs->residentTables == tables && position("CURRENT") == 3 &&
                logs->getLastFlushedSeqNum(floor).ok() && floor == 2 &&
                logs->getMaxSeqNum(high).ok() && high == 4, "wrong handoff owner");
        Record effect, covered;
        Record::Holder h1(effect), h2(covered);
        check(logs->getSN(3, effect), "sealed effect");
        covered.kv.key.alloc(effect.kv.key);
        check(tables->get(nullptr, covered, false), "adopted effect");
        require(covered.seqNum == 3 && covered.kv.value == effect.kv.value &&
                covered.type == effect.type, "different installed effect");
        LogFileInfoGuard head(logs->mani->getLogFileInfoP(0));
        require(!head.empty() && head.file()->getMaxSeqNum() == high,
                "expected one live segment");
        check(head.file()->setSyncedSeqNum(3), "advance volatile coverage");
        check(head.file()->setFlushedSeqNum(3), "retire installed effect");
    }

    /** Serve with a single foreground writer and no maintenance competitors. */
    static void freezeRouting(DB* db) {
        db->p->tableMgr->disallowCompaction();
        require(!db->p->tableMgr->isCompactionAllowed(), "compaction still enabled");
    }

    /** Count images in this pinned directory, independent of the latest root. */
    static size_t images(DB* snapshot) {
        return snapshot->sn->tableList->images.size();
    }

    /** Verify that the sealed key left the live log and the later effect
     * still occupies its original sequence in the same memtable. */
    static void verifyTail(DB* db, const string& sealed) {
        Record rec;
        Record::Holder hold(rec);
        require(db->p->logMgr->get(NOT_INITIALIZED, nullptr, SizedBuf(sealed), rec)
                == Status::KEY_NOT_FOUND, "sealed log still shadows table");
        check(db->p->logMgr->getSN(4, rec), "lookup tail in active log");
        require(rec.kv.key.toString() == "c" && rec.kv.value.toString() == "later",
                "tail overwritten");
    }

    /** Open a sealed output against the live manager, retaining sole ownership
     * until insertion. This test never reopens the disposable live path. */
    static std::unique_ptr<TableFile> prepare(DB* db, const string& store = "docs") {
        auto* mgr = db->p->tableMgr;
        auto file = std::make_unique<TableFile>(mgr);
        file->setLogger(mgr->myLog);
        check(file->load(0, 2, "next/" + store + "/table0000_00000002", mgr->opt.fOps, {}),
              "load prepared immutable L0");
        return file;
    }

    /** Publish one run without replacing the raw manifest pointer. L0Lock
     * serializes writers. Existing readers still find COMPACT_SRC and the
     * log covers the new effect until after addTableFile releases directoryLock.
     * On rejection the caller keeps the prior view and must abandon this live
     * inventory. Only the failure control supplies an absent target level. */
    static Status adopt(DB* db, std::unique_ptr<TableFile> file, const Image& gap,
                        uint32_t partition = 0, size_t level = 0) {
        auto* mgr = db->p->tableMgr;
        std::lock_guard<std::mutex> writer(mgr->L0Lock);
        require(!mgr->isCompactionAllowed() && file->getNumber() == 2, "unsafe adoption");
        std::list<TableInfo*> old;
        check(mgr->mani->getL0Tables(partition, old), "get previous normal");
        const bool ready = old.size() == 1 && old.front()->isNormal() && old.front()->number == partition;
        if (ready) old.front()->setCompactSrc();
        for (auto* t : old) t->done();
        require(ready, "stale live inventory");
        if (!db->p->logMgr->usesAppendArray()) {
            Record absent;
            Record::Holder hold(absent);
            require(db->p->logMgr->get(NOT_INITIALIZED, nullptr, SizedBuf("p"), absent)
                        == Status::KEY_NOT_FOUND, "old key masked by log");
        }
        verify_points({db}, gap);
        mgr->mani->adjustMaxTableNumber(2);
        const auto installed = mgr->mani->addTableFile(level, partition, {}, file.get());
        if (installed.ok()) file.release();
        return installed;
    }

    /** Only the serialized fixture writer may extend a pathless ceiling after Native
     * witnesses the entire next write set. No speculative or partial sets qualify. */
    static void extend(DB* db, uint64_t prior, uint64_t next) {
        auto* logs = db->p->logMgr;
        std::lock_guard<std::recursive_mutex> lock(logs->writeMutex);
        require(logs->isResident() && logs->usesAppendArray() && logs->residentLimit == prior &&
                next > prior && next - prior <= 2, "invalid witnessed advance");
        logs->residentLimit = next;
    }

    /** Undo only the fixture's unselected L0 insertion. With a single installer
     * and no compaction, the two predecessor files are still live and every
     * accepted effect remains in the pathless logs. An unexpected directory
     * stops the owner instead of exposing a speculative generation. */
    static void restoreParent(DB* db, uint32_t partition, bool installed) {
        auto* mgr = db->p->tableMgr;
        std::lock_guard<std::mutex> writer(mgr->L0Lock);
        uint64_t floor = 0;
        require(position("CURRENT") == 2 && !mgr->isCompactionAllowed() &&
                db->p->logMgr->isResident() && db->getLastFlushedSeqNum(floor).ok() && floor == 2,
                "cannot restore selected or retired table");
        std::list<TableInfo*> tables;
        check(mgr->mani->getL0Tables(partition, tables), "pin unselected directory");
        TableInfo* prior = nullptr;
        TableInfo* added = nullptr;
        for (auto* table : tables) {
            if (table->number == partition && table->isSrc()) prior = table;
            if (table->number == 2 && table->isNormal()) added = table;
        }
        const bool expected = tables.size() == (installed ? 2u : 1u) && prior && bool(added) == installed;
        Status result;
        if (expected) {
            if (added) result = mgr->mani->removeTableFile(0, added);
            if (result.ok()) prior->setNormal();
        }
        // The last reference may destroy the abandoned file. No predecessor is removed.
        for (auto* table : tables) table->done();
        require(expected && result.ok(), "unexpected resident rollback inventory");
    }

    /** The paired writer calls this after old snapshots release. The first log file
     * contains the entire cut, and only the document file may include one later effect.
     * Retirement changes volatile coverage only, never the retained redo inventory. */
    static void retirePairHead(DB* db, uint64_t bound) {
        auto* logs = db->p->logMgr;
        std::lock_guard<std::recursive_mutex> lock(logs->writeMutex);
        LogFileInfoGuard head(logs->mani->getLogFileInfoP(0));
        require(position("CURRENT") == 3 && logs->isResident() && logs->usesAppendArray() &&
                !head.empty() && head.file()->getFlushedSeqNum() == 2 &&
                head.file()->getMaxSeqNum() == 4 && (bound == 3 || bound == 4), "wrong paired head");
        std::list<Record*> batch;
        check(head.file()->getLogsToFlush(bound, batch, true), "read installed prefix");
        uint64_t seq = 2;
        for (auto* effect : batch) {
            Record covered;
            Record::Holder hold(covered);
            covered.kv.key.alloc(effect->kv.key);
            check(db->p->tableMgr->get(nullptr, covered, false), "read installed table");
            require(effect->seqNum == ++seq && covered.seqNum == seq && covered.type == effect->type &&
                    covered.meta == effect->meta && covered.kv.value == effect->kv.value,
                    "installed effect differs from pinned prefix");
        }
        require(seq == bound, "partial paired head");
        check(head.file()->setSyncedSeqNum(bound), "advance paired sync");
        check(head.file()->setFlushedSeqNum(bound), "advance paired coverage");
        uint64_t floor = 0;
        check(db->getLastFlushedSeqNum(floor), "read paired floor");
        require(floor == bound, "wrong paired coverage");
    }

    /** Borrow (parent, bound] from the pinned files without copying payloads.
     * The caller keeps the snapshot open through setBatch. No overwrite,
     * purge, automatic flush, or concurrent unpin is allowed in this test. */
    static std::list<Record*> borrow(DB* view, uint64_t parent, uint64_t bound) {
        require(view->sn && view->sn->chkNum == bound && view->sn->logList,
                "snapshot bound mismatch");
        std::list<Record*> batch;
        for (auto* info : *view->sn->logList) {
            if (info->file->getMaxSeqNum() <= parent) continue;
            check(info->file->getLogsToFlush(bound, batch, true), "gather pinned file");
        }
        while (!batch.empty() && batch.front()->seqNum <= parent) batch.pop_front();
        auto seq = parent;
        for (auto* rec : batch)
            require(rec->seqNum == ++seq && !rec->isCmd(), "hole in physical batch");
        require(seq == bound, "incomplete physical batch");
        return batch;
    }
};
}

/** Own a snapshot until the staging worker finishes. The single foreground
 * writer captures both handles between logical write sets. */
struct Cut {
    /** The DB owns the pinned log files behind this snapshot handle. */
    DB* view = nullptr;
    /** Store-local high water mark sampled before foreground apply resumes. */
    uint64_t bound = 0;

    /** Capture without copying any record payload. Fail on either API error. */
    explicit Cut(DB* live) {
        check(live->getMaxSeqNum(bound), "capture local bound");
        check(live->openSnapshot(&view), "capture log pins");
    }
    /** Pins have one owner for the lifetime of the staging job. */
    Cut(const Cut&) = delete;
    /** No reassignment while a worker may hold borrowed pointers. */
    Cut& operator=(const Cut&) = delete;
    /** Drop the snapshot only after every worker has joined. */
    ~Cut() {
        if (!DB::close(view).ok()) _exit(97);
    }
};

/** Verify a complete logical view, including old and new index tombstones. */
static void check_pair(DB* docs, DB* lsi, unsigned h) {
    Image d, i;
    replay(0, h, nullptr, nullptr, d, i);
    verify_points({docs}, d);
    verify_points({lsi}, i);
}

/** Hold both snapshot pins through optional publication. The worker can
 * simulate abrupt process loss after the first store is durable. */
static void stage_overlap(DB* docs, DB* lsi, bool crash = false,
                          const std::function<void()>& publish = {},
                          const std::function<void()>& advance = {}) {
    {
        Cut doc(docs), index(lsi);
        require(doc.bound == 3 && index.bound == 4, "wrong sealed bounds");
        std::promise<void> parked, resume;
        auto started = parked.get_future();
        auto proceed = resume.get_future();
        /** Borrow index pointers before H=4 and verify their identity after rotation.
         * Timeouts turn worker or writer failures into test failures. */
        auto worker = std::async(std::launch::async, [&] {
            stage_store("docs", false, jungle::checker::Checker::borrow(doc.view, 2, doc.bound));
            auto batch = jungle::checker::Checker::borrow(index.view, 2, index.bound);
            if (crash) {
                persist("next");
                _exit(43);
            }
            parked.set_value();
            require(proceed.wait_for(std::chrono::seconds(30)) == std::future_status::ready,
                    "foreground writer did not resume staging");
            proceed.get();
            require(batch == jungle::checker::Checker::borrow(index.view, 2, index.bound),
                    "pinned index record pointers changed");
            stage_store("lsi", false, std::move(batch));
        });
        require(started.wait_for(std::chrono::seconds(30)) == std::future_status::ready,
                "document stage did not park");
        started.get();
        if (advance) advance();
        Image later_docs, later_index;
        replay(3, 4, docs, lsi, later_docs, later_index);
        uint64_t doc_tail = 0, index_tail = 0;
        check(docs->getMaxSeqNum(doc_tail), "latest doc bound");
        check(lsi->getMaxSeqNum(index_tail), "latest index bound");
        require(doc_tail == 4 && index_tail == 6, "incomplete foreground set");
        check_pair(doc.view, index.view, 3);
        check_pair(docs, lsi, 4);
        jungle::Record beyond;
        jungle::Record::Holder holder(beyond);
        const auto unavailable = advance ? Status::SEQINDEX_UNAVAILABLE : Status::KEY_NOT_FOUND;
        require(doc.view->getRecord(4, beyond) == unavailable &&
                index.view->getRecord(5, beyond) == unavailable,
                "snapshot crossed seal");
        require(position("CURRENT") == 2 && !fs::exists("next/lsi"), "early publication");
        resume.set_value();
        worker.get();
        if (publish) publish();
        check_pair(doc.view, index.view, 3);
        check_pair(docs, lsi, advance ? position("witness") : 4);
        require(!other_bytes && protected_opens >= 4, "payload write or missing source guards");
        fprintf(stderr, "parked H3 docs=3 index=4, applied H4 docs=4 index=6, payload bytes=%zu\n",
                other_bytes.load());
    }
}

/** Drive real foreground memtables independently of the read-only base.
 * Park after writing docs while holding the sealed index pointers. */
static void overlap_apply() {
    require(fs::create_directory("active") && fs::create_directory("next"), "new overlap dirs");
    auto* docs = open_store("active/docs");
    auto* lsi = open_store("active/lsi");
    Image d, i;
    require(position("witness") >= 4 && position("CURRENT") == 2, "unwitnessed apply");
    replay(0, 3, docs, lsi, d, i);
    stage_overlap(docs, lsi);
    // The independent foreground tail is disposable. Normal close would
    // synchronize it and would obscure what the sealed table job wrote.
    _exit(0);
}

/** Verify routing, floors and absence of the later rewrite in both stores. */
static void check_overlap() {
    auto* docs = open_store("next/docs", true);
    auto* lsi = open_store("next/lsi", true);
    check_pair(docs, lsi, 3);
    for (auto* db : {docs, lsi}) {
        const uint64_t bound = db == docs ? 3 : 4;
        uint64_t seq = 0;
        check(db->getMaxSeqNum(seq), "candidate maximum");
        require(seq == bound, "candidate includes later effects");
        check(db->getLastFlushedSeqNum(seq), "candidate coverage");
        require(seq == bound, "wrong coverage");
        jungle::DBStats stats;
        jungle::DBStatsOptions opts;
        opts.getTableHierarchy = true;
        check(db->getStats(stats, opts), "candidate routing");
        require(stats.tableHierarchy.at(0).size() == 3 && stats.numKvs == bound,
                "unexpected physical effects");
        check(DB::close(db), "close sealed reader");
    }
}

/** Update p and then reverse the update, so both the document and every
 * affected index key disagree between the captured cut and the latest view. */
static void overlap_redo() {
    string value = "blue";
    while (jungle::get_murmur_hash(jungle::SizedBuf(value + "/p"), 2) != 1) {
        require(value.size() < 32, "cannot find same-partition index update");
        value += "x";
    }
    write_file("redo", "1 p - red\n2 c - teal\n3 p red " + value + "\n4 p " + value + " red\n5 z - speculative\n");
    write_file("witness", "4");
    persist(".");
}

/** Check staging from an ordinary pair of foreground stores. */
static void overlap_test() {
    overlap_redo();
    require(fs::create_directory("base"), "base dir");
    run("base", 0, 2, Mode::Build);
    write_file("CURRENT", "2");
    persist(".");
    frozen = true;
    const auto oracle = predecessor_bytes();
    inventory_phase(Phase::Overlap);
    persist("next");
    const int fd = open(".", O_RDONLY | O_DIRECTORY);
    require(fd >= 0 && !fsync(fd) && !close(fd), "sync overlap directory");
    inventory_phase(Phase::Recover);
    inventory_phase(Phase::CheckOverlap);
    require(select_inventory() && position("CURRENT") == 3, "select sealed pair");
    inventory_phase(Phase::CheckOverlap);
    require(predecessor_bytes() == oracle, "modified predecessor");
}

/** Reconstruct the logical oracle for the single-document-store experiment. */
static Image documents(unsigned h) {
    Image d, unused;
    replay(0, h, nullptr, nullptr, d, unused);
    return d;
}

/** Exercise an ordinary table-backed prefix callback while the same DB adopts
 * a new run. Neither the callback nor the old snapshots own the new table. */
static void publish_live(DB* db, std::unique_ptr<jungle::TableFile> output) {
    using jungle::checker::Checker;
    Cut before(db);
    require(Checker::images(before.view) == 2, "wrong prior directory");
    std::promise<void> entered, release;
    auto started = entered.get_future();
    auto resume = release.get_future();
    /** Hold an actual table reader across source status and directory changes. */
    auto reader = std::async(std::launch::async, [&] {
        /** The p prefix exists exclusively on the table being demoted. */
        auto callback = [&](const jungle::SearchCbParams& p) {
            entered.set_value();
            require(resume.wait_for(std::chrono::seconds(30)) == std::future_status::ready,
                    "publisher stalled");
            require(p.rec.seqNum == 1 && p.rec.kv.value.toString() == "red",
                    "prefix source invalidated");
            return jungle::SearchCbDecision::STOP;
        };
        return db->getRecordsByPrefix(jungle::SizedBuf("p"), callback);
    });
    require(started.wait_for(std::chrono::seconds(30)) == std::future_status::ready,
            "prefix callback missing");
    require(position("CURRENT") == 2 && position("witness") >= 3, "obsolete candidate");
    require(select_inventory(), "selector lost parent");
    check(Checker::adopt(db, std::move(output), documents(4)), "adopt prepared table");
    Cut after(db);
    require(Checker::images(before.view) == 2 && Checker::images(after.view) == 3,
            "stale or modified snapshot directory");
    release.set_value();
    check(reader.get(), "finish prefix");
    // The ordinary foreground WAL is a control. Retire only after the
    // selected output is both durable and reachable from ordinary reads.
    jungle::FlushOptions retire;
    retire.purgeOnly = true;
    if (resident_case) {
        require(!db->flushLogs(retire, 3).ok(), "generic purge accepted");
        Checker::retireInstalled(db);
    } else check(db->flushLogs(retire, 3), "retire covered prefix");
    uint64_t floor = 0;
    check(db->getLastFlushedSeqNum(floor), "retired floor");
    require(floor == 3, "advanced into active tail");
    verify_points({db}, documents(4));
    verify_points({before.view}, documents(4));
    verify_points({after.view}, documents(4));
}

/** Use one foreground DB from apply through publication and further writes.
 * The selected root is the only recovery target. The live path is scratch. */
static void adopt_live() {
    using jungle::checker::Checker;
    require(fs::create_directory("next"), "candidate directory");
    DB* db = nullptr;
    if (resident_case) {
        require(position("CURRENT") == 2, "wrong resident parent");
        db = Checker::resident("base/docs", 2);
        reject_ordinary("base/docs");
    } else {
        require(fs::create_directory("live"), "new directories");
        link_inventory("base/docs", "live/docs");
        // Only the empty baseline segment and log metadata are private to this
        // writer. Existing table and Bloom data are protected by the open guards.
        for (auto name : {"log0000_manifest", "log0000_manifest.bak", "log0000_00000000"})
            fs::copy_file(fs::path("base/docs") / name, fs::path("live/docs") / name);
        jungle::DBConfig cfg;
        cfg.numL0Partitions = 2;
        cfg.autoLogFlush = false;
        cfg.directIoOpt.enabled = false;
        cfg.bloomFilterBitsPerUnit = 10;
        cfg.useBloomFilterForGet = true;
        check(DB::open(&db, "live/docs", cfg), "open live writer");
    }
    Checker::freezeRouting(db);
    {
        Cut old(db);
        require(old.bound == 2, "wrong initial floor");
        Image d, unused;
        replay(2, 3, db, nullptr, d, unused);
        Cut sealed(db);
        require(sealed.bound == 3, "wrong cut");
        auto batch = Checker::borrow(sealed.view, 2, sealed.bound);
        require(batch.size() == 1 && jungle::get_murmur_hash(batch.front()->kv.key, 2) == 0,
                "unexpected touched partition");
        const auto key = batch.front()->kv.key.toString();
        stage_store("docs", false, std::move(batch), resident_case ? "base" : "live");
        check(db->set(jungle::KV("c", "later")), "advance foreground");
        if (resident_case) {
            require(!db->sync(true).ok(), "sync accepted");
            jungle::FlushOptions direct;
            direct.beyondLastSync = true;
            require(!db->flushLogs(direct, 4).ok(), "in-place resident flush accepted");
        }
        else check(db->sync(true), "sync control WAL");
        persist("next");
        const int fd = open(".", O_RDONLY | O_DIRECTORY);
        require(fd >= 0 && !fsync(fd) && !close(fd), "sync staged root");
        selected_reader = true;
        DB* candidate = resident_case ? Checker::resident("next/docs", 3) : open_store("next/docs", true);
        verify_points({candidate}, documents(3));
        uint64_t coverage = 0;
        check(candidate->getLastFlushedSeqNum(coverage), "candidate flush floor");
        require(coverage == 3, "candidate lacks sealed coverage");
        check(DB::close(candidate), "close verification reader");
        auto output = Checker::prepare(db);
        verify_points({db}, documents(4));
        publish_live(db, std::move(output));
        Checker::verifyTail(db, key);
        verify_points({db}, documents(4));
        verify_points({old.view}, documents(2));
        verify_points({sealed.view}, documents(3));
        jungle::Record missing;
        jungle::Record::Holder hold(missing);
        require(old.view->getRecordByKey(key, missing) == Status::KEY_NOT_FOUND,
                "new table leaked into old view");
        check(db->set(jungle::KV("z", "post")), "write after adoption");
        uint64_t high = 0;
        check(db->getMaxSeqNum(high), "foreground maximum");
        require(high == 5, "lost active sequence");
        verify_points({db}, documents(5));
        verify_points({sealed.view}, documents(3));
        if (resident_case) {
            require(db->set(jungle::KV("bad", "six")) == Status::INVALID_SEQNUM, "exceeded witness");
            jungle::DBStats stats;
            check(db->getStats(stats), "resident rotation stats");
            require(stats.maxLogIndex == 1, "resident rotation not exercised");
            require(!headers && !markers && !other_bytes, "resident segment activity");
        }
        fprintf(stderr, "adopted H3, retained seq 4, continued through 5, control WAL bytes %zu\n",
                other_bytes.load());
    }
    check(DB::close(db), "close live");
}

/** Build the prior root, run the live transition or independently reopen
 * both immutable cuts without relying on the foreground WAL. */
static void live_phase(Phase phase) {
    if (phase == Phase::Seed) {
        if (resident_case) return seed_resident();
        DB* db = open_store("base/docs");
        Image docs, unused;
        replay(0, 2, db, nullptr, docs, unused);
        check(seal(db, docs), "seal base");
        check(DB::close(db), "close base");
    } else if (phase == Phase::Adopt) {
        adopt_live();
    } else {
        require(position("CURRENT") == 3, "incorrect durable selector");
        for (auto h : {2u, 3u}) {
            const string path = h == 2 ? "base/docs" : "next/docs";
            if (resident_case) reject_ordinary(path);
            DB* db = resident_case ? jungle::checker::Checker::resident(path, h) : open_store(path, true);
            verify_points({db}, documents(h));
            uint64_t seq = 0;
            check(db->getMaxSeqNum(seq), "reopened maximum");
            require(seq == h, "foreground leaked into reopened root");
            check(db->getLastFlushedSeqNum(seq), "reopened coverage");
            require(seq == h, "reopened coverage mismatch");
            jungle::Record missing;
            jungle::Record::Holder hold(missing);
            require(db->getRecordByKey("z", missing) == Status::KEY_NOT_FOUND,
                    "unsealed post-adoption effect persisted");
            if (resident_case && h == position("CURRENT")) {
                Image d, unused;
                replay(h, position("witness"), db, nullptr, d, unused);
                verify_points({db}, documents(5));
                check(db->getMaxSeqNum(seq), "replayed maximum");
                require(seq == 5, "missing external suffix");
                fprintf(stderr, "resident replay H3 to H5 verified\n");
            }
            check(DB::close(db), "close recovery root");
            if (resident_case) reject_ordinary(path);
        }
    }
}

/** One touched hash with an existing key and one unaffected partition.
 * Only the resident variant replays the foreground suffix on restart. */
static void live_test() {
    string key = "s";
    while (jungle::get_murmur_hash(jungle::SizedBuf(key), 2)) {
        require(key.size() < 32, "no matching hash");
        key += "s";
    }
    write_file("redo", "1 p - red\n2 c - teal\n3 " + key +
               " - fresh\n4 c teal later\n5 z - post\n");
    write_file("witness", "5");
    require(fs::create_directory("base"), "base directory");
    persist(".");
    inventory_phase(Phase::Seed);
    write_file("CURRENT", "2");
    persist(".");
    frozen = true;
    inventory_phase(Phase::Adopt);
    for (auto name : {"table0000_00000000", "table0000_00000000.bf",
                      "table0000_00000001", "table0000_00000001.bf"})
        require(fs::equivalent(fs::path("base/docs") / name, fs::path("next/docs") / name),
                "inherited table replaced");
    fs::remove_all("live");
    inventory_phase(Phase::Reopen);
}
