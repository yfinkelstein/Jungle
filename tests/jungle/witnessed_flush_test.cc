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

/**
 * Linux-only, single-writer checkpoint experiment. The parent never starts
 * Jungle. Every child opens private outputs or read-only inputs and can die without close.
 * This local redo fixture does not implement consensus or power-loss testing.
 */
#include <libjungle/jungle.h>

#include <atomic>
#include <cstdio>
#include <cstring>
#include <dlfcn.h>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <map>
#include <stdexcept>
#include <vector>
#include <sys/wait.h>
#include <unistd.h>

namespace fs = std::filesystem;
using jungle::DB;
using jungle::Status;
using std::string;

/** Count successful segment writes, including headers of subsequently retired files. */
static std::atomic<size_t> headers{0};
/** The normal close path may append a 16-byte flush marker to an existing segment. */
static std::atomic<size_t> markers{0};
/** The POSIX serializer issues the flag word and its sequence as separate appends. */
static thread_local int marker_fd = -1;
/** Any segment bytes other than recognized metadata violate this experiment. */
static std::atomic<size_t> other_bytes{0};
/** Fault a single process's index Bloom barrier before its final table commit. */
static std::atomic<bool> fail_index{false};
/** Set before starting writers, limiting the delta fault to partition zero. */
static bool one_partition = false;
/** A successful negative control must reach the filesystem fault. */
static std::atomic<unsigned> faults{0};

/** Resolve a live Linux descriptor into caller-owned scratch space. */
static const char* path_of(int fd, char (&path)[4096]) {
    char link[64];
    snprintf(link, sizeof(link), "/proc/self/fd/%d", fd);
    const auto n = readlink(link, path, sizeof(path) - 1);
    if (n < 0) _exit(91);
    path[n] = 0;
    return path;
}

/** Observe the POSIX segment sink without including log-manifest writes. */
extern "C" ssize_t pwrite(int fd, const void* data, size_t size, off_t offset) {
    using Write = ssize_t (*)(int, const void*, size_t, off_t);
    static auto write_at = reinterpret_cast<Write>(dlsym(RTLD_NEXT, "pwrite"));
    const auto n = write_at(fd, data, size, offset);
    if (n <= 0) return n;
    char path[4096];
    const auto* name = strrchr(path_of(fd, path), '/');
    if (name && !strncmp(name, "/log0000_", 9) && name[9] >= '0' && name[9] <= '9') {
        if (!offset && n == 12 && !memcmp(data, "\xaa\xbb\xcc\xdd\xee\xff\xab\xcc", 8)) {
            ++headers;
        } else if (offset >= 12 && (offset - 12) % 16 == 0 && n == 8 &&
                   !memcmp(data, "\x01\0\0\0\0\0\0\0", 8)) {
            marker_fd = fd;
        } else if (offset >= 20 && (offset - 20) % 16 == 0 && n == 8 && marker_fd == fd) {
            marker_fd = -1;
            ++markers;
        } else {
            other_bytes += n;
        }
    }
    return n;
}

/** Fail only the LSI sidecar barrier, after the document flush has succeeded. */
extern "C" int fsync(int fd) {
    using Sync = int (*)(int);
    static auto sync_fd = reinterpret_cast<Sync>(dlsym(RTLD_NEXT, "fsync"));
#ifdef BOUNDED_INVENTORY
    /** Fault a single fresh table after its initial empty Bloom save. */
    extern std::atomic<bool> fail_fresh;
    if (fail_fresh) {
        char path[4096];
        if (strstr(path_of(fd, path), "table0000_00000002.bf")) {
            ++faults;
            errno = EIO;
            return -1;
        }
    }
#endif
    if (fail_index) {
        char path[4096];
        if (strstr(path_of(fd, path), "/lsi/table0000_") && strstr(path, ".bf") &&
            (!one_partition || strstr(path, "table0000_00000000.bf"))) {
            ++faults;
            errno = EIO;
            return -1;
        }
    }
    return sync_fd(fd);
}

/** Fail closed on any missing invariant, leaving the candidate unpublished. */
static void require(bool ok, const string& what) {
    if (!ok) throw std::runtime_error(what);
}

/** Preserve Jungle's storage error when a fixture operation fails. */
static void check(Status s, const string& what) {
    if (!s.ok()) throw std::runtime_error(what + " " + s.toString());
}

/** Flush staged files and their containing directories in child-first order. */
static void persist(const fs::path& path) {
    if (fs::is_directory(path)) {
        for (const auto& child : fs::directory_iterator(path)) persist(child.path());
    }
    const int fd = open(path.c_str(), O_RDONLY | O_CLOEXEC);
    require(fd >= 0, "open for sync " + path.string());
    const auto result = fsync(fd);
    require(!close(fd) && !result, "sync " + path.string());
}

/** Write complete fixture metadata, with durability established by persist(). */
static void write_file(const fs::path& path, const string& contents) {
    std::ofstream out(path);
    out << contents;
    out.close();
    require(out.good(), "write " + path.string());
}

/** Each database has its own sequence allocator. A dash denotes a tombstone. */
struct Image {
    /** Last local sequence, including rewrites and deletes. */
    uint64_t floor = 0;
    /** Last expected value and sequence for every physical key in the fixture. */
    std::map<string, std::pair<string, uint64_t>> keys;

    /** Fresh delta stores must continue the previous local sequence space. */
    bool explicit_sequence = false;

    /** Replay exactly one physical effect, optionally materializing it in Jungle. */
    void effect(DB* db, const string& key, const string& value) {
        keys[key] = {value, ++floor};
        if (db) {
            if (explicit_sequence) {
                if (value == "-") check(db->delSN(floor, jungle::SizedBuf(key)), "delta delete");
                else check(db->setSN(floor, jungle::KV(key, value)), "delta put");
            } else if (value == "-") check(db->del(jungle::SizedBuf(key)), "delete " + key);
            else check(db->set(jungle::KV(key, value)), "put " + key);
        }
    }

    /** Verify live values and physical tombstones, including sequence reuse after reopen. */
    void verify(DB* db) const {
        jungle::DBStats stats;
        jungle::DBStatsOptions options;
        options.getTableHierarchy = true;
        check(db->getStats(stats, options), "read partition inventory");
        // The fixture uses only L0. ForestDB stores Jungle tombstones as documents.
        require(stats.numKvs == keys.size(), "unexpected physical key count");
        const auto& tables = stats.tableHierarchy.at(0);
        require(tables.size() == 2 && tables.front().partitionIdx != tables.back().partitionIdx &&
                tables.front().partitionIdx < 2 && tables.back().partitionIdx < 2, "missing L0 partition");
        uint64_t seq = 0;
        check(db->getMaxSeqNum(seq), "read floor");
        require(seq == floor, "wrong local sequence floor " + std::to_string(seq));
        check(db->getLastFlushedSeqNum(seq), "read flush boundary");
        require(seq == floor, "wrong flush boundary " + std::to_string(seq) + " expected " + std::to_string(floor));
        for (const auto& [key, expected] : keys) {
            jungle::Record rec;
            jungle::Record::Holder hold(rec);
            const bool deleted = expected.first == "-";
            check(db->getRecordByKey(key, rec, deleted), "lookup " + key);
            require(rec.seqNum == expected.second && rec.isDel() == deleted &&
                    (deleted || rec.kv.value.toString() == expected.first), "wrong version " + key);
        }
    }
};

/** Apply complete document and index changes only in (base, cut], reconstructing
 * the oracle for the entire prefix from retained redo. No caller can interleave. */
static void replay(unsigned base, unsigned cut, DB* docs, DB* lsi, Image& d, Image& i) {
    std::ifstream redo("redo");
    for (unsigned lsn = 1; lsn <= cut; ++lsn) {
        unsigned number;
        string key, old_value, new_value;
        require((redo >> number >> key >> old_value >> new_value) && number == lsn, "missing redo");
        DB* index = lsn > base ? lsi : nullptr;
        d.effect(lsn > base ? docs : nullptr, key, new_value);
        if (old_value != "-") i.effect(index, old_value + "/" + key, "-");
        if (new_value != "-") i.effect(index, new_value + "/" + key, key);
        if (lsn == base && d.explicit_sequence) {
            // Keep local sequence floors but verify only newly written keys.
            d.keys.clear();
            i.keys.clear();
        }
    }
}

/** Isolate exact cuts from the ordinary automatic flush and compaction workers. */
static DB* open_store(const fs::path& path, bool read_only = false) {
    jungle::DBConfig cfg;
    cfg.readOnly = read_only;
    cfg.directIoOpt.enabled = false;
    cfg.deferRotationManifestForExternalRedo = true;
    cfg.maxEntriesInLogFile = 2;
    cfg.numL0Partitions = 2;
    cfg.maxParallelWritesPerJob = 2;
    cfg.bloomFilterBitsPerUnit = 10;
    cfg.useBloomFilterForGet = true;
    DB* db = nullptr;
    check(DB::open(&db, path.string(), cfg), "open " + path.string());
    return db;
}

/** Cut at an already witnessed complete prefix. The only writer stays paused
 * between sampling the local maximum and checking the direct table flush. */
static Status seal(DB* db, const Image& image) {
    uint64_t seq;
    check(db->getMaxSeqNum(seq), "capture tail");
    require(seq == image.floor, "tail differs from witnessed replay");
    jungle::FlushOptions options;
    options.beyondLastSync = true;
    const auto status = db->flushLogs(options, seq);
    if (status.ok()) image.verify(db);
    return status;
}

/** The failure control exits without closing either database. */
enum class Mode { Build, Crash, Check, CheckMixed, Delta, FailDelta, VerifyChain };

/** Check a complete read-only chain in a fresh child, throwing on any mismatch. */
static void verify_chain(unsigned cut);

/** Read the separately persisted local commit witness or installed checkpoint. */
static unsigned position(const fs::path& path) {
    unsigned value;
    std::ifstream in(path);
    require(bool(in >> value), "read " + path.string());
    return value;
}

/** Run only in the forked process. Verify an old cut before applying newer
 * records, or demonstrate that the mutated in-place pair no longer matches it. */
static void exercise(const fs::path& work, unsigned base, unsigned cut, Mode mode) {
    require(base <= cut && cut <= position("witness"), "unwitnessed cut");
    one_partition = mode == Mode::FailDelta;
    jungle::GlobalConfig global;
    global.numFlusherThreads = 0;
    global.numCompactorThreads = 0;
    global.numTableWriters = 1;
    check(jungle::init(global), "init");
    if (mode == Mode::VerifyChain) {
        verify_chain(cut);
        check(jungle::shutdown(), "shutdown reader");
        return;
    }
    const bool delta = mode == Mode::Delta || mode == Mode::FailDelta;
    const bool crash = mode == Mode::Crash || mode == Mode::FailDelta;
    DB* docs = open_store(work / "docs");
    DB* lsi = open_store(work / "lsi");
    if (base && !delta) {
        Image old_docs, old_lsi;
        replay(0, base, nullptr, nullptr, old_docs, old_lsi);
        if (mode == Mode::CheckMixed) {
            Image newer, unused;
            replay(0, cut, nullptr, nullptr, newer, unused);
            newer.verify(docs);
            old_lsi.verify(lsi);
        } else {
            old_docs.verify(docs);
            old_lsi.verify(lsi);
        }
    }
    if (mode == Mode::Build || crash || delta) {
        Image d, i;
        d.explicit_sequence = i.explicit_sequence = delta;
        replay(base, cut, docs, lsi, d, i);
        check(seal(docs, d), "document seal");
        fail_index = crash;
        const auto result = seal(lsi, i);
        if (crash) {
            require(!result.ok() && faults && (!delta || faults == 1) && !other_bytes, "expected LSI failure without WAL payload");
            fprintf(stderr, "crash before close: %zu header bytes, %zu marker bytes, %zu other segment bytes\n",
                    headers.load() * 12, markers.load() * 16, other_bytes.load());
            _exit(42);
        }
        check(result, "index seal");
    }
    check(DB::close(docs), "close docs");
    check(DB::close(lsi), "close lsi");
    check(jungle::shutdown(), "shutdown");
    fprintf(stderr, "%s %u -> %u: %zu header bytes, %zu marker bytes, %zu other segment bytes\n",
            work.c_str(), base, cut, headers.load() * 12, markers.load() * 16, other_bytes.load());
    require(!other_bytes && marker_fd < 0 && (mode != Mode::Build || headers >= 2),
            "unexpected segment write or missing trace");
}

/** Fork before starting any Jungle threads. Never mistake an unexpected signal
 * or a failed assertion for the intentional pre-close crash. */
static void run(const fs::path& work, unsigned base, unsigned cut, Mode mode) {
    const auto pid = fork();
    require(pid >= 0, "fork");
    if (!pid) {
        try {
            exercise(work, base, cut, mode);
            _exit(0);
        } catch (const std::exception& e) {
            fprintf(stderr, "%s mode %d: %s\n", work.c_str(), int(mode), e.what());
            _exit(1);
        }
    }
    int status;
    require(waitpid(pid, &status, 0) == pid && WIFEXITED(status) &&
            WEXITSTATUS(status) == ((mode == Mode::Crash || mode == Mode::FailDelta) ? 42 : 0), "child " + work.string());
}

/** Never open installed generations for writing. A fresh copy is the complete
 * recovery base, including both table inventories and local sequence floors. */
static void stage(const fs::path& work, unsigned base) {
    require(!fs::exists(work), "candidate already exists");
    if (base) fs::copy("cut-" + std::to_string(base), work, fs::copy_options::recursive);
    else require(fs::create_directory(work), "fresh stage");
}

/** Reopen the closed candidate before publication. Retain every old generation
 * and all redo. CURRENT is the only recovery selector, even if another cut exists. */
static bool publish(unsigned cut) {
    const auto base = fs::exists("CURRENT") ? position("CURRENT") : 0;
    if (cut <= base || cut > position("witness")) return false;
    const fs::path work = "cut-" + std::to_string(cut);
    // Fresh, two-partition L0 with compaction disabled has exactly these files.
    // Fail before a normal writable open can recreate a missing inventory.
    for (auto db : {"docs", "lsi"}) {
        for (auto table : {"table0000_00000000", "table0000_00000001", "table0000_manifest",
                           "log0000_manifest", "db_manifest"}) {
            if (!fs::is_regular_file(work / db / table)) return false;
        }
    }
    run(work, cut, cut, Mode::Check);
    persist(work);
    write_file("NEXT", std::to_string(cut));
    persist("NEXT");
    const int fd = open(".", O_RDONLY | O_DIRECTORY);
    require(fd >= 0 && !fsync(fd), "persist candidate directory");
    fs::rename("NEXT", "CURRENT");
    require(!fsync(fd) && !close(fd), "persist installed cut");
    return true;
}

/** Synchronously advance one immutable generation using a private working copy. */
static void install(unsigned cut) {
    const auto base = fs::exists("CURRENT") ? position("CURRENT") : 0;
    require(base < cut && cut <= position("witness"), "invalid cut");
    const string work = "cut-" + std::to_string(cut);
    stage(work, base);
    run(work, base, cut, Mode::Build);
    require(publish(cut), "rejected checkpoint");
}

/** Each completed output has a unique name in this single-writer fixture. */
static fs::path delta_path(unsigned cut) {
    return "delta-" + std::to_string(cut);
}

/** Read the immutable parent link and both local sequence floors. */
static unsigned parent_of(unsigned cut, uint64_t& docs, uint64_t& lsi) {
    std::ifstream in(delta_path(cut) / "receipt");
    unsigned parent, self;
    require((in >> self >> parent >> docs >> lsi) && self == cut && parent < cut,
            "invalid receipt");
    return parent;
}

/** Stop on the first physical version, including deletes. Only genuine misses
 * permit fallback. Older stores remain open until the entire oracle is checked. */
static void verify_points(const std::vector<DB*>& chain, const Image& expected) {
    for (const auto& [key, version] : expected.keys) {
        bool found = false;
        for (auto* db : chain) {
            jungle::Record meta;
            jungle::Record::Holder hold(meta);
            const auto s = db->getRecordByKey(key, meta, true);
            if (s == Status::KEY_NOT_FOUND) continue;
            check(s, "read metadata " + key);
            require(meta.seqNum == version.second && meta.isDel() == (version.first == "-"),
                    "stale version " + key);
            if (!meta.isDel()) {
                jungle::Record rec;
                jungle::Record::Holder value(rec);
                check(db->getRecordByKey(key, rec), "read value " + key);
                require(rec.kv.value.toString() == version.first, "wrong value " + key);
            }
            found = true;
            break;
        }
        require(found, "missing version " + key);
    }
}

/** Validate each independent interval and the composed view against local redo. */
static void verify_chain(unsigned cut) {
    std::vector<DB*> docs, lsi;
    for (unsigned h = cut; h; ) {
        uint64_t df, lf;
        const auto parent = parent_of(h, df, lf);
        Image d, i;
        d.explicit_sequence = i.explicit_sequence = true;
        replay(parent, h, nullptr, nullptr, d, i);
        require(df == d.floor && lf == i.floor, "incorrect receipt floors");
        docs.push_back(open_store(delta_path(h) / "docs", true));
        lsi.push_back(open_store(delta_path(h) / "lsi", true));
        d.verify(docs.back());
        i.verify(lsi.back());
        h = parent;
    }
    Image d, i;
    replay(0, cut, nullptr, nullptr, d, i);
    verify_points(docs, d);
    verify_points(lsi, i);
    for (auto* db : docs) check(DB::close(db), "close docs reader");
    for (auto* db : lsi) check(DB::close(db), "close lsi reader");
}

/** Write only new table outputs. Synchronize both stores before their receipt,
 * then persist the generation directory entry before exposing any selector. */
static void prepare_delta(unsigned base, unsigned cut) {
    require(base < cut && cut <= position("witness"), "invalid interval");
    const auto work = delta_path(cut);
    require(fs::create_directory(work), "duplicate output");
    run(work, base, cut, Mode::Delta);
    persist(work);
    Image d, i;
    replay(0, cut, nullptr, nullptr, d, i);
    write_file(work / "receipt", std::to_string(cut) + " " + std::to_string(base) +
               " " + std::to_string(d.floor) + " " + std::to_string(i.floor));
    persist(work / "receipt");
    for (const auto& dir : {work, fs::path(".")}) {
        const int fd = open(dir.c_str(), O_RDONLY | O_DIRECTORY);
        require(fd >= 0 && !fsync(fd) && !close(fd), "sync directory");
    }
    uint64_t bytes = 0;
    for (const auto& file : fs::recursive_directory_iterator(work)) {
        if (file.is_regular_file() && file.path().filename().string().find("table0000_0") == 0)
            bytes += file.file_size();
    }
    fprintf(stderr, "delta %u -> %u tables and Bloom files %llu bytes\n",
            base, cut, static_cast<unsigned long long>(bytes));
}

/** Serialized installer. A completed sibling with an obsolete parent loses
 * even if its cut is newer. Missing files fail before Jungle could recreate them. */
static bool install_delta(unsigned cut, bool exit_before_rename = false) {
    uint64_t df, lf;
    if (cut > position("witness") || parent_of(cut, df, lf) !=
        (fs::exists("CURRENT") ? position("CURRENT") : 0)) return false;
    for (auto h = cut; h; h = parent_of(h, df, lf)) {
        for (auto store : {"docs", "lsi"}) {
            for (auto name : {"table0000_00000000", "table0000_00000001",
                              "table0000_00000000.bf", "table0000_00000001.bf",
                              "table0000_manifest", "log0000_manifest", "db_manifest"}) {
                if (!fs::is_regular_file(delta_path(h) / store / name)) return false;
            }
        }
    }
    run(delta_path(cut), cut, cut, Mode::VerifyChain);
    write_file("NEXT", std::to_string(cut));
    persist("NEXT");
    if (exit_before_rename) _exit(43);
    fs::rename("NEXT", "CURRENT");
    const int fd = open(".", O_RDONLY | O_DIRECTORY);
    require(fd >= 0 && !fsync(fd) && !close(fd), "sync selector");
    return true;
}

/** Exit with no caller cleanup before rename or after the directory barrier.
 * An unexpected failure cannot count as a successful crash injection. */
static void interrupt_install(unsigned cut, bool before) {
    const auto pid = fork();
    require(pid >= 0, "fork installer");
    if (!pid) {
        try {
            _exit(install_delta(cut, before) ? 44 : 1);
        } catch (const std::exception& e) {
            fprintf(stderr, "installer failed %s\n", e.what());
            _exit(1);
        }
    }
    int status;
    require(waitpid(pid, &status, 0) == pid && WIFEXITED(status) &&
            WEXITSTATUS(status) == (before ? 43 : 44), "installer did not reach barrier");
}

/** Resolve only the installed selector in a fresh reader process. */
static void recover_delta(unsigned expected) {
    const auto selected = position("CURRENT");
    require(selected == expected, "incorrect selection");
    run(delta_path(selected), selected, selected, Mode::VerifyChain);
}

/** Hold the old selector across partial output, complete output and a stale
 * sibling. Cut 3 inherits c, cut 4 deletes c, and cut 6 reinserts it. */
static void delta_test() {
    prepare_delta(0, 2);
    require(install_delta(2), "install initial");
    require(!install_delta(7), "installed unwitnessed cut");
    require(fs::create_directory("partial"), "partial directory");
    run("partial", 2, 4, Mode::FailDelta);
    recover_delta(2);
    prepare_delta(2, 4);
    prepare_delta(2, 3);
    recover_delta(2);
    interrupt_install(3, true);
    recover_delta(2);
    interrupt_install(3, false);
    recover_delta(3);
    require(!install_delta(4), "accepted stale sibling");
    fs::rename(delta_path(4), "obsolete");
    prepare_delta(3, 4);
    require(install_delta(4), "install 4");
    recover_delta(4);
    prepare_delta(4, 6);
    const auto file = delta_path(6) / "lsi/table0000_00000001";
    fs::rename(file, "missing");
    require(!install_delta(6), "accepted missing partition");
    recover_delta(4);
    fs::rename("missing", file);
    persist(delta_path(6));
    interrupt_install(6, false);
    recover_delta(6);
    run(delta_path(2), 2, 2, Mode::VerifyChain);
}

#ifdef BOUNDED_INVENTORY
#include "bounded_inventory.h"
#include "resident_pair.h"
#endif

/** Exercise actual process loss after a partial checkpoint, then recover
 * independently from both old and new verified cuts to the same witness. */
int main(int argc, char** argv) {
    try {
#ifdef BOUNDED_INVENTORY
        if (argc == 4 && string(argv[1]) == "--external-pair") {
            external_pair(argv[2], argv[3]);
            return 0;
        }
#endif
        const auto original = fs::current_path();
        char root[] = "witnessed-flush-XXXXXX";
        require(mkdtemp(root) != nullptr, "mkdtemp");
        fs::current_path(root);
        // p and c, and their initial LSI keys, occupy distinct L0 partitions.
        write_file("redo", "1 p - red\n2 c - teal\n3 p red blue\n4 c teal -\n"
                           "5 p blue green\n6 c - red\n7 p green speculative\n");
        write_file("witness", "6");
        persist(".");
#ifdef BOUNDED_INVENTORY
        resident_case = argc == 2 && string(argv[1]) == "--resident";
        if (argc == 2 && string(argv[1]) == "--resident-pair") resident_pair_test();
        else if (resident_case || (argc == 2 && string(argv[1]) == "--live")) live_test();
        else if (argc == 2 && string(argv[1]) == "--overlap") overlap_test();
        else bounded_test();
        fs::current_path(original);
        fs::remove_all(root);
        return 0;
#endif
        if (argc == 2 && string(argv[1]) == "--delta") {
            delta_test();
            fs::current_path(original);
            fs::remove_all(root);
            return 0;
        }
        install(2);

        // The failed candidate is a disposable copy of the previous cut.
        // Writing it in place left documents at 4 and the LSI at 2.
        stage("interrupted", 2);
        run("interrupted", 2, 4, Mode::Crash);
        run("interrupted", 2, 4, Mode::CheckMixed);
        require(position("CURRENT") == 2, "failed cut was selected");

        // Recover the old generation plus its entire witnessed suffix.
        stage("recovered", position("CURRENT"));
        run("recovered", 2, 6, Mode::Build);
        run("recovered", 6, 6, Mode::Check);
        // Remove one actual partition from the recovered candidate. Its
        // verified predecessor remains selected for the next replay.
        fs::rename("recovered", "cut-6");
        require(fs::remove("cut-6/lsi/table0000_00000001"), "remove test partition");
        require(!publish(6) && position("CURRENT") == 2, "accepted incomplete candidate");
        fs::rename("cut-6", "missing");
        install(4);
        install(6);
        require(!publish(7), "accepted unwitnessed suffix");
        require(position("CURRENT") == 6, "wrong published cut");
        fs::current_path(original);
        fs::remove_all(root);
        return 0;
    } catch (const std::exception& e) {
        fprintf(stderr, "Witnessed flush failed: %s\n", e.what());
        return 1;
    }
}
