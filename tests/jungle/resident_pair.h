#pragma once

/** One fixed catalog with two stores. Record exact file lengths to reject
 * incomplete materialization before Jungle can fall back to a backup manifest.
 * The independent redo oracle still checks the physical effects on open. */
static string pair_receipt(const fs::path& root, unsigned h) {
    Image d, i;
    replay(0, h, nullptr, nullptr, d, i);
    string receipt = "pair-v1 " + std::to_string(h) + " " + std::to_string(d.floor) +
                     " " + std::to_string(i.floor) + "\n";
    for (auto store : {"docs", "lsi"}) {
        const auto dir = root / store;
        /** Require each named primary, table and Bloom to be nonempty. */
        auto append = [&](const string& name) {
            auto size = fs::file_size(dir / name);
            require(size > 0, "empty pair file");
            receipt += string(store) + "/" + name + " " + std::to_string(size) + "\n";
        };
        append("db_manifest");
        append("table0000_manifest");
        for (unsigned n = 0; n < h; ++n) {
            const string name = "table0000_0000000" + std::to_string(n);
            append(name);
            append(name + ".bf");
        }
    }
    return receipt;
}

/** Bind one common cut to a fixed simulated witness. There are no no-op
 * slots here. The post-rejection control adds one full rewrite at position 5. */
static void prove_pair(unsigned h) {
    require(h == 2 || h == 3, "unknown cut");
    const fs::path root = h == 2 ? "base" : "next";
    std::ifstream in(root / "receipt");
    const string bytes((std::istreambuf_iterator<char>(in)), {});
    require(bytes == pair_receipt(root, h), "partial or mixed pair");
    std::ifstream witness("witness");
    const auto through = witness.get();
    require((through == '4' || through == '5') && witness.peek() == EOF, "wrong committed prefix");
    Image d, i;
    replay(0, through - '0', nullptr, nullptr, d, i);
    require(d.floor == (through == '5' ? 5u : 4u) && i.floor == (through == '5' ? 8u : 6u),
            "incomplete whole-set replay");
}

/** Inspect both DBs before exposing either. On restart, replay exactly
 * (CURRENT, witness] and compare local bounds and all physical versions. */
static void inspect_pair(unsigned h, bool recover, bool array = false) {
    using jungle::checker::Checker;
    prove_pair(h);
    selected_reader = true;
    const string root = h == 2 ? "base/" : "next/";
    auto* docs = Checker::resident(root + "docs", h, true, false, array);
    auto* lsi = Checker::resident(root + "lsi", h, true, true, array);
    check_pair(docs, lsi, h);
    const auto through = recover ? position("witness") : h;
    Image d, i;
    replay(h, through, docs, lsi, d, i);
    check_pair(docs, lsi, through);
    for (auto* db : {docs, lsi}) {
        uint64_t high = 0, floor = 0;
        check(db->getMaxSeqNum(high), "pair maximum");
        check(db->getLastFlushedSeqNum(floor), "pair coverage");
        require(high == (db == docs ? d.floor : i.floor) &&
                floor == (db == lsi && h == 3 ? 4 : h), "pair replay boundary");
        jungle::Record absent;
        jungle::Record::Holder holder(absent);
        require(db->getRecordByKey(db == docs ? "z" : "speculative/z", absent, true) ==
                Status::KEY_NOT_FOUND, "speculative effect visible");
        check(DB::close(db), "close inspected store");
    }
}

/** Finish and verify the immutable generation before a single selector
 * replacement. A process death here must leave both old stores selected. */
static void prepare_pair() {
    write_file("next/receipt", pair_receipt("next", 3));
    persist("next");
    const int fd = open(".", O_RDONLY | O_DIRECTORY);
    require(fd >= 0 && !fsync(fd) && !close(fd), "sync prepared pair");
    inspect_pair(3, false);
}

/** Publish under the fixture's sole installer while old readers remain pinned. */
static void publish_pair() {
    prepare_pair();
    require(select_inventory() && !select_inventory(), "stale pair parent");
}

/** Stop after both candidates verify but before the shared selector changes. */
static void crash_prepared() {
    prepare_pair();
    _exit(44);
}

/** Run each operation with a new registry. Only a failed preflight may
 * count as an expected rejection, never a DB open failure or signal. */
static void pair_phase(Phase phase) {
    using jungle::checker::Checker;
    if (phase == Phase::PairSeed) {
        seed_resident();
        seed_resident(true);
        write_file("base/receipt", pair_receipt("base", 2));
        return;
    }
    const auto h = position("CURRENT");
    if (phase == Phase::PairReject) {
        try {
            prove_pair(h);
        } catch (const std::runtime_error&) {
            _exit(45);
        }
        throw std::runtime_error("bad pair admitted");
    }
    if (phase == Phase::PairRecover) return inspect_pair(h, true);
    if (phase == Phase::PairArrayRecover) return inspect_pair(h, true, true);
    require(h == 2 && fs::create_directory("next"), "unexpected pair parent");
    prove_pair(h);
    auto* docs = Checker::resident("base/docs", h, true);
    auto* lsi = Checker::resident("base/lsi", h, true, true);
    {
        Cut old_docs(docs), old_lsi(lsi);
        Image d, i;
        replay(2, 3, docs, lsi, d, i);
        stage_overlap(docs, lsi, phase == Phase::PairSplit,
                      phase == Phase::PairPrepared ? crash_prepared : publish_pair);
        check_pair(old_docs.view, old_lsi.view, 2);
        check_pair(docs, lsi, 4);
    }
    check(DB::close(docs), "discard dirty docs");
    check(DB::close(lsi), "discard dirty index");
}

/** Interrupt each preparation boundary, then test fail-closed recovery
 * with individual selected files temporarily replaced by partial copies. */
static void resident_pair_test() {
    resident_case = true;
    overlap_redo();
    require(fs::create_directory("base"), "new base");
    inventory_phase(Phase::PairSeed);
    persist("base");
    write_file("CURRENT", "2");
    persist(".");
    frozen = true;
    const auto before = predecessor_bytes();
    for (auto phase : {Phase::PairSplit, Phase::PairPrepared}) {
        inventory_phase(phase);
        require(position("CURRENT") == 2 && fs::exists("next/docs") &&
                fs::exists("next/lsi") == (phase == Phase::PairPrepared), "wrong crash boundary");
        inventory_phase(Phase::PairRecover);
        fs::rename("next", phase == Phase::PairSplit ? "split" : "prepared");
    }
    inventory_phase(Phase::PairSelect);
    require(position("CURRENT") == 3, "pair selection lost");
    inventory_phase(Phase::PairRecover);
    for (string file : {"next/docs/table0000_00000002", "next/lsi/table0000_00000002.bf",
                        "next/lsi/table0000_manifest", "next/docs/db_manifest",
                        "next/receipt", "witness", "redo"}) {
        fs::rename(file, "saved");
        std::ifstream saved("saved");
        string bytes((std::istreambuf_iterator<char>(saved)), {});
        if (file == "witness") bytes = "2";
        else if (file == "redo") bytes.resize(bytes.find("4 p "));
        else if (file == "next/receipt") bytes.replace(bytes.find("3 3 4"), 5, "3 3 3");
        else bytes.resize(bytes.size() / 2);
        write_file(file, bytes);
        inventory_phase(Phase::PairReject);
        fs::rename("saved", file);
    }
    inventory_phase(Phase::PairRecover);
    require(predecessor_bytes() == before, "modified shared pair");
}

/** Test-only bridge. The caller owns a private directory, supplies a verified
 * projection of its retained WAL, and serializes all phases. Echo its opaque
 * origin beside each checked local floor so a mixed pair cannot be admitted.
 * Only the external verifier may request selection after checking both files. */
static void external_pair(const string& phase, const fs::path& root) {
    fs::current_path(root);
    resident_case = true;
    if (phase == "seed") {
        require(fs::create_directory("base"), "external seed");
        inventory_phase(Phase::PairSeed);
        persist("base");
        write_file("CURRENT", "2");
        persist(".");
        return;
    }
    frozen = true;
    if (phase == "recover") {
        inventory_phase(Phase::PairRecover);
        // Preserve the skiplist control and repeat selected-cut replay with a fresh append array.
        inventory_phase(Phase::PairArrayRecover);
        return;
    }
    require(position("CURRENT") == 2, "stale parent");
    if (phase == "split") return inventory_phase(Phase::PairSplit);
    if (phase == "prepare") {
        inventory_phase(Phase::PairPrepared);
        std::ifstream input("origin");
        string origin;
        require(bool(std::getline(input, origin)) && !origin.empty(), "missing external origin");
        Image docs, lsi;
        replay(0, 3, nullptr, nullptr, docs, lsi);
        write_file("next/docs/cut", origin + " docs " + std::to_string(docs.floor));
        write_file("next/lsi/cut", origin + " lsi " + std::to_string(lsi.floor));
        persist("next");
        return;
    }
    require(phase == "select", "unknown external phase");
    jungle::GlobalConfig config;
    config.numCompactorThreads = config.numFlusherThreads = 0;
    check(jungle::init(config), "init external selector");
    inspect_pair(3, false);
    check(jungle::shutdown(), "shutdown external selector");
    require(select_inventory(), "external selection failed");
}

#ifdef NATIVE_LIVE_PAIR
/** One immutable reader admission token. Each Cut owns its snapshot until the
 * last reader releases the pair. The installer keeps both DBs alive until then. */
struct PairView {
    /** Pinned primary, including the committed tail above the physical cut. */
    const Cut docs;
    /** Pinned local index for the same foreground decision as docs. */
    const Cut index;

    /** Only the sole foreground owner can capture both snapshots between decisions. */
    PairView(DB* primary, DB* secondary) : docs(primary), index(secondary) {}

    /** Check directory membership and all values, tombstones and local bounds. */
    void verify(size_t count, unsigned through = 4) const {
        using jungle::checker::Checker;
        require(docs.bound == through && index.bound == (through == 5 ? 8u : 6u) && Checker::images(docs.view) == count &&
                Checker::images(index.view) == count, "mixed admitted pair");
        check_pair(docs.view, index.view, through);
    }
};

/** Run in a private test process whose working directory is the pair root.
 * The Native owner supplies the only foreground writer and rechecks its durable
 * anchor and pinned views before the sole selector replacement. Both callbacks
 * run on this thread. No Jungle pointer or exception crosses the module boundary. */
extern "C" __attribute__((visibility("default")))
bool resident_live_pair_v3(void* owner, bool reject_index, bool resume, bool (*advance)(void*),
                        bool (*admit)(void*, uint64_t, uint64_t)) noexcept {
    using jungle::checker::Checker;
    bool initialized = false;
    try {
        require(owner && advance && admit && (!resume || reject_index) && position("CURRENT") == 2 &&
                position("witness") == 3 && fs::create_directory("next"), "bad live pair parent");
        require(fs::file_size("base/cut") > 0, "missing previous Native cut");
        persist("base");
        selected_reader = false;
        resident_case = frozen = true;
        jungle::GlobalConfig global;
        global.numCompactorThreads = global.numFlusherThreads = 0;
        check(jungle::init(global), "initialize live pair");
        initialized = true;
        /** On failure abandon this private generation. A new process recovers from CURRENT. */
        auto close = [](DB* db) { DB::close(db); };
        std::unique_ptr<DB, decltype(close)> docs(Checker::resident("base/docs", 2, true, false, true), close);
        std::unique_ptr<DB, decltype(close)> lsi(Checker::resident("base/lsi", 2, true, true, true), close);
        auto* d = docs.get();
        auto* i = lsi.get();
        {
            Cut prior_docs(d), prior_lsi(i);
            Image initial, secondary;
            replay(2, 3, d, i, initial, secondary);
            /** Park the actual pinned table writer while Native commits and publishes the next set. */
            auto foreground = [&] {
                require(d->set(jungle::KV("z", "speculative")) == Status::INVALID_SEQNUM,
                        "unwitnessed append admitted");
                require(advance(owner) && position("witness") == 4, "foreground decision failed");
                Checker::extend(d, 3, 4);
                Checker::extend(i, 4, 6);
            };
            /** Only the installer changes the table directories. Existing pinned readers
             * keep the old images while logs mask both changes until the last pin retires. */
            auto publish = [&] {
                prepare_pair();
                auto doc = Checker::prepare(d);
                auto index = Checker::prepare(i, "lsi");
                auto visible = std::make_shared<const PairView>(d, i);
                /** Validate and persist both identities before the first physical change.
                 * The recovery selector stays at its parent until both insertions succeed. */
                auto authorize = [&](uint64_t doc_floor, uint64_t index_floor) {
                    if (!admit(owner, doc_floor, index_floor)) return false;
                    require(fs::file_size("next/cut") > 0, "missing Native binding");
                    persist("next");
                    return true;
                };
                require(!authorize(3, 3) && position("CURRENT") == 2, "partial cut accepted");
                require(authorize(initial.floor, secondary.floor), "stale Native checkpoint");
                Image latest, latest_lsi;
                replay(0, 4, nullptr, nullptr, latest, latest_lsi);
                check(Checker::adopt(d, std::move(doc), latest, jungle::get_murmur_hash(jungle::SizedBuf("p"), 2)),
                      "install document run");
                {
                    // Only the installer inspects raw directories during handoff.
                    Cut raw_docs(d), raw_lsi(i);
                    require(Checker::images(raw_docs.view) == 3 && Checker::images(raw_lsi.view) == 2 &&
                            position("CURRENT") == 2, "missed physical handoff gap");
                }
                /** The sole reader admission path pins one complete generation. No
                 * directory lock or installer ownership survives into the lookup. */
                auto read = [&visible] {
                    auto pin = std::atomic_load_explicit(&visible, std::memory_order_acquire);
                    check_pair(pin->docs.view, pin->index.view, pin->docs.bound);
                    return pin;
                };
                // Require a concurrent thread to finish admission and read both keys
                // while only the document directory has changed. Keep its pin past publication.
                const auto during = std::async(std::launch::async, read).get();
                during->verify(2);
                check_pair(prior_docs.view, prior_lsi.view, 2);
                const auto result = Checker::adopt(i, std::move(index), latest_lsi,
                                   jungle::get_murmur_hash(jungle::SizedBuf("red/p"), 2),
                                   reject_index ? 1 : 0);
                if (reject_index) {
                    require(result == Status::INVALID_LEVEL && position("CURRENT") == 2,
                            "second install did not fail at the manifest");
                    Cut raw_docs(d), raw_lsi(i);
                    require(Checker::images(raw_docs.view) == 3 && Checker::images(raw_lsi.view) == 2,
                            "expected unselected document run");
                } else {
                    check(result, "install index run");
                    auto ready = std::make_shared<const PairView>(d, i);
                    ready->verify(3);
                    require(select_inventory(), "selector lost its parent");
                    std::atomic_store_explicit(&visible, std::move(ready), std::memory_order_release);
                }
                const auto after = std::async(std::launch::async, read).get();
                require((after == during) == reject_index, "wrong admitted generation");
                after->verify(reject_index ? 2 : 3);
                during->verify(2);
                if (resume) {
                    Checker::restoreParent(d, jungle::get_murmur_hash(jungle::SizedBuf("p"), 2), true);
                    Checker::restoreParent(i, jungle::get_murmur_hash(jungle::SizedBuf("red/p"), 2), false);
                    PairView(d, i).verify(2);
                    require(advance(owner) && position("witness") == 5, "next Native decision failed");
                    Checker::extend(d, 4, 5);
                    Checker::extend(i, 6, 8);
                    Image next_docs, next_lsi;
                    replay(4, 5, d, i, next_docs, next_lsi);
                    require(next_docs.floor == 5 && next_lsi.floor == 8 && position("CURRENT") == 2,
                            "wrong resumed foreground bounds");
                    auto resumed = std::make_shared<const PairView>(d, i);
                    resumed->verify(2, 5);
                    std::atomic_store_explicit(&visible, std::move(resumed), std::memory_order_release);
                    const auto fresh = std::async(std::launch::async, read).get();
                    require(fresh != during, "resumed view was not published");
                    fresh->verify(2, 5);
                    during->verify(2);
                    after->verify(2);
                    check_pair(prior_docs.view, prior_lsi.view, 2);
                    for (auto* prior : {prior_lsi.view, during->index.view, after->index.view}) {
                        jungle::Record absent;
                        jungle::Record::Holder holder(absent);
                        require(prior->getRecordByKey("amber/c", absent, true) == Status::KEY_NOT_FOUND,
                                "post-rejection insertion leaked into an old pin");
                    }
                    fprintf(stderr, "resumed docs=5 lsi=8 prior=2/2 CURRENT=2\n");
                }
                fprintf(stderr, "physical=3/2 during=2/2 admitted=%s CURRENT=%u\n",
                        reject_index ? "2/2" : "3/3", position("CURRENT"));
            };
            stage_overlap(d, i, false, publish, foreground);
            check_pair(prior_docs.view, prior_lsi.view, 2);
        }
        if (!reject_index) {
            Checker::retirePairHead(d, 3);
            Checker::retirePairHead(i, 4);
        } else {
            for (auto* db : {d, i}) {
                uint64_t floor = 0;
                check(db->getLastFlushedSeqNum(floor), "read retained parent floor");
                require(floor == 2, "partial retirement");
            }
        }
        check_pair(d, i, resume ? 5 : 4);
        require(d->set(jungle::KV("z", "speculative")) == Status::INVALID_SEQNUM &&
                !headers && !markers && !other_bytes, "unwitnessed tail or serving WAL");
        check(DB::close(docs.release()), "close adopted documents");
        check(DB::close(lsi.release()), "close adopted index");
        initialized = false;
        check(jungle::shutdown(), "stop live pair");
        return true;
    } catch (const std::exception& error) {
        fprintf(stderr, "live pair rejected: %s\n", error.what());
    } catch (...) {
        fprintf(stderr, "live pair rejected by owner\n");
    }
    if (initialized) jungle::shutdown();
    return false;
}
#endif
