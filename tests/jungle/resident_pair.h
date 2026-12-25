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
 * slots here, so a missing retained record anywhere through 4 is fatal. */
static void prove_pair(unsigned h) {
    require(h == 2 || h == 3, "unknown cut");
    const fs::path root = h == 2 ? "base" : "next";
    std::ifstream in(root / "receipt");
    const string bytes((std::istreambuf_iterator<char>(in)), {});
    require(bytes == pair_receipt(root, h), "partial or mixed pair");
    std::ifstream witness("witness");
    require(witness.get() == '4' && witness.peek() == EOF, "wrong committed prefix");
    Image d, i;
    replay(0, 4, nullptr, nullptr, d, i);
    require(d.floor == 4 && i.floor == 6, "incomplete whole-set replay");
}

/** Inspect both DBs before exposing either. On restart, replay exactly
 * (CURRENT, witness] and compare local bounds and all physical versions. */
static void inspect_pair(unsigned h, bool recover) {
    using jungle::checker::Checker;
    prove_pair(h);
    selected_reader = true;
    const string root = h == 2 ? "base/" : "next/";
    auto* docs = Checker::resident(root + "docs", h, true);
    auto* lsi = Checker::resident(root + "lsi", h, true, true);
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
    if (phase == "recover") return inventory_phase(Phase::PairRecover);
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
