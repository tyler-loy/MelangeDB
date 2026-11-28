# Phase 33: one paged engine, named for what it is

**Status:** in progress, started 2026-11-28. The four decisions in the
[0.6 README](README.md#33-one-paged-engine-remove-faster-and-name-the-paged-store-for-what-it-is)
were settled the same day: rename to `MelangeDB.Storage.Paged`, publish the old package id once more
as an empty forwarder, keep `HotStore:Engine = Faster` as an alias through 0.6 with a warning while
`HotStore:PagedEngine = Faster` refuses, and keep `UseFasterHotStore()` as an `[Obsolete]` forwarder
for one release. This plan records what is removed and renamed, how a deployment upgrades, what
happens to a FASTER directory left on disk, how the forwarder package works, and the tests.

Phase 32 came first: MelangeLog now takes any key the commit log can record, so removing FASTER
strands no deployment that followed the 0.5.0 notes to it for long keys.

## What exists

- **`MelangeDB.Storage.Faster`** holds the paged store (`FasterHotStore`, its provider and the
  `UseFasterHotStore()` registration), both engines behind the internal `IPagedKv` seam
  (`FasterPagedKv` over `Microsoft.FASTER.Core` 2.6.5, and `MelangeLogPagedKv`), and the native key
  directory. The package depends on `Microsoft.FASTER.Core`.
- **`HotStore:Engine`** is `Auto`, `InMemory` or `Faster`, and `Faster` means "the paged store",
  whatever engine is under it.
- **`HotStore:PagedEngine`** is `MelangeLog` (the default since 0.5.0) or `Faster`.
- **CI** runs the store suite once more with `MELANGE_TEST_PAGED_ENGINE=faster` in the main job, and
  once per engine in each of the three platform jobs. The cluster fixture reads the same variable
  to run every node's stores paged.
- **The bake-off** (`bench/MelangeDB.HotStoreBakeoff`) runs `faster` first by default.
- **On disk**, FASTER keeps `main.hlog.N` and `blob.hlog.N` in `HotStore:Path` and MelangeLog keeps
  `main.mlog.N` and `blob.mlog.N`. Each engine deletes its own names when a space opens (the store is
  rebuilt from the commit log on every start) and when it closes.

## What is removed

| Removed | Why it can go |
| --- | --- |
| `FasterPagedKv`, `FasterPagedKvFactory` | The FASTER engine itself |
| The `Microsoft.FASTER.Core` package reference | Nothing else used it |
| `PagedEngine` (the enum) and `HotStoreOptions.PagedEngine` | One possible value; see [the setting](#hotstorepagedengine) |
| The `PagedEngine` constructor of the store provider | Same |
| `PagedEngines.For(PagedEngine)` | Becomes `PagedEngines.Default`, which is MelangeLog |
| The `faster` bake-off engine | Its numbers stay in the design record; see [the bake-off](#the-bake-off) |
| `--paged-engine` in the load tool | Accepts `melangelog` (a no-op) and refuses anything else, as the setting does |
| CI's `MELANGE_TEST_PAGED_ENGINE` runs | One engine; the managed-directory run stays |
| FASTER-only test variants | `[InlineData(PagedEngine.Faster)]` rows, the engine-switch test, and the "written under FASTER" arm of the long-key rebuild test, which now writes under MelangeLog |

`HotStore:HashBuckets` stays. It was named for FASTER's index, but MelangeLog reads the same value
as its starting index size; only its documentation changes.

## What is renamed

| Before 0.6 | From 0.6 | Kept for compatibility |
| --- | --- | --- |
| Package `MelangeDB.Storage.Faster` | `MelangeDB.Storage.Paged` | The old id, once, as an empty package depending on the new one |
| Namespace `MelangeDB.Storage.Faster` | `MelangeDB.Storage.Paged` | The old namespace holds only the forwarder below |
| `UseFasterHotStore()` | `UsePagedHotStore()` | `[Obsolete]` forwarder, removed in 0.7 |
| `FasterMelangeDbBuilderExtensions` | `PagedMelangeDbBuilderExtensions` | The old class holds the forwarder |
| `FasterHotStore` | `PagedHotStore` | No |
| `FasterHotStoreProvider` | `PagedHotStoreProvider` | No |
| `HotStoreEngine.Faster` (`HotStore:Engine = Faster`) | `HotStoreEngine.Paged` (`Paged`) | `Faster` stays, `[Obsolete]`, as an alias with a warning, removed in 0.7 |
| Project `tests/MelangeDB.Storage.Faster.Tests` | `tests/MelangeDB.Storage.Paged.Tests` | No |
| `FasterHashBenchmarks` | `HashBucketsBenchmarks` | No |
| Load tool `--hot-store faster` | `--hot-store paged` | `faster` is read as `paged`, so recorded command lines still run |
| Cluster suite `MELANGE_TEST_PAGED_ENGINE=<engine>` | `MELANGE_TEST_PAGED_STORE=1` | No; a test-infra knob |

`FasterHotStore` and `FasterHotStoreProvider` get no forwarders. Decision 4 named the registration
call, which is the one name every host writes; the types are named only by code that builds a store
by hand, which is the tests and the bake-off. Type forwarders across a namespace change would also
need the old namespace to hold real types, not only the one extension class.

`HotStoreEngine.Paged` takes the numeric value `Faster` had (2), so a configuration that names the
engine by number keeps meaning the paged store. `Faster` becomes 3 rather than an alias of 2: an
enum alias binds to the same value, and the engine could then not tell the old name from the new
one, so nothing could warn.

## The upgrade, for a deployment

**Package reference.** Replace `MelangeDB.Storage.Faster` with `MelangeDB.Storage.Paged`. A
deployment that only bumps the version of the old reference still restores at 0.6: the old id's
0.6.0 is empty and brings `MelangeDB.Storage.Paged` 0.6.0 with it. There is no 0.7 of the old id.

**Code.** Replace `using MelangeDB.Storage.Faster;` with `using MelangeDB.Storage.Paged;` and
`UseFasterHotStore()` with `UsePagedHotStore()`. Left alone, both still compile at 0.6, with an
obsolete warning (CS0618) at the call. Code that names `FasterHotStore` or `FasterHotStoreProvider`
renames them; code that sets `HotStoreOptions.PagedEngine` deletes the line.

**Configuration.**

| 0.5 setting | At 0.6 |
| --- | --- |
| `HotStore:Engine = Faster` | Runs the paged store and logs EventId 1103 (Warning) once per store created. Change it to `Paged`, or remove it: `Auto` picks the paged store when it is registered |
| `HotStore:PagedEngine = Faster` | **Refuses to start**: names the key, says FASTER was removed, and says to remove the key |
| `HotStore:PagedEngine = MelangeLog` | Accepted and ignored. Remove it when convenient |
| `HotStore:PagedEngine = <anything else>` | Refuses to start, as for `Faster` |
| `HotStore:HashBuckets` | Unchanged: MelangeLog's starting index size |

**Data.** Nothing to migrate. The hot store is a projection rebuilt from the commit log on every
start ([PERFORMANCE.md](../PERFORMANCE.md)), so the first 0.6 start rebuilds it into MelangeLog, as
every start already did. A backup (`.mbak`) carries no store files and restores unchanged.

**Rolling upgrades.** A cluster upgrades node by node exactly as it would for any 0.6 change: the
engine under a node's store is not visible to the hub or other nodes, and every 0.5 node already
runs MelangeLog unless its configuration said `PagedEngine = Faster`, which must be removed before
that node is upgraded.

### HotStore:PagedEngine

The property is removed from `HotStoreOptions`, so the configuration binder would ignore the key.
Ignoring it is exactly what decision 3 rules out for `Faster`: a deployment that asked for FASTER
would quietly run MelangeLog. So `AddMelangeDb` reads the raw key from `IConfiguration`, the way it
already binds per-table residency, and throws while the options are built, which is before the
hosted service starts anything:

- **`Faster`** (any case) refuses with a message naming `MelangeDb:HotStore:PagedEngine`, that FASTER
  was removed in 0.6, and "Remove 'MelangeDb:HotStore:PagedEngine' from the configuration", and
  that switching engines migrates nothing.
- **`MelangeLog`** (any case) is accepted silently. It asks for exactly what runs: it was the 0.5
  default, the 0.5.0 notes and the bake-off showed it in configuration, and a deployment that pinned
  it is running correctly. Refusing it would stop a working deployment for no safety gained, and
  warning on it would be noise about a setting that is right. It stays accepted after 0.6; reading
  one key costs nothing.
- **Any other value** refuses with the same fix. Before 0.6 the binder refused an unknown engine
  name, and that stays true.

Code-configured options cannot set the key at all: the property is gone, so the compiler reports it.

## A FASTER directory on disk

**Decided: clean up, by name, at store open.** The paged store deletes every file in
`HotStore:Path` (not below it) named `main.hlog*` or `blob.hlog*` before MelangeLog opens, and logs
EventId 1521 (Information) once, with the count, the bytes and the directory. A start with nothing
to sweep logs nothing.

- **When they exist at all.** FASTER deleted its segments on close. On Windows its device deletes
  them when the handle closes, so even a killed process leaves none. On Linux a killed 0.5 process
  leaves them, up to the size of the hybrid log, which grew with write volume until a restart.
- **Why not leave them.** Nothing from 0.6 on would ever open or delete them, so they would hold
  that disk for good, and that disk is the headroom `HotStore:Compaction:MinFreeDiskBytes` guards.
- **Why not ignore them.** Ignoring is leaving, with a log line.
- **Why deleting is safe.** Every file in that directory is a stale projection by the store's own
  contract (each space opens empty and is rebuilt from the commit log), and 0.5 deleted exactly
  these names on every start. The sweep matches the same prefixes the 0.5 FASTER factory swept, so
  it removes nothing 0.5 would not have.
- **Never read as MelangeLog data.** MelangeLog's segments are `main.mlog.N` and `blob.mlog.N`; it
  opens only files it wrote in the same run, after deleting its own names. A FASTER file is never
  opened by name or by pattern. The sweep is defence in depth against disk use, not against misreads.
- **A file that cannot be deleted fails the start**, as both engines' own sweeps already do. The
  one process that would hold such a file open is a 0.5 store still running on the same directory,
  which this store must not run beside.
- **It goes in 0.7** with the other FASTER names. By then a FASTER file has survived a whole 0.6
  start and been deleted.

## The forwarder package

`src/MelangeDB.Storage.Faster/` keeps its directory and holds a project and nothing else:

- **No code and no assembly.** `IncludeBuildOutput=false`, no compile items. The package carries an
  empty `lib/net10.0/_._`, which marks the target framework as present and empty, so NuGet does not
  warn that a dependency group has no files (NU5128, an error under `TreatWarningsAsErrors`).
- **One dependency**: a project reference to `MelangeDB.Storage.Paged`, which `dotnet pack` turns
  into a package dependency at the same version, prerelease suffix included (it is a global
  property, so it flows to the referenced project). Verified locally: packing both with
  `--version-suffix ci.7` gives `MelangeDB.Storage.Faster` with one dependency on
  `MelangeDB.Storage.Paged` `0.5.4-ci.7`, and only `lib/net10.0/_._` and the README inside.
- **Packable, same version**, from `Directory.Build.props` like every package.
- **The workflow** packs it by name: `Storage.Paged` replaces `Storage.Faster` in the `pack` and
  `publish` jobs' `PACKABLE` lists, and `Storage.Faster` stays in both, so the forwarder goes to
  GitHub Packages on every push to `main` and to nuget.org with 0.6.0. A comment says to drop it
  after 0.6.x.
- **The forwarder in code** is separate from the package: `UseFasterHotStore()` lives in
  `MelangeDB.Storage.Paged.dll`, in the old namespace, so a host that switches its package
  reference but not its code still compiles.
- **After the release** the owner deprecates `MelangeDB.Storage.Faster` on nuget.org, naming
  `MelangeDB.Storage.Paged` as the alternative ([RELEASING.md](../RELEASING.md)).

## The internal seam

`IPagedKv` stays. With one shipped engine it is no longer a selection mechanism, but the bake-off's
LMDB, RocksDB and ZoneTree adapters implement it, the flush-fault tests inject through it, and a
next engine would be measured through it as MelangeLog was. Collapsing it would cost all three and
save one interface call per engine call, next to a disk read.

## The bake-off

The `faster` adapter goes, and the default run compares `melangelog`, `lmdb`, `rocksdb` and
`zonetree`. Following the Tsavorite precedent (removed before 0.5.0, `3b9c181`), the FASTER numbers
stay in [design/hot-store-bakeoff.md](../design/hot-store-bakeoff.md) with a note naming the last
commit on `main` that has the adapter, `dc9eae7`, so a rerun is a checkout away:

```
git worktree add ../melange-faster dc9eae7
dotnet run --project ../melange-faster/bench/MelangeDB.HotStoreBakeoff -c Release -- --engines faster,melangelog
```

## CI

- The main job's "paged store on each engine" step becomes one run on the managed key directory
  (`MELANGE_TEST_NATIVE_DIRECTORY=0`), which was the part of it that did not choose an engine.
- Each platform job (Windows, Linux arm64, musl) runs the store suite twice: the native directory
  and the managed one, instead of once per engine plus the managed one.
- `CI_TEST_PROJECTS` names `Storage.Paged`.

## Tests

In `tests/MelangeDB.Storage.Paged.Tests` (`FasterUpgradeTests`, replacing `PagedEngineSelectionTests`):

- The store runs on MelangeLog, and the provider reports `HotStoreEngine.Paged`.
- `HotStore:Engine = Faster` runs the paged store, keeps every row across a restart, and logs
  EventId 1103 once per store created.
- `Paged` keeps the number 2, and `Faster` parses to a value of its own.
- **A FASTER directory from 0.5**: rows are written and the engine stopped; `main.hlog.0`,
  `main.hlog.1` and `blob.hlog.0` of random bytes are planted in `HotStore:Path` (what a killed 0.5
  process leaves: the sweep matches by name, so the files' contents do not matter, and garbage is
  what would fail any read as a record), with a file that only mentions `hlog` and a `main.hlog.0`
  in a subdirectory. The restart deletes the three, keeps the other two, rebuilds the same rows,
  and logs EventId 1521 once with three files and their total bytes; the next restart logs nothing.
- A fresh directory logs no sweep.
- The store's resolved package graph and referenced assemblies contain no FASTER.

In `tests/MelangeDB.Host.Tests` (`PagedStorageHostTests`), through a real host and configuration:

- `HotStore:PagedEngine = Faster` refuses `StartAsync`, naming the key and the fix; `faster` and
  `Tsavorite` refuse too; `MelangeLog` starts.
- `HotStore:Engine = Faster` starts the paged store and logs EventId 1103 at Warning, named
  `FasterEngineAlias`; `Paged` and `Auto` do not log it.
- `Engine = Paged` or `Faster` without the package fails loudly, naming `UsePagedHotStore()` and the
  package.
- `UseFasterHotStore()`, called through `using MelangeDB.Storage.Faster;` as a 0.5 host does,
  registers the paged store; the attribute is a warning, not an error, and names the replacement
  and 0.7.

Removed: the `PagedEngine.Faster` rows of `LongKeyTests`, the engine-switch test, and the
`MELANGE_TEST_PAGED_ENGINE` reading in the suite and in the cluster fixture.

**Proving the tests catch the change:** with the refusal removed, the three refusal tests fail; with
the 1103 log removed, both alias tests fail; with the sweep removed, the FASTER-directory test fails;
with the forwarder registering nothing, its host test fails.

## Docs

CHANGELOG `[Unreleased]` with an **Upgrading** section (package, code, configuration) and
Removed/Changed entries; CONFIGURATION.md rows (`HotStore:Engine`, `HotStore:PagedEngine` as
removed, `HotStore:HashBuckets`, `HotStore:Path`); OBSERVABILITY.md for 1103 and 1521, and 1512's
text; GLOSSARY entries for the paged store, the paged engine, MelangeLog and the forwarder package,
and "FASTER store" among the retired terms; RELEASING.md's package list (thirteen packages, plus
the forwarder at 0.6 only), the deprecation step and the test knobs;
PERFORMANCE.md's switch-back section, README, DESIGN, ROADMAP, TESTING, LOAD-TESTING's flags and
the bake-off record's status. Historical measurements that name FASTER stay as they were measured.

## Left for later

- **0.7** removes `HotStoreEngine.Faster`, `UseFasterHotStore()` and its namespace, the
  `LegacyFasterFiles` sweep, the load tool's `faster` spelling, and the forwarder package from the
  workflow's lists.
- **Phase 34** sweeps for other deprecated names. Nothing found here belongs to it.
