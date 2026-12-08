# Releasing

How MelangeDB packages are versioned, where they are published, and how a consumer restores them.

## What ships

Every library under `src/` but one is a NuGet package, fourteen of them:

`MelangeDB.Abstractions`, `MelangeDB.Core`, `MelangeDB.Protocol`, `MelangeDB.Client`,
`MelangeDB.Server`, `MelangeDB.CodeGen`, `MelangeDB.Storage.Paged`, `MelangeDB.Storage.Postgres`,
`MelangeDB.Cluster`, `MelangeDB.OpenTelemetry`, `MelangeDB.Aspire.Hosting`, `MelangeDB.Cli`,
`MelangeDB.Mcp`, `MelangeDB.Testing`.

**`MelangeDB.Storage.AzureBlob` is not published in 0.6.0** (road-to-0.6 phases 39 and 40): cluster
shard storage on Azure Blob and, from phase 40, on Azure Files (through the Files REST API). It stays
in the solution, built and tested in CI (`CI_TEST_PROJECTS`), but is left out of both `PACKABLE` lists
in `ci.yml`, so no feed carries it. Under the load tool's game load its commit wait starved the .NET
thread pool, and it ships once the commit path is asynchronous
([plan-phase-39.md](road-to-0.6/plan-phase-39.md#measured-2026-11-30-thread-pool-starvation-and-not-shipped-in-060)),
which road-to-0.7 phase 41 makes it for shipped logs. It is the only package that brings the Azure SDK
(`Azure.Storage.Blobs`, `Azure.Storage.Files.Shares`, `Azure.Identity`). Its id names only blobs and,
being unpublished, it can still be renamed (to `MelangeDB.Storage.Azure`, as
[phase 40](road-to-0.6/plan-phase-40.md#decisions) recommends). In 0.6.0 no published package depends
on it; with `melange shards push|pull` back in the source, `MelangeDB.Cli` references it again, so
whether the published tool carries the Azure SDK is decided when the drivers ship.

At 0.6 only, a fifteenth project packs beside them: **`MelangeDB.Storage.Faster`**, the paged
store's package id before 0.6, as a forwarder. It is not a library. It carries no assembly (only an
empty `lib/net10.0/_._`) and one dependency, on `MelangeDB.Storage.Paged` at the same version, so a
consumer who bumps the old reference's version still restores the paged store. 0.6.x releases ship
it at each version. The owner deprecates it on nuget.org after 0.6.0 ([Cutting a
release](#cutting-a-release), step 6), and the project and its `PACKABLE` entries in `ci.yml` go
before 0.7.

Beside them, one npm package: **`@melangedb/client`**, the TypeScript client in
`clients/typescript`, released at the same version by the same job (road-to-0.4 phase 23).

Tests, samples, and the load-test tool are never packed (`IsPackable=false`). Shared package metadata
lives in `Directory.Build.props` at the repo root; a project's `.csproj` only adds what is specific to
it.

Two packages are not plain class libraries:

- **`MelangeDB.CodeGen`** ships as a Roslyn analyzer: the assembly lands in `analyzers/dotnet/cs`,
  there is no `lib/` output, and the package declares no dependencies (Roslyn comes from the
  consuming compiler). It is marked a development dependency, so referencing it gets
  `PrivateAssets="all"` by default — the generator runs at the consumer's compile time and never
  flows further.
- **`MelangeDB.Cli`** ships as a .NET tool (`dotnet tool install --global MelangeDB.Cli`), providing
  the `melange` command: `schema` exports a schema manifest, and `backup` / `backup verify` /
  `restore` are the operational verbs over the `.mbak` archive (docs/BACKUP.md). See
  [CLIENT-BINDINGS.md](CLIENT-BINDINGS.md).

**Symbols are embedded** in every assembly rather than shipped as separate `.snupkg` packages, so
  there is no symbol server to be reachable and nothing to publish twice. SourceLink is on (it ships
  in the .NET SDK), so stepping into MelangeDB from a consumer resolves sources from GitHub.

## Versioning

Simple and boring, on purpose:

- **`VersionPrefix` in `Directory.Build.props` is the single source of truth** for the next
  release. Read it there rather than here — a version repeated in prose is a version that goes
  stale the first time someone releases without noticing the second copy.
- **Publishing a GitHub Release publishes that version** to nuget.org. The publish job refuses a
  release whose tag does not match `VersionPrefix` exactly — bump the prefix in the same PR that
  prepares the release, then tag the merge commit.
- After releasing, bump `VersionPrefix` to the next version.
- **Pushes to `main` do not publish to nuget.org.** They pack
  `<VersionPrefix>-ci.<run-number>`, upload it as a workflow artifact, and push it to
  this repository's **GitHub Packages** feed. A version on nuget.org can never be deleted, only
  unlisted, and a prerelease per commit to `main` is not a stream worth making permanent; a
  GitHub Packages version can be deleted, so the per-commit stream lives there instead. See
  [Consuming prereleases](#consuming-prereleases) — restoring from that feed needs
  authentication even though the repository is public.

All fourteen packages always publish together at the same version, and so does
`@melangedb/client` on npm. There is no per-package versioning: a MelangeDB version is one coherent
set, so a C#-only release still bumps the npm package, as the owner decided for phase 23.
`clients/typescript/package.json` carries the version beside `VersionPrefix`, and CI's
`typescript` job fails if the two disagree.

**Pre-1.0 means the public API may break in any release.** That is stated in the README, the
changelog, and here, because a consumer pinning `0.x` deserves to know it before rather than after.

What 1.0 requires is deliberately undecided, with the reasoning and the trigger for deciding it
recorded in [ROADMAP.md](ROADMAP.md#the-10-question-deliberately-open). Note for whoever revisits
it: "all packages publish together at one version" is a rule written when every package was a NuGet
package, and a second ecosystem tests it — see
[road-to-0.3 phase 23](road-to-0.3/plan-phase-23.md).

## Cutting a release

1. Open a PR that bumps `VersionPrefix` in `Directory.Build.props` (and the `version` in
   `clients/typescript/package.json` to match) and moves the `CHANGELOG.md` `[Unreleased]`
   section under the new version heading. Merge it.
2. Tag the merge commit `v<VersionPrefix>` and push the tag. **Nothing publishes yet** — a tag on
   its own does nothing.
3. Draft a GitHub Release against that tag, write the notes, and publish it. That starts the run.
4. The `test`, `typescript` and `compat` jobs run first (`compat` is the
   [upgrade window](#the-upgrade-window)'s suite plus the Aspire sample's end-to-end test
   ([ASPIRE.md](ASPIRE.md#the-sample)), and a failure there blocks the release like any
   other). When they pass, the `publish` job parks awaiting approval of the `release` environment. Approve it, and the packages go to nuget.org and then
   `@melangedb/client` to npm. Before approving, check that the npm trusted publisher is active
   (see [npm](#npm)): a new one lapses two days after it is created if nothing publishes through it.
5. Bump `VersionPrefix` to the next version, and `clients/typescript/package.json` with it, so
   `main` prereleases sort above the release. **The bump changes three committed manifests**,
   because a manifest records the generator version that wrote it and their staleness guards
   compare byte-for-byte on purpose. Re-export all three in the same PR, or CI fails on the bump
   alone:

   ```
   dotnet build samples/MelangeDB.Sample.Worker -c Debug
   dotnet build tests/MelangeDB.Transport.Tests -c Debug
   dotnet run --project src/MelangeDB.Cli -- schema \
     samples/MelangeDB.Sample.Worker/bin/Debug/net10.0/MelangeDB.Sample.Worker.dll \
     -o samples/MelangeDB.Sample.Worker/melange-schema.json
   dotnet run --project src/MelangeDB.Cli -- schema \
     tests/MelangeDB.Transport.Tests/bin/Debug/net10.0/MelangeDB.Transport.Tests.dll \
     -o tests/MelangeDB.Transport.Tests/melange-schema.json
   dotnet run --project tools/MelangeDB.Conformance -c Release -- schema
   ```

   The committed TypeScript bindings and the conformance corpus need nothing: the schema hash
   excludes the generator version, and no frame carries it.

   The generator-code snapshots under `tests/MelangeDB.CodeGen.Tests/Snapshots/` need no such
   treatment — they pin the version to `0.0.0.0` before comparing, because a snapshot of generated
   code asserts the code, not which build emitted it.
6. **0.6.0 only, after the packages are on nuget.org:** deprecate `MelangeDB.Storage.Faster` there
   (Manage package → Deprecation: every version, reason *Legacy*, alternate package
   `MelangeDB.Storage.Paged`, latest version). The workflow cannot do this. Unlike unlisting, a
   deprecation leaves restores working and shows the new id in the IDE and in `dotnet list package
   --deprecated`, which is the point of publishing the forwarder at all.

   **The same PR moves the upgrade window** in `tools/MelangeDB.Compat/Versions.props`, the one
   place it is pinned:
   - `MelangeCompatPrevious`: every release the one in development may share a cluster with, as
     the newest patch of each minor: its own minor, once that has shipped, and the minor before.
     While `main` develops 0.6.0 it is `0.5.3`; after 0.6.0 ships, `0.6.0;0.5.3`; once `main`
     moves on to 0.7.0, `0.6.<newest>`.
   - `MelangeCompatClients`: the newest patch of each minor a client may lag by: the release in
     development's own minor, once shipped, and the two before it. While `main` develops 0.6.0 it
     is `0.5.3;0.4.1`; after 0.6.0 ships, `0.6.0;0.5.3;0.4.1`; at 0.7.0, `0.6.<newest>;0.5.3`.
   - A gap in `tools/MelangeDB.Compat/KnownGaps.cs` whose releases have all left both lists goes
     with them.

Two deliberate gates sit between a typo and a permanent nuget.org version: a pushed tag publishes
nothing by itself, and the publish job waits on a reviewer even after the release exists. That
asymmetry is on purpose — a version on nuget.org can never be deleted, only unlisted.

## The upgrade window

What a release promises about running beside other versions (road-to-0.6 phase 35). Every item is
checked by the compatibility suite, `tools/MelangeDB.Compat`, against the published packages of the
releases pinned in `tools/MelangeDB.Compat/Versions.props`, before every release publishes and
every night ([plan](road-to-0.6/plan-phase-35.md)).

- **A cluster may run two adjacent minor versions at once, in either order.** While a cluster moves
  from 0.5.x to 0.6.x, the hub and each shard node may be on either version, whichever is upgraded
  first. Two minors apart (0.4 with 0.6) is outside the window: upgrade through the minor between.
- **A client may be up to two minors behind the server.** A 0.6 server serves 0.5 and 0.4 clients,
  C# (`MelangeDB.Client`) and TypeScript (`@melangedb/client`), connected through every step of a
  rolling upgrade. A client older than that is refused by protocol version when the server retires
  the version it speaks, with an `unsupported_version` error naming both sides' protocol versions
  and the releases that speak them. 0.6 retired version 2, so it refuses 0.2 clients.
- **A node or hub outside the window is refused at authentication**, with a message naming the
  releases on both sides. From 0.6 a hub refuses a node from before 0.5.0 (EventId 1774) and a node
  refuses a hub from before 0.5.0, then stops connecting until it is restarted (EventId 1775): neither
  offers binary node-link frames.
- **A rollback inside the window works.** The previous release opens what the current one wrote: a
  shard's log and snapshot, its `melange.originator` and `borrowed.sidecar`, the hub's log and its
  `melange.membership.json`.
- **A backup taken mid-upgrade restores under either version**, with every shard's rows and AutoInc
  originator.
- **Not covered:** a change to the application's own schema in the same deploy, which is a
  stop-the-fleet deploy ([MIGRATION.md](MIGRATION.md)); earlier patches of a minor than the one
  pinned (0.5.0 to 0.5.2 when 0.5.3 is pinned); and any version pair a release's changelog narrows
  under Upgrading.

**The procedure the suite runs**, one process at a time:

- *A shard node:* drain each of its shards to another node (`MelangeClusterCoordinator.DrainShardAsync`),
  stop it, start the new build under the same `Cluster:NodeName` on the same shared
  `Cluster:ShardDataPath`, and drain its shards back if you want them there.
- *The hub:* stop it and start the new build on the same data and ports. Every client drops and
  reconnects (the gateway does not resume sessions), so clients need a reconnect policy; nodes keep
  serving their shards while the hub is down, for up to `Cluster:FailureTimeoutMs`.

**When a change cannot keep the window**, the PR that makes it says so under Upgrading in that
release's changelog entry, naming what order or procedure works instead, and changes the suite in
the same PR to check the narrower window (a gap in `tools/MelangeDB.Compat/KnownGaps.cs`, scoped to
the releases it applies to) rather than letting it fail. The window shrinks for that release only.

**Running the suite.** From the repository root, with network access to nuget.org and npm, and
Node 22 or later on `PATH`:

```
dotnet run --project tools/MelangeDB.Compat -c Release
```

It builds the current side, restores the pinned releases into `artifacts/compat`, runs both upgrade
orders, and exits nonzero on any failed check. Every process's log, the archives and `report.md`
stay in `artifacts/compat`. `--only hub-first` or `--only nodes-first` runs one order, and
`--no-build` reuses what is already restored.

## Publishing

Two jobs in `.github/workflows/ci.yml` handle packages, and the split matters:

- **`pack`** runs on `main` — a push, or a manual dispatch from that branch — packs the `-ci.N`
  prerelease, uploads it as a workflow artifact, and pushes it to **GitHub Packages**. It has **no**
  `environment`, so ordinary pushes never wait on a reviewer, and it authenticates with the built-in
  `GITHUB_TOKEN` — there is no secret to configure. The only setting it needs is
  `permissions: packages: write` on the job.
- **`publish`** runs **only** on `release: [published]`, is gated behind the `release` environment,
  and pushes to **nuget.org** via Trusted Publishing. Both jobs need the `test` job green first,
  and both push with `--skip-duplicate` so re-running a workflow is idempotent — which matters
  for `pack`, because a re-run reuses `github.run_number` and therefore repacks a version it has
  already pushed.

The two feeds carry different things on purpose: **nuget.org gets releases, GitHub Packages gets
every commit to `main`.** Nothing reaches nuget.org without a published GitHub Release and a
reviewer.

A package is filed against a repository by the `<RepositoryUrl>` baked into the nupkg — set once in
`Directory.Build.props`. Push a package whose `RepositoryUrl` names a different repository and the
feed rejects it rather than quietly filing it somewhere else, so that property is load-bearing for
more than the "Source" link on the listing.

### Trusted Publishing

Publishing uses [nuget.org Trusted Publishing](https://learn.microsoft.com/en-us/nuget/nuget-org/trusted-publishing),
so **there is no long-lived API key stored anywhere**. The job requests a signed OIDC token from
GitHub, nuget.org validates it against a policy naming this repository, and exchanges it for an API
key valid for one hour. Nothing to rotate, nothing to leak.

The moving parts:

- **`permissions: id-token: write`** on the `publish` job. Without it GitHub issues no OIDC token
  and the login step fails.
- **`NuGet/login@v1`** runs immediately before the push, not at the top of the job — the exchanged
  key expires in an hour, and one token buys exactly one key.
- **`NUGET_USER`**, a repository **secret** (Settings → Secrets and variables → Actions) holding the
  nuget.org **profile name** — not an email address. It isn't really a credential, but the workflow
  reads `secrets.NUGET_USER`, so setting it as a *variable* instead leaves it empty; the job fails
  with an explicit message rather than a confusing login error if that happens.

The policy on nuget.org is bound to three things, and each one is a way to break publishing:

| Policy field | Value here | Breaks if |
| --- | --- | --- |
| Repository owner | `tyler-loy` | The repo moves to an org |
| Repository | `MelangeDB` | The repo is renamed |
| Workflow file | `ci.yml` | The file is renamed, or the publish job moves to another workflow file |
| Environment (optional) | `release` | The job's `environment:` is renamed or removed |

The workflow-file binding is the easy one to trip over: **the publish job must stay in `ci.yml`**, or
the policy has to be updated to match. The field is the bare file name — not the
`.github/workflows/` path.

**Setting the Environment field is worth doing.** The `publish` job declares `environment: release`,
and naming that in the policy makes nuget.org reject an OIDC token minted from any other context —
so the environment stops being only a GitHub-side approval prompt and becomes something nuget.org
enforces too. Leave the field empty and any workflow run from this repo's `ci.yml` satisfies the
policy, approval gate or not.

Create the environment under Settings → Environments → `release`, and add yourself as a required
reviewer. Without a reviewer configured the environment exists but gates nothing.

Two more things worth knowing:

- **A policy created against a private repo starts "temporarily active" for 7 days.** nuget.org needs
  the GitHub repository and owner IDs to pin the policy against resurrection attacks, and it only
  learns them from a successful publish. If no publish happens inside that window the policy goes
  inactive — restartable at any time, but worth knowing before the first release. Publishing once
  after the repo is public makes it permanently active.
- **Reserve the `MelangeDB.*` package ID prefix** (Account → Reserved package ID prefixes) if you
  haven't. That's separate from trusted publishing, and it's what stops anyone else from publishing a
  `MelangeDB.Something` that looks official.

### npm

`@melangedb/client` publishes from the same `publish` job, last, by npm's
[trusted publishing](https://docs.npmjs.com/trusted-publishers) (OIDC), so there is no npm token
anywhere either. The job installs npm 11.8.0 (trusted publishing needs 11.5.1 or later), checks
that the release tag matches `package.json`, runs the package's tests, and runs `npm publish`. The
repository is public, so npm attaches provenance itself. The package lives in the `melangedb` npm
organization, and its trusted publisher is configured on npmjs.com under the package's Settings:

| Field | Value here | Breaks if |
| --- | --- | --- |
| Organization or user | `tyler-loy` | The repo moves to an org |
| Repository | `MelangeDB` | The repo is renamed |
| Workflow filename | `ci.yml` | The file is renamed, or the publish job moves to another workflow file |
| Environment | `release` | The job's `environment:` is renamed or removed |
| Allowed actions | `npm publish` | Unticked: CI could then only stage, and every release would wait on a manual approval at npmjs.com |

Two npm-specific things:

- **A new trusted publisher lapses after two days** if nothing publishes through it, and then can
  only be deleted and re-created. Re-create it shortly before the first release that uses it.
- `package.json`'s `repository.url` (`git+https://github.com/tyler-loy/MelangeDB.git`) must name
  this repository exactly, or npm refuses the OIDC token.

## Consuming the packages

Once published, nothing special is required — nuget.org is a default source in every SDK install:

```
dotnet add package MelangeDB.Core
dotnet add package MelangeDB.Server
dotnet add package MelangeDB.Storage.Paged
dotnet add package MelangeDB.CodeGen
```

Or as a `PackageReference`:

```xml
<ItemGroup>
  <PackageReference Include="MelangeDB.Core" Version="0.6.0" />
  <PackageReference Include="MelangeDB.Server" Version="0.6.0" />
  <PackageReference Include="MelangeDB.Storage.Paged" Version="0.6.0" />
  <PackageReference Include="MelangeDB.CodeGen" Version="0.6.0" />
</ItemGroup>
```

`MelangeDB.CodeGen` is the source generator; a `PackageReference` to it is all it takes — the
generator runs during the consumer's build exactly as the in-repo `ProjectReference ...
OutputItemType="Analyzer"` form does.

The `melange` CLI installs as a tool:

```
dotnet tool install --global MelangeDB.Cli
```

### Consuming prereleases

Every push to `main` publishes `<VersionPrefix>-ci.<run-number>` to GitHub Packages. That feed is
not a default source, and — this is the part that surprises people — **restoring from it requires
authentication even though this repository is public.** GitHub Packages has never supported
anonymous NuGet restore; a public package is publicly *visible*, not publicly *restorable*.

Add the source with a classic personal access token carrying the `read:packages` scope. Put it in a
`nuget.config` beside the consuming solution rather than in the global one, so the credential's
blast radius is one repository:

```xml
<?xml version="1.0" encoding="utf-8"?>
<configuration>
  <packageSources>
    <add key="melangedb-ci" value="https://nuget.pkg.github.com/tyler-loy/index.json" />
  </packageSources>
  <packageSourceCredentials>
    <melangedb-ci>
      <add key="Username" value="YOUR_GITHUB_USERNAME" />
      <add key="ClearTextPassword" value="%GITHUB_PACKAGES_TOKEN%" />
    </melangedb-ci>
  </packageSourceCredentials>
</configuration>
```

`%GITHUB_PACKAGES_TOKEN%` is expanded from the environment, so the token itself stays out of the
file and out of version control. Then reference an explicit prerelease version — a floating range
would drag in a new build of `main` on every restore, which is not what you want holding a
dependency steady:

```xml
<PackageReference Include="MelangeDB.Core" Version="0.1.1-ci.42" />
```

All fourteen packages are pushed together at the same `-ci.N`, so pin them to one number. Prereleases
are **not** a supported surface: they are whatever `main` was at that commit, they can be deleted,
and the API may change between two consecutive ones. Use them to try a fix before a release exists,
not to run anything you care about.

**The run number is not the whole version, and the prefix moves without warning.** `-ci.N` counts
workflow runs and never resets, so it is tempting to treat it as the version and paste a new `N`
into an existing pin. But every release bumps `VersionPrefix` (step 5 above), and the very next push
to `main` publishes under the new prefix — so `0.2.0-ci.179` does not exist if the prefix moved to
`0.2.1` at run 158. The failure is a loud `NU1101` package-not-found rather than a wrong resolve,
which is the right way for it to fail, but it costs a detour.

Read the **full version string** off the run's `packages-ci.N` artifact or the GitHub Packages
listing rather than composing it from a prefix you remember. There is no NuGet syntax for "whatever
prefix, this suffix" — a range like `[0.0.0-ci.179,)` resolves to the *highest* matching version,
not that build — so the version has to be carried whole. Keeping it in one MSBuild property makes
moving the pin a single edit and makes the prefix visible while you do it:

```xml
<PropertyGroup>
  <MelangeVersion>0.2.1-ci.179</MelangeVersion>
</PropertyGroup>
<ItemGroup>
  <PackageReference Include="MelangeDB.Core" Version="$(MelangeVersion)" />
  <PackageReference Include="MelangeDB.Server" Version="$(MelangeVersion)" />
</ItemGroup>
```

## CI

`.github/workflows/ci.yml` is the whole pipeline. Its `test` job runs on every PR, every push to
`main`, every published release, and on demand — **not** on a pushed tag, which triggers nothing at
all, so don't wait for a check mark to appear on one: restore, Release build (warnings-as-errors),
then the test suite in
**both** Release and Debug. Skipped tests fail the run — the Postgres suite self-skips when
Docker is missing, and CI treats a skip as a broken environment, not a pass. `ubuntu-latest` has
Docker preinstalled, which is what the Testcontainers suites use.

The cluster and load suites build in CI but do not execute there; they are calibrated against real
hardware and must be run locally. See [CONTRIBUTING.md](../CONTRIBUTING.md) for that bar.

**Recovering a lost run on `main`.** Actions → CI → *Run workflow*, with `main` selected. Use it
when a run on `main` never produced a result and `Re-run jobs` will not clear it — an outage, a
runner shortage, a run orphaned mid-re-run. Dispatching from `main` runs `test` and `pack`, so it
produces the `-ci.N` prerelease the lost run owed; dispatching from a topic branch runs `test` only.
Nothing about dispatch can reach nuget.org — `publish` fires on `release: [published]` and nothing
else. This trigger exists because without it the only recovery was an empty commit on `main`,
which is how the 2026-08-06 outage was going to have to be settled (#55).

CI sets `MELANGE_TEST_TIME_SCALE=4` (a test-infra knob, not a MelangeDB option): the integration
suites' wait-helper deadlines multiply by it so shared slow vCPUs get proportionally more wall
clock. Assertions are unchanged — the awaited conditions still have to come true. Unset (the
default, scale 1) on real hardware.

Two more test-infra knobs choose what a suite runs on. `MELANGE_TEST_NATIVE_DIRECTORY=0` (or `1`)
runs the paged store suite on the managed (or native) key directory; CI runs the suite both ways,
in the main job and on Windows, Linux arm64 and musl. `MELANGE_TEST_PAGED_STORE=1` runs the cluster
suite's nodes on the paged store instead of in memory, for a local run. Until 0.6,
`MELANGE_TEST_PAGED_ENGINE` chose FASTER or MelangeLog for both, and CI ran the store suite once
per engine; with one engine there is nothing to choose.

`MELANGE_TEST_AZURE_BLOB_URI=https://<account>.blob.core.windows.net` runs the Azure Blob driver's
suite, and the cluster suite's Azure classes, against a real storage account instead of Azurite,
signed in with `DefaultAzureCredential` (an identity with Storage Blob Data Contributor). It is for a
run by hand from a VM in the account's region, never CI: the tests create a container each and leave
it, so use an account kept for testing and empty it afterwards. Phase 39's
[real-account run](road-to-0.6/plan-phase-39.md#measured-2026-11-29-the-driver-on-a-real-account)
used it.

The Azure Files driver's suite and the cluster suite's Azure Files classes run on an in-memory share
by default: Azure Files has no emulator, so they need no Docker, and CI runs them so.
`MELANGE_TEST_AZURE_FILES_URI=https://<account>.file.core.windows.net` (signed in with
`DefaultAzureCredential`, which needs **Storage File Data Privileged Contributor** on the share,
because the driver uses the REST API's backup intent) or `MELANGE_TEST_AZURE_FILES_CONNECTION=<connection
string>` runs them against a real share instead, named by `MELANGE_TEST_AZURE_FILES_SHARE` (default
`melange-tests`). The share must exist and use SMB; the tests never create one. Each test works under
a directory of its own in the share, with 1 MiB log segments, and removes the directory when it is done
(a cluster test, once no second cluster will start over the same place); a removal that fails leaves
litter and does not fail the test, so look for `t…`, `c…` and `probe-…` directories after an interrupted
run. Size the share for the largest test running at once, not the whole run: about 32 GiB filled up
before the cleanup existed, and 128 GiB passed. On a real share the tests that tear a write part way skip (only the in-memory share can),
and the checks the in-memory share makes of every call (no create over a file, no change to a leased
file without its lease) are made from the requests alone. A run by hand, from a VM in the account's
region:

```bash
export MELANGE_TEST_AZURE_FILES_URI=https://<account>.file.core.windows.net
export MELANGE_TEST_AZURE_FILES_SHARE=melange-tests
export MELANGE_TEST_TIME_SCALE=4
dotnet test tests/MelangeDB.Storage.AzureBlob.Tests -c Release --filter "FullyQualifiedName~.Files|FullyQualifiedName~AzureFiles|FullyQualifiedName~FakeShare"
dotnet test tests/MelangeDB.Cluster.Tests -c Release --filter "FullyQualifiedName~AzureFiles"
```

`FakeShareTests` is the probe table of [phase 40](road-to-0.6/plan-phase-40.md#what-the-service-does-measured-before-designing):
on a real share it checks the share, which is how the in-memory one is kept honest.
