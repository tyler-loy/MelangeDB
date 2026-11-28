# Phase 32: MelangeLog holds any key the codec can encode

**Status:** in progress, started 2026-11-28. The two decisions in the
[0.6 README](README.md#32-melangelog-holds-any-key-the-codec-can-encode) were settled the same day:
the new limit is whatever the codec can encode, and the inline threshold stays at 1 KiB. This plan
records what exists, the design, the tests, and the measurements the owner runs.

## What exists

- **MelangeLog's record** is a 16-byte header (`KeyLength`, `ValueLength`, `Capacity`, `Checksum`),
  the key, then the value, 8-byte aligned. A record that fits a page never straddles one; a larger
  one starts on a page boundary and runs across as many pages as it needs. The code assumes the
  header and the key always sit in the record's first page, and caps the key at `MaxKeyLength`
  (1,024 bytes, the table id included). Every path reads the key from that first page: reads
  compare it there, an in-place update compares it there, compaction copies it from there onto the
  stack, and an append writes it there.
- **The cap is enforced twice.** `MelangeLogPagedKv.CheckKey` throws on a longer key, and
  `ValidateHeader` treats a header with a longer key as corrupt. The paged store turns the engine's
  `MaxKeyBytes` into `IHotStore.MaxKeyBytes` (1,020 bytes in the main space, 1,019 with a blob
  space, which prefixes an ordinal byte too).
- **The pre-commit guard.** `MelangeEngine.CheckKeyLengths`, added for #307 in 0.5.0, refuses a
  write whose primary key is over `IHotStore.MaxKeyBytes` before anything is appended. Without it a
  long key reached the commit log, failed in the store, closed the database to writes, and failed
  again on every replay.
- **The commit log's own limit.** `LogRecordCodec` writes each op's key length as a 16-bit field,
  with an unchecked cast. An encoded primary key over 65,535 bytes is therefore acknowledged,
  written with a truncated length, and the next start fails replaying it (`EndOfStreamException`,
  confirmed on `main` with a 65,536-byte key on the in-memory store). No guard checks this today,
  under any engine. It is the real limit the README's decision 1 refers to: the row codec itself
  (strings and bytes with 32-bit lengths), snapshots (32-bit key lengths) and node links (varints)
  all take longer keys.
- **The native key directory** already holds long keys: a part longer than a page entry allows
  moves to a separate allocation, and the entry keeps a pointer. FASTER takes any key.

## Design

### Where a long key goes

A key longer than 1 KiB moves out of the record's first page: it is written right after the header
and may run across pages, exactly as a large value already does. The header and the byte layout
are unchanged. Only the rule "the key is in the first page" is narrowed to "a key of at most 1 KiB
is in the first page".

- **Keys of at most 1 KiB keep today's layout and work.** Reads, in-place updates, compaction and
  appends do the same comparisons and copies as before, reading and writing the key in the
  record's first page; the key comparison is inlined so it costs what the one it replaced did. That
  is the settled threshold (decision 2).
- **A longer key takes the spanning path.** Reads compare it piece by piece, page by page, from the
  ring, the segment map or the file, with the same copy routine that already reads a value spanning
  pages. Appends write it page by page, as a value. Compaction copies it into a pooled buffer
  instead of onto the stack.
- **The index is unchanged.** It already keeps the key's 128-bit hash and the record's address and
  size, never the key. That was the half of #307's option 1 that MelangeLog already had.
- **Validation keeps its strength.** `ValidateHeader` drops the 1 KiB bound on `KeyLength` and keeps
  the check that the whole record (header, key and capacity) lies below the tail. A corrupt key
  length is still caught by that bound, by the stored key comparing unequal on a read, or by the
  value checksum, which is bound to the key's hash.

Nothing else on disk changes. There is no new record kind, no flag, and no second record.

### Why not a separate key record

#307's option 1, read literally, puts a long key in a record of its own and has the row's record
carry its address, as the native directory does with a pointer. That was weighed and set aside:

- **Every long-key write would be two appends.** A crash, or a failed flush, between them leaves a
  key record with no row. Today every write is one append, and the tail moves only once a record is
  whole.
- **A delete would have to read.** Today a delete reads nothing: the index slot has the record's
  size, so the live-byte accounting needs no I/O. A key record's bytes would have to be found
  through the row's record, which may be on disk.
- **Compaction would need back-references.** A key record is live while some current row record
  points at it. Proving that from the key record means hashing the key, probing the index, reading
  the row's record and comparing addresses.
- **It buys nothing here.** The native directory moves long parts out because its pages are
  fixed-size slotted pages that must hold several entries each. A log record has no such limit: it
  can already run across pages. The only saving would be not rewriting a long key on an appended
  update, and the commit log rewrites the whole key on every update anyway.

So "out of line" means out of the record's first page, not out of the record. This is the
implementer's call, recorded below as decision 3 for the owner to confirm.

### The limit, and the pre-commit guard

- **MelangeLog has no key limit of its own.** `MelangeLogPagedKv.MaxKeyBytes`, `CheckKey` and the
  `IPagedKv.MaxKeyBytes` seam go. `FasterHotStore` no longer overrides `IHotStore.MaxKeyBytes`, so
  the paged store reports the interface's default, unlimited.
- **The guard moves to the codec's real limit.** `CheckKeyLengths` refuses a key over the lower of
  `IHotStore.MaxKeyBytes` (kept, since a custom store may still declare one) and the commit log's
  65,535 bytes. That closes the silent truncation above on every engine, with the same ordinary
  error before the log that #307's guard gives.
- **The codec stops truncating.** `LogRecordCodec` writes the key length with a checked cast, so a
  path that ever bypassed the guard would throw before any byte reached the log, not write a record
  that cannot be read.

### Compaction, recovery, scans and restore

- **Compaction** walks a segment by reading each record's header and stepping
  `HeaderSize + KeyLength + Capacity`, which already holds for any key length. A long key is copied
  out in pieces and hashed to probe the index, then the record is appended again in one piece. A
  record that spans into the victim from the segment before is handled as today.
- **A dead record's long key may run into a deleted segment.** Compaction hashes a key to learn
  whether its record is live, so it reads the key before it knows. An inline key never leaves the
  record's first page, but an out-of-line key of a dead record can run into a later segment that
  compaction already deleted. Such a record is dead by construction (a live record's bytes count as
  live in every segment they touch, and a segment is deleted only at zero), so compaction checks
  the segments the key covers first and skips the record without reading it. The model test found
  this on its first run.
- **Recovery** is replay into an empty store, which is just writes. A log holding long keys,
  whichever engine wrote it, now rebuilds into MelangeLog. That is the deployment the 0.5.0 upgrade
  notes sent to FASTER.
- **Scans** go through `ReadMany`. Its prefetch measured a record's length from the header with the
  key clamped to 1 KiB; it now uses the key's own length, still clamped to the segment's end.
- **Restore** is a new data directory replayed on start, so it is recovery.

### Crash safety

Nothing here adds a multi-step write. A long-key record is appended exactly as a large value is:
the header, the key and the value are written into the ring page by page, and the tail moves only
once the record is whole. The store is a projection rebuilt from the commit log on every start, so
nothing on disk is read across a restart. The case worth testing is therefore not a torn write but
a long key in a log that is killed and replayed, and a long key over a failed flush, which must
close the space to writes the way any other record does.

## Tests

In `tests/MelangeDB.Storage.Faster.Tests`:

- **The key-value space on its own** (`MelangeLogModelTests`): the randomized model run gains long
  keys (just over 1 KiB, several KiB, longer than a 4 KiB page, and longer than a 16 KiB segment)
  mixed with short ones, under every read mode, with compaction on and off and a two-page ring.
  That puts long keys through upserts in place and by append, deletes, point and batched reads,
  eviction, spanning pages and segments, and compaction, with the live-byte accounting checked.
- **A forced hash collision on a long key** is still detected on read and on upsert.
- **Through the engine** (`LongKeyTests`, rewritten): a paged table on MelangeLog takes a key at the
  codec's own limit (65,535 bytes), updates it, reads it, scans it, deletes it, and rebuilds it
  after a restart. One byte more is refused before the log, the database carries on, and a restart
  replays cleanly.
- **A log holding long keys rebuilds into MelangeLog**: written under FASTER and restarted on
  MelangeLog (the stranded deployment), and taken through a backup and a restore.
- **Mixed short and long keys under compaction**: a paged table with keys on both sides of the
  threshold rewritten until compaction reclaims segments, then every row checked, before and after
  a restart.
- **Long keys over a failed flush** (the flush-fault injection `FlushFaultTests` uses): the engine
  closes to writes, and a restart rebuilds every acknowledged long-keyed row.

In `tests/MelangeDB.Core.Tests`, for the guard's move: on the in-memory store, a key of 65,535
bytes is accepted and replays after a restart, and a key of 65,536 is refused before the log, with
the database still taking writes.

**Proving the tests catch the bug:** with MelangeLog's 1 KiB cap put back, the engine-level and
model tests must fail; with the guard put back to `IHotStore.MaxKeyBytes` alone, the Core test must
fail.

## Measurements (for the owner to run)

Nothing is measured by the implementer: another workload shares the machine, and concurrent runs
would corrupt both. These are the commands, from the repository root of a checkout that has both
branches.

**Build both arms once.** A is `main`, B is `phase-32/long-keys`:

```
git worktree add ../melange-a main
git worktree add ../melange-b phase-32/long-keys
dotnet publish ../melange-a/bench/MelangeDB.HotStoreBakeoff -c Release -r linux-x64 --self-contained false -o out-a
dotnet publish ../melange-b/bench/MelangeDB.HotStoreBakeoff -c Release -r linux-x64 --self-contained false -o out-b
```

**Short keys, no regression: three interleaved pairs, A then B, in the capped container.**

```
for i in 1 2 3; do
  for arm in a b; do
    docker run --rm --memory 1g --memory-swap 1g --cpus 8 -v "$PWD/out-$arm:/app:ro" -w /tmp \
      mcr.microsoft.com/dotnet/runtime:10.0 /app/MelangeDB.HotStoreBakeoff \
      --engines melangelog --rows 1000000 --blob-rows 200000 --budget-mb 64 --ops 1000000 \
      --root /tmp/bakeoff | tee short-$arm-$i.txt
  done
done
```

Compare each pair's rows for hot, uniform and mixed updates, hot and cold reads, full scan, blob
reads and rewrites, churn, and the footprint lines. A regression is a B worse than its own A in all
three pairs; a difference inside the spread of the three A runs is noise.

**Long keys: B only, MelangeLog against FASTER in the same build.** The bake-off gains
`--long-key-bytes N` (off by default) and `--long-key-rows M` (default 50,000): after the usual
phases and their verification, it inserts M rows of a string-keyed table whose encoded keys are N
bytes, then updates, reads, scans and deletes them, checking every row read back. A does not have
the flag, and MelangeLog on A refuses these keys, so there is no A arm.

```
for i in 1 2; do
  docker run --rm --memory 1g --memory-swap 1g --cpus 8 -v "$PWD/out-b:/app:ro" -w /tmp \
    mcr.microsoft.com/dotnet/runtime:10.0 /app/MelangeDB.HotStoreBakeoff \
    --engines faster,melangelog --rows 1000000 --blob-rows 200000 --budget-mb 64 --ops 1000000 \
    --long-key-bytes 2048 --long-key-rows 50000 --root /tmp/bakeoff | tee long-$i.txt
done
```

2 KiB keys are past the threshold and inside one page, and 50,000 of them hold about 100 MiB of
keys in the native directory and the bench's own arrays, which keeps the run inside the 1 GiB cap.
`--long-key-bytes 16384` puts each key across pages (a page is 4 KiB or more); use
`--long-key-rows 5000` with it for the same memory.

## Measured (2026-11-28)

The capped bake-off as above (Docker, 1 GiB, 8 CPUs, `--ops 1000000`). A = `main` at 876f12b,
B = this branch.

**Short keys: no regression.** Six interleaved pairs, three A-first and three B-first. No measure
was worse in B in five or six of the six pairs, the bar for a regression. The medians of B/A were
0.96–1.05 for every throughput, and each phase's spread across pairs (for example 0.88–1.09 for
uniform updates, 0.78–1.68 for cold reads) was wider than any difference between the arms. The
closest to a lean was rebuild, a median 4% slower in B on a 1.6–1.8 s rebuild, worse in four
pairs. The managed heap, disk and working set were the same.

**Long keys: MelangeLog now holds them, and at 2 KiB beats FASTER on every measure.** B only, both
engines in one run, since `main`'s MelangeLog refuses these keys:

| 50,000 rows, 2,048-byte keys (two runs) | FASTER | MelangeLog |
| --- | ---: | ---: |
| inserts (ops/s) | 43,793–49,744 | 153,657–156,632 |
| updates (ops/s) | 48,488–52,029 | 140,068–141,270 |
| reads (ops/s) | 69,814–76,727 | 377,186–411,045 |
| reads p99 (us) | 117–125 | 6.73–9.76 |
| full scan (rows/s) | 123,442–138,499 | 254,874–265,707 |
| deletes (ops/s) | 193,708–216,915 | 268,813–312,750 |
| managed heap after (MiB) | 178 | 99.9 |
| disk after (MiB) | 288 | 384 |

At 16 KiB (5,000 rows, one run), where each key spans several 4 KiB pages, MelangeLog was faster at
inserts (17,384 against 6,533 ops/s), reads (13,003 against 10,255), scans and deletes, and
slower at updates (3,525 against 6,217 ops/s): an update compares the whole key across its pages
before it rewrites in place. Its disk was higher in both, from preallocated segments, as with
short keys.

## Decisions

1. *The new limit* (settled 2026-11-28): whatever the codec can encode. That is 65,535 bytes of
   encoded primary key, set by the commit log's 16-bit key length and the same on every engine.
2. *The inline threshold* (settled 2026-11-28): 1 KiB, so every key that works today keeps its
   exact layout and code path.
3. *Where a long key goes* (implementer's call, 2026-11-28, for the owner to confirm): in the same
   record, after the header, spanning pages as needed, rather than in a separate key record. See
   [Why not a separate key record](#why-not-a-separate-key-record).
4. *The guard* (implementer's call, 2026-11-28): kept, and moved to the codec's limit, since that
   limit was unguarded on every engine.
