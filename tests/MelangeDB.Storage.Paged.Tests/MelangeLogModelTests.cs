using System.Buffers.Binary;
using MelangeDB.Core;
using Xunit;

namespace MelangeDB.Storage.Faster.Tests;

/// <summary>
/// melangelog against a dictionary, under randomized upserts, deletes, reads and batched reads. Tiny
/// pages, ring and segments put every path under load: eviction, records spanning pages and segments,
/// in-place shrink and regrow (#137), and blind appends over flushed records, with the live-byte
/// accounting checked against the log at the end. The store suite runs the engine through the whole
/// store (MELANGE_TEST_PAGED_ENGINE=melangelog); this drives the key-value space on its own.
/// </summary>
public sealed class MelangeLogModelTests
{
    public static TheoryData<string, bool, bool, int> Modes => new()
    {
        { "Mmap", false, false, 3 },
        { "Mmap", false, true, 3 },
        { "Mmap", true, true, 3 },
        { "Pread", false, false, 3 },
        { "Pread", false, true, 3 },

        // A two-page ring: the tail page is the only mutable one, and every new page waits on the flusher.
        { "Mmap", false, true, 1 },
    };

    [Theory]
    [MemberData(nameof(Modes))]
    public void Every_read_returns_what_the_model_holds(string readMode, bool pointPread, bool compact, int ringPageBits) =>
        RunModel(readMode, pointPread, compact, ringPageBits, Key);

    /// <summary>
    /// The same run with a quarter of the keys short and the rest out of line (#307): just past the
    /// 1 KiB threshold, longer than a 4 KiB page, and some longer than a 16 KiB segment, with keys of
    /// exactly the threshold among them. Long keys go through in-place and appended upserts, deletes,
    /// point and batched reads, eviction, and compaction copying them forward.
    /// </summary>
    [Theory]
    [MemberData(nameof(Modes))]
    public void Long_keys_beside_short_ones_read_back_what_the_model_holds(string readMode, bool pointPread, bool compact, int ringPageBits) =>
        RunModel(readMode, pointPread, compact, ringPageBits, MixedKey);

    private static void RunModel(string readMode, bool pointPread, bool compact, int ringPageBits, Func<int, byte[]> keyOf)
    {
        var mode = Enum.Parse<MelangeLogReadMode>(readMode);
        const int keySpace = 600;
        const int ops = 20_000;
        var directory = Directory.CreateTempSubdirectory("melange-mlog-model-").FullName;
        var random = new Random(7);
        var model = new Dictionary<int, byte[]>();

        // 4 KiB pages, an 8-page ring (or 2), 16 KiB segments: a 20 KiB value spans pages and segments.
        using (var kv = new MelangeLogPagedKv(
                   Path.Combine(directory, "check.mlog"), 12, ringPageBits, 14, 16, MelangeLogTuning.Default with { ReadMode = mode }, 512, pointPread))
        {
            for (var n = 0; n < ops; n++)
            {
                // Compaction as hard as it goes: any garbage past 10% triggers it, a few KiB a step,
                // so segments are walked and dropped while every other path runs around them.
                if (compact && n % 25 == 0)
                {
                    kv.PrepareCompactionStep();
                    kv.Compact(1.1, 4096);
                    if (n % 1000 == 0)
                        AssertAccounting(kv);
                }

                var id = random.Next(keySpace);
                var key = keyOf(id);
                switch (random.Next(10))
                {
                    case < 5:
                        var value = Value(random, id, n);
                        kv.Upsert(key, value);
                        model[id] = value;
                        break;
                    case 5:
                        kv.Delete(key);
                        model.Remove(id);
                        break;
                    case 6:
                        var ids = new int[random.Next(1, 40)];
                        var keys = new byte[ids.Length][];
                        for (var i = 0; i < ids.Length; i++)
                            keys[i] = keyOf(ids[i] = random.Next(keySpace));
                        var values = new byte[]?[ids.Length];
                        _ = kv.ReadMany(keys, values);
                        for (var i = 0; i < ids.Length; i++)
                            Expect(model, ids[i], values[i], n);
                        break;
                    default:
                        Expect(model, id, kv.Read(key, out _), n);
                        break;
                }
            }

            for (var id = 0; id < keySpace; id++)
                Expect(model, id, kv.Read(keyOf(id), out _), ops);
            Assert.Equal(model.Count, kv.Addresses.IndexEntries);
            AssertAccounting(kv);

            // Every live byte is some current record's: delete them all and nothing is left counted.
            foreach (var id in model.Keys)
                kv.Delete(keyOf(id));
            AssertAccounting(kv);
            Assert.Equal(0, kv.Statistics.LiveBytes);
            Assert.All(kv.SegmentAccounting, static segment => Assert.Equal(0, segment.Live));

            // Nothing live: compaction drops every segment that has been flushed.
            if (compact)
            {
                while (kv.Compact(1.1, 1 << 20).MoreWork)
                {
                }

                var flushed = kv.Addresses.Head >> 14;
                Assert.All(kv.SegmentAccounting.Take((int)flushed), static segment => Assert.True(segment.Dropped));
                Assert.True(kv.Statistics.ReclaimedBytes > 0);
                Assert.True(kv.Statistics.RelocatedBytes > 0);
                Assert.True(kv.Statistics.LogBytes <= kv.Addresses.Tail - (flushed << 14));
            }
        }

        Assert.Empty(Directory.EnumerateFiles(directory));
        Directory.Delete(directory);
    }

    /// <summary>
    /// The index grows by migrating a few slots per write, so for a while a key may be in the old
    /// table or the new one. 40,000 keys through a 4,096-slot start is four growths, each with reads,
    /// batched reads, deletes, rewrites and compaction running against the half-migrated index.
    /// </summary>
    [Fact]
    public void The_index_grows_incrementally_under_every_operation()
    {
        const int keySpace = 40_000;
        var directory = Directory.CreateTempSubdirectory("melange-mlog-grow-").FullName;
        var random = new Random(11);
        var model = new Dictionary<int, byte[]>();
        static byte[] WideKey(int id)
        {
            var key = new byte[8];
            BinaryPrimitives.WriteInt32BigEndian(key, 42);
            BinaryPrimitives.WriteInt32BigEndian(key.AsSpan(4), id);
            return key;
        }

        using (var kv = new MelangeLogPagedKv(
                   Path.Combine(directory, "grow.mlog"), 12, 4, 16, 16, MelangeLogTuning.Default, 512))
        {
            for (var n = 0; n < 150_000; n++)
            {
                if (n % 50 == 0)
                {
                    kv.PrepareCompactionStep();
                    kv.Compact(1.5, 8192);
                }

                // Inserts lead early so the key count climbs through each growth threshold.
                var id = random.Next(Math.Min(keySpace, 1000 + n / 2));
                switch (random.Next(10))
                {
                    case < 6:
                        var value = new byte[random.Next(0, 64)];
                        random.NextBytes(value);
                        kv.Upsert(WideKey(id), value);
                        model[id] = value;
                        break;
                    case 6:
                        kv.Delete(WideKey(id));
                        model.Remove(id);
                        break;
                    case 7:
                        var ids = new int[random.Next(1, 30)];
                        var keys = new byte[ids.Length][];
                        for (var i = 0; i < ids.Length; i++)
                            keys[i] = WideKey(ids[i] = random.Next(keySpace));
                        var values = new byte[]?[ids.Length];
                        _ = kv.ReadMany(keys, values);
                        for (var i = 0; i < ids.Length; i++)
                            Expect(model, ids[i], values[i], n);
                        break;
                    default:
                        Expect(model, id, kv.Read(WideKey(id), out _), n);
                        break;
                }
            }

            for (var id = 0; id < keySpace; id++)
                Expect(model, id, kv.Read(WideKey(id), out _), -1);
            Assert.Equal(model.Count, kv.Statistics.IndexEntries);
            Assert.True(kv.Statistics.IndexResizes >= 3, $"{kv.Statistics.IndexResizes} resizes");
            AssertAccounting(kv);
        }

        Directory.Delete(directory, recursive: true);
    }

    /// <summary>
    /// Two keys whose hashes collide (forced, with a 3-bit mask on both halves) are one slot. That is
    /// the design: at 128 bits a real collision does not happen. A read still compares the stored key,
    /// so the second key gets an error, never the first key's value.
    /// </summary>
    [Fact]
    public void A_forced_hash_collision_is_detected_not_returned()
    {
        var directory = Directory.CreateTempSubdirectory("melange-mlog-collision-").FullName;
        using (var kv = new MelangeLogPagedKv(
                   Path.Combine(directory, "check.mlog"), 12, 3, 14, 16, MelangeLogTuning.Default, 512, hashMaskForTest: 0x7UL))
        {
            kv.Upsert(Key(0), [1, 2, 3]);
            var other = Enumerable.Range(1, 10_000).First(id =>
            {
                try
                {
                    return kv.Read(Key(id), out _) is not null;
                }
                catch (InvalidDataException)
                {
                    return true;
                }
            });

            Assert.Throws<InvalidDataException>(() => kv.Read(Key(other), out _));
            Assert.Throws<InvalidDataException>(() => kv.Upsert(Key(other), [4]));
        }

        Directory.Delete(directory, recursive: true);
    }

    /// <summary>
    /// The same forced collision between two out-of-line keys of one length that differ only in their
    /// last bytes, three 4 KiB pages in: the comparison has to read the key piece by piece to the end,
    /// in the ring (a read and an in-place upsert) and from disk, through the map or the file.
    /// </summary>
    [Theory]
    [InlineData("Mmap")]
    [InlineData("Pread")]
    public void A_forced_collision_between_long_keys_that_differ_only_at_the_end_is_detected(string readMode)
    {
        var directory = Directory.CreateTempSubdirectory("melange-mlog-collision-").FullName;
        static byte[] LongKey(int variant)
        {
            var key = new byte[9_000];
            BinaryPrimitives.WriteInt32BigEndian(key, 42);
            key.AsSpan(4).Fill(0x5A);
            BinaryPrimitives.WriteUInt16BigEndian(key.AsSpan(key.Length - 2), (ushort)variant);
            return key;
        }

        bool Collides(MelangeLogPagedKv kv, byte[] key)
        {
            try
            {
                return kv.Read(key, out _) is not null;
            }
            catch (InvalidDataException)
            {
                return true;
            }
        }

        using (var kv = new MelangeLogPagedKv(
                   Path.Combine(directory, "check.mlog"), 12, 3, 14, 16,
                   MelangeLogTuning.Default with { ReadMode = Enum.Parse<MelangeLogReadMode>(readMode) }, 512, hashMaskForTest: 0x7UL))
        {
            kv.Upsert(LongKey(0), [1, 2, 3]);
            var other = Enumerable.Range(1, 60_000).First(variant => Collides(kv, LongKey(variant)));
            Assert.Throws<InvalidDataException>(() => kv.Read(LongKey(other), out _));
            Assert.Throws<InvalidDataException>(() => kv.Upsert(LongKey(other), [4]));
            Assert.Equal(new byte[] { 1, 2, 3 }, kv.Read(LongKey(0), out var inRing));
            Assert.False(inRing);

            // Out of the 8-page ring: values under short keys of their own hashes, a page each.
            var written = 0;
            for (var id = 1_000; written < 16; id++)
            {
                if (Collides(kv, Key(id)))
                    continue;
                kv.Upsert(Key(id), new byte[4000]);
                written++;
            }

            Assert.Throws<InvalidDataException>(() => kv.Read(LongKey(other), out _));
            Assert.Equal(new byte[] { 1, 2, 3 }, kv.Read(LongKey(0), out var faulted));
            Assert.True(faulted);
        }

        Directory.Delete(directory, recursive: true);
    }

    /// <summary>The segments' live counts add up to the space's, and none is negative.</summary>
    private static void AssertAccounting(MelangeLogPagedKv kv)
    {
        var segments = kv.SegmentAccounting;
        Assert.All(segments, static segment => Assert.True(segment.Live >= 0, $"segment live bytes {segment.Live}"));
        Assert.Equal(kv.Statistics.LiveBytes, segments.Sum(static segment => segment.Live));
        Assert.True(kv.Statistics.LiveBytes <= kv.Statistics.LogBytes);
    }

    private static void Expect(Dictionary<int, byte[]> model, int id, byte[]? actual, int op)
    {
        var expected = model.GetValueOrDefault(id);
        if (expected is null ? actual is not null : actual is null || !actual.AsSpan().SequenceEqual(expected))
        {
            Assert.Fail(
                $"op {op}: key {id} read {(actual is null ? "null" : actual.Length + " bytes")}, expected {(expected is null ? "null" : expected.Length + " bytes")}");
        }
    }

    private static byte[] Key(int id)
    {
        var key = new byte[4 + 1 + (id % 5)];
        BinaryPrimitives.WriteInt32BigEndian(key, 42);
        key[4] = (byte)id;
        for (var i = 5; i < key.Length; i++)
            key[i] = (byte)(id >> 8);
        return key;
    }

    /// <summary>
    /// A quarter short; the rest out of line, just past the 1 KiB threshold, longer than a 4 KiB page,
    /// or (one in ten of the last quarter) longer than a 16 KiB segment; and the rest of the last
    /// quarter exactly at the threshold, so still inline. Keys of one length differ only in their last
    /// four bytes, so telling them apart means reading them to the end.
    /// </summary>
    private static byte[] MixedKey(int id)
    {
        var length = (id % 4) switch
        {
            0 => 0,
            1 => MelangeLogPagedKv.InlineKeyLength + 1 + (id % 200),
            2 => 4096 + (id % 1000),
            _ => id % 40 == 3 ? 16_400 + (id % 3000) : MelangeLogPagedKv.InlineKeyLength,
        };
        if (length == 0)
            return Key(id);

        var key = new byte[length];
        BinaryPrimitives.WriteInt32BigEndian(key, 42);
        key.AsSpan(4).Fill(0x5A);
        BinaryPrimitives.WriteInt32BigEndian(key.AsSpan(length - 4), id);
        return key;
    }

    /// <summary>Mostly small (in-place shrink and regrow), some page-sized, a few spanning several pages.</summary>
    private static byte[] Value(Random random, int id, int op)
    {
        var length = random.Next(20) switch
        {
            < 14 => random.Next(0, 200),
            < 19 => random.Next(200, 5000),
            _ => random.Next(5000, 20000),
        };
        var value = new byte[length];
        random.NextBytes(value);
        if (length >= 8)
            BinaryPrimitives.WriteInt64LittleEndian(value, ((long)id << 32) | (uint)op);
        return value;
    }
}
