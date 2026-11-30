using System.Buffers.Binary;
using MelangeDB.Core;
using Xunit;

namespace MelangeDB.Storage.AzureBlob.Tests;

/// <summary>
/// <see cref="ShardLogMaterializer.AddSegment(long, Stream, bool)"/> with a zero tail, for a segment
/// stored in a file of a fixed size: zeros after the last whole record end it cleanly, anything else
/// that does not read is damage. Without a zero tail it reads as it always has.
/// </summary>
public sealed class ZeroTailMaterializerTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("melange-zerotail-").FullName;

    public void Dispose()
    {
        try
        {
            Directory.Delete(_root, recursive: true);
        }
        catch (IOException)
        {
        }
    }

    /// <summary>A frame as the commit log writes it: length, CRC, and a payload whose LSN is at offset 2.</summary>
    private static byte[] Frame(ulong lsn, int extra = 20)
    {
        var payload = new byte[2 + 8 + extra];
        BinaryPrimitives.WriteUInt64LittleEndian(payload.AsSpan(2), lsn);
        payload.AsSpan(10).Fill((byte)('a' + (int)(lsn % 26)));
        var frame = new byte[8 + payload.Length];
        BinaryPrimitives.WriteUInt32LittleEndian(frame, (uint)payload.Length);
        BinaryPrimitives.WriteUInt32LittleEndian(frame.AsSpan(4), Crc32.Compute(payload));
        payload.CopyTo(frame, 8);
        return frame;
    }

    private static MemoryStream Segment(params byte[][] parts) => new([.. parts.SelectMany(static p => p)]);

    private ShardLogMaterializer Materializer() => new(Path.Combine(_root, Guid.NewGuid().ToString("N"), "log"), term: 2, baseLsn: 0);

    [Fact]
    public void Zeros_after_the_last_whole_record_end_the_segment()
    {
        using var materializer = Materializer();
        Assert.Equal(3UL, materializer.AddSegment(1, Segment(Frame(1), Frame(2), Frame(3), new byte[4096]), zeroTail: true));
        Assert.Equal(3UL, materializer.HeadLsn);
    }

    [Fact]
    public void A_segment_that_ends_on_a_record_ends_there()
    {
        using var materializer = Materializer();
        Assert.Equal(2UL, materializer.AddSegment(1, Segment(Frame(1), Frame(2)), zeroTail: true));
    }

    [Fact]
    public void An_empty_segment_holds_nothing()
    {
        using var materializer = Materializer();
        Assert.Null(materializer.AddSegment(1, Segment(new byte[1024]), zeroTail: true));
        Assert.Null(materializer.AddSegment(1, Segment(new byte[3]), zeroTail: true)); // Shorter than a header, and zero.
    }

    [Fact]
    public void What_follows_a_zero_header_is_not_read()
    {
        // The later pieces of a record larger than one write, written first; its header never was.
        var unfinished = Frame(3, extra: 200);
        unfinished.AsSpan(0, 8).Clear();
        using var materializer = Materializer();
        Assert.Equal(2UL, materializer.AddSegment(1, Segment(Frame(1), Frame(2), unfinished, new byte[64]), zeroTail: true));
    }

    [Fact]
    public void A_record_whose_crc_fails_before_the_zeros_is_damage()
    {
        var damaged = Frame(2);
        damaged[^1] ^= 0xFF;
        using var materializer = Materializer();
        Assert.Throws<InvalidDataException>(() => materializer.AddSegment(1, Segment(Frame(1), damaged, new byte[64]), zeroTail: true));
    }

    [Fact]
    public void A_record_cut_short_by_zeros_is_damage()
    {
        // The table says nothing makes this: a write lands whole or not at all, and a record larger
        // than one is written header last.
        var cut = Frame(2, extra: 100);
        cut.AsSpan(60).Clear();
        using var materializer = Materializer();
        Assert.Throws<InvalidDataException>(() => materializer.AddSegment(1, Segment(Frame(1), cut, new byte[64]), zeroTail: true));
    }

    [Fact]
    public void A_record_cut_short_by_the_end_of_the_file_is_damage_with_a_zero_tail_and_a_cut_without()
    {
        var cut = Frame(2)[..15];
        using (var zeroTail = Materializer())
            Assert.Throws<InvalidDataException>(() => zeroTail.AddSegment(1, Segment(Frame(1), cut), zeroTail: true));

        using var appended = Materializer();
        Assert.Equal(1UL, appended.AddSegment(1, Segment(Frame(1), cut))); // An append blob's partial shipment.
    }

    [Fact]
    public void A_header_cut_short_by_the_end_of_the_file_is_damage_unless_it_is_zeros()
    {
        using (var damaged = Materializer())
            Assert.Throws<InvalidDataException>(() => damaged.AddSegment(1, Segment(Frame(1), [7, 0, 0]), zeroTail: true));

        using var zeros = Materializer();
        Assert.Equal(1UL, zeros.AddSegment(1, Segment(Frame(1), [0, 0, 0]), zeroTail: true));
    }

    [Fact]
    public void A_length_out_of_range_is_damage()
    {
        var header = new byte[8];
        BinaryPrimitives.WriteUInt32LittleEndian(header, 3);
        using var materializer = Materializer();
        Assert.Throws<InvalidDataException>(() => materializer.AddSegment(1, Segment(Frame(1), header, new byte[64]), zeroTail: true));
    }

    [Fact]
    public void A_gap_in_the_lsns_is_damage()
    {
        using var materializer = Materializer();
        Assert.Throws<InvalidDataException>(() => materializer.AddSegment(1, Segment(Frame(1), Frame(3), new byte[64]), zeroTail: true));
    }

    [Fact]
    public void Segments_added_in_parts_carry_on_from_where_each_left_off()
    {
        using var materializer = Materializer();
        Assert.Equal(2UL, materializer.AddSegment(1, Segment(Frame(1), Frame(2), new byte[16]), zeroTail: true));
        var taken = materializer.FrameBytes;
        Assert.Equal(4UL, materializer.AddSegment(1, Segment(Frame(3), Frame(4), new byte[16]), zeroTail: true));
        Assert.Equal(2 * taken, materializer.FrameBytes);
        materializer.Complete(snapshotLsn: 0);
    }
}
