using System.Buffers.Binary;
using System.Security.Cryptography;

namespace MelangeDB.Storage.AzureBlob;

/// <summary>
/// How a shard's manifest is laid out in its Azure Files file: two slots of fixed size, each a whole
/// version of the manifest with a sequence number and a checksum. The owner replaces the manifest by
/// writing the slot that does not hold the newest version, in one write range, under its lease; a
/// reader takes the valid slot with the higher sequence.
/// <para>
/// <b>Why two slots, rather than one range write of a fixed-size file.</b> One write is enough only if
/// the service never shows a reader part of a range being written and never applies part of one when
/// a request fails. Neither is documented, and neither was measured. With two slots neither matters:
/// a torn write or a torn read spoils at most the slot being written, and the other still holds the
/// version before it, which is what a reader of a write that has not finished should see. The
/// checksum is what tells a spoilt slot from a whole one.
/// </para>
/// </summary>
internal static class ManifestSlots
{
    /// <summary>
    /// The most one slot holds, header included: within one write range (4 MiB), and small, because a
    /// share counts the whole file, two slots, against its capacity for every shard.
    /// </summary>
    public const int SlotBytes = 1 << 20;

    /// <summary>The file's size: two slots.</summary>
    public const long FileBytes = 2L * SlotBytes;

    /// <summary>How much of each slot a reader fetches first; a larger manifest takes a second read.</summary>
    public const int ReadWindow = 64 << 10;

    // Magic, version, sequence, content length, checksum (the first 8 bytes of a SHA-256 of the
    // sequence, the length and the content).
    private const uint Magic = 0x4D53_4D46; // "FMSM", little-endian
    private const int Version = 1;
    public const int HeaderBytes = 4 + 4 + 8 + 4 + 8;

    /// <summary>A slot's offset in the file.</summary>
    public static long Offset(int slot) => (long)slot * SlotBytes;

    /// <summary>A slot holding <paramref name="content"/> as version <paramref name="sequence"/>.</summary>
    /// <exception cref="InvalidOperationException">The manifest is larger than a slot.</exception>
    public static byte[] Encode(long sequence, ReadOnlySpan<byte> content)
    {
        if (content.Length > SlotBytes - HeaderBytes)
        {
            throw new InvalidOperationException(
                $"A shard manifest of {content.Length} bytes does not fit in Azure Files storage's {SlotBytes - HeaderBytes}-byte slot.");
        }

        var slot = new byte[HeaderBytes + content.Length];
        BinaryPrimitives.WriteUInt32LittleEndian(slot, Magic);
        BinaryPrimitives.WriteInt32LittleEndian(slot.AsSpan(4), Version);
        BinaryPrimitives.WriteInt64LittleEndian(slot.AsSpan(8), sequence);
        BinaryPrimitives.WriteInt32LittleEndian(slot.AsSpan(16), content.Length);
        content.CopyTo(slot.AsSpan(HeaderBytes));
        Checksum(slot.AsSpan(8, 12), content).CopyTo(slot.AsSpan(20));
        return slot;
    }

    /// <summary>
    /// How long the slot whose start is <paramref name="head"/> is, header included: what to read to
    /// decode it. Null when the head is not a slot's (empty, spoilt, or another format).
    /// </summary>
    public static int? Length(ReadOnlySpan<byte> head)
    {
        if (head.Length < HeaderBytes || BinaryPrimitives.ReadUInt32LittleEndian(head) != Magic
            || BinaryPrimitives.ReadInt32LittleEndian(head[4..]) != Version)
        {
            return null;
        }

        var length = BinaryPrimitives.ReadInt32LittleEndian(head[16..]);
        return length is < 0 or > SlotBytes - HeaderBytes ? null : HeaderBytes + length;
    }

    /// <summary>A slot's version and content, or null when it is not whole: never written, or torn.</summary>
    public static (long Sequence, byte[] Content)? Decode(ReadOnlySpan<byte> slot)
    {
        if (Length(slot) is not { } length || slot.Length < length)
            return null;
        var content = slot[HeaderBytes..length];
        return Checksum(slot.Slice(8, 12), content).AsSpan().SequenceEqual(slot.Slice(20, 8))
            ? (BinaryPrimitives.ReadInt64LittleEndian(slot[8..]), content.ToArray())
            : null;
    }

    private static byte[] Checksum(ReadOnlySpan<byte> sequenceAndLength, ReadOnlySpan<byte> content)
    {
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        hash.AppendData(sequenceAndLength);
        hash.AppendData(content);
        return hash.GetHashAndReset()[..8];
    }
}
