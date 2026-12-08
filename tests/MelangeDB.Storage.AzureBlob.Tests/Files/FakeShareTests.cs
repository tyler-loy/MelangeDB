using Azure;
using Xunit;

namespace MelangeDB.Storage.AzureBlob.Tests;

/// <summary>
/// The share the Azure Files tests run on, held to what a provisioned v2 SSD SMB share was measured
/// to do on 2026-11-29 (road-to-0.6 phase 40's probe table), one row a test. In memory by default;
/// with <c>MELANGE_TEST_AZURE_FILES_URI</c> or <c>_CONNECTION</c> set, the same rows run against the
/// real share, which is how the fake is kept honest.
/// </summary>
public sealed class FakeShareTests : IDisposable
{
    private readonly IShareFiles _share = FilesTestShare.Real ? FilesTestShare.Create() : new FakeShare();
    private readonly string _directory = "probe-" + Guid.NewGuid().ToString("N")[..12];
    private readonly CancellationToken _ct = TestContext.Current.CancellationToken;

    public FakeShareTests() => _share.CreateDirectory(_directory, _ct);

    private string File(string name) => $"{_directory}/{name}";

    private static string NewLease() => Guid.NewGuid().ToString("D");

    private static byte[] Bytes(string text) => System.Text.Encoding.ASCII.GetBytes(text);

    private void Refused(int status, string code, Action call)
    {
        var refused = Assert.Throws<RequestFailedException>(call);
        Assert.Equal(status, refused.Status);
        Assert.Equal(code, refused.ErrorCode);
    }

    [Fact]
    public void Creating_a_file_over_an_existing_one_without_a_lease_empties_it()
    {
        var path = File("over");
        _share.CreateFile(path, 16, _ct);
        _share.Write(path, 0, Bytes("held"), null, _ct);

        _share.CreateFile(path, 16, _ct);

        Assert.Equal(new byte[16], _share.ReadAll(path, _ct));
        if (_share is FakeShare fake)
            Assert.Single(fake.Violations); // The trap, which the fake reports.
    }

    [Fact]
    public void On_a_leased_file_every_change_without_the_lease_id_is_refused()
    {
        var path = File("leased");
        _share.CreateFile(path, 16, _ct);
        _share.AcquireLease(path, NewLease(), _ct);

        Refused(412, "LeaseIdMissing", () => _share.Write(path, 0, Bytes("x"), null, _ct));
        Refused(412, "LeaseIdMissing", () => _share.CreateFile(path, 16, _ct));
        Refused(412, "LeaseIdMissing", () => _share.Delete(path, null, _ct));
        Assert.Equal(16, _share.GetSize(path, _ct));
    }

    [Fact]
    public void A_second_lease_is_refused_while_one_is_held()
    {
        var path = File("twice");
        _share.CreateFile(path, 16, _ct);
        _share.AcquireLease(path, NewLease(), _ct);

        Refused(409, "LeaseAlreadyPresent", () => _share.AcquireLease(path, NewLease(), _ct));
    }

    [Fact]
    public void After_a_break_the_old_holder_is_refused_and_a_write_with_no_lease_is_accepted_until_someone_acquires()
    {
        var path = File("broken");
        var old = NewLease();
        _share.CreateFile(path, 16, _ct);
        _share.AcquireLease(path, old, _ct);

        _share.BreakLease(path, _ct); // Needs no lease ID.

        Refused(412, "LeaseLostWithFileOperation", () => _share.Write(path, 0, Bytes("old"), old, _ct));
        _share.Write(path, 0, Bytes("anyone"), null, _ct); // Why the driver never writes without one.
        Assert.Equal(Bytes("anyone"), _share.Read(path, 0, 6, _ct));
        _share.AcquireLease(path, NewLease(), _ct);
        Refused(412, "LeaseIdMissing", () => _share.Write(path, 0, Bytes("late"), null, _ct));
    }

    [Fact]
    public void After_a_new_acquire_the_old_holder_is_refused_its_writes_and_its_release()
    {
        var path = File("taken");
        var old = NewLease();
        var next = NewLease();
        _share.CreateFile(path, 16, _ct);
        _share.AcquireLease(path, old, _ct);
        _share.BreakLease(path, _ct);
        _share.AcquireLease(path, next, _ct);

        Refused(412, "LeaseIdMismatchWithFileOperation", () => _share.Write(path, 0, Bytes("old"), old, _ct));
        Refused(409, "LeaseIdMismatchWithLeaseOperation", () => _share.ReleaseLease(path, old, _ct));
        _share.Write(path, 0, Bytes("new"), next, _ct);
        Assert.Equal(Bytes("new"), _share.Read(path, 0, 3, _ct));
    }

    [Fact]
    public void A_rename_onto_an_existing_name_without_replace_is_refused_and_so_is_an_existing_directory()
    {
        var taken = File("taken-name");
        var other = File("other");
        _share.CreateFile(taken, 4, _ct);
        _share.Write(taken, 0, Bytes("mine"), null, _ct);
        _share.CreateFile(other, 4, _ct);

        Refused(409, "ResourceAlreadyExists", () => _share.Rename(other, taken, _ct));
        Refused(409, "ResourceAlreadyExists", () => _share.CreateDirectory(_directory, _ct));

        Assert.Equal(Bytes("mine"), _share.ReadAll(taken, _ct)); // Not replaced.
        _share.Rename(other, File("free"), _ct);
        Refused(404, "ResourceNotFound", () => _share.Rename(other, File("again"), _ct));
    }

    [Fact]
    public void Reads_need_no_lease_and_the_same_write_again_changes_nothing()
    {
        var path = File("again");
        var lease = NewLease();
        _share.CreateFile(path, 32, _ct);
        _share.AcquireLease(path, lease, _ct);
        _share.Write(path, 4, Bytes("payload"), lease, _ct);

        _share.Write(path, 4, Bytes("payload"), lease, _ct); // A retry whose first reply was lost.

        var expected = new byte[32];
        Bytes("payload").CopyTo(expected, 4);
        Assert.Equal(expected, _share.ReadAll(path, _ct));
        Assert.Equal(Bytes("payload"), _share.Read(path, 4, 7, _ct));
    }

    [Fact]
    public void A_file_grows_only_under_its_lease_and_reads_zeros_where_nothing_was_written()
    {
        var path = File("grown");
        var lease = NewLease();
        _share.CreateFile(path, 0, _ct);
        _share.AcquireLease(path, lease, _ct);

        _share.Resize(path, 8, lease, _ct);
        _share.Write(path, 0, Bytes("abc"), lease, _ct);

        Assert.Equal(8, _share.GetSize(path, _ct));
        Assert.Equal([.. Bytes("abc"), 0, 0, 0, 0, 0], _share.ReadAll(path, _ct));
        Refused(412, "LeaseIdMismatchWithFileOperation", () => _share.Resize(path, 4, NewLease(), _ct));
    }

    public void Dispose()
    {
        if (!FilesTestShare.Real)
            return;
        var share = new ShardShare(_share, TimeSpan.FromSeconds(30), Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance);
        foreach (var file in share.ListTree(_directory).Files)
        {
            try
            {
                _share.BreakLease(file, CancellationToken.None);
            }
            catch (RequestFailedException)
            {
            }

            share.DeleteUnleased(file);
        }

        share.TryDeleteDirectory(_directory);
    }
}
