using MelangeDB.Cli;
using Xunit;

namespace MelangeDB.Cluster.Tests;

/// <summary>
/// <c>melange shards push|pull --azure-files</c>: the arguments it refuses before reaching any account.
/// The transfer itself is the driver's, tested on the in-memory share (FilesTransferTests); the command
/// cannot reach that share, so a whole move through it runs only against a real account.
/// </summary>
public sealed class AzureFilesCommandTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("melange-files-command-").FullName;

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

    [Fact]
    public void A_secret_on_the_command_line_an_unset_variable_and_two_accounts_are_refused()
    {
        var pulled = Path.Combine(_root, "pulled");

        var (inline, inlineOutput) = Run("pull", "--azure-files", "DefaultEndpointsProtocol=https;AccountName=a;AccountKey=b", "-o", pulled);
        Assert.Equal(2, inline);
        Assert.Contains("never goes on the command line", inlineOutput);
        Assert.Contains("--azure-files", inlineOutput);

        var (sas, sasOutput) = Run("pull", "--azure-files", "https://a.file.core.windows.net/?sv=1&sig=2", "-o", pulled);
        Assert.Equal(2, sas);
        Assert.Contains("SAS token", sasOutput);

        var (unset, unsetOutput) = Run("pull", "--azure-files", "env:MELANGE_TEST_NOT_SET_" + Guid.NewGuid().ToString("N"), "-o", pulled);
        Assert.Equal(2, unset);
        Assert.Contains("is not set", unsetOutput);

        var (other, otherOutput) = Run("pull", "--azure-files", "something", "-o", pulled);
        Assert.Equal(2, other);
        Assert.Contains("file endpoint", otherOutput);

        // One account, of one kind; a share only with Azure Files.
        Assert.Equal(2, Run("pull", "--azure-files", "env:X", "--azure-blob", "env:Y", "-o", pulled).Code);
        Assert.Equal(2, Run("pull", "--azure-blob", "env:Y", "--share", "s", "-o", pulled).Code);
        Assert.Equal(2, Run("push", "--azure-files", "env:X").Code);
        Assert.False(Directory.Exists(pulled));
    }

    private static (int Code, string Output) Run(params string[] args)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();
        var code = ShardsCommand.Run(args, output, error);
        return (code, output + error.ToString());
    }
}
