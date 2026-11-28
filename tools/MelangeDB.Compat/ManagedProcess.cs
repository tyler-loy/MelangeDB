using System.Diagnostics;

namespace MelangeDB.Compat;

/// <summary>
/// A child process the suite owns: every output line goes to its log file and to whoever is
/// listening, and it is stopped by closing its standard input (each host and agent treats that as
/// "stop gracefully"), with a kill as the fallback. That works the same on every platform, where a
/// signal would not.
/// </summary>
internal sealed class ManagedProcess : IAsyncDisposable
{
    private readonly Process _process;
    private readonly StreamWriter _log;
    private readonly Lock _logLock = new();
    private readonly List<string> _tail = [];
    private bool _closed;

    private ManagedProcess(string label, Process process, StreamWriter log)
    {
        Label = label;
        _process = process;
        _log = log;
    }

    public string Label { get; }

    public bool HasExited => _process.HasExited;

    public int ExitCode => _process.ExitCode;

    public string LogPath { get; private init; } = string.Empty;

    /// <summary>Every line the process writes, standard output and error alike.</summary>
    public event Action<string>? Line;

    public static ManagedProcess Start(string label, string fileName, IEnumerable<string> arguments, string logPath, string? workingDirectory = null)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(logPath)!);
        var info = new ProcessStartInfo(fileName)
        {
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true,
            WorkingDirectory = workingDirectory ?? Environment.CurrentDirectory,
        };
        foreach (var argument in arguments)
            info.ArgumentList.Add(argument);

        // A child must not inherit a parent's test-time or telemetry knobs by accident.
        info.Environment.Remove("DOTNET_gcServer");
        info.Environment["DOTNET_CLI_TELEMETRY_OPTOUT"] = "1";
        var log = new StreamWriter(logPath, append: true) { AutoFlush = true };
        log.WriteLine($"# {DateTime.UtcNow:O} {fileName} {string.Join(' ', info.ArgumentList)}");
        var process = new Process { StartInfo = info, EnableRaisingEvents = true };
        var managed = new ManagedProcess(label, process, log) { LogPath = logPath };
        process.OutputDataReceived += (_, e) => managed.OnLine(e.Data);
        process.ErrorDataReceived += (_, e) => managed.OnLine(e.Data);
        process.Start();
        process.BeginOutputReadLine();
        process.BeginErrorReadLine();
        return managed;
    }

    private void OnLine(string? line)
    {
        if (line is null)
            return;
        lock (_logLock)
        {
            if (_closed)
                return;
            _log.WriteLine(line);
            _tail.Add(line);
            if (_tail.Count > 60)
                _tail.RemoveAt(0);
        }

        Line?.Invoke(line);
    }

    /// <summary>The last lines the process wrote, for a failure message.</summary>
    public string Tail(int lines = 25)
    {
        lock (_logLock)
            return string.Join(Environment.NewLine, _tail.TakeLast(lines).Select(static l => "    | " + l));
    }

    public async Task WriteLineAsync(string line)
    {
        await _process.StandardInput.WriteLineAsync(line).ConfigureAwait(false);
        await _process.StandardInput.FlushAsync().ConfigureAwait(false);
    }

    /// <summary>Waits for a line matching <paramref name="match"/>, failing early if the process exits first.</summary>
    public async Task<string> WaitForLineAsync(Func<string, bool> match, TimeSpan timeout, string what)
    {
        var found = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        void OnLine(string line)
        {
            if (match(line))
                found.TrySetResult(line);
        }

        Line += OnLine;
        try
        {
            lock (_logLock)
            {
                if (_tail.FirstOrDefault(match) is { } seen)
                    return seen;
            }

            var exited = _process.WaitForExitAsync();
            var winner = await Task.WhenAny(found.Task, exited, Task.Delay(timeout)).ConfigureAwait(false);
            if (winner == found.Task)
                return await found.Task.ConfigureAwait(false);
            if (winner == exited)
                throw new InvalidOperationException($"{Label} exited (code {_process.ExitCode}) before {what}.{Environment.NewLine}{Tail()}");
            throw new TimeoutException($"{Label} did not report {what} within {timeout.TotalSeconds:F0} s.{Environment.NewLine}{Tail()}");
        }
        finally
        {
            Line -= OnLine;
        }
    }

    /// <summary>Closes standard input and waits for a graceful exit; kills the process if it does not come.</summary>
    public async Task StopAsync(TimeSpan grace)
    {
        if (_process.HasExited)
            return;
        try
        {
            _process.StandardInput.Close();
        }
        catch (IOException)
        {
        }

        using var timeout = new CancellationTokenSource(grace);
        try
        {
            await _process.WaitForExitAsync(timeout.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            Kill();
        }
    }

    public void Kill()
    {
        try
        {
            if (!_process.HasExited)
                _process.Kill(entireProcessTree: true);
            _process.WaitForExit(10_000);
        }
        catch (InvalidOperationException)
        {
        }
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
        _process.Dispose();
        lock (_logLock)
        {
            _closed = true;
            _log.Dispose();
        }
    }
}
