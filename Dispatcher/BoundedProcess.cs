using System.ComponentModel;
using System.Diagnostics;

namespace DevFlow.Dispatcher;

internal sealed record ProcessResult(int ExitCode, byte[] Output);

internal sealed class ProcessFailure(string reason, bool started) : Exception(reason)
{
    public bool Started { get; } = started;
}

internal sealed record ProcessCommand(string Executable, string Directory, string[] Arguments,
    IReadOnlyDictionary<string, string> Environment, byte[] Input);

internal static class BoundedProcess
{
    public static async Task<ProcessResult> RunAsync(ProcessCommand command, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var start = new ProcessStartInfo(command.Executable)
        {
            UseShellExecute = false, WorkingDirectory = command.Directory,
            RedirectStandardInput = true, RedirectStandardOutput = true, RedirectStandardError = true
        };
        start.Environment.Clear();
        foreach (var (key, value) in command.Environment)
            start.Environment.Add(key, value);
        foreach (var argument in command.Arguments)
            start.ArgumentList.Add(argument);

        using var process = Start(start);
        using var io = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var stdout = ReadBounded(process.StandardOutput.BaseStream, 64 * 1024, retain: true, io.Token);
        var stderr = ReadBounded(process.StandardError.BaseStream, 16 * 1024, retain: false, io.Token);
        var input = WriteInput(process, command.Input, io.Token);
        var exit = process.WaitForExitAsync(io.Token);
        var pending = new List<Task> { stdout, stderr, input, exit };
        try
        {
            while (pending.Count > 0)
            {
                var finished = await Task.WhenAny(pending).WaitAsync(cancellationToken);
                await finished;
                pending.Remove(finished);
            }
            return new(process.ExitCode, await stdout);
        }
        catch (Exception failure) when (failure is OperationCanceledException or IOException or ProcessFailure)
        {
            var stopped = StopTree(process, exit.IsCompletedSuccessfully &&
                stdout.IsCompletedSuccessfully && stderr.IsCompletedSuccessfully);
            io.Cancel();
            try { await Task.WhenAll(pending).WaitAsync(TimeSpan.FromSeconds(1)); }
            catch (Exception ignored) when (ignored is OperationCanceledException or IOException or ProcessFailure or TimeoutException) { }

            var reason = !stopped ? "termination-unverified" : failure switch
            {
                ProcessFailure known => known.Message,
                OperationCanceledException => "cancelled",
                _ => "process-io-failure"
            };
            throw new ProcessFailure(reason, started: true);
        }
    }

    private static Process Start(ProcessStartInfo start)
    {
        try { return Process.Start(start) ?? throw new ProcessFailure("launch-failed", started: false); }
        catch (Win32Exception) { throw new ProcessFailure("launch-failed", started: false); }
    }

    private static bool StopTree(Process process, bool pipesFinished)
    {
        try
        {
            if (process.HasExited)
                return pipesFinished;
            process.Kill(entireProcessTree: true);
            return process.WaitForExit(2000);
        }
        catch (Exception failure) when (failure is InvalidOperationException or Win32Exception or AggregateException)
        {
            return false;
        }
    }

    private static async Task WriteInput(Process process, byte[] bytes, CancellationToken token)
    {
        try { await process.StandardInput.BaseStream.WriteAsync(bytes, token); }
        finally { process.StandardInput.Close(); }
    }

    private static async Task<byte[]> ReadBounded(Stream stream, int limit, bool retain, CancellationToken token)
    {
        using var data = new MemoryStream();
        var buffer = new byte[4096];
        var total = 0;
        while (true)
        {
            var read = await stream.ReadAsync(buffer, token);
            if (read == 0)
                return data.ToArray();
            total += read;
            if (total > limit)
                throw new ProcessFailure("output-limit", started: true);
            if (retain)
                data.Write(buffer, 0, read);
        }
    }
}
