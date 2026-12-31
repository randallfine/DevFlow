using System.Globalization;
using System.Text;
using DevFlow.Protocol;
using Microsoft.Data.Sqlite;

namespace DevFlow.Dispatcher;

internal static class DispatchCli
{
    public static int Run(string[] args, TextWriter output)
    {
        try
        {
            switch (args)
            {
                case ["codex-readiness"]:
                    output.WriteLine(Encoding.UTF8.GetString(ProtocolJson.Write(CodexReadiness.Inspect())));
                    return 1;
                case ["retrieve", var location]:
                    var source = new GitHubIssueSource();
                    var settings = DispatchSettings.Read(new(location));
                    var bytes = source.Read(settings.Source);
                    output.WriteLine($"retrieved: exact envelope; sha256={ProtocolJson.Digest(bytes)}; no execution");
                    return 0;
                case [("run" or "dry-run") and var command, var location, var target]:
                    return RunOnce(command == "dry-run", new(location), target, output);
                case ["status", var location, var fence]:
                    return History(new(location), ParseFence(fence), output);
                case ["status", var location]:
                    return Observe(new(location), output);
                case ["recover", var location, var fence, "acknowledge-no-retry"]:
                    return Recover(new(location), ParseFence(fence), output);
                case ["evidence", var location, var fence]:
                    return PreviewEvidence(new(location), ParseFence(fence), output);
                default:
                    output.WriteLine("usage: dispatch codex-readiness");
                    output.WriteLine("       dispatch retrieve <owner-directory>");
                    output.WriteLine("       dispatch run|dry-run <owner-directory> <detached-worktree>");
                    output.WriteLine("       dispatch status <owner-directory> [fence]");
                    output.WriteLine("       dispatch recover <owner-directory> <fence> acknowledge-no-retry");
                    output.WriteLine("       dispatch evidence <owner-directory> <fence>");
                    return 2;
            }
        }
        catch (ProtocolException failure)
        {
            output.WriteLine($"blocked: {failure.Message}");
            return 1;
        }
        catch (SqliteException failure) when (failure.SqliteErrorCode is 5 or 6)
        {
            output.WriteLine("blocked: dispatcher-busy");
            return 1;
        }
        catch (Exception failure) when (failure is IOException or UnauthorizedAccessException or SqliteException or ArgumentException)
        {
            output.WriteLine("blocked: local-dispatch-state-or-input-unavailable");
            return 1;
        }
    }

    private static int RunOnce(bool dryRun, OwnerFiles files, string target, TextWriter output)
    {
        var service = new DispatchService(files, new GitHubIssueSource(), new IsolatedWorktree(target),
            new FakeExecutor(), TimeProvider.System);
        if (dryRun)
        {
            service.Preflight();
            output.WriteLine("validated: owner approval, exact source, receipt and detached worktree; no execution or state writes");
            return 0;
        }

        using var cancelled = new CancellationTokenSource();
        ConsoleCancelEventHandler handler = (_, args) =>
        {
            args.Cancel = true;
            cancelled.Cancel();
        };
        DispatchResult result;
        Console.CancelKeyPress += handler;
        try { result = service.RunOnceAsync(cancelled.Token).GetAwaiter().GetResult(); }
        finally { Console.CancelKeyPress -= handler; }
        WriteResult(output, result);
        return result.Status == "qa-ready" ? 0 : 1;
    }

    private static int Observe(OwnerFiles files, TextWriter output)
    {
        using var guard = DispatchService.Acquire(files);
        using var store = new DispatchStore(files, create: false, time: TimeProvider.System, guard: guard);
        var result = store.Observe(DateTimeOffset.UtcNow) ?? new("idle");
        WriteResult(output, result);
        return result.Status == "idle" ? 0 : 1;
    }

    private static int History(OwnerFiles files, long fence, TextWriter output)
    {
        using var store = new DispatchStore(files, create: false, readOnly: true);
        var history = store.ReadHistory(fence);
        Contract.Require(history.Count > 0, "dispatch-history-not-found");
        output.WriteLine(string.Join(" -> ", history));
        return 0;
    }

    private static int Recover(OwnerFiles files, long fence, TextWriter output)
    {
        using var guard = DispatchService.Acquire(files);
        using var store = new DispatchStore(files, create: false, time: TimeProvider.System, guard: guard);
        Contract.Require(store.AbandonUncertain(fence, DateTimeOffset.UtcNow), "recovery-fence-not-current");
        WriteResult(output, new("abandoned-no-retry", fence));
        return 0;
    }

    private static int PreviewEvidence(OwnerFiles files, long fence, TextWriter output)
    {
        using var store = new DispatchStore(files, create: false, readOnly: true);
        var evidence = store.ReadEvidence(fence) ?? throw new ProtocolException("evidence-not-found");
        output.WriteLine(Encoding.UTF8.GetString(OutboxEvidence.Normalize(evidence.Body, "qa-ready")));
        return 0;
    }

    private static long ParseFence(string value) =>
        long.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out var fence) && fence > 0
            ? fence : throw new ProtocolException("invalid-fence");

    private static void WriteResult(TextWriter output, DispatchResult result) =>
        output.WriteLine(result.Fence is { } fence ? $"{result.Status}; fence={fence}" : result.Status);
}
