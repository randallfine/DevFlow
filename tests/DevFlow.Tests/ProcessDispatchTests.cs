using System.Diagnostics;
using DevFlow.Dispatcher;
using DevFlow.Protocol;
using Xunit.Abstractions;

namespace DevFlow.Tests;

public sealed class ProcessDispatchTests(ITestOutputHelper output)
{
    [Fact]
    public async Task IndependentProcessesContendForSameAndDifferentTask()
    {
        using var f = new SyntheticFixture();
        DispatchFixture.Supply(f);
        using var first = Start(f.Root, "first", hold: true);
        try
        {
            await WaitForFile(first, f.Root, "first-entered");
            using var same = Start(f.Root, "same");
            Assert.Equal("dispatcher-busy", await Finish(same, f.Root, "same"));

            f.SetTask(f.Task with { TaskId = "other-demo-task" });
            f.PublishApproval();
            DispatchFixture.Supply(f);
            using var different = Start(f.Root, "different");
            Assert.Equal("dispatcher-busy", await Finish(different, f.Root, "different"));
            Assert.False(File.Exists(Path.Combine(f.Root, "same-entered")));
            Assert.False(File.Exists(Path.Combine(f.Root, "different-entered")));

            File.WriteAllText(Path.Combine(f.Root, "first-release"), "");
            Assert.Equal("qa-ready", await Finish(first, f.Root, "first"));
            output.WriteLine("first=fake-work; same-task contender=dispatcher-busy; distinct-task contender=dispatcher-busy; first=qa-ready");
        }
        finally { Stop(first); }
    }

    [Fact]
    public async Task InterruptedWorkerRequiresRecoveryAndRestartNeverRetries()
    {
        using var f = new SyntheticFixture();
        DispatchFixture.Supply(f);
        using var first = Start(f.Root, "crash", hold: true);
        try { await WaitForFile(first, f.Root, "crash-entered"); }
        finally { Stop(first); }

        using var restarted = Start(f.Root, "restart", advance: true);
        Assert.Equal("recovery-required", await Finish(restarted, f.Root, "restart"));
        using var reportStore = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Null(reportStore.ReadEvidence(1));
        using var recovery = new StringWriter();
        Assert.Equal(0, DispatchCli.Run(["recover", f.Root, "1", "acknowledge-no-retry"], recovery));
        Assert.Contains("abandoned-no-retry", recovery.ToString());
        Assert.Equal(new[] { "claimed", "running", "recovery-required", "abandoned" }, reportStore.ReadHistory(1).Where(state => state != "heartbeat"));

        using var replay = Start(f.Root, "replay", advance: true);
        Assert.Equal("duplicate", await Finish(replay, f.Root, "replay"));
        Assert.False(File.Exists(Path.Combine(f.Root, "restart-entered")));
        Assert.False(File.Exists(Path.Combine(f.Root, "replay-entered")));
        output.WriteLine("worker killed after fake entry; restart=recovery-required; owner acknowledgement=abandoned-no-retry; replay=duplicate; outbox=absent");
    }

    // Exercised only by the two subprocess tests above. No fixture IDs, keys, or output are shared with live validation.
    [Fact]
    public void SyntheticDispatchWorker()
    {
        var root = Environment.GetEnvironmentVariable("DEVFLOW_TEST_WORKER_ROOT");
        if (root is null)
            return;

        var name = Environment.GetEnvironmentVariable("DEVFLOW_TEST_WORKER_NAME")!;
        var files = new OwnerFiles(root);
        var now = SyntheticFixture.Now.AddSeconds(Environment.GetEnvironmentVariable("DEVFLOW_TEST_WORKER_ADVANCE") == "1" ? 91 : 0);
        var executor = new FixtureExecutor(() =>
        {
            File.WriteAllText(Path.Combine(root, $"{name}-entered"), "");
            if (Environment.GetEnvironmentVariable("DEVFLOW_TEST_WORKER_HOLD") == "1")
            {
                var wait = Stopwatch.StartNew();
                while (!File.Exists(Path.Combine(root, $"{name}-release")) && wait.Elapsed < TimeSpan.FromSeconds(60))
                    Thread.Sleep(15);
                if (!File.Exists(Path.Combine(root, $"{name}-release")))
                    throw new TimeoutException();
            }
            return new FakeExecutor().Execute();
        });
        var service = new DispatchService(files, new FixtureSource(() => files.Read("envelope.json")),
            new FixtureTarget(), executor, new FixtureClock(now), simulation: true);
        string result;
        try { result = service.RunOnce().Status; }
        catch (ProtocolException e) { result = e.Message; }
        File.WriteAllText(Path.Combine(root, $"{name}-result"), result);
    }

    private static Process Start(string root, string name, bool hold = false, bool advance = false)
    {
        var start = new ProcessStartInfo(Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") ?? "dotnet")
        {
            RedirectStandardOutput = true, RedirectStandardError = true
        };
        foreach (var arg in new[] { "vstest", typeof(ProcessDispatchTests).Assembly.Location,
            "/TestCaseFilter:FullyQualifiedName=DevFlow.Tests.ProcessDispatchTests.SyntheticDispatchWorker",
            "/Logger:console;verbosity=quiet" })
            start.ArgumentList.Add(arg);
        start.Environment["DEVFLOW_TEST_WORKER_ROOT"] = root;
        start.Environment["DEVFLOW_TEST_WORKER_NAME"] = name;
        start.Environment["DEVFLOW_TEST_WORKER_HOLD"] = hold ? "1" : "0";
        start.Environment["DEVFLOW_TEST_WORKER_ADVANCE"] = advance ? "1" : "0";
        return Process.Start(start)!;
    }

    private static async Task<string> Finish(Process process, string root, string name)
    {
        var stdout = process.StandardOutput.ReadToEndAsync();
        var stderr = process.StandardError.ReadToEndAsync();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        try
        {
            await process.WaitForExitAsync(timeout.Token);
            Assert.True(process.ExitCode == 0, (await stdout) + (await stderr));
            return await File.ReadAllTextAsync(Path.Combine(root, $"{name}-result"), timeout.Token);
        }
        finally { Stop(process); }
    }

    private static async Task WaitForFile(Process worker, string root, string name)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        while (!File.Exists(Path.Combine(root, name)))
        {
            Assert.False(worker.HasExited, "Synthetic worker exited before recording fake entry.");
            await Task.Delay(25, timeout.Token);
        }
    }

    private static void Stop(Process process)
    {
        if (process.HasExited)
            return;
        process.Kill(entireProcessTree: true);
        Assert.True(process.WaitForExit(5000));
    }
}
