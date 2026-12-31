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

    [Theory]
    [InlineData("start", "regressed")]
    [InlineData("start", "forward")]
    [InlineData("renew", "regressed")]
    [InlineData("renew", "forward")]
    public async Task ProcessKillBeforeHighWaterFinalizePermanentlyRequiresRecovery(string operation, string reopenClock)
    {
        using var f = new SyntheticFixture();
        DispatchFixture.Supply(f);
        var grantExpiry = SyntheticFixture.Now.AddMinutes(30);
        f.Sign(f.Claims with { ExpiresAt = grantExpiry });

        using var worker = StartHighWaterWorker(f.Root, operation, holdGuard: true);
        try
        {
            await WaitForFile(worker, f.Root, $"hw-{operation}-pending");
            worker.Kill(entireProcessTree: true);
            Assert.True(worker.WaitForExit(5000));
        }
        finally { Stop(worker); }

        // On disk immediately after SIGKILL: high_water_pending = 1 and state = 'running'.
        using (var db = new Microsoft.Data.Sqlite.SqliteConnection(new Microsoft.Data.Sqlite.SqliteConnectionStringBuilder
        {
            DataSource = f.Files.StatePath("dispatcher.db"),
            Mode = Microsoft.Data.Sqlite.SqliteOpenMode.ReadOnly,
            Pooling = false,
            DefaultTimeout = 3
        }.ToString()))
        {
            db.Open();
            using var cmd = db.CreateCommand();
            cmd.CommandText = "SELECT state, high_water_pending, high_water_token FROM attempts WHERE fence = 1;";
            using var row = cmd.ExecuteReader();
            Assert.True(row.Read());
            Assert.Equal("running", row.GetString(0));
            Assert.Equal(1L, row.GetInt64(1));
            Assert.StartsWith(operation + ":1:", row.GetString(2));
        }

        // Reopen at either regressed t+2 or forward t+10: pending attempt must immediately recover to recovery-required (even with valid lease) and never retry.
        var reopenAt = reopenClock == "regressed"
            ? SyntheticFixture.Now.AddSeconds(2)
            : SyntheticFixture.Now.AddSeconds(10);
        // Wait briefly for OS teardown of the killed subprocess tree to release advisory lock/WAL handles.
        var deadline = Stopwatch.StartNew();
        while (deadline.Elapsed < TimeSpan.FromSeconds(5))
        {
            try
            {
                using var probe = DispatchService.Acquire(f.Files);
                break;
            }
            catch (ProtocolException ex) when (ex.Message == "dispatcher-busy")
            {
                await Task.Delay(25);
            }
        }
        // Verify immediate orphaned pending recovery with valid remaining lease (+50s/+58s left on 1-minute lease).
        using (var guard = DispatchService.Acquire(f.Files))
        using (var reopened = new DispatchStore(f.Files, create: false, time: new FixtureClock(reopenAt), guard: guard))
        {
            Assert.Equal(new DispatchResult("recovery-required", 1), reopened.Observe(reopenAt));
            Assert.Equal("recovery-required", reopened.ReadHistory(1)[^1]);
        }
        using (var statusOut = new StringWriter())
        {
            Assert.Equal(1, DispatchCli.Run(["status", f.Root], statusOut));
            Assert.Contains("recovery-required; fence=1", statusOut.ToString());
        }
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());
        using (var reopened = new DispatchStore(f.Files, create: false, time: new FixtureClock(reopenAt)))
        {
            Assert.False(reopened.Renew(1, reopenAt, TimeSpan.FromMinutes(1), grantExpiry));
            Assert.False(reopened.Complete(1, reopenAt, evidence, grantExpiry));
            Assert.Null(reopened.ReadEvidence(1));
            Assert.Equal("recovery-required", reopened.ReadHistory(1)[^1]);
        }

        using var cliOut = new StringWriter();
        Assert.Equal(1, DispatchCli.Run(["evidence", f.Root, "1"], cliOut));
        Assert.Equal("blocked: evidence-not-found", cliOut.ToString().Trim());

        using var recoverOut = new StringWriter();
        Assert.Equal(0, DispatchCli.Run(["recover", f.Root, "1", "acknowledge-no-retry"], recoverOut));
        Assert.Contains("abandoned-no-retry", recoverOut.ToString());

        var executor = new FixtureExecutor();
        var replay = new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
            executor, new FixtureClock(reopenAt), simulation: true);
        Assert.Equal(new DispatchResult("duplicate", 1), replay.RunOnce());
        Assert.Equal(0, executor.Calls);
        output.WriteLine($"killed after {operation} Tx1; reopen={reopenClock} -> high_water_pending=1 immediately recovered to recovery-required; outbox absent; replay=duplicate");
    }

    [Fact]
    public async Task CrossProcessInFlightFinalizationIsNotPreemptedAndCompletesCleanly()
    {
        using var f = new SyntheticFixture();
        DispatchFixture.Supply(f);
        var grantExpiry = SyntheticFixture.Now.AddMinutes(30);
        f.Sign(f.Claims with { ExpiresAt = grantExpiry });

        using var worker = StartHighWaterWorker(f.Root, "start", holdGuard: true, releaseFile: "hw-start-release");
        try
        {
            await WaitForFile(worker, f.Root, "hw-start-pending");
            // While worker holds DispatchGuard and is paused between Tx 1 and Tx 2, fresh CLI status must NOT preempt it.
            using var statusOut = new StringWriter();
            Assert.Equal(1, DispatchCli.Run(["status", f.Root], statusOut));
            Assert.Contains("dispatcher-busy", statusOut.ToString());

            // Direct read-write store without guard fails closed with dispatcher-busy even past lease deadline;
            // read-only observation remains available without mutation.
            Assert.Equal("dispatcher-busy", Assert.Throws<ProtocolException>(() =>
                new DispatchStore(f.Files, create: false, time: new FixtureClock(SyntheticFixture.Now.AddMinutes(5)))).Message);
            using (var roDuring = new DispatchStore(f.Files, create: false, readOnly: true, time: new FixtureClock(SyntheticFixture.Now.AddMinutes(5))))
                Assert.Equal(new DispatchResult("dispatcher-busy", 1), roDuring.Observe(SyntheticFixture.Now.AddMinutes(5)));

            File.WriteAllText(Path.Combine(f.Root, "hw-start-release"), "go");
            Assert.True(worker.WaitForExit(10000));
            Assert.Equal(0, worker.ExitCode);
        }
        finally { Stop(worker); }

        using var ro = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.NotNull(ro.ReadEvidence(1));
    }

    // Exercised only by ProcessKillBeforeHighWaterFinalizePermanentlyRequiresRecovery and CrossProcessInFlightFinalizationIsNotPreemptedAndCompletesCleanly.
    [Fact]
    public void SyntheticHighWaterCrashWorker()
    {
        var root = Environment.GetEnvironmentVariable("DEVFLOW_TEST_HW_ROOT");
        if (root is null)
            return;

        var operation = Environment.GetEnvironmentVariable("DEVFLOW_TEST_HW_OP")!;
        var holdGuard = Environment.GetEnvironmentVariable("DEVFLOW_TEST_HW_HOLD_GUARD") == "1";
        var releaseFile = Environment.GetEnvironmentVariable("DEVFLOW_TEST_HW_RELEASE");
        var files = new OwnerFiles(root);
        var baseTime = SyntheticFixture.Now;
        var expiry = baseTime.AddMinutes(30);
        var clock = new FixtureClock(baseTime);
        var hooks = new DispatchStoreHooks(
            BeforeCommitHookEvaluate: op =>
            {
                if (op == operation)
                    clock.Now = baseTime.AddSeconds(8);
            },
            AfterFirstCommitBeforeFinalize: op =>
            {
                if (op == operation)
                {
                    File.WriteAllText(Path.Combine(root, $"hw-{operation}-pending"), "ready");
                    if (releaseFile is null)
                    {
                        Thread.Sleep(TimeSpan.FromSeconds(30));
                        return;
                    }
                    var path = Path.Combine(root, releaseFile);
                    var sw = Stopwatch.StartNew();
                    while (!File.Exists(path) && sw.Elapsed < TimeSpan.FromSeconds(15))
                        Thread.Sleep(25);
                }
            });

        using var guard = holdGuard ? DispatchService.Acquire(files) : null;
        using var store = new DispatchStore(files, create: true, time: clock, hooks: hooks, guard: guard);
        var settings = DispatchSettings.Read(files);
        var verified = ApprovalGate.Verify(files.Read("envelope.json"), files, baseTime, settings.OwnerKeySha256);
        var identity = DispatchIdentity.From(verified);
        Assert.Equal(new DispatchResult("claimed", 1), store.Claim(identity, baseTime, TimeSpan.FromMinutes(1), expiry));
        if (operation == "start")
        {
            var outcome = store.Start(1, baseTime, TimeSpan.FromMinutes(1), expiry, CancellationToken.None);
            if (releaseFile is not null)
            {
                Assert.Equal(StartOutcome.Started, outcome);
                Assert.True(store.Complete(1, clock.Now, DispatchEvidence.FromResult(new FakeExecutor().Execute()), expiry));
            }
        }
        else
        {
            Assert.True(store.Start(1, baseTime, TimeSpan.FromMinutes(1), expiry));
            clock.Now = baseTime.AddSeconds(1);
            _ = store.Renew(1, clock.Now, TimeSpan.FromMinutes(1), expiry);
        }
    }

    private static Process StartHighWaterWorker(string root, string operation, bool holdGuard = false, string? releaseFile = null)
    {
        var start = new ProcessStartInfo(Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") ?? "dotnet")
        {
            RedirectStandardOutput = true, RedirectStandardError = true
        };
        foreach (var arg in new[] { "vstest", typeof(ProcessDispatchTests).Assembly.Location,
            "/TestCaseFilter:FullyQualifiedName=DevFlow.Tests.ProcessDispatchTests.SyntheticHighWaterCrashWorker",
            "/Logger:console;verbosity=quiet" })
            start.ArgumentList.Add(arg);
        start.Environment["DEVFLOW_TEST_HW_ROOT"] = root;
        start.Environment["DEVFLOW_TEST_HW_OP"] = operation;
        if (holdGuard)
            start.Environment["DEVFLOW_TEST_HW_HOLD_GUARD"] = "1";
        if (releaseFile is not null)
            start.Environment["DEVFLOW_TEST_HW_RELEASE"] = releaseFile;
        return Process.Start(start)!;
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
