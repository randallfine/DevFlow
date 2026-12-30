using DevFlow.Dispatcher;
using DevFlow.Protocol;
using Microsoft.Data.Sqlite;

namespace DevFlow.Tests;

public sealed class LeaseTests
{
    [Fact]
    public void OnlyCurrentRunningFenceCanRenewAndExpiryCannotBeUndone()
    {
        using var f = new SyntheticFixture();
        var now = SyntheticFixture.Now;
        using var store = new DispatchStore(f.Files, create: true);
        var lease = TimeSpan.FromSeconds(5);
        Assert.Equal(new DispatchResult("claimed", 1), store.Claim(new("a", "a"), now, lease));
        Assert.False(store.Renew(1, now, lease));
        Assert.True(store.Start(1, now, lease));
        Assert.False(store.Renew(2, now, lease));
        Assert.True(store.Renew(1, now.AddSeconds(4), lease));
        Assert.True(store.Renew(1, now.AddSeconds(8), lease));
        Assert.False(store.Renew(1, now.AddSeconds(13), lease));
        Assert.False(store.Complete(1, now.AddSeconds(13), DispatchEvidence.FromResult(new FakeExecutor().Execute())));
        Assert.Null(store.ReadEvidence(1));
        Assert.Equal(new[] { "claimed", "running", "heartbeat", "heartbeat", "recovery-required" }, store.ReadHistory(1));
        Assert.True(store.AbandonUncertain(1, now.AddSeconds(13)));
        Assert.Equal(new DispatchResult("claimed", 2), store.Claim(new("b", "b"), now.AddSeconds(13), lease));
        Assert.True(store.Start(2, now.AddSeconds(13), lease));
        Assert.False(store.Renew(1, now.AddSeconds(14), lease));
        Assert.True(store.Renew(2, now.AddSeconds(14), lease));
    }

    [Fact]
    public async Task AsyncHeartbeatsKeepDelayedCompletionCurrent()
    {
        using var f = new SyntheticFixture();
        DispatchFixture.Supply(f);
        // Keep the approval clock deterministic but advance elapsed wall time for the lease.
        var clock = new AdvancingClock();
        var timing = new DispatchTiming(TimeSpan.FromSeconds(5), TimeSpan.FromMilliseconds(650),
            TimeSpan.FromMilliseconds(80), TimeSpan.FromSeconds(4));
        var result = await new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
            new DelayExecutor(), clock, simulation: true, timing).RunOnceAsync();
        Assert.Equal(new DispatchResult("qa-ready", 1), result);
        using var store = new DispatchStore(f.Files, create: false, readOnly: true);
        var history = store.ReadHistory(1);
        Assert.Contains("heartbeat", history);
        Assert.Equal("qa-ready", history[^1]);
    }

    [Fact]
    public async Task LateCompletionAfterDeadlineCannotPublishOrRerun()
    {
        using var f = new SyntheticFixture();
        DispatchFixture.Supply(f);
        var mock = new DelayExecutor(ignoreCancellation: true);
        var timing = new DispatchTiming(TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(2),
            TimeSpan.FromMilliseconds(50), TimeSpan.FromMilliseconds(100));
        var service = new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
            mock, new AdvancingClock(), simulation: true, timing);
        Assert.Equal(new DispatchResult("recovery-required", 1), await service.RunOnceAsync());
        Assert.Equal(new DispatchResult("recovery-required", 1), await service.RunOnceAsync());
        using var store = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Equal("recovery-required", store.ReadHistory(1)[^1]);
        Assert.Null(store.ReadEvidence(1));
        Assert.Equal(1, mock.Calls);
    }

    private sealed class AdvancingClock : TimeProvider
    {
        private readonly long start = global::System.Diagnostics.Stopwatch.GetTimestamp();
        public override DateTimeOffset GetUtcNow() =>
            SyntheticFixture.Now + global::System.Diagnostics.Stopwatch.GetElapsedTime(start);
    }

    private sealed class DelayExecutor(bool ignoreCancellation = false) : IAgentExecutor
    {
        public ExecutorCapability Capability => new FakeExecutor().Capability;
        public int Calls { get; private set; }
        public async Task<ExecutionResult> ExecuteAsync(ApprovedReview? review, CancellationToken token)
        {
            Calls++;
            await Task.Delay(900, ignoreCancellation ? CancellationToken.None : token);
            return new FakeExecutor().Execute();
        }
    }
    private static readonly DateTimeOffset Expiry = SyntheticFixture.Now.AddMinutes(10);

    // Leases outlast the approval so only the absolute expiry, not lease expiry, decides these cases.
    private static readonly DispatchTiming ExpiryTiming = new(TimeSpan.FromHours(1), TimeSpan.FromHours(1),
        TimeSpan.FromSeconds(30), TimeSpan.FromSeconds(45));

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public async Task ExpiryDuringStartRefusesWithZeroInvocations(int ticksPast)
    {
        var late = Expiry.AddTicks(ticksPast);
        // Reads 0..5 cover both preflights, claim and post-preflight check; read 6 is store.Start.
        var clock = new ScriptedClock(read => read >= 6 ? late : SyntheticFixture.Now);
        var (service, executor, f) = BuildExpiry(clock);
        using var _ = f;
        var failure = await Assert.ThrowsAsync<ProtocolException>(() => service.RunOnceAsync());
        Assert.Equal("approval-not-current", failure.Message);
        Assert.Equal(0, executor.Calls);
        Assert.Equal(new[] { "claimed", "abandoned" }, History(f));
        Assert.Equal("approval-not-current", (await Assert.ThrowsAsync<ProtocolException>(() => service.RunOnceAsync())).Message);
        Assert.Equal(0, executor.Calls);
    }

    [Fact]
    public void StoreStartRefusesAtAbsoluteExpiry()
    {
        using var f = new SyntheticFixture();
        using var store = new DispatchStore(f.Files, create: true);
        Assert.Equal("claimed", store.Claim(new("a", "a"), SyntheticFixture.Now, TimeSpan.FromMinutes(20)).Status);
        Assert.False(store.Start(1, Expiry, TimeSpan.FromSeconds(15), Expiry));
        Assert.Equal(new[] { "claimed", "abandoned" }, store.ReadHistory(1));
    }

    [Theory]
    [InlineData(7, 0)]
    [InlineData(7, 1)]
    [InlineData(8, 0)]
    [InlineData(8, 1)]
    public async Task ExactExpiryLaunchBoundaryAfterStartNeverInvokesExecutor(int jumpRead, int ticksPast)
    {
        var late = Expiry.AddTicks(ticksPast);
        // Read 6 succeeds in store.Start; read 7 is post-Start re-evaluation and read 8 is the pre-invocation guard.
        var clock = new ScriptedClock(read => read >= jumpRead ? late : SyntheticFixture.Now);
        var (service, executor, f) = BuildExpiry(clock);
        using var _ = f;
        Assert.Equal(new DispatchResult("recovery-required", 1), await service.RunOnceAsync());
        Assert.Equal(0, executor.Calls);
        Assert.Equal(new[] { "claimed", "running", "recovery-required" }, History(f));
        using var store = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Null(store.ReadEvidence(1));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public async Task ExpiryDuringExecutionOrBeforePublicationBlocksQaReady(int ticksPast)
    {
        var clock = new FixtureClock(SyntheticFixture.Now);
        var (service, executor, f) = BuildExpiry(clock, () =>
        {
            clock.Now = Expiry.AddTicks(ticksPast);
            return new FakeExecutor().Execute();
        });
        using var _ = f;
        Assert.Equal(new DispatchResult("recovery-required", 1), await service.RunOnceAsync());
        Assert.Equal(1, executor.Calls);
        Assert.Equal(new[] { "claimed", "running", "recovery-required" }, History(f));
        using var store = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Null(store.ReadEvidence(1));
        Assert.Equal("approval-not-current", (await Assert.ThrowsAsync<ProtocolException>(() => service.RunOnceAsync())).Message);
        Assert.Equal(1, executor.Calls);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public async Task ExpiryAtStoreCompletionTransitionBlocksPublication(int ticksPast)
    {
        var late = Expiry.AddTicks(ticksPast);
        // Read 9 is post-execution check (still < Expiry); read 10 is store.Complete after OutboxEvidence preparation.
        var clock = new ScriptedClock(read => read >= 10 ? late : SyntheticFixture.Now);
        var (service, executor, f) = BuildExpiry(clock);
        using var _ = f;
        Assert.Equal(new DispatchResult("recovery-required", 1), await service.RunOnceAsync());
        Assert.Equal(1, executor.Calls);
        Assert.Equal(new[] { "claimed", "running", "recovery-required" }, History(f));
        using var store = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Null(store.ReadEvidence(1));
    }

    [Fact]
    public void StoreCompleteRefusesAtExpiryEvenWhenServiceCheckPassed()
    {
        using var f = new SyntheticFixture();
        using var store = new DispatchStore(f.Files, create: true);
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());
        store.Claim(new("a", "a"), SyntheticFixture.Now, TimeSpan.FromMinutes(1));
        Assert.True(store.Start(1, SyntheticFixture.Now, TimeSpan.FromMinutes(20), Expiry));
        Assert.False(store.Complete(1, Expiry, evidence, Expiry));
        Assert.Null(store.ReadEvidence(1));
        Assert.Equal(new[] { "claimed", "running", "recovery-required" }, store.ReadHistory(1));
    }

    [Fact]
    public async Task CompletionStrictlyBeforeExpiryPublishesAndBlocksReplay()
    {
        var clock = new FixtureClock(SyntheticFixture.Now);
        var (service, executor, f) = BuildExpiry(clock, () =>
        {
            clock.Now = Expiry.AddTicks(-1);
            return new FakeExecutor().Execute();
        });
        using var _ = f;
        Assert.Equal(new DispatchResult("qa-ready", 1), await service.RunOnceAsync());
        Assert.Equal(new DispatchResult("duplicate", 1), await service.RunOnceAsync());
        Assert.Equal(1, executor.Calls);
        using var store = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.NotNull(store.ReadEvidence(1));
        Assert.Equal(new[] { "claimed", "running", "qa-ready" }, History(f));
    }

    [Fact]
    public async Task ClockJumpToExpiryAtEveryReadFailsClosedUntilStrictlyBeforeCompletion()
    {
        var sawZeroCallStartDenial = false;
        var sawZeroCallPostStartRecovery = false;
        var sawPostCallRecovery = false;
        var sawQaReady = false;
        for (var jump = 0; jump <= 14; jump++)
        {
            var clock = new ScriptedClock(read => read >= jump ? Expiry : SyntheticFixture.Now);
            var (service, executor, f) = BuildExpiry(clock);
            using var _ = f;
            string? status = null;
            try { status = (await service.RunOnceAsync()).Status; }
            catch (ProtocolException e) { Assert.Equal("approval-not-current", e.Message); }

            var lastReadWasExpired = clock.Reads > 0 && clock.Reads - 1 >= jump;
            if (status == "qa-ready")
            {
                sawQaReady = true;
                Assert.False(lastReadWasExpired, $"published at/after expiry for jump {jump}");
                Assert.Equal(1, executor.Calls);
            }
            else if (File.Exists(f.Files.StatePath("dispatcher.db")))
            {
                var history = History(f);
                Assert.DoesNotContain("qa-ready", history);
                using var store = new DispatchStore(f.Files, create: false, readOnly: true);
                Assert.Null(store.ReadEvidence(1));
                if (executor.Calls == 0 && history is ["claimed", "abandoned"])
                    sawZeroCallStartDenial = true;
                if (executor.Calls == 0 && history is ["claimed", "running", "recovery-required"])
                    sawZeroCallPostStartRecovery = true;
                if (executor.Calls == 1 && history is ["claimed", "running", "recovery-required"])
                    sawPostCallRecovery = true;
            }

            Assert.True(executor.Calls <= 1);
        }

        Assert.True(sawZeroCallStartDenial);
        Assert.True(sawZeroCallPostStartRecovery);
        Assert.True(sawPostCallRecovery);
        Assert.True(sawQaReady);
    }

    [Fact]
    public async Task TimeoutIsCappedByRemainingApprovedInterval()
    {
        using var f = new SyntheticFixture();
        DispatchFixture.Supply(f);
        f.Sign(f.Claims with { ExpiresAt = Expiry });
        var cancelled = false;
        var executor = new HangingExecutor(() => cancelled = true);
        var timing = new DispatchTiming(TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(5),
            TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(30));
        // Hold 250ms before expiry until post-Start launch (read 7), then advance real elapsed time.
        var service = new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
            executor, new LaunchRealtimeClock(Expiry.AddMilliseconds(-250), startRead: 7), simulation: true, timing);
        Assert.Equal(new DispatchResult("recovery-required", 1), await service.RunOnceAsync().WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.True(cancelled);
        Assert.Equal(1, executor.Calls);
        using var store = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Null(store.ReadEvidence(1));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public async Task CompleteRechecksTimeInsideSqliteTransactionAfterLockContentionCrossesExpiry(int ticksPast)
    {
        using var f = new SyntheticFixture();
        DispatchFixture.Supply(f);
        f.Sign(f.Claims with { ExpiresAt = Expiry });
        var clock = new FixtureClock(Expiry.AddSeconds(-5));
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var executor = new GateExecutor(entered, release);
        var service = new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
            executor, clock, simulation: true, ExpiryTiming);

        var run = Task.Run(() => service.RunOnceAsync());
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        using var lockScope = LockDatabase(f);
        release.SetResult();
        await Task.Delay(80);
        Assert.False(run.IsCompleted);

        clock.Now = Expiry.AddTicks(ticksPast);
        lockScope.Tx.Rollback();

        Assert.Equal(new DispatchResult("recovery-required", 1), await run.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal(1, executor.Calls);
        Assert.Equal(new[] { "claimed", "running", "recovery-required" }, History(f));
        using var store = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Null(store.ReadEvidence(1));
        Assert.Equal("approval-not-current",
            (await Assert.ThrowsAsync<ProtocolException>(() => service.RunOnceAsync())).Message);
        Assert.Equal(1, executor.Calls);
    }

    [Theory]
    [InlineData("cancel")]
    [InlineData("lease")]
    public async Task CancellationOrLeaseExpiryDuringCompleteTransactionContentionFailsClosed(string mode)
    {
        using var f = new SyntheticFixture();
        DispatchFixture.Supply(f);
        f.Sign(f.Claims with { ExpiresAt = Expiry });
        var clock = new FixtureClock(Expiry.AddSeconds(-30));
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var executor = new GateExecutor(entered, release);
        var timing = new DispatchTiming(TimeSpan.FromMinutes(5), TimeSpan.FromSeconds(10),
            TimeSpan.FromMinutes(1), TimeSpan.FromSeconds(45));
        var service = new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
            executor, clock, simulation: true, timing);

        using var cts = new CancellationTokenSource();
        var run = Task.Run(() => service.RunOnceAsync(cts.Token));
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        using var lockScope = LockDatabase(f);
        release.SetResult();
        await Task.Delay(80);
        Assert.False(run.IsCompleted);

        if (mode == "cancel")
            cts.Cancel();
        else
            clock.Now = Expiry.AddSeconds(-15);
        lockScope.Tx.Rollback();

        Assert.Equal(new DispatchResult("recovery-required", 1), await run.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal(1, executor.Calls);
        Assert.Equal(new[] { "claimed", "running", "recovery-required" }, History(f));
        using var store = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Null(store.ReadEvidence(1));
        Assert.Equal(new DispatchResult("recovery-required", 1), await service.RunOnceAsync());
        Assert.Equal(1, executor.Calls);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public async Task NormalizationDelayCrossingExpiryFailsClosedWithoutOutbox(int ticksPast)
    {
        using var f = new SyntheticFixture();
        DispatchFixture.Supply(f);
        f.Sign(f.Claims with { ExpiresAt = Expiry });
        var clock = new FixtureClock(Expiry.AddSeconds(-5));
        var executor = new FixtureExecutor();
        var service = new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
            executor, clock, simulation: true, ExpiryTiming, (bytes, outcome) =>
            {
                if (outcome == "qa-ready")
                    clock.Now = Expiry.AddTicks(ticksPast);
                return OutboxEvidence.Normalize(bytes, outcome);
            });

        Assert.Equal(new DispatchResult("recovery-required", 1), await service.RunOnceAsync());
        Assert.Equal(1, executor.Calls);
        Assert.Equal(new[] { "claimed", "running", "recovery-required" }, History(f));
        using var store = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Null(store.ReadEvidence(1));
        Assert.Equal("approval-not-current",
            (await Assert.ThrowsAsync<ProtocolException>(() => service.RunOnceAsync())).Message);
        Assert.Equal(1, executor.Calls);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public async Task StartRechecksTimeInsideSqliteTransactionAfterLockContentionCrossesExpiry(int ticksPast)
    {
        using var f = new SyntheticFixture();
        DispatchFixture.Supply(f);
        f.Sign(f.Claims with { ExpiresAt = Expiry });
        var clock = new FixtureClock(Expiry.AddSeconds(-5));
        var executor = new FixtureExecutor();
        var inSecondPreflight = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var releasePreflight = new ManualResetEventSlim();
        var verifies = 0;
        var target = new FixtureTarget(() =>
        {
            if (++verifies == 2)
            {
                inSecondPreflight.SetResult();
                Assert.True(releasePreflight.Wait(TimeSpan.FromSeconds(5)));
            }
        });
        var service = new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), target,
            executor, clock, simulation: true, ExpiryTiming);

        var run = Task.Run(() => service.RunOnceAsync());
        await inSecondPreflight.Task.WaitAsync(TimeSpan.FromSeconds(5));
        using var lockScope = LockDatabase(f);
        releasePreflight.Set();
        await Task.Delay(80);
        Assert.False(run.IsCompleted);
        Assert.Equal(0, executor.Calls);

        clock.Now = Expiry.AddTicks(ticksPast);
        lockScope.Tx.Rollback();

        var failure = await Assert.ThrowsAsync<ProtocolException>(() => run.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal("approval-not-current", failure.Message);
        Assert.Equal(0, executor.Calls);
        Assert.Equal(new[] { "claimed", "abandoned" }, History(f));
        using var store = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Null(store.ReadEvidence(1));
    }

    [Fact]
    public async Task HeartbeatChecksExpiryBeforeRenewalAndFailsClosedOnRenewContention()
    {
        var fastHeartbeat = new DispatchTiming(TimeSpan.FromHours(1), TimeSpan.FromHours(1),
            TimeSpan.FromMilliseconds(50), TimeSpan.FromSeconds(45));

        // 1. Already at expiry when heartbeat ticks: cancels immediately without touching SQLite Renew.
        using (var f = new SyntheticFixture())
        {
            DispatchFixture.Supply(f);
            f.Sign(f.Claims with { ExpiresAt = Expiry });
            var clock = new FixtureClock(Expiry.AddSeconds(-5));
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var executor = new CancellableWaitExecutor(entered, cancelled);
            var service = new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
                executor, clock, simulation: true, fastHeartbeat);

            var run = Task.Run(() => service.RunOnceAsync());
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            using var lockScope = LockDatabase(f);
            clock.Now = Expiry;
            // Renewal would block on lockScope; cancellation completing proves expiry was checked before Renew.
            await cancelled.Task.WaitAsync(TimeSpan.FromSeconds(2));
            lockScope.Tx.Rollback();

            Assert.Equal(new DispatchResult("recovery-required", 1), await run.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(new[] { "claimed", "running", "recovery-required" }, History(f));
            using var store = new DispatchStore(f.Files, create: false, readOnly: true);
            Assert.Null(store.ReadEvidence(1));
        }

        // 2. Clock crosses expiry while Renew is blocked acquiring the SQLite write transaction.
        using (var f = new SyntheticFixture())
        {
            DispatchFixture.Supply(f);
            f.Sign(f.Claims with { ExpiresAt = Expiry });
            var clock = new FixtureClock(Expiry.AddSeconds(-5));
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var executor = new CancellableWaitExecutor(entered, cancelled);
            var service = new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
                executor, clock, simulation: true, fastHeartbeat);

            var run = Task.Run(() => service.RunOnceAsync());
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            using var lockScope = LockDatabase(f);
            await Task.Delay(110);
            Assert.False(cancelled.Task.IsCompleted);

            clock.Now = Expiry;
            lockScope.Tx.Rollback();

            await cancelled.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(new DispatchResult("recovery-required", 1), await run.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(new[] { "claimed", "running", "recovery-required" }, History(f));
            using var store = new DispatchStore(f.Files, create: false, readOnly: true);
            Assert.Null(store.ReadEvidence(1));
        }
    }

    private static LockHandle LockDatabase(SyntheticFixture f)
    {
        var db = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = f.Files.StatePath("dispatcher.db"),
            Mode = SqliteOpenMode.ReadWrite,
            Pooling = false,
            DefaultTimeout = 3
        }.ToString());
        db.Open();
        return new(db, db.BeginTransaction(deferred: false));
    }

    private sealed record LockHandle(SqliteConnection Db, SqliteTransaction Tx) : IDisposable
    {
        public void Dispose()
        {
            Tx.Dispose();
            Db.Dispose();
        }
    }

    private sealed class GateExecutor(TaskCompletionSource entered, TaskCompletionSource release) : IAgentExecutor
    {
        public ExecutorCapability Capability => new FakeExecutor().Capability;
        public int Calls { get; private set; }
        public async Task<ExecutionResult> ExecuteAsync(ApprovedReview? review, CancellationToken token)
        {
            Calls++;
            entered.SetResult();
            await release.Task.WaitAsync(token);
            return new FakeExecutor().Execute();
        }
    }

    private sealed class CancellableWaitExecutor(TaskCompletionSource entered, TaskCompletionSource cancelled) : IAgentExecutor
    {
        public ExecutorCapability Capability => new FakeExecutor().Capability;
        public async Task<ExecutionResult> ExecuteAsync(ApprovedReview? review, CancellationToken token)
        {
            entered.SetResult();
            try { await Task.Delay(TimeSpan.FromSeconds(20), token); }
            catch (OperationCanceledException) { cancelled.TrySetResult(); throw; }
            return new FakeExecutor().Execute();
        }
    }

    private static (DispatchService Service, FixtureExecutor Executor, SyntheticFixture F) BuildExpiry(TimeProvider clock,
        Func<ExecutionResult>? run = null)
    {
        var f = new SyntheticFixture();
        DispatchFixture.Supply(f);
        f.Sign(f.Claims with { ExpiresAt = Expiry });
        var executor = new FixtureExecutor(run);
        return (new(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
            executor, clock, simulation: true, ExpiryTiming), executor, f);
    }

    private static IReadOnlyList<string> History(SyntheticFixture f)
    {
        using var store = new DispatchStore(f.Files, create: false, readOnly: true);
        return store.ReadHistory(1);
    }

    private sealed class ScriptedClock(Func<int, DateTimeOffset> at) : TimeProvider
    {
        public int Reads { get; private set; }
        public override DateTimeOffset GetUtcNow() => at(Reads++);
    }

    private sealed class LaunchRealtimeClock(DateTimeOffset launchInstant, int startRead) : TimeProvider
    {
        private int reads;
        private long? origin;
        public override DateTimeOffset GetUtcNow()
        {
            if (reads++ < startRead)
                return launchInstant;
            origin ??= global::System.Diagnostics.Stopwatch.GetTimestamp();
            return launchInstant + global::System.Diagnostics.Stopwatch.GetElapsedTime(origin.Value);
        }
    }

    private sealed class HangingExecutor(Action onCancel) : IAgentExecutor
    {
        public ExecutorCapability Capability => new FakeExecutor().Capability;
        public int Calls { get; private set; }
        public async Task<ExecutionResult> ExecuteAsync(ApprovedReview? review, CancellationToken token)
        {
            Calls++;
            try { await Task.Delay(TimeSpan.FromSeconds(20), token); }
            catch (OperationCanceledException) { onCancel(); throw; }
            return new FakeExecutor().Execute();
        }
    }
}
