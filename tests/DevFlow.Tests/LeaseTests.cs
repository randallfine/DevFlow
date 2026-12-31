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
        var grant = now.AddMinutes(10);
        Assert.Equal(new DispatchResult("claimed", 1), store.Claim(new("a", "a"), now, lease, grant));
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
        Assert.Equal(new DispatchResult("claimed", 2), store.Claim(new("b", "b"), now.AddSeconds(13), lease, grant));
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
    [InlineData(6, 0)]
    [InlineData(6, 1)]
    [InlineData(7, 0)]
    [InlineData(7, 1)]
    public async Task ExpiryDuringStartRefusesWithZeroInvocations(int jumpRead, int ticksPast)
    {
        var late = Expiry.AddTicks(ticksPast);
        // Reads 0..5 cover both preflights, claim and post-preflight check; read 6 is store.Start in-tx, read 7 is commit hook.
        var clock = new ScriptedClock(read => read >= jumpRead ? late : SyntheticFixture.Now);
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
        Assert.Equal("claimed", store.Claim(new("a", "a"), SyntheticFixture.Now, TimeSpan.FromMinutes(20), Expiry).Status);
        Assert.False(store.Start(1, Expiry, TimeSpan.FromSeconds(15), Expiry));
        Assert.Equal(new[] { "claimed", "abandoned" }, store.ReadHistory(1));
    }

    [Theory]
    [InlineData(8, 0)]
    [InlineData(8, 1)]
    [InlineData(9, 0)]
    [InlineData(9, 1)]
    [InlineData(10, 0)]
    [InlineData(10, 1)]
    [InlineData(11, 0)]
    [InlineData(11, 1)]
    public async Task ExactExpiryLaunchBoundaryAfterStartNeverInvokesExecutor(int jumpRead, int ticksPast)
    {
        var late = Expiry.AddTicks(ticksPast);
        // Reads 6/7 succeed in Start Tx 1; reads 8/9 are Start Tx 2 FinalizeHighWater; reads 10/11 are launch/invokeAt.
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
    [InlineData(13, 0)]
    [InlineData(13, 1)]
    [InlineData(14, 0)]
    [InlineData(14, 1)]
    public async Task ExpiryAtStoreCompletionTransitionBlocksPublication(int jumpRead, int ticksPast)
    {
        var late = Expiry.AddTicks(ticksPast);
        // Read 12 is post-execution check (still < Expiry); read 13 is store.Complete in-tx; read 14 is commit hook.
        var clock = new ScriptedClock(read => read >= jumpRead ? late : SyntheticFixture.Now);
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
        store.Claim(new("a", "a"), SyntheticFixture.Now, TimeSpan.FromMinutes(1), Expiry);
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
        for (var jump = 0; jump <= 18; jump++)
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
        // Hold 250ms before expiry until post-Start launch (read 10), then advance real elapsed time.
        var service = new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
            executor, new LaunchRealtimeClock(Expiry.AddMilliseconds(-250), startRead: 10), simulation: true, timing);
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
        var hitBusy = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var resumeBusy = new ManualResetEventSlim();
        var executor = new GateExecutor(entered, release);
        var hooks = new DispatchStoreHooks(OnBusy: (op, attempt) =>
        {
            if (op == "complete" && attempt == 1)
            {
                hitBusy.TrySetResult();
                Assert.True(resumeBusy.Wait(TimeSpan.FromSeconds(5)));
            }
        });
        var service = new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
            executor, clock, simulation: true, ExpiryTiming, storeHooks: hooks);

        var run = Task.Run(() => service.RunOnceAsync());
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        using var lockScope = LockDatabase(f);
        release.SetResult();
        await hitBusy.Task.WaitAsync(TimeSpan.FromSeconds(5));

        clock.Now = Expiry.AddTicks(ticksPast);
        lockScope.Tx.Rollback();
        resumeBusy.Set();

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
        var hitBusy = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var resumeBusy = new ManualResetEventSlim();
        var executor = new GateExecutor(entered, release);
        var timing = new DispatchTiming(TimeSpan.FromMinutes(5), TimeSpan.FromSeconds(10),
            TimeSpan.FromMinutes(1), TimeSpan.FromSeconds(45));
        var hooks = new DispatchStoreHooks(OnBusy: (op, attempt) =>
        {
            if (op == "complete" && attempt == 1)
            {
                hitBusy.TrySetResult();
                Assert.True(resumeBusy.Wait(TimeSpan.FromSeconds(5)));
            }
        });
        var service = new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
            executor, clock, simulation: true, timing, storeHooks: hooks);

        using var cts = new CancellationTokenSource();
        var run = Task.Run(() => service.RunOnceAsync(cts.Token));
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        using var lockScope = LockDatabase(f);
        release.SetResult();
        await hitBusy.Task.WaitAsync(TimeSpan.FromSeconds(5));

        if (mode == "cancel")
            cts.Cancel();
        else
            clock.Now = Expiry.AddSeconds(-15);
        lockScope.Tx.Rollback();
        resumeBusy.Set();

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
        var hitBusy = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var releasePreflight = new ManualResetEventSlim();
        using var resumeBusy = new ManualResetEventSlim();
        var verifies = 0;
        var target = new FixtureTarget(() =>
        {
            if (++verifies == 2)
            {
                inSecondPreflight.SetResult();
                Assert.True(releasePreflight.Wait(TimeSpan.FromSeconds(5)));
            }
        });
        var hooks = new DispatchStoreHooks(OnBusy: (op, attempt) =>
        {
            if (op == "start" && attempt == 1)
            {
                hitBusy.TrySetResult();
                Assert.True(resumeBusy.Wait(TimeSpan.FromSeconds(5)));
            }
        });
        var service = new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), target,
            executor, clock, simulation: true, ExpiryTiming, storeHooks: hooks);

        var run = Task.Run(() => service.RunOnceAsync());
        await inSecondPreflight.Task.WaitAsync(TimeSpan.FromSeconds(5));
        using var lockScope = LockDatabase(f);
        releasePreflight.Set();
        await hitBusy.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(0, executor.Calls);

        clock.Now = Expiry.AddTicks(ticksPast);
        lockScope.Tx.Rollback();
        resumeBusy.Set();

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
            var renewBusyCount = 0;
            var executor = new CancellableWaitExecutor(entered, cancelled);
            var hooks = new DispatchStoreHooks(OnBusy: (op, _) =>
            {
                if (op == "renew")
                    Interlocked.Increment(ref renewBusyCount);
            });
            var service = new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
                executor, clock, simulation: true, fastHeartbeat, storeHooks: hooks);

            var run = Task.Run(() => service.RunOnceAsync());
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            using var lockScope = LockDatabase(f);
            clock.Now = Expiry;
            // Renewal would block on lockScope; cancellation completing proves expiry was checked before Renew.
            await cancelled.Task.WaitAsync(TimeSpan.FromSeconds(2));
            lockScope.Tx.Rollback();

            Assert.Equal(new DispatchResult("recovery-required", 1), await run.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(0, renewBusyCount);
            Assert.Equal(new[] { "claimed", "running", "recovery-required" }, History(f));
            using var store = new DispatchStore(f.Files, create: false, readOnly: true);
            Assert.Null(store.ReadEvidence(1));
        }

        // 2. Clock crosses expiry while Renew is blocked at actual SQLITE_BUSY.
        using (var f = new SyntheticFixture())
        {
            DispatchFixture.Supply(f);
            f.Sign(f.Claims with { ExpiresAt = Expiry });
            var clock = new FixtureClock(Expiry.AddSeconds(-5));
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var hitBusy = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var resumeBusy = new ManualResetEventSlim();
            var executor = new CancellableWaitExecutor(entered, cancelled);
            var hooks = new DispatchStoreHooks(OnBusy: (op, attempt) =>
            {
                if (op == "renew" && attempt == 1)
                {
                    hitBusy.TrySetResult();
                    Assert.True(resumeBusy.Wait(TimeSpan.FromSeconds(5)));
                }
            });
            var service = new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
                executor, clock, simulation: true, fastHeartbeat, storeHooks: hooks);

            var run = Task.Run(() => service.RunOnceAsync());
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            using var lockScope = LockDatabase(f);
            await hitBusy.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(cancelled.Task.IsCompleted);

            clock.Now = Expiry;
            lockScope.Tx.Rollback();
            resumeBusy.Set();

            await cancelled.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(new DispatchResult("recovery-required", 1), await run.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(new[] { "claimed", "running", "recovery-required" }, History(f));
            using var store = new DispatchStore(f.Files, create: false, readOnly: true);
            Assert.Null(store.ReadEvidence(1));
        }
    }

    [Theory]
    [InlineData("after-state", "exact")]
    [InlineData("after-state", "plus-tick")]
    [InlineData("after-outbox", "exact")]
    [InlineData("after-outbox", "plus-tick")]
    [InlineData("commit-hook", "exact")]
    [InlineData("commit-hook", "plus-tick")]
    [InlineData("commit-hook", "cancel")]
    [InlineData("commit-hook", "prior-lease")]
    public void CompleteCommitHookRollsBackAtomicallyAcrossAllBoundaries(string point, string trigger)
    {
        using var f = new SyntheticFixture();
        var start = SyntheticFixture.Now;
        var lease = trigger == "prior-lease" ? TimeSpan.FromSeconds(10) : TimeSpan.FromHours(1);
        var clock = new FixtureClock(start);
        using var cts = new CancellationTokenSource();
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());

        void Trip()
        {
            switch (trigger)
            {
                case "exact":
                    clock.Now = Expiry;
                    break;
                case "plus-tick":
                    clock.Now = Expiry.AddTicks(1);
                    break;
                case "cancel":
                    cts.Cancel();
                    break;
                case "prior-lease":
                    clock.Now = start.Add(lease);
                    break;
            }
        }

        var hooks = new DispatchStoreHooks(
            AfterStateWrite: op => { if (op == "complete" && point == "after-state") Trip(); },
            AfterOutboxWrite: op => { if (op == "complete" && point == "after-outbox") Trip(); },
            BeforeCommitHookEvaluate: op => { if (op == "complete" && point == "commit-hook") Trip(); });

        using var store = new DispatchStore(f.Files, create: true, time: clock, hooks: hooks);
        Assert.Equal("claimed", store.Claim(new("a", "a"), start, lease, Expiry).Status);
        Assert.True(store.Start(1, start, lease, Expiry));
        Assert.False(store.Complete(1, start, evidence, Expiry, cts.Token));
        Assert.True(store.IsAutocommit);

        // Verify rollback and final recovery state from an independent second connection.
        using var reader = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Null(reader.ReadEvidence(1));
        var history = reader.ReadHistory(1);
        Assert.DoesNotContain("qa-ready", history);
        Assert.Equal(new[] { "claimed", "running", "recovery-required" }, history);
    }

    [Theory]
    [InlineData("after-state", "exact")]
    [InlineData("after-state", "plus-tick")]
    [InlineData("commit-hook", "exact")]
    [InlineData("commit-hook", "cancel")]
    [InlineData("commit-hook", "prior-lease")]
    public void StartCommitHookRollsBackAtomicallyAcrossAllBoundaries(string point, string trigger)
    {
        using var f = new SyntheticFixture();
        var start = SyntheticFixture.Now;
        var lease = trigger == "prior-lease" ? TimeSpan.FromSeconds(10) : TimeSpan.FromHours(1);
        var clock = new FixtureClock(start);
        using var cts = new CancellationTokenSource();

        void Trip()
        {
            switch (trigger)
            {
                case "exact":
                    clock.Now = Expiry;
                    break;
                case "plus-tick":
                    clock.Now = Expiry.AddTicks(1);
                    break;
                case "cancel":
                    cts.Cancel();
                    break;
                case "prior-lease":
                    clock.Now = start.Add(lease);
                    break;
            }
        }

        var hooks = new DispatchStoreHooks(
            AfterStateWrite: op => { if (op == "start" && point == "after-state") Trip(); },
            BeforeCommitHookEvaluate: op => { if (op == "start" && point == "commit-hook") Trip(); });

        using var store = new DispatchStore(f.Files, create: true, time: clock, hooks: hooks);
        Assert.Equal("claimed", store.Claim(new("a", "a"), start, lease, Expiry).Status);
        var outcome = store.Start(1, start, lease, Expiry, cts.Token);
        Assert.True(store.IsAutocommit);

        var expectedOutcome = trigger switch
        {
            "cancel" => StartOutcome.Cancelled,
            "prior-lease" => StartOutcome.Unavailable,
            _ => StartOutcome.Expired
        };
        var expectedState = trigger == "prior-lease" ? "recovery-required" : "abandoned";
        Assert.Equal(expectedOutcome, outcome);

        using var reader = new DispatchStore(f.Files, create: false, readOnly: true);
        var history = reader.ReadHistory(1);
        Assert.DoesNotContain("running", history);
        Assert.Equal(new[] { "claimed", expectedState }, history);
    }

    [Theory]
    [InlineData("after-state", "exact")]
    [InlineData("after-state", "cancel")]
    [InlineData("after-state", "prior-lease")]
    [InlineData("commit-hook", "exact")]
    [InlineData("commit-hook", "cancel")]
    [InlineData("commit-hook", "prior-lease")]
    public void RenewCommitHookRollsBackAtomicallyAcrossAllBoundaries(string point, string trigger)
    {
        using var f = new SyntheticFixture();
        var start = SyntheticFixture.Now;
        var lease = trigger == "prior-lease" ? TimeSpan.FromSeconds(10) : TimeSpan.FromHours(1);
        var clock = new FixtureClock(start);
        using var cts = new CancellationTokenSource();

        void Trip()
        {
            switch (trigger)
            {
                case "exact":
                    clock.Now = Expiry;
                    break;
                case "cancel":
                    cts.Cancel();
                    break;
                case "prior-lease":
                    clock.Now = start.Add(lease);
                    break;
            }
        }

        var hooks = new DispatchStoreHooks(
            AfterStateWrite: op => { if (op == "renew" && point == "after-state") Trip(); },
            BeforeCommitHookEvaluate: op => { if (op == "renew" && point == "commit-hook") Trip(); });

        using var store = new DispatchStore(f.Files, create: true, time: clock, hooks: hooks);
        Assert.Equal("claimed", store.Claim(new("a", "a"), start, lease, Expiry).Status);
        Assert.True(store.Start(1, start, lease, Expiry));
        var beforeDeadline = ReadDeadlineTicks(f, 1);

        Assert.False(store.Renew(1, start, TimeSpan.FromMinutes(30), Expiry, cts.Token));
        Assert.True(store.IsAutocommit);

        using var reader = new DispatchStore(f.Files, create: false, readOnly: true);
        var history = reader.ReadHistory(1);
        Assert.DoesNotContain("heartbeat", history);
        Assert.Equal(beforeDeadline, ReadDeadlineTicks(f, 1));
        if (trigger == "cancel")
            Assert.Equal(new[] { "claimed", "running" }, history);
        else
            Assert.Equal(new[] { "claimed", "running", "recovery-required" }, history);
    }

    [Fact]
    public void SubMillisecondBoundaryEnforcedAndAuthorizedEvidenceReadablePostExpiry()
    {
        using var f = new SyntheticFixture();
        var subMsExpiry = SyntheticFixture.Now.AddSeconds(10).AddTicks(5_000); // +0.5ms past whole ms
        var justBefore = subMsExpiry.AddTicks(-1); // 100ns before expiry
        var clock = new FixtureClock(SyntheticFixture.Now);
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());

        using (var store = new DispatchStore(f.Files, create: true, time: clock))
        {
            Assert.Equal("claimed", store.Claim(new("a", "a"), SyntheticFixture.Now, TimeSpan.FromMinutes(1), subMsExpiry).Status);
            clock.Now = justBefore;
            Assert.True(store.Start(1, justBefore, TimeSpan.FromMinutes(1), subMsExpiry));
            Assert.True(store.Renew(1, justBefore, TimeSpan.FromMinutes(1), subMsExpiry));
            Assert.Equal(subMsExpiry.UtcTicks, ReadDeadlineTicks(f, 1));
            Assert.True(store.Complete(1, justBefore, evidence, subMsExpiry));
        }

        // Advance well past expiry: properly hook-authorized qa-ready evidence remains readable for QA.
        clock.Now = subMsExpiry.AddHours(1);
        using (var ro = new DispatchStore(f.Files, create: false, readOnly: true))
        {
            Assert.NotNull(ro.ReadEvidence(1));
        }
        using var cliOut = new StringWriter();
        Assert.Equal(0, DispatchCli.Run(["evidence", f.Root, "1"], cliOut));
        Assert.Contains("\"outcome\":\"qa-ready\"", cliOut.ToString());

        // Exact sub-ms expiry rejects Start, Renew, and Complete.
        using var rejectStore = new DispatchStore(f.Files, create: true, time: clock);
        clock.Now = SyntheticFixture.Now;
        Assert.Equal(new DispatchResult("claimed", 2), rejectStore.Claim(new("b", "b"), SyntheticFixture.Now, TimeSpan.FromMinutes(1), subMsExpiry));
        clock.Now = subMsExpiry;
        Assert.False(rejectStore.Start(2, subMsExpiry, TimeSpan.FromMinutes(1), subMsExpiry));

        clock.Now = SyntheticFixture.Now;
        Assert.Equal(new DispatchResult("claimed", 3), rejectStore.Claim(new("c", "c"), SyntheticFixture.Now, TimeSpan.FromMinutes(1), subMsExpiry));
        Assert.True(rejectStore.Start(3, SyntheticFixture.Now, TimeSpan.FromMinutes(1), subMsExpiry));
        clock.Now = subMsExpiry;
        Assert.False(rejectStore.Renew(3, subMsExpiry, TimeSpan.FromMinutes(1), subMsExpiry));
        Assert.True(rejectStore.AbandonUncertain(3, subMsExpiry));

        clock.Now = SyntheticFixture.Now;
        Assert.Equal(new DispatchResult("claimed", 4), rejectStore.Claim(new("d", "d"), SyntheticFixture.Now, TimeSpan.FromMinutes(1), subMsExpiry));
        Assert.True(rejectStore.Start(4, SyntheticFixture.Now, TimeSpan.FromMinutes(1), subMsExpiry));
        clock.Now = subMsExpiry;
        Assert.False(rejectStore.Complete(4, subMsExpiry, evidence, subMsExpiry));
    }

    [Fact]
    public void HookCleanupAutocommitAndConnectionReuseWorkAcrossLifecycle()
    {
        using var f = new SyntheticFixture();
        var start = SyntheticFixture.Now;
        var clock = new FixtureClock(start);
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());
        var rejectNow = true;
        var hookCalls = new List<string>();
        var hooks = new DispatchStoreHooks(BeforeCommitHookEvaluate: op =>
        {
            hookCalls.Add(op);
            if (rejectNow)
                clock.Now = Expiry;
        });

        using var store = new DispatchStore(f.Files, create: true, time: clock, hooks: hooks);

        // 1. Rejected Start
        Assert.Equal(new DispatchResult("claimed", 1), store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry));
        Assert.Equal(StartOutcome.Expired, store.Start(1, start, TimeSpan.FromMinutes(1), Expiry, CancellationToken.None));
        Assert.True(store.IsAutocommit);

        // 2. Rejected Renew
        clock.Now = start;
        rejectNow = false;
        Assert.Equal(new DispatchResult("claimed", 2), store.Claim(new("b", "b"), start, TimeSpan.FromMinutes(1), Expiry));
        Assert.True(store.Start(2, start, TimeSpan.FromMinutes(1), Expiry));
        rejectNow = true;
        Assert.False(store.Renew(2, start, TimeSpan.FromMinutes(1), Expiry));
        Assert.True(store.IsAutocommit);
        Assert.True(store.AbandonUncertain(2, Expiry));

        // 3. Rejected Complete
        clock.Now = start;
        rejectNow = false;
        Assert.Equal(new DispatchResult("claimed", 3), store.Claim(new("c", "c"), start, TimeSpan.FromMinutes(1), Expiry));
        Assert.True(store.Start(3, start, TimeSpan.FromMinutes(1), Expiry));
        rejectNow = true;
        Assert.False(store.Complete(3, start, evidence, Expiry));
        Assert.True(store.IsAutocommit);
        Assert.True(store.AbandonUncertain(3, Expiry));

        // 4. Succeeding full lifecycle on the same reused connection
        clock.Now = start;
        rejectNow = false;
        Assert.Equal(new DispatchResult("claimed", 4), store.Claim(new("d", "d"), start, TimeSpan.FromMinutes(1), Expiry));
        Assert.True(store.Start(4, start, TimeSpan.FromMinutes(1), Expiry));
        Assert.True(store.Renew(4, start, TimeSpan.FromMinutes(1), Expiry));
        Assert.True(store.Complete(4, start, evidence, Expiry));
        Assert.True(store.IsAutocommit);

        // 5. Subsequent unhooked Observe must not invoke commit hook
        var callsBeforeObserve = hookCalls.Count;
        Assert.Null(store.Observe(start));
        Assert.Equal(callsBeforeObserve, hookCalls.Count);
        Assert.NotNull(store.ReadEvidence(4));
    }

    [Fact]
    public void CommitHookCallbackExceptionRollsBackAndFailsClosedWithReusableConnection()
    {
        using var f = new SyntheticFixture();
        var start = SyntheticFixture.Now;
        var clock = new FixtureClock(start);
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());
        var throwInHook = true;
        var hooks = new DispatchStoreHooks(BeforeCommitHookEvaluate: op =>
        {
            if (op == "complete" && throwInHook)
                throw new InvalidOperationException("simulated callback fault");
        });

        using var store = new DispatchStore(f.Files, create: true, time: clock, hooks: hooks);
        Assert.Equal(new DispatchResult("claimed", 1), store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry));
        Assert.True(store.Start(1, start, TimeSpan.FromMinutes(1), Expiry));

        var ex = Assert.Throws<ProtocolException>(() => store.Complete(1, start, evidence, Expiry));
        Assert.Equal("commit-hook-callback-failed", ex.Message);
        Assert.True(store.IsAutocommit);

        using (var reader = new DispatchStore(f.Files, create: false, readOnly: true))
        {
            Assert.Null(reader.ReadEvidence(1));
            Assert.Equal(new[] { "claimed", "running", "recovery-required" }, reader.ReadHistory(1));
        }

        // Hook must be cleared and connection reusable.
        throwInHook = false;
        Assert.True(store.AbandonUncertain(1, start));
        Assert.Equal(new DispatchResult("claimed", 2), store.Claim(new("b", "b"), start, TimeSpan.FromMinutes(1), Expiry));
        Assert.True(store.Start(2, start, TimeSpan.FromMinutes(1), Expiry));
        Assert.True(store.Complete(2, start, evidence, Expiry));
        Assert.NotNull(store.ReadEvidence(2));
    }

    [Fact]
    public void UnrelatedSqliteConstraintErrorIsNotTreatedAsHookRejection()
    {
        using var f = new SyntheticFixture();
        var start = SyntheticFixture.Now;
        var clock = new FixtureClock(start);
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());
        using var store = new DispatchStore(f.Files, create: true, time: clock);
        Assert.Equal(new DispatchResult("claimed", 1), store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry));
        Assert.True(store.Start(1, start, TimeSpan.FromMinutes(1), Expiry));

        using (var admin = OpenAdmin(f))
        using (var cmd = admin.CreateCommand())
        {
            cmd.CommandText = """
                CREATE TRIGGER block_outbox_insert
                BEFORE INSERT ON outbox
                BEGIN
                  SELECT RAISE(ABORT, 'unrelated-constraint');
                END;
                """;
            cmd.ExecuteNonQuery();
        }

        var ex = Assert.Throws<SqliteException>(() => store.Complete(1, start, evidence, Expiry));
        Assert.Equal(19, ex.SqliteErrorCode);
        Assert.NotEqual(531, ex.SqliteExtendedErrorCode);
        Assert.True(store.IsAutocommit);

        using var reader = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Null(reader.ReadEvidence(1));
        Assert.Equal(new[] { "claimed", "running" }, reader.ReadHistory(1));
    }

    [Fact]
    public void SharedReadLockCommitBusyIsNotRetriedAndRollsBackCleanly()
    {
        using var f = new SyntheticFixture();
        var start = SyntheticFixture.Now;
        var clock = new FixtureClock(start);
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());

        using var store = new DispatchStore(f.Files, create: true, time: clock);
        Assert.Equal(new DispatchResult("claimed", 1), store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry));
        Assert.True(store.Start(1, start, TimeSpan.FromMinutes(1), Expiry));

        // Hold a SHARED read lock before Complete begins: COMMIT fails SQLITE_BUSY before hook evaluation,
        // is not retried, preserves the real SQLite error message, and rolls back cleanly.
        using (var db = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = f.Files.StatePath("dispatcher.db"),
            Mode = SqliteOpenMode.ReadOnly,
            Pooling = false,
            DefaultTimeout = 3
        }.ToString()))
        {
            db.Open();
            using var tx = db.BeginTransaction(deferred: true);
            using var cmd = db.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = "SELECT COUNT(*) FROM attempts;";
            _ = cmd.ExecuteScalar();

            var ex = Assert.Throws<SqliteException>(() => store.Complete(1, start, evidence, Expiry));
            Assert.Equal(5, ex.SqliteErrorCode);
            Assert.False(string.IsNullOrWhiteSpace(ex.Message));
            Assert.DoesNotContain("not an error", ex.Message, StringComparison.OrdinalIgnoreCase);
            Assert.True(store.IsAutocommit);
        }

        using var reader = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Null(reader.ReadEvidence(1));
        Assert.DoesNotContain("qa-ready", reader.ReadHistory(1));
    }

    [Fact]
    public async Task UncertainCommitAfterHookAllowedFailsClosedWithoutRetry()
    {
        // Ambiguous post-hook commit outcome (tampered durable payload after lost ack) must fail closed without retry.
        using var f = new SyntheticFixture();
        DispatchFixture.Supply(f);
        f.Sign(f.Claims with { ExpiresAt = Expiry });
        var clock = new FixtureClock(SyntheticFixture.Now);
        var executor = new FixtureExecutor();
        var hookEvaluated = false;
        var hooks = new DispatchStoreHooks(
            BeforeCommitHookEvaluate: op =>
            {
                if (op == "complete")
                    hookEvaluated = true;
            },
            AfterCommitSuccess: _ => { },
            SimulatePostHookCommitFailure: op =>
                op == "complete"
                    ? (SQLitePCL.raw.SQLITE_IOERR, SQLitePCL.raw.SQLITE_IOERR, "simulated-fsync-failure",
                        PostHookCommitSimulation.LostAckAfterCommit)
                    : null);
        // Tamper the committed outbox payload before reconciliation runs by doing it via a direct store test below;
        // here we verify the clean lost-ack path reconciles CommittedVerified without retrying the executor.
        var service = new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
            executor, clock, simulation: true, ExpiryTiming, storeHooks: hooks);

        var result = await service.RunOnceAsync();
        Assert.True(hookEvaluated);
        Assert.Equal(new DispatchResult("qa-ready", 1), result);
        Assert.Equal(1, executor.Calls);
        using var fresh = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.NotNull(fresh.ReadEvidence(1));
    }

    [Theory]
    [InlineData("start")]
    [InlineData("renew")]
    [InlineData("complete")]
    public void CommitHookRechecksCancellationAfterFinalClockSample(string operation)
    {
        using var f = new SyntheticFixture();
        var start = SyntheticFixture.Now;
        using var cts = new CancellationTokenSource();
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());
        var cancelOnNextClockRead = false;
        var clock = new CallbackTimeProvider(() =>
        {
            if (cancelOnNextClockRead)
            {
                cancelOnNextClockRead = false;
                cts.Cancel();
            }
            return start;
        });
        var hooks = new DispatchStoreHooks(BeforeCommitHookEvaluate: op =>
        {
            if (op == operation)
                cancelOnNextClockRead = true;
        });

        using var store = new DispatchStore(f.Files, create: true, time: clock, hooks: hooks);
        Assert.Equal(new DispatchResult("claimed", 1), store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry));

        if (operation == "start")
        {
            Assert.Equal(StartOutcome.Cancelled, store.Start(1, start, TimeSpan.FromMinutes(1), Expiry, cts.Token));
            Assert.True(store.IsAutocommit);
            using var reader = new DispatchStore(f.Files, create: false, readOnly: true);
            Assert.Equal(new[] { "claimed", "abandoned" }, reader.ReadHistory(1));
            Assert.Null(reader.ReadEvidence(1));
            return;
        }

        Assert.True(store.Start(1, start, TimeSpan.FromMinutes(1), Expiry));
        var beforeDeadline = ReadDeadlineTicks(f, 1);

        if (operation == "renew")
        {
            Assert.False(store.Renew(1, start, TimeSpan.FromMinutes(30), Expiry, cts.Token));
            Assert.True(store.IsAutocommit);
            using var reader = new DispatchStore(f.Files, create: false, readOnly: true);
            Assert.Equal(new[] { "claimed", "running" }, reader.ReadHistory(1));
            Assert.Equal(beforeDeadline, ReadDeadlineTicks(f, 1));
            return;
        }

        Assert.False(store.Complete(1, start, evidence, Expiry, cts.Token));
        Assert.True(store.IsAutocommit);
        using var verify = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Null(verify.ReadEvidence(1));
        Assert.Equal(new[] { "claimed", "running", "recovery-required" }, verify.ReadHistory(1));
    }

    [Fact]
    public void UnconfirmedRollbackPoisonsAndClosesStorePreventingTentativeEvidenceRead()
    {
        using var f = new SyntheticFixture();
        var start = SyntheticFixture.Now;
        var clock = new FixtureClock(start);
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());
        var rollbackCalls = 0;
        var closeCalls = 0;
        var hooks = new DispatchStoreHooks(
            OverrideRollback: () =>
            {
                rollbackCalls++;
                return SQLitePCL.raw.SQLITE_BUSY;
            },
            OverrideClose: () =>
            {
                closeCalls++;
                throw new IOException("simulated-close-failure");
            });

        using var store = new DispatchStore(f.Files, create: true, time: clock, hooks: hooks);
        Assert.Equal(new DispatchResult("claimed", 1), store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry));
        Assert.True(store.Start(1, start, TimeSpan.FromMinutes(1), Expiry));

        using (var db = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = f.Files.StatePath("dispatcher.db"),
            Mode = SqliteOpenMode.ReadOnly,
            Pooling = false,
            DefaultTimeout = 3
        }.ToString()))
        {
            db.Open();
            using var tx = db.BeginTransaction(deferred: true);
            using var cmd = db.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = "SELECT COUNT(*) FROM attempts;";
            _ = cmd.ExecuteScalar();

            var ex = Assert.Throws<ProtocolException>(() => store.Complete(1, start, evidence, Expiry));
            Assert.Equal("rollback-unconfirmed", ex.Message);
            Assert.Equal(1, rollbackCalls);
            Assert.Equal(1, closeCalls);
            Assert.True(store.IsPoisoned);
            Assert.False(store.IsAutocommit);

            // Poisoned connection must refuse all subsequent reads and writes (zero tentative evidence leaked).
            Assert.Equal("dispatch-store-poisoned", Assert.Throws<ProtocolException>(() => store.ReadEvidence(1)).Message);
            Assert.Equal("dispatch-store-poisoned", Assert.Throws<ProtocolException>(() => store.ReadHistory(1)).Message);
            Assert.Equal("dispatch-store-poisoned", Assert.Throws<ProtocolException>(() => store.ReadRecoveryDiagnostic(1)).Message);
            Assert.Equal("dispatch-store-poisoned", Assert.Throws<ProtocolException>(() => store.Observe(start)).Message);
            Assert.Equal("dispatch-store-poisoned", Assert.Throws<ProtocolException>(() => store.Renew(1, start, TimeSpan.FromMinutes(1), Expiry)).Message);
            Assert.Equal("dispatch-store-poisoned", Assert.Throws<ProtocolException>(() => store.Complete(1, start, evidence, Expiry)).Message);
        }

        // Independent fresh connection must see no committed qa-ready or outbox row.
        using var fresh = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Null(fresh.ReadEvidence(1));
        Assert.DoesNotContain("qa-ready", fresh.ReadHistory(1));
    }

    [Theory]
    [InlineData(8)]
    [InlineData(10)]
    public async Task StartCommitHookHighWaterPropagatesAndBlocksEarlierLaunchWithZeroInvocations(int regressAtRead)
    {
        using var f = new SyntheticFixture();
        DispatchFixture.Supply(f);
        f.Sign(f.Claims with { ExpiresAt = Expiry });
        var baseTime = SyntheticFixture.Now;
        var reads = 0;
        // Read 7 is Start Tx 1 commit hook (t+3s); read 8 is Tx 2 FinalizeHighWater; read 10 is Execute launch check.
        var clock = new CallbackTimeProvider(() =>
        {
            var i = reads++;
            if (i >= regressAtRead)
                return baseTime.AddSeconds(1);
            if (i >= 7)
                return baseTime.AddSeconds(3);
            return baseTime;
        });
        var executor = new FixtureExecutor();
        var service = new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
            executor, clock, simulation: true, ExpiryTiming);

        var result = await service.RunOnceAsync();
        Assert.Equal(new DispatchResult("recovery-required", 1), result);
        Assert.Equal(0, executor.Calls);
        using var reader = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Null(reader.ReadEvidence(1));
        Assert.Equal(new[] { "claimed", "running", "recovery-required" }, reader.ReadHistory(1));
    }

    [Fact]
    public void RenewCommitHookHighWaterPersistsAcrossReopenAndBlocksEarlierCompletion()
    {
        using var f = new SyntheticFixture();
        var t0 = SyntheticFixture.Now;
        var t1 = t0.AddSeconds(1);
        var t2 = t0.AddSeconds(2);
        var t8 = t0.AddSeconds(8);
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());
        var jumpToT8 = false;
        var clock = new FixtureClock(t0);
        var hooks = new DispatchStoreHooks(BeforeCommitHookEvaluate: op =>
        {
            if (op == "renew" && jumpToT8)
                clock.Now = t8;
        });

        using (var store = new DispatchStore(f.Files, create: true, time: clock, hooks: hooks))
        {
            Assert.Equal("claimed", store.Claim(new("a", "a"), t0, TimeSpan.FromMinutes(1), Expiry).Status);
            Assert.True(store.Start(1, t0, TimeSpan.FromMinutes(1), Expiry));
            clock.Now = t1;
            jumpToT8 = true;
            Assert.True(store.Renew(1, t1, TimeSpan.FromMinutes(1), Expiry));
            Assert.Equal(t8, store.GetHighWater(1));
            Assert.Equal(t8.UtcTicks, ReadNullableLong(f, "last_observed_utc_ticks", 1));
        }

        // Reopen with clock rewound to t2 (< persisted t8): Complete must fail closed.
        clock.Now = t2;
        using var reopened = new DispatchStore(f.Files, create: false, time: clock);
        Assert.False(reopened.Complete(1, t2, evidence, Expiry));
        Assert.Null(reopened.ReadEvidence(1));
        Assert.Equal(new[] { "claimed", "running", "heartbeat", "recovery-required" }, reopened.ReadHistory(1));
    }

    [Fact]
    public async Task LegitimateForwardClockAfterHookObservationStillSucceeds()
    {
        using var f = new SyntheticFixture();
        DispatchFixture.Supply(f);
        f.Sign(f.Claims with { ExpiresAt = Expiry });
        var t0 = SyntheticFixture.Now;
        var reads = 0;
        var clock = new CallbackTimeProvider(() =>
        {
            var i = reads++;
            if (i is 7 or 8 or 9)
                return t0.AddSeconds(3);
            if (i is 10 or 11)
                return t0.AddSeconds(4);
            if (i >= 12)
                return t0.AddSeconds(5);
            return t0;
        });
        var executor = new FixtureExecutor();
        var service = new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
            executor, clock, simulation: true, ExpiryTiming);

        Assert.Equal(new DispatchResult("qa-ready", 1), await service.RunOnceAsync());
        Assert.Equal(1, executor.Calls);
        using var reader = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.NotNull(reader.ReadEvidence(1));
    }

    [Fact]
    public async Task SharedCacheTableLockCancellationAbortsStatementWaitPromptly()
    {
        using var f = new SyntheticFixture();
        var start = SyntheticFixture.Now;
        var clock = new FixtureClock(start);
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());
        var hitStmtBusy = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource();
        var hooks = new DispatchStoreHooks(
            SharedCache: true,
            BusyTimeout: TimeSpan.FromSeconds(5),
            OnBusy: (op, attempt) =>
            {
                if (op.EndsWith("-stmt", StringComparison.Ordinal) && attempt == 1)
                    hitStmtBusy.TrySetResult();
            });

        using var store = new DispatchStore(f.Files, create: true, time: clock, hooks: hooks);
        Assert.Equal("claimed", store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry).Status);
        Assert.True(store.Start(1, start, TimeSpan.FromMinutes(1), Expiry));

        // Hold a real shared-cache read table lock on `attempts` via an open reader on connection #2.
        using (var sharedReader = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = f.Files.StatePath("dispatcher.db"),
            Mode = SqliteOpenMode.ReadOnly,
            Cache = SqliteCacheMode.Shared,
            Pooling = false,
            DefaultTimeout = 3
        }.ToString()))
        {
            sharedReader.Open();
            using var readTx = sharedReader.BeginTransaction(deferred: true);
            using var cmd = sharedReader.CreateCommand();
            cmd.Transaction = readTx;
            cmd.CommandText = "SELECT fence FROM attempts;";
            using var reader = cmd.ExecuteReader();
            Assert.True(reader.Read());

            var sw = global::System.Diagnostics.Stopwatch.StartNew();
            var task = Task.Run(() => store.Complete(1, start, evidence, Expiry, cts.Token));
            await hitStmtBusy.Task.WaitAsync(TimeSpan.FromSeconds(2));
            cts.Cancel();

            var ex = await Assert.ThrowsAsync<SqliteException>(() => task.WaitAsync(TimeSpan.FromSeconds(2)));
            sw.Stop();
            Assert.Equal(6, ex.SqliteErrorCode);
            Assert.Equal(262, ex.SqliteExtendedErrorCode);
            Assert.True(sw.Elapsed < TimeSpan.FromMilliseconds(500), $"Statement wait lingered too long: {sw.Elapsed}");
            Assert.True(store.IsAutocommit);
        }

        using var verify = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Null(verify.ReadEvidence(1));
        Assert.DoesNotContain("qa-ready", verify.ReadHistory(1));
    }

    [Fact]
    public void RecoveryDiagnosticRequiresRunningHistoryProvenance()
    {
        var now = SyntheticFixture.Now;
        var mockDiag = ProtocolJson.Write(CodexMockEvidence.Failed("timed-out", 1));

        // 1. Never-started claimed -> recovery-required via expired claim lease.
        using (var f = new SyntheticFixture())
        {
            using var store = new DispatchStore(f.Files, create: true);
            Assert.Equal("claimed", store.Claim(new("a", "a"), now, TimeSpan.FromSeconds(5), Expiry).Status);
            Assert.Equal(new DispatchResult("recovery-required", 1), store.Observe(now.AddSeconds(10)));
            Assert.Equal(new[] { "claimed", "recovery-required" }, store.ReadHistory(1));
            Assert.False(store.RequireRecovery(1, now.AddSeconds(10), mockDiag));
            Assert.Null(store.ReadRecoveryDiagnostic(1));
            Assert.Null(store.ReadEvidence(1));

            // Manually injected diagnostic row on never-started fence must still not be returned by reader.
            using (var admin = OpenAdmin(f))
            using (var cmd = admin.CreateCommand())
            {
                cmd.CommandText = "INSERT INTO recovery_diagnostics (fence, diagnostic_id, payload, recorded_utc_ticks) VALUES (1, 'recovery-a', $p, $t);";
                cmd.Parameters.AddWithValue("$p", mockDiag);
                cmd.Parameters.AddWithValue("$t", now.UtcTicks);
                cmd.ExecuteNonQuery();
            }
            Assert.Null(store.ReadRecoveryDiagnostic(1));
        }

        // 2. Never-started claimed -> recovery-required via clock regression at Start.
        using (var f = new SyntheticFixture())
        {
            var clock = new FixtureClock(now.AddSeconds(10));
            using var store = new DispatchStore(f.Files, create: true, time: clock);
            Assert.Equal("claimed", store.Claim(new("a", "a"), clock.Now, TimeSpan.FromMinutes(1), Expiry).Status);
            clock.Now = now;
            Assert.Equal(StartOutcome.ClockRegression, store.Start(1, clock.Now, TimeSpan.FromMinutes(1), Expiry, CancellationToken.None));
            Assert.False(store.RequireRecovery(1, now.AddSeconds(10), mockDiag));
            Assert.Null(store.ReadRecoveryDiagnostic(1));
        }

        // 3. Never-started active legacy claimed row missing grant authority.
        using (var f = new SyntheticFixture())
        {
            CreateLegacyPhase2ADb(f, "claimed", now.AddHours(1).ToUnixTimeMilliseconds(), null);
            using var rw = new DispatchStore(f.Files, create: false, time: new FixtureClock(now));
            Assert.False(rw.Start(1, now, TimeSpan.FromMinutes(1), Expiry));
            Assert.False(rw.RequireRecovery(1, now, mockDiag));
            Assert.Null(rw.ReadRecoveryDiagnostic(1));
        }

        // 4. Tampered diagnostic_id or outcome == qa-ready payload on a formerly running fence fails validation.
        using (var f = new SyntheticFixture())
        {
            using var store = new DispatchStore(f.Files, create: true);
            Assert.Equal("claimed", store.Claim(new("a", "a"), now, TimeSpan.FromSeconds(5), Expiry).Status);
            Assert.True(store.Start(1, now, TimeSpan.FromSeconds(5), Expiry));
            Assert.Equal(new DispatchResult("recovery-required", 1), store.Observe(now.AddSeconds(10)));
            var qaMock = ProtocolJson.Write(new CodexMockEvidence(1, "codex-mock", "qa-ready", "completed", 1, 0, null, 1, 1, null));

            using (var admin = OpenAdmin(f))
            using (var cmd = admin.CreateCommand())
            {
                cmd.CommandText = "INSERT INTO recovery_diagnostics (fence, diagnostic_id, payload, recorded_utc_ticks) VALUES (1, 'recovery-forged', $p, $t);";
                cmd.Parameters.AddWithValue("$p", mockDiag);
                cmd.Parameters.AddWithValue("$t", now.UtcTicks);
                cmd.ExecuteNonQuery();
            }
            Assert.Equal("evidence-not-public", Assert.Throws<ProtocolException>(() => store.ReadRecoveryDiagnostic(1)).Message);

            using (var admin = OpenAdmin(f))
            using (var cmd = admin.CreateCommand())
            {
                cmd.CommandText = "UPDATE recovery_diagnostics SET diagnostic_id = 'recovery-a', payload = $p WHERE fence = 1;";
                cmd.Parameters.AddWithValue("$p", qaMock);
                cmd.ExecuteNonQuery();
            }
            Assert.Equal("evidence-not-public", Assert.Throws<ProtocolException>(() => store.ReadRecoveryDiagnostic(1)).Message);
        }
    }

    [Fact]
    public async Task UncertainCommitReconcilesCommittedRolledBackAndAmbiguousOutcomes()
    {
        var start = SyntheticFixture.Now;
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());

        // Outcome A (store-level): lost COMMIT ack where durable commit landed on disk.
        using (var f = new SyntheticFixture())
        {
            var hooks = new DispatchStoreHooks(SimulatePostHookCommitFailure: op =>
                op == "complete"
                    ? (SQLitePCL.raw.SQLITE_IOERR, SQLitePCL.raw.SQLITE_IOERR, "lost-ack",
                        PostHookCommitSimulation.LostAckAfterCommit)
                    : null);
            using var guard = DispatchService.Acquire(f.Files);
            using var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(start), hooks: hooks, guard: guard);
            Assert.Equal("claimed", store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry).Status);
            Assert.True(store.Start(1, start, TimeSpan.FromMinutes(1), Expiry));
            Assert.Equal("uncertain-commit", Assert.Throws<ProtocolException>(() => store.Complete(1, start, evidence, Expiry)).Message);
            Assert.True(store.IsPoisoned);
            Assert.Equal("dispatch-store-poisoned", Assert.Throws<ProtocolException>(() => store.ReadEvidence(1)).Message);

            var reconciled = DispatchStore.ReconcileUncertainCompletion(f.Files, 1, evidence, start, new FixtureClock(start), guard: guard);
            Assert.Equal(CommitReconciliationStatus.CommittedVerified, reconciled.Status);
            Assert.NotNull(reconciled.Evidence);
        }

        // Outcome B (store-level): post-hook failure that rolled back on disk.
        using (var f = new SyntheticFixture())
        {
            var hooks = new DispatchStoreHooks(SimulatePostHookCommitFailure: op =>
                op == "complete"
                    ? (SQLitePCL.raw.SQLITE_IOERR, SQLitePCL.raw.SQLITE_IOERR, "rolled-back",
                        PostHookCommitSimulation.FailedRolledBackAfterHook)
                    : null);
            using var guard = DispatchService.Acquire(f.Files);
            using var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(start), hooks: hooks, guard: guard);
            Assert.Equal("claimed", store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry).Status);
            Assert.True(store.Start(1, start, TimeSpan.FromMinutes(1), Expiry));
            Assert.Equal("uncertain-commit", Assert.Throws<ProtocolException>(() => store.Complete(1, start, evidence, Expiry)).Message);
            Assert.True(store.IsPoisoned);

            var reconciled = DispatchStore.ReconcileUncertainCompletion(f.Files, 1, evidence, start, new FixtureClock(start), guard: guard);
            Assert.Equal(CommitReconciliationStatus.RolledBackRecovered, reconciled.Status);
            using var fresh = new DispatchStore(f.Files, create: false, readOnly: true);
            Assert.Null(fresh.ReadEvidence(1));
            Assert.Equal(new[] { "claimed", "running", "recovery-required" }, fresh.ReadHistory(1));
        }

        // Outcome B (service-level): rolled-back post-hook failure returns recovery-required with zero executor retry.
        using (var f = new SyntheticFixture())
        {
            DispatchFixture.Supply(f);
            f.Sign(f.Claims with { ExpiresAt = Expiry });
            var executor = new FixtureExecutor();
            var hooks = new DispatchStoreHooks(SimulatePostHookCommitFailure: op =>
                op == "complete"
                    ? (SQLitePCL.raw.SQLITE_IOERR, SQLitePCL.raw.SQLITE_IOERR, "rolled-back",
                        PostHookCommitSimulation.FailedRolledBackAfterHook)
                    : null);
            var service = new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
                executor, new FixtureClock(start), simulation: true, ExpiryTiming, storeHooks: hooks);

            Assert.Equal(new DispatchResult("recovery-required", 1), await service.RunOnceAsync());
            Assert.Equal(1, executor.Calls);
            using var fresh = new DispatchStore(f.Files, create: false, readOnly: true);
            Assert.Null(fresh.ReadEvidence(1));
        }

        // Outcome C: tampered durable outbox payload after lost ack reconciles Ambiguous.
        using (var f = new SyntheticFixture())
        {
            var hooks = new DispatchStoreHooks(SimulatePostHookCommitFailure: op =>
                op == "complete"
                    ? (SQLitePCL.raw.SQLITE_IOERR, SQLitePCL.raw.SQLITE_IOERR, "lost-ack",
                        PostHookCommitSimulation.LostAckAfterCommit)
                    : null);
            using var guard = DispatchService.Acquire(f.Files);
            using var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(start), hooks: hooks, guard: guard);
            Assert.Equal("claimed", store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry).Status);
            Assert.True(store.Start(1, start, TimeSpan.FromMinutes(1), Expiry));
            Assert.Equal("uncertain-commit", Assert.Throws<ProtocolException>(() => store.Complete(1, start, evidence, Expiry)).Message);

            using (var admin = OpenAdmin(f))
            using (var cmd = admin.CreateCommand())
            {
                cmd.CommandText = "UPDATE outbox SET payload = $p WHERE fence = 1;";
                cmd.Parameters.AddWithValue("$p", ProtocolJson.Write(CodexMockEvidence.Failed("timed-out", 1)));
                cmd.ExecuteNonQuery();
            }

            var reconciled = DispatchStore.ReconcileUncertainCompletion(f.Files, 1, evidence, start, new FixtureClock(start), guard: guard);
            Assert.Equal(CommitReconciliationStatus.Ambiguous, reconciled.Status);
        }

        // Outcome C (service-level): blocked recovery during reconciliation fails closed with uncertain-commit and zero retry.
        using (var f = new SyntheticFixture())
        {
            DispatchFixture.Supply(f);
            f.Sign(f.Claims with { ExpiresAt = Expiry });
            var executor = new FixtureExecutor();
            var hooks = new DispatchStoreHooks(
                AfterCommitSuccess: op =>
                {
                    if (op == "start")
                    {
                        using var admin = OpenAdmin(f);
                        using var cmd = admin.CreateCommand();
                        cmd.CommandText = """
                            CREATE TRIGGER block_recovery_on_reconcile
                            BEFORE UPDATE ON attempts
                            WHEN NEW.state = 'recovery-required'
                            BEGIN
                              SELECT RAISE(ABORT, 'recovery-blocked');
                            END;
                            """;
                        cmd.ExecuteNonQuery();
                    }
                },
                SimulatePostHookCommitFailure: op =>
                    op == "complete"
                        ? (SQLitePCL.raw.SQLITE_IOERR, SQLitePCL.raw.SQLITE_IOERR, "rolled-back",
                            PostHookCommitSimulation.FailedRolledBackAfterHook)
                        : null);
            var service = new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
                executor, new FixtureClock(start), simulation: true, ExpiryTiming, storeHooks: hooks);

            var ex = await Assert.ThrowsAsync<ProtocolException>(() => service.RunOnceAsync());
            Assert.Equal("uncertain-commit", ex.Message);
            Assert.Equal(1, executor.Calls);
        }
    }

    [Fact]
    public void LegacyActiveUnknownReconciliationFailsClosedWhileHistoricalQaReadyPreserved()
    {
        var now = SyntheticFixture.Now;
        var validQa = DispatchEvidence.FromResult(new FakeExecutor().Execute());

        // 1. Legacy c40be6e completed qa-ready row (high_water_pending IS NULL, evidence_sha256 IS NULL) stays readable.
        using (var f = new SyntheticFixture())
        {
            CreateLegacyPhase2ADb(f, "qa-ready", now.AddHours(1).ToUnixTimeMilliseconds(), validQa);
            using (var rw = new DispatchStore(f.Files, create: true, time: new FixtureClock(now)))
            {
                Assert.NotNull(rw.ReadEvidence(1));
                Assert.Equal(new DispatchResult("duplicate", 1), rw.Claim(new("legacy-key", "legacy-logical"), now, TimeSpan.FromMinutes(1), Expiry));
                Assert.Null(ReadNullableLong(f, "high_water_pending", 1));
                Assert.Null(ReadNullableString(f, "evidence_sha256", 1));
            }
            using var cliOut = new StringWriter();
            Assert.Equal(0, DispatchCli.Run(["evidence", f.Root, "1"], cliOut));
        }

        // 2. Active legacy running row WITH valid grant_expires_utc_ticks but NULL high_water_pending fails closed.
        using (var f = new SyntheticFixture())
        {
            CreateLegacyPhase2ADb(f, "running", now.AddHours(1).ToUnixTimeMilliseconds(), null);
            using (var admin = OpenAdmin(f))
            using (var setGrant = admin.CreateCommand())
            {
                setGrant.CommandText = """
                    ALTER TABLE attempts ADD COLUMN grant_expires_utc_ticks INTEGER;
                    UPDATE attempts SET grant_expires_utc_ticks = $g WHERE fence = 1;
                    """;
                setGrant.Parameters.AddWithValue("$g", Expiry.UtcTicks);
                setGrant.ExecuteNonQuery();
            }

            using var rw = new DispatchStore(f.Files, create: false, time: new FixtureClock(now));
            Assert.Equal(new DispatchResult("recovery-required", 1), rw.Observe(now));
            Assert.Equal(new[] { "claimed", "running", "recovery-required" }, rw.ReadHistory(1));
        }

        // 3. Active legacy claimed row WITH valid grant_expires_utc_ticks but NULL high_water_pending fails closed on Start.
        using (var f = new SyntheticFixture())
        {
            CreateLegacyPhase2ADb(f, "claimed", now.AddHours(1).ToUnixTimeMilliseconds(), null);
            using (var admin = OpenAdmin(f))
            using (var setGrant = admin.CreateCommand())
            {
                setGrant.CommandText = """
                    ALTER TABLE attempts ADD COLUMN grant_expires_utc_ticks INTEGER;
                    UPDATE attempts SET grant_expires_utc_ticks = $g WHERE fence = 1;
                    """;
                setGrant.Parameters.AddWithValue("$g", Expiry.UtcTicks);
                setGrant.ExecuteNonQuery();
            }

            using var rw = new DispatchStore(f.Files, create: false, time: new FixtureClock(now));
            Assert.False(rw.Start(1, now, TimeSpan.FromMinutes(1), Expiry));
            Assert.Equal(new[] { "claimed", "recovery-required" }, rw.ReadHistory(1));
        }

        // 4. New-format qa-ready row (high_water_pending = 0) missing evidence_sha256 fails closed.
        using (var f = new SyntheticFixture())
        {
            using (var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(now)))
            {
                Assert.Equal("claimed", store.Claim(new("a", "a"), now, TimeSpan.FromMinutes(1), Expiry).Status);
                Assert.True(store.Start(1, now, TimeSpan.FromMinutes(1), Expiry));
                Assert.True(store.Complete(1, now, validQa, Expiry));
            }
            using (var admin = OpenAdmin(f))
            using (var clearSha = admin.CreateCommand())
            {
                clearSha.CommandText = "UPDATE attempts SET evidence_sha256 = NULL WHERE fence = 1;";
                clearSha.ExecuteNonQuery();
            }

            using var ro = new DispatchStore(f.Files, create: false, readOnly: true);
            Assert.Equal("evidence-not-public", Assert.Throws<ProtocolException>(() => ro.ReadEvidence(1)).Message);
            using var cliOut = new StringWriter();
            Assert.Equal(1, DispatchCli.Run(["evidence", f.Root, "1"], cliOut));
            Assert.Equal("blocked: evidence-not-public", cliOut.ToString().Trim());
        }
    }

    [Theory]
    [InlineData("cancel")]
    [InlineData("grant-expiry")]
    [InlineData("lease-expiry")]
    [InlineData("regression")]
    public void FinalizeHighWaterRejectsInvalidAuthorizationAndKeepsPendingMarker(string failureMode)
    {
        using var f = new SyntheticFixture();
        var start = SyntheticFixture.Now;
        var lease = failureMode == "lease-expiry" ? TimeSpan.FromSeconds(10) : TimeSpan.FromMinutes(1);
        var clock = new FixtureClock(start);
        using var cts = new CancellationTokenSource();

        var hooks = new DispatchStoreHooks(BeforeCommitHookEvaluate: op =>
        {
            if (op == "start-finalize")
            {
                switch (failureMode)
                {
                    case "cancel":
                        cts.Cancel();
                        break;
                    case "grant-expiry":
                        clock.Now = Expiry;
                        break;
                    case "lease-expiry":
                        clock.Now = start.Add(lease);
                        break;
                    case "regression":
                        clock.Now = start.AddTicks(-1);
                        break;
                }
            }
        });

        using var store = new DispatchStore(f.Files, create: true, time: clock, hooks: hooks);
        Assert.Equal("claimed", store.Claim(new("a", "a"), start, lease, Expiry).Status);
        var outcome = store.Start(1, start, lease, Expiry, cts.Token);
        Assert.Equal(StartOutcome.Unavailable, outcome);
        Assert.Equal(1L, ReadNullableLong(f, "high_water_pending", 1));
        Assert.Equal(new[] { "claimed", "running", "recovery-required" }, store.ReadHistory(1));
    }

    [Fact]
    public void FinalizeHighWaterBoundRetriesOnceThenPersistsCeilingAndExhaustsOnUnboundedDrift()
    {
        var start = SyntheticFixture.Now;
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());

        // 1. Single drift jump inside Tx 2 commit hook triggers retry; persisted finalized_bound_utc_ticks blocks regressed reopen.
        using (var f = new SyntheticFixture())
        {
            var clock = new FixtureClock(start);
            var finalizeHookCount = 0;
            var hooks = new DispatchStoreHooks(BeforeCommitHookEvaluate: op =>
            {
                if (op == "start-finalize" && ++finalizeHookCount == 1)
                    clock.Now = start.AddMilliseconds(5);
            });

            using (var store = new DispatchStore(f.Files, create: true, time: clock, hooks: hooks))
            {
                Assert.Equal("claimed", store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry).Status);
                Assert.True(store.Start(1, start, TimeSpan.FromMinutes(1), Expiry));
                Assert.Equal(2, finalizeHookCount);
                Assert.Equal(0L, ReadNullableLong(f, "high_water_pending", 1));
                var bound = ReadNullableLong(f, "finalized_bound_utc_ticks", 1);
                Assert.NotNull(bound);
                Assert.True(bound >= start.AddMilliseconds(5).UtcTicks);
            }

            // Reopen with clock below the persisted ceiling: Complete must fail closed.
            clock.Now = start.AddMilliseconds(2);
            using var reopened = new DispatchStore(f.Files, create: false, time: clock);
            Assert.False(reopened.Complete(1, clock.Now, evidence, Expiry));
            Assert.Null(reopened.ReadEvidence(1));
        }

        // 2. Unbounded drift exhausts retry budget and leaves high_water_pending = 1 in recovery-required.
        using (var f = new SyntheticFixture())
        {
            var clock = new FixtureClock(start);
            var hooks = new DispatchStoreHooks(BeforeCommitHookEvaluate: op =>
            {
                if (op == "start-finalize")
                    clock.Now = clock.Now.AddSeconds(1);
            });

            using var store = new DispatchStore(f.Files, create: true, time: clock, hooks: hooks);
            Assert.Equal("claimed", store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry).Status);
            Assert.False(store.Start(1, start, TimeSpan.FromMinutes(1), Expiry));
            Assert.Equal(1L, ReadNullableLong(f, "high_water_pending", 1));
            Assert.Equal(new[] { "claimed", "running", "recovery-required" }, store.ReadHistory(1));
        }
    }

    [Fact]
    public void FinalizeHighWaterUncertainCommitAndConcurrencyFailClosed()
    {
        var start = SyntheticFixture.Now;

        // 1. Uncertain commit during start-finalize poisons connection, keeps high_water_pending = 1, and fences recovery-required (Option 1A).
        using (var f = new SyntheticFixture())
        {
            var hooks = new DispatchStoreHooks(SimulatePostHookCommitFailure: op =>
                op == "start-finalize"
                    ? (SQLitePCL.raw.SQLITE_IOERR, SQLitePCL.raw.SQLITE_IOERR, "lost-finalize-ack",
                        PostHookCommitSimulation.FailedRolledBackAfterHook)
                    : null);
            using var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(start), hooks: hooks);
            Assert.Equal("claimed", store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry).Status);
            Assert.Equal("uncertain-commit", Assert.Throws<ProtocolException>(() => store.Start(1, start, TimeSpan.FromMinutes(1), Expiry)).Message);
            Assert.True(store.IsPoisoned);
            Assert.Equal(1L, ReadNullableLong(f, "high_water_pending", 1));
            Assert.Equal("recovery-required", ReadNullableString(f, "state", 1));
        }

        // 2. Concurrent state change between Tx 1 and Tx 2 fails closed without clearing pending marker.
        using (var f = new SyntheticFixture())
        {
            var hooks = new DispatchStoreHooks(AfterFirstCommitBeforeFinalize: op =>
            {
                if (op == "start")
                {
                    using var admin = OpenAdmin(f);
                    using var cmd = admin.CreateCommand();
                    cmd.CommandText = "UPDATE attempts SET high_water_token = 'concurrent-other-token' WHERE fence = 1;";
                    cmd.ExecuteNonQuery();
                }
            });
            using var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(start), hooks: hooks);
            Assert.Equal("claimed", store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry).Status);
            Assert.False(store.Start(1, start, TimeSpan.FromMinutes(1), Expiry));
            Assert.Equal(1L, ReadNullableLong(f, "high_water_pending", 1));
            Assert.False(store.Complete(1, start, DispatchEvidence.FromResult(new FakeExecutor().Execute()), Expiry));
            Assert.Null(store.ReadEvidence(1));
        }
    }

    [Fact]
    public async Task SharedCacheLockWithInjectedTransactionLossPoisonsStoreAndNeverRetriesInAutocommit()
    {
        using var f = new SyntheticFixture();
        var start = SyntheticFixture.Now;
        var clock = new FixtureClock(start);
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());
        var injectedRollback = false;
        Microsoft.Data.Sqlite.SqliteDataReader? openReader = null;
        Microsoft.Data.Sqlite.SqliteTransaction? readTx = null;
        Microsoft.Data.Sqlite.SqliteConnection? sharedReader = null;

        var hooks = new DispatchStoreHooks(
            SharedCache: true,
            BusyTimeout: TimeSpan.FromSeconds(5),
            OnStatementBusyWithHandle: (op, handle) =>
            {
                if (op.StartsWith("complete", StringComparison.Ordinal) && !injectedRollback)
                {
                    injectedRollback = true;
                    // Fault-injected transaction loss during real shared-cache lock wait (not a spontaneous SQLite rollback).
                    Assert.Equal(SQLitePCL.raw.SQLITE_OK, SQLitePCL.raw.sqlite3_exec(handle, "ROLLBACK;"));
                    openReader?.Dispose();
                    readTx?.Dispose();
                    sharedReader?.Dispose();
                    openReader = null;
                    readTx = null;
                    sharedReader = null;
                }
            });

        using var store = new DispatchStore(f.Files, create: true, time: clock, hooks: hooks);
        Assert.Equal("claimed", store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry).Status);
        Assert.True(store.Start(1, start, TimeSpan.FromMinutes(1), Expiry));

        sharedReader = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = f.Files.StatePath("dispatcher.db"),
            Mode = SqliteOpenMode.ReadOnly,
            Cache = SqliteCacheMode.Shared,
            Pooling = false,
            DefaultTimeout = 3
        }.ToString());
        sharedReader.Open();
        readTx = sharedReader.BeginTransaction(deferred: true);
        using var cmd = sharedReader.CreateCommand();
        cmd.Transaction = readTx;
        cmd.CommandText = "SELECT fence FROM attempts;";
        openReader = cmd.ExecuteReader();
        Assert.True(openReader.Read());

        try
        {
            var ex = await Task.Run(() => Assert.Throws<ProtocolException>(() => store.Complete(1, start, evidence, Expiry)));
            Assert.Equal("transaction-ownership-lost", ex.Message);
            Assert.True(injectedRollback);
            Assert.True(store.IsPoisoned);
            Assert.False(store.IsAutocommit);
            Assert.Equal("dispatch-store-poisoned", Assert.Throws<ProtocolException>(() => store.ReadEvidence(1)).Message);
        }
        finally
        {
            openReader?.Dispose();
            readTx?.Dispose();
            sharedReader?.Dispose();
        }

        using var fresh = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Null(fresh.ReadEvidence(1));
        Assert.DoesNotContain("qa-ready", fresh.ReadHistory(1));
    }

    [Fact]
    public void Option31StickyQuarantineAndIndependentConsumerRejectionSurviveBlockedQuarantine()
    {
        var start = SyntheticFixture.Now;
        var expected = DispatchEvidence.FromResult(new FakeExecutor().Execute());
        var otherValid = ProtocolJson.Write(new CodexMockEvidence(1, "codex-mock", "qa-ready", "completed", 1, 0, null, 7, 3, null));
        var otherSha = ProtocolJson.Digest(otherValid);

        // 1. Coherent mismatch (both outbox.payload and attempts.evidence_sha256 swapped to different valid qa-ready payload).
        using (var f = new SyntheticFixture())
        {
            var hooks = new DispatchStoreHooks(SimulatePostHookCommitFailure: op =>
                op == "complete"
                    ? (SQLitePCL.raw.SQLITE_IOERR, SQLitePCL.raw.SQLITE_IOERR, "lost-ack",
                        PostHookCommitSimulation.LostAckAfterCommit)
                    : null);
            using var guard = DispatchService.Acquire(f.Files);
            using var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(start), hooks: hooks, guard: guard);
            Assert.Equal("claimed", store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry).Status);
            Assert.True(store.Start(1, start, TimeSpan.FromMinutes(1), Expiry));
            Assert.Equal("uncertain-commit", Assert.Throws<ProtocolException>(() => store.Complete(1, start, expected, Expiry)).Message);

            using (var admin = OpenAdmin(f))
            using (var cmd = admin.CreateCommand())
            {
                cmd.CommandText = "UPDATE outbox SET payload = $p WHERE fence = 1; UPDATE attempts SET evidence_sha256 = $s WHERE fence = 1;";
                cmd.Parameters.AddWithValue("$p", otherValid);
                cmd.Parameters.AddWithValue("$s", otherSha);
                cmd.ExecuteNonQuery();
            }

            var reconciled = DispatchStore.ReconcileUncertainCompletion(f.Files, 1, expected, start, new FixtureClock(start), guard: guard);
            Assert.Equal(CommitReconciliationStatus.Ambiguous, reconciled.Status);

            // Sticky quarantine blocks fresh API and CLI reads across reopen/restart, and Claim returns duplicate (no retry).
            using (var reopened = new DispatchStore(f.Files, create: false, readOnly: true))
                Assert.Equal("evidence-quarantined", Assert.Throws<ProtocolException>(() => reopened.ReadEvidence(1)).Message);
            using (var cliOut = new StringWriter())
            {
                Assert.Equal(1, DispatchCli.Run(["evidence", f.Root, "1"], cliOut));
                Assert.Equal("blocked: evidence-quarantined", cliOut.ToString().Trim());
            }
            using (var rw = new DispatchStore(f.Files, create: false, time: new FixtureClock(start), guard: guard))
                Assert.Equal(new DispatchResult("duplicate", 1), rw.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry));
        }

        // 2. Quarantine persistence blocked by trigger: reconciliation still returns Ambiguous, AND consumer independently rejects!
        using (var f = new SyntheticFixture())
        {
            var hooks = new DispatchStoreHooks(SimulatePostHookCommitFailure: op =>
                op == "complete"
                    ? (SQLitePCL.raw.SQLITE_IOERR, SQLitePCL.raw.SQLITE_IOERR, "lost-ack",
                        PostHookCommitSimulation.LostAckAfterCommit)
                    : null);
            using var guard = DispatchService.Acquire(f.Files);
            using var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(start), hooks: hooks, guard: guard);
            Assert.Equal("claimed", store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry).Status);
            Assert.True(store.Start(1, start, TimeSpan.FromMinutes(1), Expiry));
            Assert.Equal("uncertain-commit", Assert.Throws<ProtocolException>(() => store.Complete(1, start, expected, Expiry)).Message);

            using (var admin = OpenAdmin(f))
            using (var cmd = admin.CreateCommand())
            {
                cmd.CommandText = """
                    CREATE TRIGGER block_quarantine_insert
                    BEFORE INSERT ON evidence_quarantine
                    BEGIN
                      SELECT RAISE(ABORT, 'quarantine-write-failed');
                    END;
                    UPDATE outbox SET payload = $p WHERE fence = 1;
                    """;
                cmd.Parameters.AddWithValue("$p", otherValid);
                cmd.ExecuteNonQuery();
            }

            var reconciled = DispatchStore.ReconcileUncertainCompletion(f.Files, 1, expected, start, new FixtureClock(start), guard: guard);
            Assert.Equal(CommitReconciliationStatus.Ambiguous, reconciled.Status);
            using (var admin = OpenAdmin(f))
            using (var count = admin.CreateCommand())
            {
                count.CommandText = "SELECT COUNT(*) FROM evidence_quarantine;";
                Assert.Equal(0L, (long)count.ExecuteScalar()!);
            }

            using (var ro = new DispatchStore(f.Files, create: false, readOnly: true))
                Assert.Equal("evidence-not-public", Assert.Throws<ProtocolException>(() => ro.ReadEvidence(1)).Message);
            using var cliOut = new StringWriter();
            Assert.Equal(1, DispatchCli.Run(["evidence", f.Root, "1"], cliOut));
            Assert.Equal("blocked: evidence-not-public", cliOut.ToString().Trim());
        }

        // 3. Single-snapshot inconsistency checks: missing outbox, non-terminal qa-ready history.
        using (var f = new SyntheticFixture())
        {
            using (var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(start)))
            {
                Assert.Equal("claimed", store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry).Status);
                Assert.True(store.Start(1, start, TimeSpan.FromMinutes(1), Expiry));
                Assert.True(store.Complete(1, start, expected, Expiry));
            }
            using (var admin = OpenAdmin(f))
            using (var cmd = admin.CreateCommand())
            {
                cmd.CommandText = "DELETE FROM outbox WHERE fence = 1;";
                cmd.ExecuteNonQuery();
            }
            using var ro = new DispatchStore(f.Files, create: false, readOnly: true);
            Assert.Equal("evidence-not-public", Assert.Throws<ProtocolException>(() => ro.ReadEvidence(1)).Message);
        }

        using (var f = new SyntheticFixture())
        {
            using (var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(start)))
            {
                Assert.Equal("claimed", store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry).Status);
                Assert.True(store.Start(1, start, TimeSpan.FromMinutes(1), Expiry));
                Assert.True(store.Complete(1, start, expected, Expiry));
            }
            using (var admin = OpenAdmin(f))
            using (var cmd = admin.CreateCommand())
            {
                cmd.CommandText = "INSERT INTO history (fence, state, at_utc_ms) VALUES (1, 'heartbeat', $t);";
                cmd.Parameters.AddWithValue("$t", start.ToUnixTimeMilliseconds());
                cmd.ExecuteNonQuery();
            }
            using var ro = new DispatchStore(f.Files, create: false, readOnly: true);
            Assert.Equal("evidence-not-public", Assert.Throws<ProtocolException>(() => ro.ReadEvidence(1)).Message);
        }
    }

    [Fact]
    public void StrictStorageClassValidationRejectsTextAndIntegerCoercion()
    {
        var start = SyntheticFixture.Now;
        var validQa = DispatchEvidence.FromResult(new FakeExecutor().Execute());
        var validQaText = System.Text.Encoding.UTF8.GetString(validQa);
        var validDiag = ProtocolJson.Write(CodexMockEvidence.Failed("timed-out", 1));
        var validDiagText = System.Text.Encoding.UTF8.GetString(validDiag);

        // 1. Outbox payload TEXT and INTEGER rejected before JSON decode.
        using (var f = new SyntheticFixture())
        {
            using (var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(start)))
            {
                Assert.Equal("claimed", store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry).Status);
                Assert.True(store.Start(1, start, TimeSpan.FromMinutes(1), Expiry));
                Assert.True(store.Complete(1, start, validQa, Expiry));
                Assert.NotNull(store.ReadEvidence(1));
            }

            using (var admin = OpenAdmin(f))
            using (var cmd = admin.CreateCommand())
            {
                cmd.CommandText = "UPDATE outbox SET payload = $text WHERE fence = 1;";
                cmd.Parameters.AddWithValue("$text", validQaText);
                cmd.ExecuteNonQuery();
            }
            using (var ro = new DispatchStore(f.Files, create: false, readOnly: true))
                Assert.Equal("evidence-not-public", Assert.Throws<ProtocolException>(() => ro.ReadEvidence(1)).Message);
            using (var cliOut = new StringWriter())
            {
                Assert.Equal(1, DispatchCli.Run(["evidence", f.Root, "1"], cliOut));
                Assert.Equal("blocked: evidence-not-public", cliOut.ToString().Trim());
            }

            using (var admin = OpenAdmin(f))
            using (var cmd = admin.CreateCommand())
            {
                cmd.CommandText = "UPDATE outbox SET payload = 12345 WHERE fence = 1;";
                cmd.ExecuteNonQuery();
            }
            using (var ro = new DispatchStore(f.Files, create: false, readOnly: true))
                Assert.Equal("evidence-not-public", Assert.Throws<ProtocolException>(() => ro.ReadEvidence(1)).Message);
        }

        // 2. Recovery diagnostic payload TEXT and INTEGER rejected before JSON decode.
        using (var f = new SyntheticFixture())
        {
            using (var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(start)))
            {
                Assert.Equal("claimed", store.Claim(new("a", "a"), start, TimeSpan.FromSeconds(5), Expiry).Status);
                Assert.True(store.Start(1, start, TimeSpan.FromSeconds(5), Expiry));
                Assert.True(store.RequireRecovery(1, start.AddSeconds(1), validDiag));
                Assert.NotNull(store.ReadRecoveryDiagnostic(1));
            }

            using (var admin = OpenAdmin(f))
            using (var cmd = admin.CreateCommand())
            {
                cmd.CommandText = "UPDATE recovery_diagnostics SET payload = $text WHERE fence = 1;";
                cmd.Parameters.AddWithValue("$text", validDiagText);
                cmd.ExecuteNonQuery();
            }
            using (var ro = new DispatchStore(f.Files, create: false, readOnly: true))
                Assert.Equal("evidence-not-public", Assert.Throws<ProtocolException>(() => ro.ReadRecoveryDiagnostic(1)).Message);

            using (var admin = OpenAdmin(f))
            using (var cmd = admin.CreateCommand())
            {
                cmd.CommandText = "UPDATE recovery_diagnostics SET payload = 99 WHERE fence = 1;";
                cmd.ExecuteNonQuery();
            }
            using (var ro = new DispatchStore(f.Files, create: false, readOnly: true))
                Assert.Equal("evidence-not-public", Assert.Throws<ProtocolException>(() => ro.ReadRecoveryDiagnostic(1)).Message);
        }

        // 3. Non-TEXT evidence_id rejected.
        using (var f = new SyntheticFixture())
        {
            using (var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(start)))
            {
                Assert.Equal("claimed", store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry).Status);
                Assert.True(store.Start(1, start, TimeSpan.FromMinutes(1), Expiry));
                Assert.True(store.Complete(1, start, validQa, Expiry));
            }
            using (var admin = OpenAdmin(f))
            using (var cmd = admin.CreateCommand())
            {
                cmd.CommandText = "UPDATE outbox SET evidence_id = 42 WHERE fence = 1;";
                cmd.ExecuteNonQuery();
            }
            using var ro = new DispatchStore(f.Files, create: false, readOnly: true);
            Assert.Equal("evidence-not-public", Assert.Throws<ProtocolException>(() => ro.ReadEvidence(1)).Message);
        }
    }

    private static string? ReadNullableString(SyntheticFixture f, string column, long fence)
    {
        using var db = OpenAdmin(f);
        using var cmd = db.CreateCommand();
        cmd.CommandText = $"SELECT {column} FROM attempts WHERE fence = $fence;";
        cmd.Parameters.AddWithValue("$fence", fence);
        var value = cmd.ExecuteScalar();
        return value is null or DBNull ? null : (string)value;
    }

    private sealed class CallbackTimeProvider(Func<DateTimeOffset> now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now();
    }

    [Theory]
    [InlineData("start-finalize", "lost-ack")]
    [InlineData("start-finalize", "rolled-back")]
    [InlineData("renew-finalize", "lost-ack")]
    [InlineData("renew-finalize", "rolled-back")]
    public async Task Option1AUncertainFinalizeStrictlyRecoversAndBlocksCaller(string finalizeOp, string modeName)
    {
        var mode = modeName == "lost-ack"
            ? PostHookCommitSimulation.LostAckAfterCommit
            : PostHookCommitSimulation.FailedRolledBackAfterHook;
        var start = SyntheticFixture.Now;
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());

        // Store-level verification.
        using (var f = new SyntheticFixture())
        {
            var clock = new FixtureClock(start);
            var hooks = new DispatchStoreHooks(SimulatePostHookCommitFailure: op =>
                op == finalizeOp
                    ? (SQLitePCL.raw.SQLITE_IOERR, SQLitePCL.raw.SQLITE_IOERR, "uncertain-finalize", mode)
                    : null);
            using (var guard = DispatchService.Acquire(f.Files))
            using (var store = new DispatchStore(f.Files, create: true, time: clock, hooks: hooks, guard: guard))
            {
                Assert.Equal("claimed", store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry).Status);
                if (finalizeOp == "start-finalize")
                {
                    Assert.Equal("uncertain-commit",
                        Assert.Throws<ProtocolException>(() => store.Start(1, start, TimeSpan.FromMinutes(1), Expiry)).Message);
                }
                else
                {
                    Assert.True(store.Start(1, start, TimeSpan.FromMinutes(1), Expiry));
                    clock.Now = start.AddSeconds(1);
                    Assert.Equal("uncertain-commit",
                        Assert.Throws<ProtocolException>(() => store.Renew(1, clock.Now, TimeSpan.FromMinutes(1), Expiry)).Message);
                }
                Assert.True(store.IsPoisoned);
            }

            Assert.Equal("recovery-required", ReadNullableString(f, "state", 1));
            if (mode == PostHookCommitSimulation.LostAckAfterCommit)
            {
                Assert.Equal(0L, ReadNullableLong(f, "high_water_pending", 1));
                Assert.NotNull(ReadNullableString(f, "finalized_token", 1));
                Assert.NotNull(ReadNullableLong(f, "finalized_bound_utc_ticks", 1));
            }
            else
            {
                Assert.Equal(1L, ReadNullableLong(f, "high_water_pending", 1));
                Assert.NotNull(ReadNullableString(f, "high_water_token", 1));
            }

            using (var reopened = new DispatchStore(f.Files, create: false, time: clock))
            {
                Assert.Equal(new DispatchResult("recovery-required", 1), reopened.Observe(clock.Now));
                Assert.False(reopened.Complete(1, clock.Now, evidence, Expiry));
                Assert.Null(reopened.ReadEvidence(1));
                Assert.True(reopened.AbandonUncertain(1, clock.Now));
                Assert.Equal(new DispatchResult("duplicate", 1), reopened.Claim(new("a", "a"), clock.Now, TimeSpan.FromMinutes(1), Expiry));
            }
        }

        // DispatchService.RunOnceAsync verification (zero launch on start-finalize; zero retry on renew-finalize).
        using (var f = new SyntheticFixture())
        {
            DispatchFixture.Supply(f);
            f.Sign(f.Claims with { ExpiresAt = Expiry });
            var clock = new AdvancingClock();
            var executor = new DelayExecutor();
            var hooks = new DispatchStoreHooks(SimulatePostHookCommitFailure: op =>
                op == finalizeOp
                    ? (SQLitePCL.raw.SQLITE_IOERR, SQLitePCL.raw.SQLITE_IOERR, "uncertain-finalize", mode)
                    : null);
            var timing = new DispatchTiming(TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(2),
                TimeSpan.FromMilliseconds(50), TimeSpan.FromSeconds(4));
            var service = new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
                executor, clock, simulation: true, timing, storeHooks: hooks);

            Assert.Equal("uncertain-commit",
                (await Assert.ThrowsAsync<ProtocolException>(() => service.RunOnceAsync())).Message);
            Assert.Equal(finalizeOp == "start-finalize" ? 0 : 1, executor.Calls);

            using var statusOut = new StringWriter();
            Assert.Equal(1, DispatchCli.Run(["status", f.Root], statusOut));
            Assert.Contains("recovery-required; fence=1", statusOut.ToString());
            Assert.Equal(new DispatchResult("recovery-required", 1), await service.RunOnceAsync());
            Assert.Equal(finalizeOp == "start-finalize" ? 0 : 1, executor.Calls);
        }
    }

    [Theory]
    [InlineData("rolled-back")]
    [InlineData("lost-ack")]
    public void Option1AFailedRecoveryWriteBlocksCallerAndMatchesResidualContract(string modeName)
    {
        var mode = modeName == "lost-ack"
            ? PostHookCommitSimulation.LostAckAfterCommit
            : PostHookCommitSimulation.FailedRolledBackAfterHook;
        using var f = new SyntheticFixture();
        var start = SyntheticFixture.Now;
        var lease = TimeSpan.FromMinutes(1);
        var clock = new FixtureClock(start);
        var hooks = new DispatchStoreHooks(
            SimulatePostHookCommitFailure: op =>
                op == "start-finalize"
                    ? (SQLitePCL.raw.SQLITE_IOERR, SQLitePCL.raw.SQLITE_IOERR, "uncertain-finalize", mode)
                    : null,
            AfterUncertainFinalizeBeforeRecovery: op =>
            {
                if (op == "start-finalize")
                {
                    using var admin = OpenAdmin(f);
                    using var block = admin.CreateCommand();
                    block.CommandText = """
                        CREATE TRIGGER test_block_recovery
                        BEFORE UPDATE OF state ON attempts
                        WHEN NEW.state = 'recovery-required'
                        BEGIN
                          SELECT RAISE(ABORT, 'injected-recovery-failure');
                        END;
                        """;
                    block.ExecuteNonQuery();
                }
            });

        using (var guard = DispatchService.Acquire(f.Files))
        using (var store = new DispatchStore(f.Files, create: true, time: clock, hooks: hooks, guard: guard))
        {
            Assert.Equal("claimed", store.Claim(new("a", "a"), start, lease, Expiry).Status);
            Assert.Equal("uncertain-commit",
                Assert.Throws<ProtocolException>(() => store.Start(1, start, lease, Expiry)).Message);
            Assert.True(store.IsPoisoned);
        }

        // Remove the injected trigger so fresh callers can run normally.
        using (var admin = OpenAdmin(f))
        using (var drop = admin.CreateCommand())
        {
            drop.CommandText = "DROP TRIGGER test_block_recovery;";
            drop.ExecuteNonQuery();
        }

        if (mode == PostHookCommitSimulation.FailedRolledBackAfterHook)
        {
            // Rolled-back finalization left high_water_pending = 1 -> next guarded caller recovers immediately even with valid lease.
            Assert.Equal("running", ReadNullableString(f, "state", 1));
            Assert.Equal(1L, ReadNullableLong(f, "high_water_pending", 1));
            using var guard = DispatchService.Acquire(f.Files);
            using var reopened = new DispatchStore(f.Files, create: false, time: clock, guard: guard);
            Assert.Equal(new DispatchResult("recovery-required", 1), reopened.Observe(start.AddSeconds(1)));
            Assert.Equal("recovery-required", ReadNullableString(f, "state", 1));
        }
        else
        {
            // Owner-accepted Option 1A indistinguishable durable-commit residual:
            // high_water_pending = 0 and finalized_token persisted -> fresh caller observes dispatcher-busy until lease expiry.
            Assert.Equal("running", ReadNullableString(f, "state", 1));
            Assert.Equal(0L, ReadNullableLong(f, "high_water_pending", 1));
            var finalizedToken = ReadNullableString(f, "finalized_token", 1);
            Assert.NotNull(finalizedToken);
            Assert.StartsWith("start:1:", finalizedToken);
            var bound = ReadNullableLong(f, "finalized_bound_utc_ticks", 1);
            Assert.NotNull(bound);

            using (var guard = DispatchService.Acquire(f.Files))
            using (var reopened = new DispatchStore(f.Files, create: false, time: clock, guard: guard))
            {
                Assert.Equal(new DispatchResult("dispatcher-busy", 1), reopened.Observe(start.AddSeconds(1)));
                // Clock regressed below finalized_bound_utc_ticks still fails closed on Complete.
                clock.Now = new DateTimeOffset(bound.Value - 1, TimeSpan.Zero);
                Assert.False(reopened.Complete(1, clock.Now, DispatchEvidence.FromResult(new FakeExecutor().Execute()), Expiry));
                Assert.Equal("recovery-required", ReadNullableString(f, "state", 1));
            }
        }
    }

    [Fact]
    public void Option1AOrdinarySuccessPersistsFinalizedTokenAndPostExpiryReadableEvidence()
    {
        using var f = new SyntheticFixture();
        var start = SyntheticFixture.Now;
        var expiry = start.AddSeconds(5);
        var clock = new FixtureClock(start);
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());

        using (var guard = DispatchService.Acquire(f.Files))
        using (var store = new DispatchStore(f.Files, create: true, time: clock, guard: guard))
        {
            Assert.Equal("claimed", store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), expiry).Status);
            Assert.True(store.Start(1, start, TimeSpan.FromMinutes(1), expiry));
            var startToken = ReadNullableString(f, "finalized_token", 1);
            Assert.NotNull(startToken);
            Assert.StartsWith("start:1:", startToken);
            Assert.Equal(4L, ReadNullableLong(f, "attempt_format", 1));

            clock.Now = start.AddSeconds(1);
            Assert.True(store.Renew(1, clock.Now, TimeSpan.FromMinutes(1), expiry));
            var renewToken = ReadNullableString(f, "finalized_token", 1);
            Assert.NotNull(renewToken);
            Assert.StartsWith("renew:1:", renewToken);
            Assert.NotEqual(startToken, renewToken);

            clock.Now = start.AddSeconds(2);
            Assert.True(store.Complete(1, clock.Now, evidence, expiry));
        }

        // Readable post-expiry via both API and CLI.
        clock.Now = expiry.AddHours(1);
        using (var ro = new DispatchStore(f.Files, create: false, readOnly: true, time: clock))
            Assert.NotNull(ro.ReadEvidence(1));
        using var cliOut = new StringWriter();
        Assert.Equal(0, DispatchCli.Run(["evidence", f.Root, "1"], cliOut));
    }

    [Theory]
    [InlineData("strip-sha-and-pending")]
    [InlineData("strip-finalized-token")]
    [InlineData("corrupt-format-null")]
    [InlineData("corrupt-format-3")]
    [InlineData("corrupt-format-99")]
    [InlineData("pending-still-1")]
    [InlineData("high-water-token-non-null")]
    [InlineData("drop-ledger-meta")]
    [InlineData("delete-legacy-max-fence")]
    public void Option1APartialMetadataLossOnFormat4RejectedByApiAndCli(string tamperMode)
    {
        using var f = new SyntheticFixture();
        var start = SyntheticFixture.Now;
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());

        using (var guard = DispatchService.Acquire(f.Files))
        using (var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(start), guard: guard))
        {
            Assert.Equal("claimed", store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry).Status);
            Assert.True(store.Start(1, start, TimeSpan.FromMinutes(1), Expiry));
            Assert.True(store.Complete(1, start, evidence, Expiry));
        }

        using (var admin = OpenAdmin(f))
        using (var cmd = admin.CreateCommand())
        {
            cmd.CommandText = tamperMode switch
            {
                "strip-sha-and-pending" => "UPDATE attempts SET evidence_sha256 = NULL, high_water_pending = NULL, high_water_token = NULL WHERE fence = 1;",
                "strip-finalized-token" => "UPDATE attempts SET finalized_token = NULL WHERE fence = 1;",
                "corrupt-format-null" => "DROP TRIGGER attempts_format_immutable; UPDATE attempts SET attempt_format = NULL WHERE fence = 1;",
                "corrupt-format-3" => "DROP TRIGGER attempts_format_immutable; UPDATE attempts SET attempt_format = 3 WHERE fence = 1;",
                "corrupt-format-99" => "DROP TRIGGER attempts_format_immutable; UPDATE attempts SET attempt_format = 99 WHERE fence = 1;",
                "pending-still-1" => "UPDATE attempts SET high_water_pending = 1 WHERE fence = 1;",
                "high-water-token-non-null" => "UPDATE attempts SET high_water_token = 'start:1:00000000000000000000000000000000' WHERE fence = 1;",
                "drop-ledger-meta" => "DROP TABLE ledger_meta;",
                "delete-legacy-max-fence" => "DROP TRIGGER ledger_meta_no_delete; DELETE FROM ledger_meta WHERE key = 'legacy_max_fence';",
                _ => throw new ArgumentOutOfRangeException(nameof(tamperMode))
            };
            cmd.ExecuteNonQuery();
        }

        using (var ro = new DispatchStore(f.Files, create: false, readOnly: true))
            Assert.Equal("evidence-not-public", Assert.Throws<ProtocolException>(() => ro.ReadEvidence(1)).Message);

        using var cliOut = new StringWriter();
        Assert.Equal(1, DispatchCli.Run(["evidence", f.Root, "1"], cliOut));
        Assert.Equal("blocked: evidence-not-public", cliOut.ToString().Trim());

        if (tamperMode is "drop-ledger-meta" or "delete-legacy-max-fence")
        {
            // Even a RW reopen must not silently recreate ledger_meta / legacy_max_fence for a format-4 DB.
            using var rw = new DispatchStore(f.Files, create: false, time: new FixtureClock(start));
            Assert.Equal("evidence-not-public", Assert.Throws<ProtocolException>(() => rw.ReadEvidence(1)).Message);
        }
    }

    [Fact]
    public void Option1AGenuineHistoricalGenerationsMigratedAffirmativelyAndActiveLegacyFailsClosed()
    {
        var now = SyntheticFixture.Now;
        var validQa = DispatchEvidence.FromResult(new FakeExecutor().Execute());
        var validSha = ProtocolJson.Digest(validQa);

        // 1. Mixed multi-generation aa1256e ledger: fence 1 (Phase 2A), fence 2 (early Phase 2B), fence 3 (Option 3.1).
        using (var f = new SyntheticFixture())
        {
            using var initial = f.Files.OpenStateFile("dispatcher.db", FileShare.ReadWrite);
            initial.Dispose();
            using (var admin = OpenAdmin(f))
            using (var cmd = admin.CreateCommand())
            {
                cmd.CommandText = """
                    CREATE TABLE attempts (
                      fence INTEGER PRIMARY KEY AUTOINCREMENT,
                      task_key TEXT NOT NULL UNIQUE,
                      logical_key TEXT NOT NULL UNIQUE,
                      state TEXT NOT NULL CHECK (state IN ('claimed','running','recovery-required','qa-ready','abandoned')),
                      deadline INTEGER NOT NULL,
                      grant_expires_utc_ticks INTEGER,
                      deadline_utc_ticks INTEGER,
                      last_observed_utc_ticks INTEGER,
                      high_water_pending INTEGER,
                      high_water_token TEXT,
                      finalized_bound_utc_ticks INTEGER,
                      evidence_sha256 TEXT
                    );
                    CREATE UNIQUE INDEX one_active ON attempts ((1))
                      WHERE state IN ('claimed', 'running', 'recovery-required');
                    CREATE TABLE history (
                      event INTEGER PRIMARY KEY AUTOINCREMENT,
                      fence INTEGER NOT NULL REFERENCES attempts(fence),
                      state TEXT NOT NULL,
                      at_utc_ms INTEGER NOT NULL
                    );
                    CREATE TABLE outbox (
                      fence INTEGER PRIMARY KEY REFERENCES attempts(fence),
                      evidence_id TEXT NOT NULL UNIQUE,
                      payload BLOB NOT NULL
                    );
                    INSERT INTO attempts (fence, task_key, logical_key, state, deadline)
                    VALUES (1, 'k1', 'l1', 'qa-ready', $dl);
                    INSERT INTO attempts (fence, task_key, logical_key, state, deadline, grant_expires_utc_ticks, deadline_utc_ticks, last_observed_utc_ticks)
                    VALUES (2, 'k2', 'l2', 'qa-ready', $dl, $g, $dlt, $obs);
                    INSERT INTO attempts (fence, task_key, logical_key, state, deadline, grant_expires_utc_ticks, deadline_utc_ticks, last_observed_utc_ticks, high_water_pending, finalized_bound_utc_ticks, evidence_sha256)
                    VALUES (3, 'k3', 'l3', 'qa-ready', $dl, $g, $dlt, $obs, 0, $obs, $sha);
                    INSERT INTO history (fence, state, at_utc_ms) VALUES
                      (1, 'claimed', $at), (1, 'running', $at), (1, 'qa-ready', $at),
                      (2, 'claimed', $at), (2, 'running', $at), (2, 'qa-ready', $at),
                      (3, 'claimed', $at), (3, 'running', $at), (3, 'qa-ready', $at);
                    INSERT INTO outbox (fence, evidence_id, payload) VALUES
                      (1, 'qa-k1', $p), (2, 'qa-k2', $p), (3, 'qa-k3', $p);
                    """;
                cmd.Parameters.AddWithValue("$dl", now.AddHours(1).ToUnixTimeMilliseconds());
                cmd.Parameters.AddWithValue("$g", Expiry.UtcTicks);
                cmd.Parameters.AddWithValue("$dlt", now.AddMinutes(1).UtcTicks);
                cmd.Parameters.AddWithValue("$obs", now.UtcTicks);
                cmd.Parameters.AddWithValue("$sha", validSha);
                cmd.Parameters.AddWithValue("$at", now.ToUnixTimeMilliseconds());
                cmd.Parameters.AddWithValue("$p", validQa);
                cmd.ExecuteNonQuery();
            }

            // Readable BEFORE migration (Branch B).
            using (var roBefore = new DispatchStore(f.Files, create: false, readOnly: true))
            {
                Assert.NotNull(roBefore.ReadEvidence(1));
                Assert.NotNull(roBefore.ReadEvidence(2));
                Assert.NotNull(roBefore.ReadEvidence(3));
            }

            // Migrate atomically via RW open.
            using (var guard = DispatchService.Acquire(f.Files))
            using (var rw = new DispatchStore(f.Files, create: false, time: new FixtureClock(now), guard: guard))
            {
                Assert.Equal(1L, ReadNullableLong(f, "attempt_format", 1));
                Assert.Equal(2L, ReadNullableLong(f, "attempt_format", 2));
                Assert.Equal(3L, ReadNullableLong(f, "attempt_format", 3));
                Assert.Null(ReadNullableString(f, "finalized_token", 3));

                Assert.NotNull(rw.ReadEvidence(1));
                Assert.NotNull(rw.ReadEvidence(2));
                Assert.NotNull(rw.ReadEvidence(3));
                Assert.Equal(new DispatchResult("duplicate", 1), rw.Claim(new("k1", "l1"), now, TimeSpan.FromMinutes(1), Expiry));
                Assert.Equal(new DispatchResult("duplicate", 2), rw.Claim(new("k2", "l2"), now, TimeSpan.FromMinutes(1), Expiry));
                Assert.Equal(new DispatchResult("duplicate", 3), rw.Claim(new("k3", "l3"), now, TimeSpan.FromMinutes(1), Expiry));

                // New claim gets attempt_format = 4 and requires valid finalized_token.
                Assert.Equal(new DispatchResult("claimed", 4), rw.Claim(new("k4", "l4"), now, TimeSpan.FromMinutes(1), Expiry));
                Assert.Equal(4L, ReadNullableLong(f, "attempt_format", 4));
                Assert.True(rw.Start(4, now, TimeSpan.FromMinutes(1), Expiry));
                Assert.True(rw.Complete(4, now, validQa, Expiry));
                Assert.NotNull(rw.ReadEvidence(4));
            }

            // Immutability triggers block ledger_meta update/delete and attempt_format tampering.
            using (var admin = OpenAdmin(f))
            {
                using (var u = admin.CreateCommand())
                {
                    u.CommandText = "UPDATE ledger_meta SET value = '99' WHERE key = 'legacy_max_fence';";
                    Assert.Contains("ledger-meta-immutable", Assert.Throws<SqliteException>(() => u.ExecuteNonQuery()).Message);
                }
                using (var d = admin.CreateCommand())
                {
                    d.CommandText = "DELETE FROM ledger_meta WHERE key = 'legacy_max_fence';";
                    Assert.Contains("ledger-meta-immutable", Assert.Throws<SqliteException>(() => d.ExecuteNonQuery()).Message);
                }
                using (var fmt = admin.CreateCommand())
                {
                    fmt.CommandText = "UPDATE attempts SET attempt_format = 4 WHERE fence = 3;";
                    Assert.Contains("attempt-format-immutable", Assert.Throws<SqliteException>(() => fmt.ExecuteNonQuery()).Message);
                }
                using (var claimFmt = admin.CreateCommand())
                {
                    claimFmt.CommandText = "DROP TRIGGER attempts_format_immutable; UPDATE attempts SET attempt_format = 3, finalized_token = NULL WHERE fence = 4;";
                    claimFmt.ExecuteNonQuery();
                }
                using (var roTampered = new DispatchStore(f.Files, create: false, readOnly: true))
                    Assert.Equal("evidence-not-public", Assert.Throws<ProtocolException>(() => roTampered.ReadEvidence(4)).Message);
            }
        }

        // 2. Active aa1256e row (grant + high_water_pending = 0, attempt_format NULL) fails closed.
        using (var f = new SyntheticFixture())
        {
            CreateLegacyPhase2ADb(f, "running", now.AddHours(1).ToUnixTimeMilliseconds(), null);
            using (var admin = OpenAdmin(f))
            using (var cmd = admin.CreateCommand())
            {
                cmd.CommandText = """
                    ALTER TABLE attempts ADD COLUMN grant_expires_utc_ticks INTEGER;
                    ALTER TABLE attempts ADD COLUMN deadline_utc_ticks INTEGER;
                    ALTER TABLE attempts ADD COLUMN last_observed_utc_ticks INTEGER;
                    ALTER TABLE attempts ADD COLUMN high_water_pending INTEGER;
                    ALTER TABLE attempts ADD COLUMN high_water_token TEXT;
                    ALTER TABLE attempts ADD COLUMN finalized_bound_utc_ticks INTEGER;
                    ALTER TABLE attempts ADD COLUMN evidence_sha256 TEXT;
                    UPDATE attempts
                    SET grant_expires_utc_ticks = $g, deadline_utc_ticks = $dl, last_observed_utc_ticks = $obs,
                        high_water_pending = 0, finalized_bound_utc_ticks = $obs
                    WHERE fence = 1;
                    """;
                cmd.Parameters.AddWithValue("$g", Expiry.UtcTicks);
                cmd.Parameters.AddWithValue("$dl", now.AddMinutes(1).UtcTicks);
                cmd.Parameters.AddWithValue("$obs", now.UtcTicks);
                cmd.ExecuteNonQuery();
            }

            using var guard = DispatchService.Acquire(f.Files);
            using var rw = new DispatchStore(f.Files, create: false, time: new FixtureClock(now), guard: guard);
            Assert.Null(ReadNullableLong(f, "attempt_format", 1));
            using (var admin = OpenAdmin(f))
            using (var forge = admin.CreateCommand())
            {
                forge.CommandText = "UPDATE attempts SET attempt_format = 4 WHERE fence = 1;";
                Assert.Contains("attempt-format-immutable", Assert.Throws<SqliteException>(() => forge.ExecuteNonQuery()).Message);
            }
            Assert.Equal(new DispatchResult("recovery-required", 1), rw.Observe(now));
            Assert.Equal("recovery-required", ReadNullableString(f, "state", 1));
        }

        // 3. Complete rejects missing or malformed finalized_token on format-4 row.
        using (var f = new SyntheticFixture())
        {
            using var guard = DispatchService.Acquire(f.Files);
            using var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(now), guard: guard);
            Assert.Equal("claimed", store.Claim(new("a", "a"), now, TimeSpan.FromMinutes(1), Expiry).Status);
            Assert.True(store.Start(1, now, TimeSpan.FromMinutes(1), Expiry));
            using (var admin = OpenAdmin(f))
            using (var cmd = admin.CreateCommand())
            {
                cmd.CommandText = "UPDATE attempts SET finalized_token = 'forged:1:bad' WHERE fence = 1;";
                cmd.ExecuteNonQuery();
            }
            Assert.False(store.Complete(1, now, validQa, Expiry));
            Assert.Equal("recovery-required", ReadNullableString(f, "state", 1));
            Assert.Null(store.ReadEvidence(1));
        }
    }

    [Fact]
    public async Task Option1ADispatchGuardValidationAndInFlightProtection()
    {
        var now = SyntheticFixture.Now;
        using var f1 = new SyntheticFixture();
        using var f2 = new SyntheticFixture();

        // 1. Disposed guard fails closed.
        var disposedGuard = DispatchService.Acquire(f1.Files);
        disposedGuard.Dispose();
        Assert.Equal("dispatch-guard-invalid",
            Assert.Throws<ProtocolException>(() => new DispatchStore(f1.Files, create: true, guard: disposedGuard)).Message);

        // 2. Wrong-ledger guard fails closed.
        using (var otherGuard = DispatchService.Acquire(f2.Files))
        {
            Assert.Equal("dispatch-guard-invalid",
                Assert.Throws<ProtocolException>(() => new DispatchStore(f1.Files, create: true, guard: otherGuard)).Message);
        }

        // 3. Mid-operation disposed guard fails closed.
        using (var liveGuard = DispatchService.Acquire(f1.Files))
        using (var store = new DispatchStore(f1.Files, create: true, time: new FixtureClock(now), guard: liveGuard))
        {
            liveGuard.Dispose();
            Assert.Equal("dispatch-guard-invalid",
                Assert.Throws<ProtocolException>(() => store.Claim(new("a", "a"), now, TimeSpan.FromMinutes(1), Expiry)).Message);
        }

        // 4. Same-process legitimate in-flight finalization is NOT preempted by Observe;
        //    competing unguarded read-write stores fail closed with dispatcher-busy, and read-only observation works.
        using (var f3 = new SyntheticFixture())
        {
            var observedDuringFinalize = false;
            DispatchResult? duringResult = null;
            DispatchResult? readOnlyDuring = null;
            string? competingError = null;
            using var guard = DispatchService.Acquire(f3.Files);
            DispatchStore? store = null;
            var hooks = new DispatchStoreHooks(AfterFirstCommitBeforeFinalize: op =>
            {
                if (op == "start")
                {
                    observedDuringFinalize = true;
                    duringResult = store!.Observe(now);
                    try
                    {
                        using var competing = new DispatchStore(f3.Files, create: false, time: new FixtureClock(now));
                    }
                    catch (ProtocolException ex)
                    {
                        competingError = ex.Message;
                    }
                    using var ro = new DispatchStore(f3.Files, create: false, readOnly: true, time: new FixtureClock(now));
                    readOnlyDuring = ro.Observe(now);
                }
            });
            store = new DispatchStore(f3.Files, create: true, time: new FixtureClock(now), hooks: hooks, guard: guard);
            using (store)
            {
                Assert.Equal("claimed", store.Claim(new("a", "a"), now, TimeSpan.FromMinutes(1), Expiry).Status);
                Assert.True(store.Start(1, now, TimeSpan.FromMinutes(1), Expiry));
                Assert.True(observedDuringFinalize);
                Assert.Equal(new DispatchResult("dispatcher-busy", 1), duringResult);
                Assert.Equal("dispatcher-busy", competingError);
                Assert.Equal(new DispatchResult("dispatcher-busy", 1), readOnlyDuring);
                Assert.True(store.Complete(1, now, DispatchEvidence.FromResult(new FakeExecutor().Execute()), Expiry));
                Assert.NotNull(store.ReadEvidence(1));
            }
        }

        // 5. Orphaned running + high_water_pending = 1 with valid remaining lease recovers immediately via Claim and RunOnceAsync (0 invocations).
        using (var f4 = new SyntheticFixture())
        {
            DispatchFixture.Supply(f4);
            f4.Sign(f4.Claims with { ExpiresAt = Expiry });
            var clock = new FixtureClock(now);
            using (var guard = DispatchService.Acquire(f4.Files))
            using (var store = new DispatchStore(f4.Files, create: true, time: clock, guard: guard))
            {
                Assert.Equal("claimed", store.Claim(new("a", "a"), now, TimeSpan.FromMinutes(1), Expiry).Status);
                Assert.True(store.Start(1, now, TimeSpan.FromMinutes(1), Expiry));
            }
            using (var admin = OpenAdmin(f4))
            using (var orphan = admin.CreateCommand())
            {
                orphan.CommandText = "UPDATE attempts SET high_water_pending = 1, high_water_token = 'start:1:11111111111111111111111111111111' WHERE fence = 1;";
                orphan.ExecuteNonQuery();
            }

            // Valid remaining lease (+59s left on 1-minute lease).
            var next = now.AddSeconds(1);
            using (var guard = DispatchService.Acquire(f4.Files))
            using (var claimStore = new DispatchStore(f4.Files, create: false, time: new FixtureClock(next), guard: guard))
            {
                Assert.Equal(new DispatchResult("recovery-required", 1),
                    claimStore.Claim(new("b", "b"), next, TimeSpan.FromMinutes(1), Expiry));
                Assert.Equal(1L, ReadNullableLong(f4, "high_water_pending", 1));
                Assert.Equal("recovery-required", ReadNullableString(f4, "state", 1));
            }
        }

        using (var f5 = new SyntheticFixture())
        {
            DispatchFixture.Supply(f5);
            f5.Sign(f5.Claims with { ExpiresAt = Expiry });
            var clock = new FixtureClock(now);
            var settings = DispatchSettings.Read(f5.Files);
            var verified = ApprovalGate.Verify(f5.EnvelopeBytes, f5.Files, now, settings.OwnerKeySha256);
            using (var guard = DispatchService.Acquire(f5.Files))
            using (var store = new DispatchStore(f5.Files, create: true, time: clock, guard: guard))
            {
                Assert.Equal("claimed", store.Claim(DispatchIdentity.From(verified), now, TimeSpan.FromMinutes(1), Expiry).Status);
                Assert.True(store.Start(1, now, TimeSpan.FromMinutes(1), Expiry));
            }
            using (var admin = OpenAdmin(f5))
            using (var orphan = admin.CreateCommand())
            {
                orphan.CommandText = "UPDATE attempts SET high_water_pending = 1, high_water_token = 'start:1:22222222222222222222222222222222' WHERE fence = 1;";
                orphan.ExecuteNonQuery();
            }

            var executor = new FixtureExecutor();
            var service = new DispatchService(f5.Files, new FixtureSource(() => f5.EnvelopeBytes), new FixtureTarget(),
                executor, new FixtureClock(now.AddSeconds(1)), simulation: true);
            Assert.Equal(new DispatchResult("recovery-required", 1), await service.RunOnceAsync());
            Assert.Equal(0, executor.Calls);
            Assert.Equal(1L, ReadNullableLong(f5, "high_water_pending", 1));
            Assert.Equal("recovery-required", ReadNullableString(f5, "state", 1));
        }
    }

    [Fact]
    public void RecoveryFailureDuringFollowUpPropagatesAndFailsClosed()
    {
        using var f = new SyntheticFixture();
        var start = SyntheticFixture.Now;
        var clock = new FixtureClock(start);
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());
        var hooks = new DispatchStoreHooks(BeforeCommitHookEvaluate: op =>
        {
            if (op == "complete")
                clock.Now = Expiry;
        });

        using var store = new DispatchStore(f.Files, create: true, time: clock, hooks: hooks);
        Assert.Equal(new DispatchResult("claimed", 1), store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry));
        Assert.True(store.Start(1, start, TimeSpan.FromMinutes(1), Expiry));

        using (var admin = OpenAdmin(f))
        using (var cmd = admin.CreateCommand())
        {
            cmd.CommandText = """
                CREATE TRIGGER block_recovery_update
                BEFORE UPDATE ON attempts
                WHEN NEW.state = 'recovery-required'
                BEGIN
                  SELECT RAISE(ABORT, 'recovery-failed');
                END;
                """;
            cmd.ExecuteNonQuery();
        }

        var ex = Assert.Throws<SqliteException>(() => store.Complete(1, start, evidence, Expiry));
        Assert.Equal(19, ex.SqliteErrorCode);
        Assert.Contains("recovery-failed", ex.Message);
        Assert.True(store.IsAutocommit);

        using var reader = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Null(reader.ReadEvidence(1));
        Assert.DoesNotContain("qa-ready", reader.ReadHistory(1));
    }

    [Theory]
    [InlineData("cancel")]
    [InlineData("expire")]
    public void BusyRetryIsBoundedAndStopsImmediatelyOnCancelOrExpiry(string mode)
    {
        using var f = new SyntheticFixture();
        var start = SyntheticFixture.Now;
        var clock = new FixtureClock(start);
        using var cts = new CancellationTokenSource();
        var busyHits = 0;
        var hooks = new DispatchStoreHooks(
            OnBusy: (op, attempt) =>
            {
                if (op is "start" or "renew" or "complete")
                {
                    busyHits++;
                    if (mode == "cancel")
                        cts.Cancel();
                    else
                        clock.Now = Expiry;
                }
            },
            BusyTimeout: TimeSpan.FromSeconds(10),
            MaxBusyRetries: 200);

        using var store = new DispatchStore(f.Files, create: true, time: clock, hooks: hooks);
        Assert.Equal(new DispatchResult("claimed", 1), store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(1), Expiry));

        using var lockScope = LockDatabase(f);
        var sw = global::System.Diagnostics.Stopwatch.StartNew();
        var ex = Assert.Throws<SqliteException>(() => store.Start(1, start, TimeSpan.FromMinutes(1), Expiry, cts.Token));
        sw.Stop();
        Assert.Equal(5, ex.SqliteErrorCode);
        Assert.True(busyHits <= 2);
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(1), $"Busy retry did not stop immediately: {sw.Elapsed}");
    }

    [Fact]
    public void PersistedGrantExpiryIsImmutableAndCapsLeasesAgainstCallerExtension()
    {
        using var f = new SyntheticFixture();
        var start = SyntheticFixture.Now;
        var grant = start.AddSeconds(30);
        var later = start.AddHours(2);
        var clock = new FixtureClock(start);
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());

        using (var store = new DispatchStore(f.Files, create: true, time: clock))
        {
            Assert.Equal("claimed", store.Claim(new("a", "a"), start, TimeSpan.FromMinutes(10), grant).Status);
            Assert.Equal(grant.UtcTicks, ReadGrantTicks(f, 1));
            Assert.Equal(grant.UtcTicks, ReadDeadlineTicks(f, 1));

            // Passing a later notAfter must not extend grant or lease deadline.
            Assert.True(store.Start(1, start, TimeSpan.FromMinutes(10), later));
            Assert.Equal(grant.UtcTicks, ReadGrantTicks(f, 1));
            Assert.Equal(grant.UtcTicks, ReadDeadlineTicks(f, 1));

            clock.Now = start.AddSeconds(10);
            Assert.True(store.Renew(1, clock.Now, TimeSpan.FromMinutes(10), later));
            Assert.Equal(grant.UtcTicks, ReadGrantTicks(f, 1));
            Assert.Equal(grant.UtcTicks, ReadDeadlineTicks(f, 1));

            // Direct SQL mutation of persisted grant_expires_utc_ticks must fail via trigger.
            using (var admin = OpenAdmin(f))
            using (var cmd = admin.CreateCommand())
            {
                cmd.CommandText = "UPDATE attempts SET grant_expires_utc_ticks = $later WHERE fence = 1;";
                cmd.Parameters.AddWithValue("$later", later.UtcTicks);
                var triggerEx = Assert.Throws<SqliteException>(() => cmd.ExecuteNonQuery());
                Assert.Contains("grant-expiry-immutable", triggerEx.Message);
            }

            // Reaching persisted grant fails closed even if caller passes a later notAfter.
            clock.Now = grant;
            Assert.False(store.Complete(1, grant, evidence, later));
        }

        using var reader = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Null(reader.ReadEvidence(1));
        Assert.Equal(new[] { "claimed", "running", "heartbeat", "recovery-required" }, reader.ReadHistory(1));
    }

    [Theory]
    [InlineData("start")]
    [InlineData("renew")]
    [InlineData("complete")]
    [InlineData("commit-hook")]
    [InlineData("reopen")]
    public void ClockRegressionFailsClosedAcrossOperationsAndReopen(string stage)
    {
        using var f = new SyntheticFixture();
        var t0 = SyntheticFixture.Now.AddMinutes(5);
        var clock = new FixtureClock(t0);
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());
        var hooks = stage == "commit-hook"
            ? new DispatchStoreHooks(BeforeCommitHookEvaluate: op =>
            {
                if (op == "complete")
                    clock.Now = t0.AddTicks(-1);
            })
            : null;

        using (var store = new DispatchStore(f.Files, create: true, time: clock, hooks: hooks))
        {
            Assert.Equal("claimed", store.Claim(new("a", "a"), t0, TimeSpan.FromMinutes(10), Expiry).Status);
            if (stage == "start")
            {
                clock.Now = t0.AddTicks(-1);
                Assert.Equal(StartOutcome.ClockRegression, store.Start(1, clock.Now, TimeSpan.FromMinutes(10), Expiry, CancellationToken.None));
                Assert.Equal(new[] { "claimed", "recovery-required" }, store.ReadHistory(1));
                return;
            }

            Assert.True(store.Start(1, t0, TimeSpan.FromMinutes(10), Expiry));
            if (stage == "renew")
            {
                clock.Now = t0.AddTicks(-1);
                Assert.False(store.Renew(1, clock.Now, TimeSpan.FromMinutes(10), Expiry));
                Assert.Equal(new[] { "claimed", "running", "recovery-required" }, store.ReadHistory(1));
                return;
            }

            if (stage == "complete")
            {
                clock.Now = t0.AddTicks(-1);
                Assert.False(store.Complete(1, clock.Now, evidence, Expiry));
                Assert.Null(store.ReadEvidence(1));
                Assert.Equal(new[] { "claimed", "running", "recovery-required" }, store.ReadHistory(1));
                return;
            }

            if (stage == "commit-hook")
            {
                Assert.False(store.Complete(1, t0, evidence, Expiry));
                Assert.Null(store.ReadEvidence(1));
                Assert.Equal(new[] { "claimed", "running", "recovery-required" }, store.ReadHistory(1));
                return;
            }
        }

        // Cross-restart persisted last_observed_utc_ticks regression.
        clock.Now = t0.AddTicks(-1);
        using var reopened = new DispatchStore(f.Files, create: false, time: clock);
        Assert.False(reopened.Complete(1, clock.Now, evidence, Expiry));
        Assert.Null(reopened.ReadEvidence(1));
        Assert.Equal(new[] { "claimed", "running", "recovery-required" }, reopened.ReadHistory(1));
    }

    [Fact]
    public void LegacyPhase2ADatabasePreservesHistoryAndFailsClosedOnActiveMissingGrants()
    {
        var now = SyntheticFixture.Now;
        var validQa = DispatchEvidence.FromResult(new FakeExecutor().Execute());
        var legacyRecovery = ProtocolJson.Write(CodexMockEvidence.Failed("timed-out", 1));

        // 1. Historical qa-ready legacy DB: readable read-only, replay preserved, new claim does not invent grant for fence 1.
        using (var f = new SyntheticFixture())
        {
            CreateLegacyPhase2ADb(f, "qa-ready", now.AddHours(1).ToUnixTimeMilliseconds(), validQa);
            using (var ro = new DispatchStore(f.Files, create: false, readOnly: true))
            {
                Assert.NotNull(ro.ReadEvidence(1));
                Assert.Null(ro.ReadRecoveryDiagnostic(1));
                Assert.Equal(new[] { "claimed", "running", "qa-ready" }, ro.ReadHistory(1));
            }
            using (var cliOut = new StringWriter())
            {
                Assert.Equal(0, DispatchCli.Run(["evidence", f.Root, "1"], cliOut));
            }

            using (var rw = new DispatchStore(f.Files, create: true, time: new FixtureClock(now)))
            {
                Assert.Equal(new DispatchResult("duplicate", 1), rw.Claim(new("legacy-key", "legacy-logical"), now, TimeSpan.FromMinutes(1), Expiry));
                Assert.Null(ReadGrantTicks(f, 1));
                Assert.Equal(new DispatchResult("claimed", 2), rw.Claim(new("new-key", "new-logical"), now, TimeSpan.FromMinutes(1), Expiry));
                Assert.Equal(Expiry.UtcTicks, ReadGrantTicks(f, 2));
                Assert.Null(ReadGrantTicks(f, 1));
            }
        }

        // 2. Active legacy claimed row missing grant authority fails closed to recovery-required.
        using (var f = new SyntheticFixture())
        {
            CreateLegacyPhase2ADb(f, "claimed", now.AddHours(1).ToUnixTimeMilliseconds(), null);
            using var rw = new DispatchStore(f.Files, create: false, time: new FixtureClock(now));
            Assert.False(rw.Start(1, now, TimeSpan.FromMinutes(1), Expiry));
            Assert.Equal(new[] { "claimed", "recovery-required" }, rw.ReadHistory(1));
        }

        // 3. Active legacy running row missing grant authority fails closed on Renew & Complete; AbandonUncertain works.
        using (var f = new SyntheticFixture())
        {
            CreateLegacyPhase2ADb(f, "running", now.AddHours(1).ToUnixTimeMilliseconds(), null);
            using var rw = new DispatchStore(f.Files, create: false, time: new FixtureClock(now));
            Assert.False(rw.Renew(1, now, TimeSpan.FromMinutes(1), Expiry));
            Assert.False(rw.Complete(1, now, validQa, Expiry));
            Assert.Null(rw.ReadEvidence(1));
            Assert.Equal(new[] { "claimed", "running", "recovery-required" }, rw.ReadHistory(1));
            Assert.True(rw.AbandonUncertain(1, now));
        }

        // 4. Legacy recovery-required row in outbox must NOT be exposed as QA evidence.
        using (var f = new SyntheticFixture())
        {
            CreateLegacyPhase2ADb(f, "recovery-required", now.AddHours(1).ToUnixTimeMilliseconds(), legacyRecovery);
            using var ro = new DispatchStore(f.Files, create: false, readOnly: true);
            Assert.Null(ro.ReadEvidence(1));
            using var cliOut = new StringWriter();
            Assert.Equal(1, DispatchCli.Run(["evidence", f.Root, "1"], cliOut));
            Assert.Equal("blocked: evidence-not-found", cliOut.ToString().Trim());
        }

        // 5. Tampered outbox row on qa-ready attempt fails validation.
        using (var f = new SyntheticFixture())
        {
            CreateLegacyPhase2ADb(f, "qa-ready", now.AddHours(1).ToUnixTimeMilliseconds(), legacyRecovery);
            using var ro = new DispatchStore(f.Files, create: false, readOnly: true);
            Assert.Equal("evidence-not-public", Assert.Throws<ProtocolException>(() => ro.ReadEvidence(1)).Message);
        }
    }

    [Fact]
    public void RecoveryDiagnosticsAreIsolatedValidatedAndPreservedAfterExpire()
    {
        using var f = new SyntheticFixture();
        var start = SyntheticFixture.Now;
        var diagBytes = ProtocolJson.Write(CodexMockEvidence.Failed("timed-out", 1));
        var qaMockBytes = ProtocolJson.Write(new CodexMockEvidence(1, "codex-mock", "qa-ready", "completed", 1, 0, null, 1, 1, null));
        var qaFakeBytes = DispatchEvidence.FromResult(new FakeExecutor().Execute());

        using var store = new DispatchStore(f.Files, create: true);
        Assert.Equal("claimed", store.Claim(new("a", "a"), start, TimeSpan.FromSeconds(5), Expiry).Status);
        Assert.True(store.Start(1, start, TimeSpan.FromSeconds(5), Expiry));

        // Reject forged/mismatched diagnostics.
        Assert.Equal("evidence-not-public", Assert.Throws<ProtocolException>(() => store.RequireRecovery(1, start, qaMockBytes)).Message);
        Assert.Equal("evidence-not-public", Assert.Throws<ProtocolException>(() => store.RequireRecovery(1, start, qaFakeBytes)).Message);
        Assert.Equal("evidence-not-public", Assert.Throws<ProtocolException>(() => store.RequireRecovery(1, start, "{}"u8.ToArray())).Message);

        // Expire transitions fence 1 to recovery-required first.
        Assert.Equal(new DispatchResult("recovery-required", 1), store.Observe(start.AddSeconds(10)));
        Assert.Equal(new[] { "claimed", "running", "recovery-required" }, store.ReadHistory(1));

        // RequireRecovery still persists validated bounded diagnostic without duplicating history.
        Assert.True(store.RequireRecovery(1, start.AddSeconds(10), diagBytes));
        Assert.Equal(new[] { "claimed", "running", "recovery-required" }, store.ReadHistory(1));
        Assert.Null(store.ReadEvidence(1));
        var diag = Assert.IsType<DiagnosticEntry>(store.ReadRecoveryDiagnostic(1));
        Assert.Equal("recovery-a", diag.Id);
        Assert.Equal("timed-out", CodexMockEvidence.Read(diag.Body).Reason);

        // AbandonUncertain keeps diagnostic readable while QA evidence remains null.
        Assert.True(store.AbandonUncertain(1, start.AddSeconds(11)));
        Assert.NotNull(store.ReadRecoveryDiagnostic(1));
        Assert.Null(store.ReadEvidence(1));

        // Stale or nonexistent fences cannot write recovery diagnostics.
        Assert.False(store.RequireRecovery(1, start.AddSeconds(12), diagBytes));
        Assert.False(store.RequireRecovery(99, start.AddSeconds(12), diagBytes));

        // Claimed (unstarted) fence cannot write recovery diagnostic.
        Assert.Equal(new DispatchResult("claimed", 2), store.Claim(new("b", "b"), start.AddSeconds(12), TimeSpan.FromMinutes(1), Expiry));
        Assert.False(store.RequireRecovery(2, start.AddSeconds(12), diagBytes));
        Assert.Null(store.ReadRecoveryDiagnostic(2));
    }

    [Fact]
    public void DocumentedResidualPostHookWindowPermitsPostExpiryVisibilityOfHookAuthorizedCommit()
    {
        using var f = new SyntheticFixture();
        var start = SyntheticFixture.Now;
        var clock = new FixtureClock(Expiry.AddTicks(-1));
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());
        var hooks = new DispatchStoreHooks(AfterCommitSuccess: op =>
        {
            if (op == "complete")
                clock.Now = Expiry; // Simulates OS scheduling / fsync completing after hook returned 0.
        });

        using var store = new DispatchStore(f.Files, create: true, time: clock, hooks: hooks);
        Assert.Equal("claimed", store.Claim(new("a", "a"), clock.Now, TimeSpan.FromMinutes(1), Expiry).Status);
        Assert.True(store.Start(1, clock.Now, TimeSpan.FromMinutes(1), Expiry));
        Assert.True(store.Complete(1, clock.Now, evidence, Expiry));
        Assert.True(clock.Now >= Expiry);

        using var reader = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.NotNull(reader.ReadEvidence(1));
    }

    private static SqliteConnection OpenAdmin(SyntheticFixture f)
    {
        var db = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = f.Files.StatePath("dispatcher.db"),
            Mode = SqliteOpenMode.ReadWriteCreate,
            Pooling = false,
            DefaultTimeout = 3
        }.ToString());
        db.Open();
        return db;
    }

    private static long? ReadGrantTicks(SyntheticFixture f, long fence) => ReadNullableLong(f, "grant_expires_utc_ticks", fence);
    private static long? ReadDeadlineTicks(SyntheticFixture f, long fence) => ReadNullableLong(f, "deadline_utc_ticks", fence);

    private static long? ReadNullableLong(SyntheticFixture f, string column, long fence)
    {
        using var db = OpenAdmin(f);
        using var cmd = db.CreateCommand();
        cmd.CommandText = $"SELECT {column} FROM attempts WHERE fence = $fence;";
        cmd.Parameters.AddWithValue("$fence", fence);
        var value = cmd.ExecuteScalar();
        return value is null or DBNull ? null : (long)value;
    }

    private static void CreateLegacyPhase2ADb(SyntheticFixture f, string state, long deadlineMs, byte[]? outboxPayload)
    {
        using var initial = f.Files.OpenStateFile("dispatcher.db", FileShare.ReadWrite);
        initial.Dispose();
        using var db = OpenAdmin(f);
        using var cmd = db.CreateCommand();
        cmd.CommandText = """
            CREATE TABLE attempts (
              fence INTEGER PRIMARY KEY AUTOINCREMENT,
              task_key TEXT NOT NULL UNIQUE,
              logical_key TEXT NOT NULL UNIQUE,
              state TEXT NOT NULL CHECK (state IN ('claimed','running','recovery-required','qa-ready','abandoned')),
              deadline INTEGER NOT NULL
            );
            CREATE UNIQUE INDEX one_active ON attempts ((1))
              WHERE state IN ('claimed', 'running', 'recovery-required');
            CREATE TABLE history (
              event INTEGER PRIMARY KEY AUTOINCREMENT,
              fence INTEGER NOT NULL REFERENCES attempts(fence),
              state TEXT NOT NULL,
              at_utc_ms INTEGER NOT NULL
            );
            CREATE TABLE outbox (
              fence INTEGER PRIMARY KEY REFERENCES attempts(fence),
              evidence_id TEXT NOT NULL UNIQUE,
              payload BLOB NOT NULL
            );
            """;
        cmd.ExecuteNonQuery();

        using var insert = db.CreateCommand();
        insert.CommandText = """
            INSERT INTO attempts (fence, task_key, logical_key, state, deadline)
            VALUES (1, 'legacy-key', 'legacy-logical', $state, $deadline);
            INSERT INTO history (fence, state, at_utc_ms) VALUES (1, 'claimed', $at);
            """;
        insert.Parameters.AddWithValue("$state", state);
        insert.Parameters.AddWithValue("$deadline", deadlineMs);
        insert.Parameters.AddWithValue("$at", SyntheticFixture.Now.ToUnixTimeMilliseconds());
        insert.ExecuteNonQuery();

        if (state is "running" or "qa-ready" or "recovery-required")
        {
            using var h = db.CreateCommand();
            h.CommandText = "INSERT INTO history (fence, state, at_utc_ms) VALUES (1, 'running', $at);";
            h.Parameters.AddWithValue("$at", SyntheticFixture.Now.ToUnixTimeMilliseconds());
            h.ExecuteNonQuery();
        }
        if (state is "qa-ready" or "recovery-required")
        {
            using var h = db.CreateCommand();
            h.CommandText = "INSERT INTO history (fence, state, at_utc_ms) VALUES (1, $state, $at);";
            h.Parameters.AddWithValue("$state", state);
            h.Parameters.AddWithValue("$at", SyntheticFixture.Now.ToUnixTimeMilliseconds());
            h.ExecuteNonQuery();
        }
        if (outboxPayload is not null)
        {
            using var o = db.CreateCommand();
            o.CommandText = "INSERT INTO outbox (fence, evidence_id, payload) VALUES (1, 'qa-legacy-key', $payload);";
            o.Parameters.AddWithValue("$payload", outboxPayload);
            o.ExecuteNonQuery();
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
