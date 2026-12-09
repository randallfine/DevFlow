using DevFlow.Dispatcher;
using DevFlow.Protocol;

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
}
