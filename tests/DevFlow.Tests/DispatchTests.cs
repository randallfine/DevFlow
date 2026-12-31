using System.Text;
using System.Text.Json;
using DevFlow.Dispatcher;
using DevFlow.Protocol;

namespace DevFlow.Tests;

internal sealed class FixtureSource(Func<byte[]> read) : IEnvelopeSource
{
    public byte[] Read(IssueSource source) => read();
}

internal sealed class FixtureTarget(Action? verify = null) : IDispatchTarget
{
    public void Verify(TaskEnvelope task) => verify?.Invoke();
}

internal sealed class FixtureClock(DateTimeOffset now) : TimeProvider
{
    public DateTimeOffset Now { get; set; } = now;
    public override DateTimeOffset GetUtcNow() => Now;
}

internal sealed class FixtureExecutor(Func<ExecutionResult>? execute = null) : IAgentExecutor
{
    public ExecutorCapability Capability => new FakeExecutor().Capability;
    public int Calls { get; private set; }
    public Task<ExecutionResult> ExecuteAsync(ApprovedReview? review, CancellationToken token)
    {
        Calls++;
        return execute is null ? new FakeExecutor().ExecuteAsync(review, token) : Task.Run(execute, token);
    }
}

internal static class DispatchFixture
{
    public static IssueSource Issue => new("example/devflow-fixture", 11, 42, SyntheticFixture.Now, 1);
    public static DispatchSettings Settings(SyntheticFixture f) => new(1, Issue with { Revision = f.Task.Revision },
        ProtocolJson.Digest(Encoding.UTF8.GetBytes(f.Policy.PublicKeyPem)),
        "fake", "synthetic", "synthetic-only", "unknown", 0);

    public static void Supply(SyntheticFixture fixture)
    {
        fixture.Write("dispatch.json", Settings(fixture));
        fixture.WriteBytes("envelope.json", fixture.EnvelopeBytes);
        fixture.SupplyInput();
    }
}

public sealed class DispatchTests
{
    [Fact]
    public void ExactIssueRejectsWrongCommentIssueTimestampRevisionAndAmbiguity()
    {
        using var f = new SyntheticFixture();
        var pin = DispatchFixture.Issue;
        var body = Encoding.UTF8.GetString(f.EnvelopeBytes);
        var issue = "https://api.github.com/repos/example/devflow-fixture/issues/11";
        byte[] Metadata(long comment, string url, DateTimeOffset time) =>
            JsonSerializer.SerializeToUtf8Bytes(new { id = comment, issue_url = url, updated_at = time, body });

        Assert.Equal(f.EnvelopeBytes, GitHubIssueSource.ParseMetadata(Metadata(42, issue, pin.UpdatedAt), pin));
        Reject("issue-pin-mismatch", () => GitHubIssueSource.ParseMetadata(Metadata(41, issue, pin.UpdatedAt), pin));
        Reject("issue-pin-mismatch", () => GitHubIssueSource.ParseMetadata(Metadata(42, issue + "1", pin.UpdatedAt), pin));
        Reject("issue-pin-mismatch", () => GitHubIssueSource.ParseMetadata(Metadata(42, issue, pin.UpdatedAt.AddSeconds(1)), pin));
        Reject("issue-revision-mismatch", () => GitHubIssueSource.ParseMetadata(Metadata(42, issue, pin.UpdatedAt), pin with { Revision = 2 }));
        Reject("issue-pin-mismatch", () => GitHubIssueSource.ParseMetadata("{\"id\":42,\"id\":41}"u8.ToArray(), pin));
    }

    [Fact]
    public void DryRunDoesNotWriteAndRestartReplaysWithIdenticalOutbox()
    {
        using var f = new SyntheticFixture();
        DispatchFixture.Supply(f);
        var executor = new FixtureExecutor();
        var now = new FixtureClock(SyntheticFixture.Now);
        var service = Service(f, executor, now);
        service.Preflight();
        Assert.False(File.Exists(f.Files.StatePath("dispatcher.db")));
        Assert.False(File.Exists(f.Files.StatePath("dispatch.lock")));

        Assert.Equal(new DispatchResult("qa-ready", 1), service.RunOnce());
        var restarted = Service(f, executor, now);
        Assert.Equal(new DispatchResult("duplicate", 1), restarted.RunOnce());
        Assert.Equal(1, executor.Calls);
        using var store = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Equal(new[] { "claimed", "running", "qa-ready" }, store.ReadHistory(1));
        var evidence = Assert.IsType<OutboxEntry>(store.ReadEvidence(1));
        Assert.Equal(1, DispatchEvidence.Validate(evidence.Body).FakeCalls);
        using var reopened = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Equal(evidence.Id, reopened.ReadEvidence(1)!.Id);
        Assert.Equal(evidence.Body, reopened.ReadEvidence(1)!.Body);
    }

    [Theory]
    [InlineData("revoked", "approval-revoked")]
    [InlineData("changed-input", "input-digest-mismatch")]
    [InlineData("changed-receipt", "dispatch-preflight-changed")]
    [InlineData("changed-source", "inactive-or-edited-task")]
    public void RevalidatesClaimImmediatelyBeforeWork(string change, string reason)
    {
        using var f = new SyntheticFixture();
        DispatchFixture.Supply(f);
        var reads = 0;
        var executor = new FixtureExecutor();
        var source = new FixtureSource(() =>
        {
            if (++reads == 2)
            {
                if (change == "revoked")
                    f.Write("policy.json", f.Policy with { RevokedApprovalIds = [f.Policy.ApprovalId] });
                if (change is "changed-input" or "changed-receipt")
                {
                    var different = "another synthetic input"u8.ToArray();
                    f.WriteBytes("inputs/sample-input", different);
                    if (change == "changed-receipt")
                        f.Write("receipt.json", new InputReceipt(1, f.Task.TaskId, f.Task.Revision, f.Policy.Digest,
                            [new("sample-input", ProtocolJson.Digest(different))]));
                }
                if (change == "changed-source")
                    return [..f.EnvelopeBytes, (byte)' '];
            }
            return f.EnvelopeBytes;
        });
        var service = new DispatchService(f.Files, source, new FixtureTarget(), executor, new FixtureClock(SyntheticFixture.Now), simulation: true);
        Reject(reason, () => service.RunOnce());
        Assert.Equal(0, executor.Calls);
        using var store = new DispatchStore(f.Files, create: false);
        Assert.Null(store.Observe(SyntheticFixture.Now));
        Assert.Null(store.ReadEvidence(1));
    }

    [Fact]
    public void OwnerKeyPinIsIndependentAndSimulationApprovalCannotDispatchAsOwner()
    {
        using var f = new SyntheticFixture();
        DispatchFixture.Supply(f);
        var service = new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
            new FakeExecutor(), new FixtureClock(SyntheticFixture.Now));
        Reject("dispatch-approval-mode-invalid", () => service.Preflight());
        f.Write("dispatch.json", DispatchFixture.Settings(f) with { OwnerKeySha256 = new string('a', 64) });
        Reject("owner-key-pin-mismatch", () => service.Preflight());
    }

    [Fact]
    public void ProviderPolicyAndEvidenceRejectUnauthorizedOrUnsafeValues()
    {
        using var f = new SyntheticFixture();
        var settings = DispatchFixture.Settings(f);
        var real = new ExecutorCapability("example", "synthetic", "synthetic-only", true);
        Reject("executor-not-authorized", () => ExecutionPolicy.Verify(settings, real));
        Reject("ai-allowance-unavailable", () => ExecutionPolicy.Verify(settings with { Provider = "example" }, real));
        Reject("real-executor-disabled", () => ExecutionPolicy.Verify(settings with { Provider = "example", Allowance = "included" }, real));
        Reject("executor-not-authorized", () => ExecutionPolicy.Verify(settings with { Role = "different" }, new FakeExecutor().Capability));
        Reject("executor-not-authorized", () => ExecutionPolicy.Verify(settings with { DataAccess = "private" }, new FakeExecutor().Capability));
        Reject("dispatch-spend-or-allowance-invalid", () => ExecutionPolicy.Verify(settings with { AdditionalSpendCents = 1 }, new FakeExecutor().Capability));
        ExecutionPolicy.Verify(settings, new FakeExecutor().Capability);
        Reject("evidence-not-public", () => DispatchEvidence.FromResult(new("unexpected text", 1, 0, 0)));
        Reject("invalid-document", () => DispatchEvidence.Validate("""
            {"version":1,"mode":"synthetic","outcome":"qa-ready","fakeCalls":1,"aiCalls":0,"additionalSpendCents":0,"privatePath":"secret"}
            """u8.ToArray()));
    }

    [Fact]
    public void ExecutorExceptionRequiresRecoveryAndNeverRetriesThatRevision()
    {
        using var f = new SyntheticFixture();
        DispatchFixture.Supply(f);
        var executor = new FixtureExecutor(() => throw new InvalidOperationException("private detail"));
        var now = new FixtureClock(SyntheticFixture.Now);
        Assert.Equal(new DispatchResult("recovery-required", 1), Service(f, executor, now).RunOnce());
        Assert.Equal(new DispatchResult("recovery-required", 1), Service(f, executor, now).RunOnce());
        using (var store = new DispatchStore(f.Files, create: false))
        {
            Assert.False(store.AbandonUncertain(2, now.GetUtcNow()));
            Assert.True(store.AbandonUncertain(1, now.GetUtcNow()));
            Assert.Null(store.ReadEvidence(1));
        }
        Assert.Equal(new DispatchResult("duplicate", 1), Service(f, executor, now).RunOnce());
        Assert.Equal(1, executor.Calls);
    }

    [Fact]
    public void StaleLeaseFencesOldCompletionAndBlocksAnotherTaskUntilRecovery()
    {
        using var f = new SyntheticFixture();
        var now = SyntheticFixture.Now;
        var expiry = now.AddMinutes(10);
        using (var store = new DispatchStore(f.Files, create: true))
        {
            Assert.Equal(new DispatchResult("claimed", 1), store.Claim(new("aaa", "aa"), now, TimeSpan.FromSeconds(5), expiry));
            Assert.True(store.Start(1, now));
        }

        using var reopened = new DispatchStore(f.Files, create: false);
        var later = now.AddSeconds(6);
        Assert.Equal(new DispatchResult("recovery-required", 1),
            reopened.Claim(new("bbb", "bb"), later, TimeSpan.FromSeconds(5), expiry));
        Assert.False(reopened.Complete(1, later, DispatchEvidence.FromResult(new FakeExecutor().Execute())));
        Assert.Null(reopened.ReadEvidence(1));
        Assert.True(reopened.AbandonUncertain(1, later));
        Assert.Equal(new DispatchResult("duplicate", 1), reopened.Claim(new("aaa", "aa"), later, TimeSpan.FromSeconds(5), expiry));
        Assert.Equal(new DispatchResult("revision-conflict", 1), reopened.Claim(new("different", "aa"), later, TimeSpan.FromSeconds(5), expiry));
        Assert.Equal(new DispatchResult("claimed", 2), reopened.Claim(new("bbb", "bb"), later, TimeSpan.FromSeconds(5), expiry));
    }

    private static DispatchService Service(SyntheticFixture f, IAgentExecutor executor, TimeProvider clock) =>
        new(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(), executor, clock, simulation: true);

    private static void Reject(string message, Action action) =>
        Assert.Equal(message, Assert.Throws<ProtocolException>(action).Message);
}
