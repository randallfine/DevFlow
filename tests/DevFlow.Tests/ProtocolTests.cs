using DevFlow.Protocol;
using System.Text;

namespace DevFlow.Tests;

public sealed class ProtocolTests
{
    [Fact]
    public void SignedApprovalBindsExactBytesAndHasStableKey()
    {
        using var f = new SyntheticFixture();
        var approved = Verify(f);

        Assert.Equal(approved.ExecutionKey, Verify(f).ExecutionKey);
        Assert.Equal("simulation", approved.Mode);
        var edited = f.EnvelopeBytes.Append((byte)' ').ToArray();
        Reject("inactive-or-edited-task", () => ApprovalGate.Verify(edited, f.Files, SyntheticFixture.Now));
    }

    [Theory]
    [InlineData("version", "unknown-version")]
    [InlineData("revision", "invalid-task-identity")]
    [InlineData("effect", "effect-not-allowed")]
    [InlineData("inspect", "effect-not-allowed")]
    [InlineData("alias", "invalid-input-alias")]
    [InlineData("stop", "invalid-task-scope")]
    public void InvalidEnvelopeFailsEvenWhenSigned(string defect, string reason)
    {
        using var f = new SyntheticFixture();
        f.SetTask(defect switch
        {
            "version" => f.Task with { Version = 2 },
            "revision" => f.Task with { Revision = 0 },
            "effect" => f.Task with { AllowedEffects = ["publish-real-data"] },
            "inspect" => f.Task with { AllowedEffects = ["simulate-work"] },
            "alias" => f.Task with { RequiredInputs = ["../other"] },
            _ => f.Task with { StopCondition = "continue" }
        });
        f.PublishApproval();
        Reject(reason, () => Verify(f));
    }

    [Theory]
    [InlineData("{", "invalid-document")]
    [InlineData("{\"version\":1,\"version\":2}", "duplicate-property")]
    [InlineData("{\"unrecognized\":true}", "invalid-document")]
    [InlineData("{}", "invalid-document")]
    public void MalformedOrAmbiguousEnvelopeIsRejected(string input, string reason)
    {
        using var f = new SyntheticFixture();
        Reject(reason, () => ApprovalGate.Verify(Encoding.UTF8.GetBytes(input), f.Files, SyntheticFixture.Now));
    }

    [Theory]
    [InlineData("draft")]
    [InlineData("repository")]
    [InlineData("commit")]
    [InlineData("revision")]
    [InlineData("digest")]
    [InlineData("effects")]
    [InlineData("expiry")]
    [InlineData("mode")]
    public void WrongSignedClaimsAreRejected(string defect)
    {
        using var f = new SyntheticFixture();
        var claims = f.Claims;
        f.Sign(defect switch
        {
            "draft" => claims with { Decision = "draft" },
            "repository" => claims with { Repository = "example/other" },
            "commit" => claims with { Commit = new string('2', 40) },
            "revision" => claims with { Revision = 2 },
            "digest" => claims with { Digest = new string('f', 64) },
            "effects" => claims with { AllowedEffects = ["simulate-work"] },
            "mode" => claims with { Mode = "owner" },
            _ => claims with { ExpiresAt = SyntheticFixture.Now }
        });
        Reject("approval-not-current", () => Verify(f));
    }

    [Fact]
    public void RevokedApprovalAndInvalidSignatureFailClosed()
    {
        using var f = new SyntheticFixture();
        f.Write("policy.json", f.Policy with { RevokedApprovalIds = [f.Policy.ApprovalId] });
        Reject("approval-revoked", () => Verify(f));
        f.Write("policy.json", f.Policy);
        f.Write("approval.json", new SignedApproval(Convert.ToBase64String(ProtocolJson.Write(f.Claims)),
            Convert.ToBase64String(new byte[64])));
        Reject("invalid-owner-signature", () => Verify(f));
        File.Delete(Path.Combine(f.Root, "approval.json"));
        Assert.Throws<FileNotFoundException>(() => Verify(f));
    }

    [Fact]
    public void LocalPolicyMustAllowEverySideEffect()
    {
        using var f = new SyntheticFixture();
        f.Write("policy.json", f.Policy with { AllowedEffects = ["inspect-input"] });
        Reject("effect-not-allowed", () => Verify(f));
    }

    [Fact]
    public void ReceiptBlocksThenResumesOnceAndReplaysWithoutWork()
    {
        using var f = new SyntheticFixture();
        var task = Verify(f);
        var runner = new Simulation(true);

        Assert.Equal("input-or-receipt-unavailable", runner.RunOnce(task, f.Files).Reason);
        Assert.Equal(0, runner.FakeRuns);
        f.SupplyInput();
        Assert.Equal(new[] { TaskState.Claimed, TaskState.Running, TaskState.QaReady }, runner.RunOnce(task, f.Files).Trace);
        Assert.Equal("duplicate", runner.RunOnce(Verify(f), f.Files).Reason);
        Assert.Equal(new[] { TaskState.Claimed, TaskState.Running, TaskState.QaReady, TaskState.Accepted, TaskState.Done },
            runner.QaDecision(task, true).Trace);
        Assert.Equal(1, runner.FakeRuns);
    }

    [Fact]
    public void ReceiptRejectsChangedContentAndWrongRevision()
    {
        using var f = new SyntheticFixture();
        var task = Verify(f);
        f.SupplyInput();
        f.WriteBytes("inputs/sample-input", "edited"u8.ToArray());
        Reject("input-digest-mismatch", () => ApprovalGate.VerifyInputs(task, f.Files));
        f.SupplyInput();
        f.SetTask(f.Task with { Revision = 2 });
        f.PublishApproval();
        Reject("receipt-mismatched", () => ApprovalGate.VerifyInputs(Verify(f), f.Files));
    }

    [Fact]
    public void OwnerFilesRejectSharedFilesSymbolicLinksAndTrackedDirectories()
    {
        if (OperatingSystem.IsWindows())
            return;
        using var f = new SyntheticFixture();
        var file = Path.Combine(f.Root, "approval.json");
        File.SetUnixFileMode(file, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.GroupRead);
        Reject("owner-storage-not-private", () => Verify(f));
        File.Move(file, file + ".original");
        File.CreateSymbolicLink(file, file + ".original");
        Reject("unsafe-owner-storage-path", () => Verify(f));
        Directory.CreateDirectory(Path.Combine(f.Root, ".git"));
        Reject("owner-storage-in-checkout", () => new OwnerFiles(f.Root));
    }

    [Fact]
    public void ReworkNeedsNewSignedRevisionAndOnlyOneTaskCanBeActive()
    {
        using var f = new SyntheticFixture();
        f.SupplyInput();
        var first = Verify(f);
        var runner = new Simulation(true);
        Assert.Equal(TaskState.QaReady, runner.RunOnce(first, f.Files).State);

        f.SetTask(f.Task with { Revision = 2 });
        Reject("inactive-or-edited-task", () => Verify(f));
        f.PublishApproval();
        f.SupplyInput();
        var second = Verify(f);
        Assert.Equal("another-task-active", runner.RunOnce(second, f.Files).Reason);
        Assert.Equal(TaskState.Rework, runner.QaDecision(first, false).State);
        Assert.Equal("duplicate", runner.RunOnce(first, f.Files).Reason);
        Assert.Equal(TaskState.QaReady, runner.RunOnce(second, f.Files).State);
        Assert.Equal(2, runner.FakeRuns);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(null)]
    public void MissingAllowancePausesWithoutAnyFakeWork(bool? allowance)
    {
        using var f = new SyntheticFixture();
        f.SupplyInput();
        var task = Verify(f);
        var runner = new Simulation(allowance);
        Assert.Equal("allowance-unavailable", runner.RunOnce(task, f.Files).Reason);
        Assert.Equal(TaskState.Cancelled, runner.Cancel(task).State);
        Assert.Equal("duplicate", runner.RunOnce(task, f.Files).Reason);
        Assert.Equal(0, runner.FakeRuns);
    }

    [Fact]
    public void PublicationGateRejectsUnknownFieldsAndPrivateValues()
    {
        using var output = new StringWriter();
        Assert.Equal(0, ProtocolCli.Run(["demo"], output));
        var evidence = output.ToString().Split('\n').Single(line => line.StartsWith('{'));
        EvidenceGate.Verify(Encoding.UTF8.GetBytes(evidence));
        Reject("invalid-document", () => EvidenceGate.Verify(Encoding.UTF8.GetBytes(
            "{\"privatePath\":\"/example/not-for-publication\"," + evidence[1..])));
        Reject("evidence-not-public", () => EvidenceGate.Verify(Encoding.UTF8.GetBytes(
            evidence.Replace("demo-task", "other-task", StringComparison.Ordinal))));
    }

    private static VerifiedTask Verify(SyntheticFixture fixture) =>
        ApprovalGate.Verify(fixture.EnvelopeBytes, fixture.Files, SyntheticFixture.Now);

    private static void Reject(string message, Action action) =>
        Assert.Equal(message, Assert.Throws<ProtocolException>(action).Message);
}
