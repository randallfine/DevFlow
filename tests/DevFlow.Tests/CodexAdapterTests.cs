using System.Diagnostics;
using System.Text;
using DevFlow.Dispatcher;
using DevFlow.Protocol;
using Xunit.Abstractions;

namespace DevFlow.Tests;

public sealed class CodexAdapterTests(ITestOutputHelper output)
{
    private const string Success = """
        printf '%s\n' '{"type":"thread.started","thread_id":"discarded"}'
        printf '%s\n' '{"type":"turn.started"}'
        printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","text":"{\"readyCount\":1,\"pendingCount\":1}"}}'
        printf '%s\n' '{"type":"turn.completed","usage":{"input_tokens":12,"cached_input_tokens":0,"output_tokens":3}}'
        printf '%s\n' 'synthetic stderr canary must never be published' >&2
        """;

    [Fact]
    public async Task MockSubprocessUsesOnlyApprovedInputAndRestartDoesNotRepeat()
    {
        using var fixture = new SyntheticFixture();
        Supply(fixture);
        var workspace = Path.Combine(fixture.Root, "workspace");
        var mock = Mock(fixture, """
            [ "$*" = "--ask-for-approval never exec --sandbox read-only --skip-git-repo-check --ignore-user-config --ignore-rules --ephemeral --color never --json -" ] || exit 20
            [ "$HOME" = "$PWD" ] && [ "$CODEX_HOME" = "$PWD" ] && [ "$TMPDIR" = "$PWD" ] || exit 21
            [ -z "${OPENAI_API_KEY-}${CODEX_API_KEY-}${GH_TOKEN-}${GITHUB_TOKEN-}${SSH_AUTH_SOCK-}" ] || exit 22
            input=$(cat)
            case "$input" in *"Demo item A: ready. Demo item B: pending.") ;; *) exit 23;; esac
            printf 'invoked\n' >> calls
            """ + "\n" + Success);
        var runner = Service(fixture, mock);
        Assert.Equal(new DispatchResult("qa-ready", 1), await runner.RunOnceAsync());
        Assert.Equal(new DispatchResult("duplicate", 1), await Service(fixture, mock).RunOnceAsync());
        Assert.Single(File.ReadAllLines(Path.Combine(workspace, "calls")));

        using var report = new StringWriter();
        Assert.Equal(0, DispatchCli.Run(["evidence", fixture.Root, "1"], report));
        var evidence = CodexMockEvidence.Read(Encoding.UTF8.GetBytes(report.ToString()));
        Assert.Equal(1, evidence.MockInvocations);
        Assert.Equal(0, evidence.RealInvocations);
        Assert.Equal(12, evidence.InputTokens);
        Assert.Equal(3, evidence.OutputTokens);
        Assert.Null(evidence.Model);
        Assert.Null(evidence.CostCents);
        Assert.DoesNotContain("canary", report.ToString());
        Assert.DoesNotContain("discarded", report.ToString());
        output.WriteLine("mock subprocess: qa-ready → restarted duplicate; observed mock=1, real=0, mock tokens=12/3, model and cost unknown");
    }

    [Theory]
    [InlineData("quota", "printf '%s\\n' '{\"type\":\"error\",\"error\":{\"code\":\"insufficient_quota\",\"message\":\"private canary\"}}'; exit 2")]
    [InlineData("nonzero-exit", "exit 2")]
    [InlineData("malformed-result", "printf '%s\\n' 'unstructured private canary'")]
    [InlineData("unsafe-provider-event", "printf '%s\\n' '{\"type\":\"turn.started\"}' '{\"type\":\"item.completed\",\"item\":{\"type\":\"command_execution\"}}'")]
    [InlineData("output-limit", "head -c 70000 /dev/zero; sleep 20")]
    [InlineData("output-limit", "head -c 17000 /dev/zero >&2; sleep 20")]
    public async Task MockFailuresRequireRecoveryWithoutRetry(string reason, string script)
    {
        using var f = new SyntheticFixture();
        Supply(f);
        var mock = Mock(f, "cat >/dev/null\nprintf 'invoked\\n' >> calls\n" + script);
        var service = Service(f, mock);
        Assert.Equal(new DispatchResult("recovery-required", 1), await service.RunOnceAsync());
        Assert.Equal(new DispatchResult("recovery-required", 1), await service.RunOnceAsync());
        Assert.Single(File.ReadAllLines(Path.Combine(f.Root, "workspace", "calls")));
        using var db = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Null(db.ReadEvidence(1));
        using var cliOut = new StringWriter();
        Assert.Equal(1, DispatchCli.Run(["evidence", f.Root, "1"], cliOut));
        Assert.Equal("blocked: evidence-not-found", cliOut.ToString().Trim());
        var first = Assert.IsType<DiagnosticEntry>(db.ReadRecoveryDiagnostic(1));
        var evidence = CodexMockEvidence.Read(first.Body);
        Assert.Equal(reason, evidence.Reason);
        Assert.Equal(1, evidence.MockInvocations);
        Assert.Equal(0, evidence.RealInvocations);
        Assert.Null(evidence.InputTokens);
        Assert.Null(evidence.CostCents);
        Assert.DoesNotContain("canary", Encoding.UTF8.GetString(first.Body));
        output.WriteLine($"mock failure: {reason} → recovery-required; second attempt blocked; isolated diagnostic; real invocations=0");
    }

    [Theory]
    [InlineData("timeout")]
    [InlineData("cancel")]
    public async Task TimeoutAndCancellationTerminateSyntheticProcessTree(string action)
    {
        using var f = new SyntheticFixture();
        Supply(f, timeout: action == "timeout" ? 2 : 10);
        var mock = Mock(f, """
            cat >/dev/null
            sleep 20 &
            echo "$!" > child-pid
            wait
            """);
        using var stop = new CancellationTokenSource();
        var running = Service(f, mock).RunOnceAsync(stop.Token);
        var pidFile = Path.Combine(f.Root, "workspace", "child-pid");
        await Until(() => File.Exists(pidFile) && new FileInfo(pidFile).Length > 0);
        var pid = int.Parse(File.ReadAllText(pidFile), System.Globalization.CultureInfo.InvariantCulture);
        if (action == "cancel")
            stop.Cancel();
        Assert.Equal(new DispatchResult("recovery-required", 1), await running.WaitAsync(TimeSpan.FromSeconds(10)));
        await Until(() => !IsRunning(pid));
        using var store = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Null(store.ReadEvidence(1));
        using var cliOut = new StringWriter();
        Assert.Equal(1, DispatchCli.Run(["evidence", f.Root, "1"], cliOut));
        Assert.Equal("blocked: evidence-not-found", cliOut.ToString().Trim());
        var evidence = CodexMockEvidence.Read(Assert.IsType<DiagnosticEntry>(store.ReadRecoveryDiagnostic(1)).Body);
        Assert.Equal(action == "timeout" ? "timed-out" : "cancelled", evidence.Reason);
        Assert.Equal(0, evidence.RealInvocations);
        output.WriteLine($"mock {action}: subprocess and child stopped; recovery-required; isolated diagnostic; real invocations=0");
    }

    [Theory]
    [InlineData("provider")]
    [InlineData("role")]
    [InlineData("data")]
    [InlineData("commit")]
    [InlineData("digest")]
    [InlineData("invocations")]
    [InlineData("timeout")]
    [InlineData("spend")]
    [InlineData("effects")]
    [InlineData("expiry")]
    [InlineData("input")]
    public void SeparateSignatureBindsExactReviewAuthorization(string defect)
    {
        using var f = new SyntheticFixture();
        var claims = Supply(f);
        f.SignAdditional("codex-approval.json", defect switch
        {
            "provider" => claims with { Provider = "other" },
            "role" => claims with { Role = "code" },
            "data" => claims with { DataAccess = "private" },
            "commit" => claims with { Commit = new string('2', 40) },
            "digest" => claims with { Digest = new string('a', 64) },
            "invocations" => claims with { MaximumInvocations = 2 },
            "timeout" => claims with { TimeoutSeconds = 61 },
            "spend" => claims with { AdditionalSpendCents = 1 },
            "effects" => claims with { AllowedEffects = ["simulate-work"] },
            "expiry" => claims with { ExpiresAt = SyntheticFixture.Now },
            _ => claims with { InputSha256 = new string('f', 64) }
        });
        var verified = ApprovalGate.Verify(f.EnvelopeBytes, f.Files, SyntheticFixture.Now, DispatchSettings.Read(f.Files).OwnerKeySha256);
        var failure = Assert.Throws<ProtocolException>(() => CodexAuthorization.Verify(verified, f.Files, SyntheticFixture.Now));
        Assert.Equal(defect == "input" ? "codex-input-not-approved-synthetic-fixture" : "codex-authorization-mismatch", failure.Message);
    }

    [Fact]
    public async Task RevokedOrChangedCodexAuthorizationCannotStartSubprocess()
    {
        using var f = new SyntheticFixture();
        var approval = Supply(f);
        var mock = Mock(f, "touch invoked");
        int reads = 0;
        var source = new FixtureSource(() =>
        {
            if (++reads == 2)
                f.SignAdditional("codex-approval.json", approval with { Decision = "revoked" });
            return f.EnvelopeBytes;
        });
        var runner = new DispatchService(f.Files, source, new FixtureTarget(),
            new CodexProcessExecutor(mock, Path.Combine(f.Root, "workspace")),
            new FixtureClock(SyntheticFixture.Now), simulation: true);
        Assert.Equal("codex-authorization-mismatch",
            (await Assert.ThrowsAsync<ProtocolException>(() => runner.RunOnceAsync())).Message);
        Assert.False(File.Exists(Path.Combine(f.Root, "workspace", "invoked")));
        using var db = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Equal(new[] { "claimed", "abandoned" }, db.ReadHistory(1));
        Assert.Null(db.ReadEvidence(1));
    }

    [Fact]
    public void EvenSignedNonFixtureInputCannotReachTheMockAdapter()
    {
        using var f = new SyntheticFixture();
        var claims = Supply(f);
        var otherBytes = "other synthetic text"u8.ToArray();
        f.WriteBytes("inputs/" + CodexAuthorization.InputAlias, otherBytes);
        var digest = ProtocolJson.Digest(otherBytes);
        f.Write("receipt.json", new InputReceipt(1, f.Task.TaskId, f.Task.Revision, f.Policy.Digest,
            [new(CodexAuthorization.InputAlias, digest)]));
        f.SignAdditional("codex-approval.json", claims with { InputSha256 = digest });
        var verified = ApprovalGate.Verify(f.EnvelopeBytes, f.Files, SyntheticFixture.Now);
        ApprovalGate.VerifyInputs(verified, f.Files);
        Assert.Equal("codex-input-not-approved-synthetic-fixture",
            Assert.Throws<ProtocolException>(() => CodexAuthorization.Verify(verified, f.Files, SyntheticFixture.Now)).Message);
    }

    [Fact]
    public async Task OrdinarySimulationApprovalDoesNotAuthorizeTheCodexAdapter()
    {
        using var f = new SyntheticFixture();
        DispatchFixture.Supply(f);
        f.Write("dispatch.json", DispatchFixture.Settings(f) with { Provider = "codex", Role = "synthetic-review" });
        var mock = Mock(f, "touch invoked");
        var failure = await Assert.ThrowsAsync<ProtocolException>(() => Service(f, mock).RunOnceAsync());
        Assert.Equal("effect-or-revision-not-approved", failure.Message);
        Assert.False(File.Exists(Path.Combine(f.Root, "workspace", "invoked")));
        Assert.False(File.Exists(f.Files.StatePath("dispatcher.db")));
    }

    [Fact]
    public void ReadinessBlocksLiveAndMockEvidenceRejectsInventedCostOrMetadata()
    {
        using var output = new StringWriter();
        Assert.Equal(1, DispatchCli.Run(["codex-readiness"], output));
        Assert.Contains("included-only-spend-unverified", output.ToString());
        Assert.Contains("provider-isolation-unverified", output.ToString());
        Assert.Contains("\"realInvocations\":0", output.ToString());
        var evidence = CodexMockEvidence.Failed("quota", 1);
        Assert.Throws<ProtocolException>(() => OutboxEvidence.Normalize(ProtocolJson.Write(evidence with { CostCents = 0 })));
        Assert.Throws<ProtocolException>(() => OutboxEvidence.Normalize(ProtocolJson.Write(evidence with { Model = "untrusted" })));
    }

    [Theory]
    [InlineData(8, false, "abandoned")]
    [InlineData(9, false, "abandoned")]
    [InlineData(10, false, "recovery-required")]
    [InlineData(11, false, "recovery-required")]
    [InlineData(12, false, "recovery-required")]
    [InlineData(13, false, "recovery-required")]
    [InlineData(14, true, "recovery-required")]
    [InlineData(15, true, "recovery-required")]
    [InlineData(16, true, "recovery-required")]
    [InlineData(17, true, "qa-ready")]
    public async Task EarlierCodexGrantExpiryGovernsStartLaunchAndPublication(int jumpRead, bool expectedCall, string finalState)
    {
        using var f = new SyntheticFixture();
        // Task approval remains valid for 24h; the earlier 1h Codex grant expiry must govern every boundary.
        var grantExpiry = Supply(f, timeout: 60).ExpiresAt;
        var callsFile = Path.Combine(f.Root, "workspace", "calls");
        var mock = Mock(f, "cat >/dev/null\nprintf 'invoked\\n' >> calls\n" + Success);
        var reads = 0;
        var clock = new CallbackClock(() =>
        {
            var index = reads++;
            if (finalState == "qa-ready")
                return index >= 14 ? grantExpiry.AddTicks(-1) : grantExpiry.AddSeconds(-10);
            return index >= jumpRead ? grantExpiry : grantExpiry.AddSeconds(-10);
        });
        var timing = new DispatchTiming(TimeSpan.FromHours(2), TimeSpan.FromHours(2),
            TimeSpan.FromMinutes(5), TimeSpan.FromSeconds(45));
        var service = new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
            new CodexProcessExecutor(mock, Path.Combine(f.Root, "workspace")), clock, simulation: true, timing);

        if (finalState == "abandoned")
        {
            var failure = await Assert.ThrowsAsync<ProtocolException>(() => service.RunOnceAsync());
            Assert.Equal("approval-not-current", failure.Message);
        }
        else
        {
            Assert.Equal(new DispatchResult(finalState, 1), await service.RunOnceAsync());
        }

        Assert.Equal(expectedCall, File.Exists(callsFile));
        if (expectedCall)
            Assert.Single(File.ReadAllLines(callsFile));

        using var store = new DispatchStore(f.Files, create: false, readOnly: true);
        var history = store.ReadHistory(1);
        Assert.Equal(finalState, history[^1]);
        if (finalState != "qa-ready")
        {
            Assert.DoesNotContain("qa-ready", history);
            Assert.Null(store.ReadEvidence(1));
            using var cliOut = new StringWriter();
            Assert.Equal(1, DispatchCli.Run(["evidence", f.Root, "1"], cliOut));
            Assert.Equal("blocked: evidence-not-found", cliOut.ToString().Trim());
            if (store.ReadRecoveryDiagnostic(1) is { } diag)
            {
                var failed = CodexMockEvidence.Read(diag.Body);
                Assert.Equal("recovery-required", failed.Outcome);
                Assert.Equal("timed-out", failed.Reason);
                Assert.Equal(1, failed.MockInvocations);
                Assert.Equal(0, failed.RealInvocations);
            }

            Assert.Equal("codex-authorization-mismatch",
                (await Assert.ThrowsAsync<ProtocolException>(() => service.RunOnceAsync())).Message);
        }
        else
        {
            var published = CodexMockEvidence.Read(Assert.IsType<OutboxEntry>(store.ReadEvidence(1)).Body);
            Assert.Equal("qa-ready", published.Outcome);
            Assert.Equal(1, published.MockInvocations);
            Assert.Equal(0, published.RealInvocations);
            Assert.Equal(new DispatchResult("duplicate", 1), await service.RunOnceAsync());
        }

        if (expectedCall)
            Assert.Single(File.ReadAllLines(callsFile));
        else
            Assert.False(File.Exists(callsFile));
    }

    [Fact]
    public async Task RemainingCodexGrantIntervalCapsLongerApprovedTimeout()
    {
        using var f = new SyntheticFixture();
        var grantExpiry = Supply(f, timeout: 60).ExpiresAt;
        var mock = Mock(f, """
            cat >/dev/null
            printf 'invoked\n' >> calls
            sleep 20 &
            echo "$!" > child-pid
            wait
            """);
        long? origin = null;
        var reads = 0;
        var start = grantExpiry.AddMilliseconds(-450);
        var clock = new CallbackClock(() =>
        {
            if (reads++ < 12)
                return start;
            origin ??= Stopwatch.GetTimestamp();
            return start + Stopwatch.GetElapsedTime(origin.Value);
        });
        var timing = new DispatchTiming(TimeSpan.FromHours(2), TimeSpan.FromHours(2),
            TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(60));
        var service = new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
            new CodexProcessExecutor(mock, Path.Combine(f.Root, "workspace")), clock, simulation: true, timing);

        var pidFile = Path.Combine(f.Root, "workspace", "child-pid");
        var running = service.RunOnceAsync();
        await Until(() => File.Exists(pidFile) && new FileInfo(pidFile).Length > 0);
        var pid = int.Parse(File.ReadAllText(pidFile), System.Globalization.CultureInfo.InvariantCulture);
        Assert.Equal(new DispatchResult("recovery-required", 1), await running.WaitAsync(TimeSpan.FromSeconds(6)));
        await Until(() => !IsRunning(pid));

        Assert.Single(File.ReadAllLines(Path.Combine(f.Root, "workspace", "calls")));
        using var store = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.DoesNotContain("qa-ready", store.ReadHistory(1));
        Assert.Null(store.ReadEvidence(1));
        using var cliOut = new StringWriter();
        Assert.Equal(1, DispatchCli.Run(["evidence", f.Root, "1"], cliOut));
        Assert.Equal("blocked: evidence-not-found", cliOut.ToString().Trim());
        var evidence = CodexMockEvidence.Read(Assert.IsType<DiagnosticEntry>(store.ReadRecoveryDiagnostic(1)).Body);
        Assert.Equal("recovery-required", evidence.Outcome);
        Assert.Equal("timed-out", evidence.Reason);
        Assert.Equal(1, evidence.MockInvocations);
        Assert.Equal(0, evidence.RealInvocations);
    }

    [Fact]
    public async Task CodexGrantExpiryDuringOutboxNormalizationBlocksPublicationWithoutOutbox()
    {
        using var f = new SyntheticFixture();
        var grantExpiry = Supply(f, timeout: 60).ExpiresAt;
        var callsFile = Path.Combine(f.Root, "workspace", "calls");
        var mock = Mock(f, "cat >/dev/null\nprintf 'invoked\\n' >> calls\n" + Success);
        var clock = new FixtureClock(grantExpiry.AddSeconds(-10));
        var timing = new DispatchTiming(TimeSpan.FromHours(2), TimeSpan.FromHours(2),
            TimeSpan.FromMinutes(5), TimeSpan.FromSeconds(45));
        var service = new DispatchService(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
            new CodexProcessExecutor(mock, Path.Combine(f.Root, "workspace")), clock, simulation: true, timing,
            (bytes, outcome) =>
            {
                if (outcome == "qa-ready")
                    clock.Now = grantExpiry;
                return OutboxEvidence.Normalize(bytes, outcome);
            });

        Assert.Equal(new DispatchResult("recovery-required", 1), await service.RunOnceAsync());
        Assert.Single(File.ReadAllLines(callsFile));
        using var store = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Equal(new[] { "claimed", "running", "recovery-required" }, store.ReadHistory(1));
        Assert.Null(store.ReadEvidence(1));
        using var cliOut = new StringWriter();
        Assert.Equal(1, DispatchCli.Run(["evidence", f.Root, "1"], cliOut));
        Assert.Equal("blocked: evidence-not-found", cliOut.ToString().Trim());
        var diag = CodexMockEvidence.Read(Assert.IsType<DiagnosticEntry>(store.ReadRecoveryDiagnostic(1)).Body);
        Assert.Equal("recovery-required", diag.Outcome);
        Assert.Equal("timed-out", diag.Reason);
        Assert.Equal("codex-authorization-mismatch",
            (await Assert.ThrowsAsync<ProtocolException>(() => service.RunOnceAsync())).Message);
        Assert.Single(File.ReadAllLines(callsFile));
    }

    private sealed class CallbackClock(Func<DateTimeOffset> now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now();
    }

    private static CodexClaims Supply(SyntheticFixture f, int timeout = 10)
    {
        f.SetTask(f.Task with { RequiredInputs = [CodexAuthorization.InputAlias], AllowedEffects = CodexAuthorization.Effects });
        f.PublishApproval();
        f.Write("dispatch.json", DispatchFixture.Settings(f) with { Provider = "codex", Role = "synthetic-review" });
        f.SupplyInput();
        var input = Encoding.UTF8.GetBytes(CodexAuthorization.SyntheticInput);
        f.WriteBytes("inputs/" + CodexAuthorization.InputAlias, input);
        File.Delete(Path.Combine(f.Root, "inputs", "sample-input"));
        var inputDigest = ProtocolJson.Digest(input);
        f.Write("receipt.json", new InputReceipt(1, f.Task.TaskId, f.Task.Revision, f.Policy.Digest,
            [new(CodexAuthorization.InputAlias, inputDigest)]));
        var claims = new CodexClaims(1, "simulation", "approved", f.Policy.ApprovalId, f.Task.TaskId, f.Task.Revision,
            f.Task.Repository, f.Task.Commit, f.Policy.Digest, "codex", "synthetic-review", "synthetic-only",
            CodexAuthorization.Effects, inputDigest, 1, timeout, 0, SyntheticFixture.Now.AddHours(1));
        f.SignAdditional("codex-approval.json", claims);
        return claims;
    }

    private static string Mock(SyntheticFixture f, string script)
    {
        if (OperatingSystem.IsWindows())
            throw new PlatformNotSupportedException();
        Directory.CreateDirectory(Path.Combine(f.Root, "workspace"));
        var path = Path.Combine(f.Root, "mock-codex");
        f.WriteBytes("mock-codex", Encoding.UTF8.GetBytes("#!/bin/sh\n" + script + "\n"));
        File.SetUnixFileMode(path, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        return path;
    }

    private static DispatchService Service(SyntheticFixture f, string path) =>
        new(f.Files, new FixtureSource(() => f.EnvelopeBytes), new FixtureTarget(),
            new CodexProcessExecutor(path, Path.Combine(f.Root, "workspace")), new FixtureClock(SyntheticFixture.Now), simulation: true);

    private static async Task Until(Func<bool> check)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(6));
        while (!check())
            await Task.Delay(30, timeout.Token);
    }

    private static bool IsRunning(int pid)
    {
        using var p = Process.Start(new ProcessStartInfo("/bin/ps")
        {
            ArgumentList = { "-o", "stat=", "-p", pid.ToString(System.Globalization.CultureInfo.InvariantCulture) },
            RedirectStandardOutput = true
        })!;
        var state = p.StandardOutput.ReadToEnd().Trim();
        p.WaitForExit();
        return p.ExitCode == 0 && state.Length > 0 && !state.StartsWith('Z');
    }
}
