namespace DevFlow.Protocol;

internal static class ProtocolCli
{
    public static int Run(string[] args, TextWriter output)
    {
        try
        {
            switch (args)
            {
                case ["demo"]:
                    Demo(output);
                    return 0;
                case ["validate", var envelope, var ownerDirectory]:
                    var local = new OwnerFiles(ownerDirectory);
                    var verified = ApprovalGate.Verify(OwnerFiles.ReadDocument(envelope), local, DateTimeOffset.UtcNow);
                    if (verified.Mode == "owner")
                        GitTarget.Verify(verified.Envelope, Directory.GetCurrentDirectory());
                    ApprovalGate.VerifyInputs(verified, local);
                    output.WriteLine($"validated: {verified.Mode}; no execution");
                    return 0;
                case ["evidence", var report]:
                    EvidenceGate.Verify(OwnerFiles.ReadDocument(report));
                    output.WriteLine("public synthetic evidence validated");
                    return 0;
                default:
                    output.WriteLine("usage: protocol demo | validate <envelope.json> <local-owner-directory> | evidence <report.json>");
                    return 2;
            }
        }
        catch (ProtocolException failure)
        {
            output.WriteLine($"blocked: {failure.Message}");
            return 1;
        }
        catch (Exception failure) when (failure is IOException or UnauthorizedAccessException or ArgumentException or PlatformNotSupportedException)
        {
            output.WriteLine("blocked: local-input-unavailable");
            return 1;
        }
    }

    private static void Demo(TextWriter output)
    {
        using var fixture = new SyntheticFixture();
        var runner = new Simulation(allowanceAvailable: true);
        output.WriteLine("synthetic fixture adapter; no GitHub request or real authorization");
        output.WriteLine("checkpoint: start");
        var approved = ApprovalGate.Verify(fixture.EnvelopeBytes, fixture.Files, SyntheticFixture.Now);

        var missing = runner.RunOnce(approved, fixture.Files);
        Contract.Require(missing.Reason == "input-or-receipt-unavailable", "unexpected-demo-result");
        output.WriteLine($"blocked: {missing.Reason}");
        fixture.SupplyInput();
        var first = runner.RunOnce(approved, fixture.Files);
        Contract.Require(first.State == TaskState.QaReady, "unexpected-demo-result");
        output.WriteLine("receipt supplied: claimed -> running -> qa-ready");
        output.WriteLine("checkpoint: milestone");

        var replay = ApprovalGate.Verify(fixture.EnvelopeBytes, fixture.Files, SyntheticFixture.Now);
        Contract.Require(runner.RunOnce(replay, fixture.Files).Reason == "duplicate", "unexpected-demo-result");
        output.WriteLine("repeat retrieval: duplicate; no extra fake work");
        var done = runner.QaDecision(approved, accept: true);
        Contract.Require(done.State == TaskState.Done && runner.FakeRuns == 1, "unexpected-demo-result");
        output.WriteLine("checkpoint: qa-ready");
        output.WriteLine("simulated independent QA: accepted -> done");

        fixture.Sign(fixture.Claims with { Decision = "draft" });
        try
        {
            ApprovalGate.Verify(fixture.EnvelopeBytes, fixture.Files, SyntheticFixture.Now);
            throw new InvalidOperationException("Synthetic draft was accepted.");
        }
        catch (ProtocolException failure) when (failure.Message == "approval-not-current")
        {
            output.WriteLine("rejected: draft approval");
        }

        var evidence = new PublicEvidence(1, "synthetic", SyntheticFixture.TaskId, 1, SyntheticFixture.Commit,
            "synthetic-no-file-changes", ["start", "milestone", "qa-ready"],
            ["blocked", "claimed", "running", "qa-ready", "duplicate", "accepted", "done"],
            [missing.Reason], runner.FakeRuns, 0);
        var evidenceBytes = ProtocolJson.Write(evidence);
        EvidenceGate.Verify(evidenceBytes);
        output.WriteLine(System.Text.Encoding.UTF8.GetString(evidenceBytes));
        output.WriteLine("planned/observed: fake work 1/1; AI calls 0/0; additional spend authorized 0; entitlement/usage unknown");
    }
}
