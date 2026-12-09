namespace DevFlow.Protocol;

internal enum TaskState { Blocked, Claimed, Running, QaReady, Rework, Accepted, Done, Cancelled }
internal sealed record SimulationResult(TaskState State, string Reason, IReadOnlyList<TaskState> Trace);

internal sealed class Simulation(bool? allowanceAvailable)
{
    private readonly Dictionary<string, SimulationResult> results = new(StringComparer.Ordinal);
    private VerifiedTask? active;
    public int FakeRuns { get; private set; }

    public SimulationResult RunOnce(VerifiedTask task, OwnerFiles inputs)
    {
        Contract.Require(task.Mode == "simulation", "owner-task-cannot-run-in-demo");
        Contract.Require(task.Envelope.AllowedEffects.Contains("simulate-work"), "effect-not-allowed");
        var key = task.ExecutionKey;
        if (results.TryGetValue(key, out var prior) && prior.State != TaskState.Blocked)
            return prior with { Reason = "duplicate" };
        if (active is { } current && current.ExecutionKey != key)
        {
            var state = results.GetValueOrDefault(current.ExecutionKey)?.State;
            if (state is not (TaskState.Rework or TaskState.Done or TaskState.Cancelled))
                return Blocked("another-task-active");
            if (state == TaskState.Rework && (current.Envelope.TaskId != task.Envelope.TaskId ||
                current.Envelope.Repository != task.Envelope.Repository || task.Envelope.Revision <= current.Envelope.Revision))
                return Blocked("new-rework-revision-required");
        }

        active = task;
        if (allowanceAvailable != true)
            return results[key] = Blocked("allowance-unavailable");

        try
        {
            ApprovalGate.VerifyInputs(task, inputs);
        }
        catch (ProtocolException failure)
        {
            return results[key] = Blocked(failure.Message);
        }

        results[key] = new(TaskState.Claimed, "manual-claim", [TaskState.Claimed]);
        results[key] = new(TaskState.Running, "fake-runner", [TaskState.Claimed, TaskState.Running]);
        FakeRuns++;
        return results[key] = new(TaskState.QaReady, "independent-qa",
            [TaskState.Claimed, TaskState.Running, TaskState.QaReady]);
    }

    public SimulationResult QaDecision(VerifiedTask task, bool accept)
    {
        Contract.Require(active?.ExecutionKey == task.ExecutionKey &&
            results.GetValueOrDefault(task.ExecutionKey)?.State == TaskState.QaReady, "qa-decision-not-allowed");
        var current = results[task.ExecutionKey];
        return results[task.ExecutionKey] = accept
            ? new(TaskState.Done, "accepted", [..current.Trace, TaskState.Accepted, TaskState.Done])
            : new(TaskState.Rework, "rework", [..current.Trace, TaskState.Rework]);
    }

    public SimulationResult Cancel(VerifiedTask task)
    {
        Contract.Require(task.Mode == "simulation" && active?.ExecutionKey == task.ExecutionKey &&
            results.GetValueOrDefault(task.ExecutionKey)?.State is TaskState.Blocked or TaskState.QaReady,
            "cancel-not-allowed");
        var current = results[task.ExecutionKey];
        return results[task.ExecutionKey] = new(TaskState.Cancelled, "cancelled", [..current.Trace, TaskState.Cancelled]);
    }

    private static SimulationResult Blocked(string reason) => new(TaskState.Blocked, reason, [TaskState.Blocked]);
}

internal sealed record PublicEvidence(
    int Version, string Mode, string TaskId, int Revision, string Commit, string Diff,
    string[] Checkpoints, string[] Trace, string[] Blockers, int FakeRuns, int AiCalls);

internal static class EvidenceGate
{
    public static void Verify(byte[] bytes)
    {
        var e = ProtocolJson.Read<PublicEvidence>(bytes);
        // The only public report in Phase 1 is this fixed synthetic fixture. No free text or real task metadata.
        Contract.Require(e is
            {
                Version: 1, Mode: "synthetic", TaskId: SyntheticFixture.TaskId, Revision: 1,
                Commit: SyntheticFixture.Commit, Diff: "synthetic-no-file-changes", FakeRuns: 1, AiCalls: 0,
                Checkpoints: ["start", "milestone", "qa-ready"],
                Trace: ["blocked", "claimed", "running", "qa-ready", "duplicate", "accepted", "done"],
                Blockers: ["input-or-receipt-unavailable"]
            }, "evidence-not-public");
    }
}
