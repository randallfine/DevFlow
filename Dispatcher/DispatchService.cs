using DevFlow.Protocol;

namespace DevFlow.Dispatcher;

internal sealed record DispatchPreflight(DispatchSettings Settings, VerifiedTask Task, string? ReceiptDigest);

internal sealed class DispatchService(OwnerFiles files, IEnvelopeSource source, IDispatchTarget target,
    IAgentExecutor executor, TimeProvider time, bool simulation = false)
{
    private static readonly TimeSpan LeaseDuration = TimeSpan.FromSeconds(90);

    public DispatchPreflight Preflight()
    {
        var settings = DispatchSettings.Read(files);
        ExecutionPolicy.Verify(settings, executor.Capability);
        var bytes = source.Read(settings.Source);
        var task = ApprovalGate.Verify(bytes, files, time.GetUtcNow(), settings.OwnerKeySha256);
        Contract.Require(task.Mode == (simulation ? "simulation" : "owner"), "dispatch-approval-mode-invalid");
        Contract.Require(task.Envelope.Revision == settings.Source.Revision &&
            task.Envelope.AllowedEffects.Contains("simulate-work") &&
            task.Envelope.AllowedEffects.Contains("prepare-qa-evidence"), "effect-or-revision-not-approved");
        var receipt = ApprovalGate.VerifyInputs(task, files);
        target.Verify(task.Envelope);
        Contract.Require(settings == DispatchSettings.Read(files), "dispatch-preflight-changed");
        ApprovalGate.Verify(bytes, files, time.GetUtcNow(), settings.OwnerKeySha256);
        return new(settings, task, receipt);
    }

    public DispatchResult RunOnce()
    {
        using var guard = Acquire(files);
        var before = Preflight();
        using var store = new DispatchStore(files, create: true);
        return Run(store, before);
    }

    public static FileStream Acquire(OwnerFiles files)
    {
        try
        {
            return files.OpenStateFile("dispatch.lock", FileShare.None);
        }
        catch (IOException)
        {
            throw new ProtocolException("dispatcher-busy");
        }
    }

    private DispatchResult Run(IDispatchStore store, DispatchPreflight before)
    {
        var claim = store.Claim(DispatchIdentity.From(before.Task), time.GetUtcNow(), LeaseDuration);
        if (claim.Status != "claimed" || claim.Fence is not { } fence)
            return claim;

        try
        {
            var current = Preflight();
            Contract.Require(before.Settings == current.Settings && before.Task.ExecutionKey == current.Task.ExecutionKey &&
                before.ReceiptDigest == current.ReceiptDigest, "dispatch-preflight-changed");
        }
        catch
        {
            store.CancelBeforeStart(fence, time.GetUtcNow());
            throw;
        }

        if (!store.Start(fence, time.GetUtcNow()))
            return new("recovery-required", fence);

        try
        {
            var evidence = DispatchEvidence.FromResult(executor.Execute());
            return new(store.Complete(fence, time.GetUtcNow(), evidence) ? "qa-ready" : "recovery-required", fence);
        }
        catch
        {
            // A call began. Neither an exception nor an expired lease proves an absence of effects.
            store.RequireRecovery(fence, time.GetUtcNow());
            return new("recovery-required", fence);
        }
    }
}
