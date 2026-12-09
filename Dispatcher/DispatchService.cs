using DevFlow.Protocol;

namespace DevFlow.Dispatcher;

internal sealed record DispatchPreflight(DispatchSettings Settings, VerifiedTask Task, string? ReceiptDigest,
    ApprovedReview? Review);

internal sealed record DispatchTiming(TimeSpan ClaimLease, TimeSpan ActiveLease, TimeSpan Heartbeat, TimeSpan DefaultTimeout)
{
    public static DispatchTiming Standard { get; } = new(
        TimeSpan.FromSeconds(60), TimeSpan.FromSeconds(15), TimeSpan.FromSeconds(3), TimeSpan.FromSeconds(45));
}

internal sealed class DispatchService(OwnerFiles files, IEnvelopeSource source, IDispatchTarget target,
    IAgentExecutor executor, TimeProvider time, bool simulation = false, DispatchTiming? timing = null)
{
    private readonly DispatchTiming limits = timing ?? DispatchTiming.Standard;

    public DispatchPreflight Preflight()
    {
        var settings = DispatchSettings.Read(files);
        ExecutionPolicy.Verify(settings, executor.Capability, simulation);
        var bytes = source.Read(settings.Source);
        var task = ApprovalGate.Verify(bytes, files, time.GetUtcNow(), settings.OwnerKeySha256);
        Contract.Require(task.Mode == (simulation ? "simulation" : "owner"), "dispatch-approval-mode-invalid");
        var reviewMode = executor.Capability.Provider == "codex";
        var effects = task.Envelope.AllowedEffects;
        Contract.Require(task.Envelope.Revision == settings.Source.Revision &&
            effects.Contains("prepare-qa-evidence") && (reviewMode
                ? Contract.SameSet(effects, CodexAuthorization.Effects)
                : effects.Contains("simulate-work") && !effects.Contains("codex-read-review")),
            "effect-or-revision-not-approved");

        var receipt = ApprovalGate.VerifyInputs(task, files);
        target.Verify(task.Envelope);
        Contract.Require(settings == DispatchSettings.Read(files), "dispatch-preflight-changed");
        var current = ApprovalGate.Verify(bytes, files, time.GetUtcNow(), settings.OwnerKeySha256);
        Contract.Require(task.Approval.ApprovalId == current.Approval.ApprovalId, "dispatch-preflight-changed");
        var review = reviewMode ? CodexAuthorization.Verify(current, files, time.GetUtcNow()) : null;
        return new(settings, current, receipt, review);
    }

    public DispatchResult RunOnce() => RunOnceAsync().GetAwaiter().GetResult();

    public async Task<DispatchResult> RunOnceAsync(CancellationToken cancellationToken = default)
    {
        using var guard = Acquire(files);
        RequireNotCancelled(cancellationToken);
        var before = Preflight();
        RequireNotCancelled(cancellationToken);
        using var store = new DispatchStore(files, create: true);
        var claim = store.Claim(DispatchIdentity.From(before.Task), time.GetUtcNow(), limits.ClaimLease);
        if (claim.Status != "claimed" || claim.Fence is not { } fence)
            return claim;

        DispatchPreflight current;
        TimeSpan timeout;
        try
        {
            current = Preflight();
            Contract.Require(before.Settings == current.Settings && before.Task.ExecutionKey == current.Task.ExecutionKey &&
                before.Task.Approval.ApprovalId == current.Task.Approval.ApprovalId &&
                before.ReceiptDigest == current.ReceiptDigest && before.Review == current.Review, "dispatch-preflight-changed");
            RequireNotCancelled(cancellationToken);
            var expiry = current.Review?.ExpiresAt ?? current.Task.Approval.ExpiresAt;
            var grant = expiry - time.GetUtcNow();
            Contract.Require(grant > TimeSpan.Zero, "approval-not-current");
            var approvedTimeout = current.Review?.Timeout ?? limits.DefaultTimeout;
            timeout = grant < approvedTimeout ? grant : approvedTimeout;
        }
        catch
        {
            store.CancelBeforeStart(fence, time.GetUtcNow());
            throw;
        }

        if (!store.Start(fence, time.GetUtcNow(), limits.ActiveLease))
            return new("recovery-required", fence);
        return await Execute(store, fence, current.Review, timeout, cancellationToken);
    }

    private async Task<DispatchResult> Execute(IDispatchStore store, long fence, ApprovedReview? review,
        TimeSpan timeout, CancellationToken cancellationToken)
    {
        using var deadline = new CancellationTokenSource(timeout, time);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(deadline.Token, cancellationToken);
        Task<ExecutionResult>? running = null;
        try
        {
            running = executor.ExecuteAsync(review, stop.Token);
            while (!running.IsCompleted && !stop.IsCancellationRequested)
            {
                var tick = Task.Delay(limits.Heartbeat, time, stop.Token);
                if (await Task.WhenAny(running, tick) == running || stop.IsCancellationRequested)
                    break;
                if (!store.Renew(fence, time.GetUtcNow(), limits.ActiveLease))
                {
                    stop.Cancel();
                    break;
                }
            }

            var result = stop.IsCancellationRequested ? await AwaitStopped(running) : await running;
            if (stop.IsCancellationRequested || result?.Outcome != "qa-ready")
            {
                var mock = result?.Mock;
                if (mock is { MockInvocations: 1 } && mock.Reason != "termination-unverified" && stop.IsCancellationRequested)
                    mock = CodexMockEvidence.Failed(deadline.IsCancellationRequested ? "timed-out" : "cancelled", 1);
                store.RequireRecovery(fence, time.GetUtcNow(), mock is null ? null : ProtocolJson.Write(mock));
                return new("recovery-required", fence);
            }

            return new(store.Complete(fence, time.GetUtcNow(), OutboxEvidence.FromResult(result)) ?
                "qa-ready" : "recovery-required", fence);
        }
        catch
        {
            stop.Cancel();
            if (running is not null)
                await AwaitStopped(running);
            // A failure after running is recorded never allows an automatic resume or replacement.
            store.RequireRecovery(fence, time.GetUtcNow());
            return new("recovery-required", fence);
        }
        finally
        {
            stop.Cancel();
        }
    }

    private static async Task<ExecutionResult?> AwaitStopped(Task<ExecutionResult> task)
    {
        try { return await task.WaitAsync(TimeSpan.FromSeconds(4)); }
        catch (Exception) { return null; }
    }

    private static void RequireNotCancelled(CancellationToken token) =>
        Contract.Require(!token.IsCancellationRequested, "cancelled-before-launch");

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
}
