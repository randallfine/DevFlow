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
    IAgentExecutor executor, TimeProvider time, bool simulation = false, DispatchTiming? timing = null,
    Func<byte[], string, byte[]>? normalizeEvidence = null)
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
        using var store = new DispatchStore(files, create: true, time: time, normalize: normalizeEvidence);
        var claim = store.Claim(DispatchIdentity.From(before.Task), default, limits.ClaimLease);
        if (claim.Status != "claimed" || claim.Fence is not { } fence)
            return claim;

        DispatchPreflight current;
        DateTimeOffset expiry;
        try
        {
            current = Preflight();
            Contract.Require(before.Settings == current.Settings && before.Task.ExecutionKey == current.Task.ExecutionKey &&
                before.Task.Approval.ApprovalId == current.Task.Approval.ApprovalId &&
                before.ReceiptDigest == current.ReceiptDigest && before.Review == current.Review, "dispatch-preflight-changed");
            RequireNotCancelled(cancellationToken);
            // The earliest applicable absolute expiry governs Start, launch, execution and publication.
            expiry = current.Review is { } review && review.ExpiresAt < current.Task.Approval.ExpiresAt ?
                review.ExpiresAt : current.Task.Approval.ExpiresAt;
            Contract.Require(expiry > time.GetUtcNow(), "approval-not-current");
        }
        catch
        {
            store.CancelBeforeStart(fence, default);
            throw;
        }

        switch (store.Start(fence, default, limits.ActiveLease, expiry, cancellationToken))
        {
            case StartOutcome.Started:
                break;
            case StartOutcome.Expired:
                throw new ProtocolException("approval-not-current");
            case StartOutcome.Cancelled:
                throw new ProtocolException("cancelled-before-launch");
            default:
                return new("recovery-required", fence);
        }

        return await Execute(store, fence, current.Review, current.Review?.Timeout ?? limits.DefaultTimeout, expiry,
            cancellationToken);
    }

    private async Task<DispatchResult> Execute(IDispatchStore store, long fence, ApprovedReview? review,
        TimeSpan approvedTimeout, DateTimeOffset expiry, CancellationToken cancellationToken)
    {
        // Re-evaluate after Start and immediately before invocation. Nothing has been invoked on this path.
        var launch = time.GetUtcNow();
        if (launch >= expiry || cancellationToken.IsCancellationRequested)
        {
            store.RequireRecovery(fence, launch);
            return new("recovery-required", fence);
        }

        var remaining = expiry - launch;
        using var deadline = new CancellationTokenSource(remaining < approvedTimeout ? remaining : approvedTimeout, time);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(deadline.Token, cancellationToken);
        var invokeAt = time.GetUtcNow();
        if (stop.IsCancellationRequested || invokeAt >= expiry)
        {
            store.RequireRecovery(fence, invokeAt);
            return new("recovery-required", fence);
        }

        var expired = false;
        Task<ExecutionResult>? running = null;
        try
        {
            running = executor.ExecuteAsync(review, stop.Token);
            while (!running.IsCompleted && !stop.IsCancellationRequested)
            {
                var tick = Task.Delay(limits.Heartbeat, time, stop.Token);
                if (await Task.WhenAny(running, tick) == running || stop.IsCancellationRequested)
                    break;
                var heartbeatAt = time.GetUtcNow();
                if (heartbeatAt >= expiry)
                {
                    expired = true;
                    stop.Cancel();
                    break;
                }

                if (!store.Renew(fence, heartbeatAt, limits.ActiveLease, expiry, stop.Token))
                {
                    expired |= time.GetUtcNow() >= expiry;
                    stop.Cancel();
                    break;
                }
            }

            var result = stop.IsCancellationRequested ? await AwaitStopped(running) : await running;
            var completedAt = time.GetUtcNow();
            expired |= completedAt >= expiry;
            if (stop.IsCancellationRequested || expired || result?.Outcome != "qa-ready")
            {
                var mock = result?.Mock;
                if (mock is { MockInvocations: 1 } && mock.Reason != "termination-unverified" &&
                    (stop.IsCancellationRequested || expired))
                    mock = CodexMockEvidence.Failed(deadline.IsCancellationRequested || expired ? "timed-out" : "cancelled", 1);
                store.RequireRecovery(fence, completedAt, mock is null ? null : ProtocolJson.Write(mock));
                return new("recovery-required", fence);
            }

            var evidence = OutboxEvidence.FromResult(result);
            return new(store.Complete(fence, completedAt, evidence, expiry, stop.Token) ?
                "qa-ready" : "recovery-required", fence);
        }
        catch
        {
            stop.Cancel();
            if (running is not null)
                await AwaitStopped(running);
            // A failure after running is recorded never allows an automatic resume or replacement.
            store.RequireRecovery(fence, default);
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
