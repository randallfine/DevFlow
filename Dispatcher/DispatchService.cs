using DevFlow.Protocol;

namespace DevFlow.Dispatcher;

internal sealed record DispatchPreflight(DispatchSettings Settings, VerifiedTask Task, string? ReceiptDigest,
    ApprovedReview? Review, DateTimeOffset ObservedAt);

internal sealed record DispatchTiming(TimeSpan ClaimLease, TimeSpan ActiveLease, TimeSpan Heartbeat, TimeSpan DefaultTimeout)
{
    public static DispatchTiming Standard { get; } = new(
        TimeSpan.FromSeconds(60), TimeSpan.FromSeconds(15), TimeSpan.FromSeconds(3), TimeSpan.FromSeconds(45));
}

internal sealed class DispatchService(OwnerFiles files, IEnvelopeSource source, IDispatchTarget target,
    IAgentExecutor executor, TimeProvider time, bool simulation = false, DispatchTiming? timing = null,
    Func<byte[], string, byte[]>? normalizeEvidence = null, DispatchStoreHooks? storeHooks = null)
{
    private readonly DispatchTiming limits = timing ?? DispatchTiming.Standard;

    public DispatchPreflight Preflight()
    {
        var settings = DispatchSettings.Read(files);
        ExecutionPolicy.Verify(settings, executor.Capability, simulation);
        var bytes = source.Read(settings.Source);
        var t0 = time.GetUtcNow();
        var task = ApprovalGate.Verify(bytes, files, t0, settings.OwnerKeySha256);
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
        var t1 = time.GetUtcNow();
        Contract.Require(t1 >= t0, "clock-regression");
        var current = ApprovalGate.Verify(bytes, files, t1, settings.OwnerKeySha256);
        Contract.Require(task.Approval.ApprovalId == current.Approval.ApprovalId, "dispatch-preflight-changed");
        var observed = t1;
        ApprovedReview? review = null;
        if (reviewMode)
        {
            var t2 = time.GetUtcNow();
            Contract.Require(t2 >= t1, "clock-regression");
            review = CodexAuthorization.Verify(current, files, t2);
            observed = t2;
        }
        return new(settings, current, receipt, review, observed);
    }

    public DispatchResult RunOnce() => RunOnceAsync().GetAwaiter().GetResult();

    public async Task<DispatchResult> RunOnceAsync(CancellationToken cancellationToken = default)
    {
        using var guard = Acquire(files);
        RequireNotCancelled(cancellationToken);
        var before = Preflight();
        RequireNotCancelled(cancellationToken);
        var beforeExpiry = EffectiveExpiry(before);
        using var store = new DispatchStore(files, create: true, time: time, normalize: normalizeEvidence, hooks: storeHooks);
        var claim = store.Claim(DispatchIdentity.From(before.Task), before.ObservedAt, limits.ClaimLease, beforeExpiry);
        if (claim.Status != "claimed" || claim.Fence is not { } fence)
            return claim;

        var afterClaim = MaxObserved(before.ObservedAt, store.GetHighWater(fence));
        DispatchPreflight current;
        DateTimeOffset expiry;
        DateTimeOffset postPreflight;
        try
        {
            current = Preflight();
            Contract.Require(current.ObservedAt >= afterClaim, "clock-regression");
            Contract.Require(before.Settings == current.Settings && before.Task.ExecutionKey == current.Task.ExecutionKey &&
                before.Task.Approval.ApprovalId == current.Task.Approval.ApprovalId &&
                before.ReceiptDigest == current.ReceiptDigest && before.Review == current.Review, "dispatch-preflight-changed");
            expiry = EffectiveExpiry(current);
            Contract.Require(expiry == beforeExpiry && current.Task.Approval.ExpiresAt == before.Task.Approval.ExpiresAt,
                "dispatch-preflight-changed");
            RequireNotCancelled(cancellationToken);
            // The earliest applicable absolute expiry governs Start, launch, execution and publication.
            postPreflight = time.GetUtcNow();
            Contract.Require(postPreflight >= current.ObservedAt, "clock-regression");
            Contract.Require(expiry > postPreflight, "approval-not-current");
        }
        catch
        {
            if (!store.IsPoisoned)
                store.CancelBeforeStart(fence, MaxObserved(afterClaim, store.GetHighWater(fence)));
            throw;
        }

        switch (store.Start(fence, postPreflight, limits.ActiveLease, expiry, cancellationToken))
        {
            case StartOutcome.Started:
                break;
            case StartOutcome.Expired:
                throw new ProtocolException("approval-not-current");
            case StartOutcome.Cancelled:
                throw new ProtocolException("cancelled-before-launch");
            case StartOutcome.ClockRegression:
            default:
                return new("recovery-required", fence);
        }

        var afterStart = MaxObserved(postPreflight, store.GetHighWater(fence));
        return await Execute(store, fence, current.Review, current.Review?.Timeout ?? limits.DefaultTimeout, expiry,
            afterStart, cancellationToken);
    }

    private async Task<DispatchResult> Execute(IDispatchStore store, long fence, ApprovedReview? review,
        TimeSpan approvedTimeout, DateTimeOffset expiry, DateTimeOffset initialObserved, CancellationToken cancellationToken)
    {
        var lastObserved = initialObserved;
        // Re-evaluate after Start and immediately before invocation. Nothing has been invoked on this path.
        var launch = time.GetUtcNow();
        if (launch < lastObserved || launch >= expiry || cancellationToken.IsCancellationRequested)
        {
            if (launch >= lastObserved)
                lastObserved = launch;
            store.RequireRecovery(fence, lastObserved);
            return new("recovery-required", fence);
        }
        lastObserved = launch;

        var remaining = expiry - launch;
        using var deadline = new CancellationTokenSource(remaining < approvedTimeout ? remaining : approvedTimeout, time);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(deadline.Token, cancellationToken);
        var invokeAt = time.GetUtcNow();
        if (stop.IsCancellationRequested || invokeAt < lastObserved || invokeAt >= expiry)
        {
            if (invokeAt >= lastObserved)
                lastObserved = invokeAt;
            store.RequireRecovery(fence, lastObserved);
            return new("recovery-required", fence);
        }
        lastObserved = invokeAt;

        var expired = false;
        var regressed = false;
        var storeFailed = false;
        Task<ExecutionResult>? running = null;
        ExecutionResult? result;
        try
        {
            running = executor.ExecuteAsync(review, stop.Token);
            while (!running.IsCompleted && !stop.IsCancellationRequested)
            {
                var tick = Task.Delay(limits.Heartbeat, time, stop.Token);
                if (await Task.WhenAny(running, tick) == running || stop.IsCancellationRequested)
                    break;
                var heartbeatAt = time.GetUtcNow();
                if (heartbeatAt < lastObserved)
                {
                    regressed = true;
                    stop.Cancel();
                    break;
                }
                lastObserved = heartbeatAt;
                if (heartbeatAt >= expiry)
                {
                    expired = true;
                    stop.Cancel();
                    break;
                }

                bool renewed;
                try
                {
                    renewed = store.Renew(fence, heartbeatAt, limits.ActiveLease, expiry, stop.Token);
                }
                catch
                {
                    storeFailed = true;
                    stop.Cancel();
                    await AwaitStopped(running);
                    throw;
                }

                if (!renewed)
                {
                    lastObserved = MaxObserved(lastObserved, store.GetHighWater(fence));
                    var afterRenew = time.GetUtcNow();
                    if (afterRenew < lastObserved)
                        regressed = true;
                    else
                        lastObserved = afterRenew;
                    expired |= lastObserved >= expiry;
                    stop.Cancel();
                    break;
                }

                lastObserved = MaxObserved(lastObserved, store.GetHighWater(fence));
            }

            result = stop.IsCancellationRequested ? await AwaitStopped(running) : await running;
        }
        catch when (!storeFailed)
        {
            stop.Cancel();
            if (running is not null)
                await AwaitStopped(running);
            // A failure after running is recorded never allows an automatic resume or replacement.
            store.RequireRecovery(fence, lastObserved);
            return new("recovery-required", fence);
        }

        try
        {
            var completedAt = time.GetUtcNow();
            if (completedAt < lastObserved)
                regressed = true;
            else
                lastObserved = completedAt;
            expired |= lastObserved >= expiry;

            if (stop.IsCancellationRequested || expired || regressed || result?.Outcome != "qa-ready")
            {
                var mock = result?.Mock;
                if (mock is { MockInvocations: 1 } && mock.Reason != "termination-unverified" &&
                    (stop.IsCancellationRequested || expired || regressed))
                    mock = CodexMockEvidence.Failed(deadline.IsCancellationRequested || expired || regressed ? "timed-out" : "cancelled", 1);
                store.RequireRecovery(fence, lastObserved, mock is null ? null : ProtocolJson.Write(mock));
                return new("recovery-required", fence);
            }

            byte[] evidence;
            try
            {
                evidence = OutboxEvidence.FromResult(result);
            }
            catch (ProtocolException)
            {
                store.RequireRecovery(fence, lastObserved);
                return new("recovery-required", fence);
            }

            // Store exceptions (callback failure, rollback failure, unrelated SQLite error) propagate fail-closed.
            // On uncertain commit (original connection already poisoned & closed), reconcile on a fresh independent connection.
            bool completed;
            try
            {
                completed = store.Complete(fence, lastObserved, evidence, expiry, stop.Token);
            }
            catch (ProtocolException uncertain) when (uncertain.Message == "uncertain-commit")
            {
                byte[]? diag = result.Mock is { MockInvocations: 1 }
                    ? ProtocolJson.Write(CodexMockEvidence.Failed(cancellationToken.IsCancellationRequested ? "cancelled" : "timed-out", 1))
                    : null;
                var reconciled = DispatchStore.ReconcileUncertainCompletion(files, fence, evidence, lastObserved, time, diag);
                if (reconciled.Status == CommitReconciliationStatus.CommittedVerified)
                    return new("qa-ready", fence);
                if (reconciled.Status == CommitReconciliationStatus.RolledBackRecovered)
                    return new("recovery-required", fence);
                throw;
            }

            if (!completed)
            {
                if (result.Mock is { MockInvocations: 1 })
                {
                    var reason = cancellationToken.IsCancellationRequested ? "cancelled" : "timed-out";
                    store.RequireRecovery(fence, lastObserved, ProtocolJson.Write(CodexMockEvidence.Failed(reason, 1)));
                }
                return new("recovery-required", fence);
            }

            return new("qa-ready", fence);
        }
        finally
        {
            stop.Cancel();
        }
    }

    private static DateTimeOffset MaxObserved(DateTimeOffset current, DateTimeOffset? candidate) =>
        candidate is { } high && high > current ? high : current;

    private static DateTimeOffset EffectiveExpiry(DispatchPreflight preflight) =>
        preflight.Review is { } review && review.ExpiresAt < preflight.Task.Approval.ExpiresAt
            ? review.ExpiresAt
            : preflight.Task.Approval.ExpiresAt;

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
