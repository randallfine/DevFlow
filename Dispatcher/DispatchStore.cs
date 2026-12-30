using System.Diagnostics;
using System.Globalization;
using System.Text;
using DevFlow.Protocol;
using Microsoft.Data.Sqlite;
using SQLitePCL;

namespace DevFlow.Dispatcher;

internal sealed record DispatchIdentity(string Key, string LogicalKey)
{
    public static DispatchIdentity From(VerifiedTask verified)
    {
        var task = verified.Envelope;
        var logical = $"{task.Repository.ToLowerInvariant()}/{task.TaskId}/{task.Revision.ToString(CultureInfo.InvariantCulture)}";
        return new(Hash(logical + "/" + verified.Digest), Hash(logical));
    }

    private static string Hash(string value) => ProtocolJson.Digest(Encoding.UTF8.GetBytes(value));
}

internal sealed record DispatchResult(string Status, long? Fence = null);
internal sealed record OutboxEntry(string Id, byte[] Body);
internal sealed record DiagnosticEntry(string Id, byte[] Body);
internal enum StartOutcome { Started, Unavailable, Expired, Cancelled, ClockRegression }

internal enum CommitReconciliationStatus { CommittedVerified, RolledBackRecovered, Ambiguous }
internal sealed record CommitReconciliationResult(CommitReconciliationStatus Status, OutboxEntry? Evidence = null);
internal enum PostHookCommitSimulation { LostAckAfterCommit, FailedRolledBackAfterHook }

internal sealed record DispatchStoreHooks(
    Action<string, int>? OnBusy = null,
    Action<string>? AfterStateWrite = null,
    Action<string>? AfterOutboxWrite = null,
    Action<string>? BeforeCommitHookEvaluate = null,
    Action<string>? AfterCommitSuccess = null,
    Func<string, (int Rc, int Ext, string Error, PostHookCommitSimulation Mode)?>? SimulatePostHookCommitFailure = null,
    Func<int>? OverrideRollback = null,
    Action? OverrideClose = null,
    bool SharedCache = false,
    TimeSpan? BusyTimeout = null,
    int? MaxBusyRetries = null);

internal interface IDispatchStore
{
    DispatchResult Claim(DispatchIdentity task, DateTimeOffset now, TimeSpan lease, DateTimeOffset grantExpiry);
    bool Start(long fence, DateTimeOffset now, TimeSpan? lease = null, DateTimeOffset? notAfter = null);
    bool Renew(long fence, DateTimeOffset now, TimeSpan lease, DateTimeOffset? notAfter = null,
        CancellationToken cancellationToken = default);
    void CancelBeforeStart(long fence, DateTimeOffset now);
    bool Complete(long fence, DateTimeOffset now, byte[] evidence, DateTimeOffset? notAfter = null,
        CancellationToken cancellationToken = default);
    bool RequireRecovery(long fence, DateTimeOffset now, byte[]? diagnostic = null);
    DateTimeOffset? GetHighWater(long fence);
}

internal sealed class DispatchStore : IDispatchStore, IDisposable
{
    private static readonly Lazy<bool> Provider = new(() =>
    {
        Batteries_V2.Init();
        return true;
    });

    private static readonly long UnixEpochTicks = DateTimeOffset.UnixEpoch.UtcTicks;

    private readonly SqliteConnection db;
    private readonly TimeProvider? time;
    private readonly Func<byte[], string, byte[]> normalize;
    private readonly DispatchStoreHooks? hooks;
    private readonly Dictionary<long, long> highWaterTicks = new();
    private bool poisoned;

    public DispatchStore(OwnerFiles files, bool create, bool readOnly = false, TimeProvider? time = null,
        Func<byte[], string, byte[]>? normalize = null, DispatchStoreHooks? hooks = null)
    {
        this.time = time;
        this.normalize = normalize ?? ((bytes, outcome) => OutboxEvidence.Normalize(bytes, outcome));
        this.hooks = hooks;
        _ = Provider.Value;
        if (create)
        {
            using var initial = files.OpenStateFile("dispatcher.db", FileShare.ReadWrite);
        }
        foreach (var sidecar in new[] { "dispatcher.db-journal", "dispatcher.db-wal", "dispatcher.db-shm" })
            files.StatePath(sidecar);
        db = new(new SqliteConnectionStringBuilder
        {
            DataSource = files.StatePath("dispatcher.db"),
            Mode = readOnly ? SqliteOpenMode.ReadOnly : SqliteOpenMode.ReadWrite,
            Cache = hooks?.SharedCache == true ? SqliteCacheMode.Shared : SqliteCacheMode.Default,
            Pooling = false,
            DefaultTimeout = 3
        }.ToString());
        try
        {
            db.Open();
            raw.sqlite3_busy_timeout(RequireHandle(), 0);
            ExecuteNonQuery(null, "PRAGMA foreign_keys = ON;");
            if (!readOnly)
                EnsureSchema(create);
        }
        catch
        {
            PoisonAndClose();
            throw;
        }
    }

    internal bool IsPoisoned => poisoned;

    internal bool IsAutocommit =>
        !poisoned && db.Handle is { IsInvalid: false, IsClosed: false } handle && raw.sqlite3_get_autocommit(handle) != 0;

    public DateTimeOffset? GetHighWater(long fence) =>
        highWaterTicks.TryGetValue(fence, out var ticks) ? new DateTimeOffset(ticks, TimeSpan.Zero) : null;

    internal static CommitReconciliationResult ReconcileUncertainCompletion(
        OwnerFiles files,
        long fence,
        byte[] expectedEvidence,
        DateTimeOffset now,
        TimeProvider? time = null,
        byte[]? diagnosticOnRollback = null,
        DispatchStoreHooks? hooks = null)
    {
        var expectedSafe = OutboxEvidence.Normalize(expectedEvidence, "qa-ready");
        try
        {
            AttemptRow? durable;
            IReadOnlyList<string> history;
            bool hasOutbox;
            OutboxEntry? verifiedEvidence = null;

            using (var ro = new DispatchStore(files, create: false, readOnly: true, time: time, hooks: hooks))
            {
                if (!ro.IsAutocommit)
                    return new(CommitReconciliationStatus.Ambiguous);

                durable = ro.ReadAttempt(null, fence);
                if (durable is null)
                    return new(CommitReconciliationStatus.Ambiguous);

                history = ro.ReadHistory(fence);
                hasOutbox = ro.HasOutboxRow(null, fence);
                if (durable.State == "qa-ready")
                {
                    verifiedEvidence = ro.ReadEvidence(fence);
                    var valid = verifiedEvidence is not null &&
                        verifiedEvidence.Body.AsSpan().SequenceEqual(expectedSafe) &&
                        history.Contains("running") &&
                        history.Count > 0 &&
                        history[^1] == "qa-ready";
                    return valid
                        ? new(CommitReconciliationStatus.CommittedVerified, verifiedEvidence)
                        : new(CommitReconciliationStatus.Ambiguous);
                }

                if (durable.State is not ("running" or "recovery-required") || hasOutbox)
                    return new(CommitReconciliationStatus.Ambiguous);
            }

            using var rw = new DispatchStore(files, create: false, readOnly: false, time: time, hooks: hooks);
            _ = rw.RequireRecovery(fence, now, diagnosticOnRollback);
            var postAttempt = rw.ReadAttempt(null, fence);
            var postEvidence = rw.ReadEvidence(fence);
            var postOutbox = rw.HasOutboxRow(null, fence);
            return postAttempt is { State: "recovery-required" } && postEvidence is null && !postOutbox
                ? new(CommitReconciliationStatus.RolledBackRecovered)
                : new(CommitReconciliationStatus.Ambiguous);
        }
        catch
        {
            return new(CommitReconciliationStatus.Ambiguous);
        }
    }

    private void EnsureUsable() => Contract.Require(!poisoned, "dispatch-store-poisoned");

    private void EnsureAutocommitReadable()
    {
        EnsureUsable();
        Contract.Require(IsAutocommit, "dispatch-store-not-autocommit");
    }

    private void PoisonAndClose()
    {
        poisoned = true;
        try
        {
            if (db.Handle is { IsInvalid: false, IsClosed: false } handle)
                raw.sqlite3_commit_hook(handle, null, null);
        }
        catch
        {
            // Keep connection permanently poisoned even if native hook cleanup fails.
        }

        try
        {
            hooks?.OverrideClose?.Invoke();
            db.Close();
        }
        catch
        {
            // Keep connection permanently poisoned even if close fails.
        }

        try
        {
            db.Dispose();
        }
        catch
        {
            // Keep connection permanently poisoned even if dispose fails.
        }
    }

    private void EnsureSchema(bool create)
    {
        var state = ReadSchemaState(null);
        if (!state.HasAttempts)
        {
            if (!create)
                return;
            using var tx = BeginImmediate("init", null, CancellationToken.None);
            state = ReadSchemaState(tx);
            if (!state.HasAttempts)
                Initialize(tx);
            else
                MigrateMissing(tx, state);
            CommitPlain(tx);
            return;
        }

        if (state.IsComplete)
            return;

        using var migration = BeginImmediate("migrate", null, CancellationToken.None);
        state = ReadSchemaState(migration);
        if (state.HasAttempts && !state.IsComplete)
            MigrateMissing(migration, state);
        CommitPlain(migration);
    }

    private SchemaState ReadSchemaState(ImmediateTransaction? tx)
    {
        if (!TableExists(tx, "attempts"))
            return new(false, false, false, false, false, false);

        var columns = QueryRows(tx, "PRAGMA table_info(attempts);", static stmt => ColumnString(stmt, 1))
            .ToHashSet(StringComparer.Ordinal);
        return new(
            true,
            columns.Contains("grant_expires_utc_ticks"),
            columns.Contains("deadline_utc_ticks"),
            columns.Contains("last_observed_utc_ticks"),
            TableExists(tx, "recovery_diagnostics"),
            TriggerExists(tx, "attempts_grant_immutable"));
    }

    private bool TableExists(ImmediateTransaction? tx, string name) =>
        ExecuteScalarLong(tx, "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = $name;", ("$name", name)) is not null;

    private bool TriggerExists(ImmediateTransaction? tx, string name) =>
        ExecuteScalarLong(tx, "SELECT 1 FROM sqlite_master WHERE type = 'trigger' AND name = $name;", ("$name", name)) is not null;

    private void Initialize(ImmediateTransaction tx)
    {
        ExecuteNonQuery(tx, """
            CREATE TABLE IF NOT EXISTS attempts (
              fence INTEGER PRIMARY KEY AUTOINCREMENT,
              task_key TEXT NOT NULL UNIQUE,
              logical_key TEXT NOT NULL UNIQUE,
              state TEXT NOT NULL CHECK (state IN ('claimed','running','recovery-required','qa-ready','abandoned')),
              deadline INTEGER NOT NULL,
              grant_expires_utc_ticks INTEGER,
              deadline_utc_ticks INTEGER,
              last_observed_utc_ticks INTEGER
            );
            """);
        ExecuteNonQuery(tx, """
            CREATE UNIQUE INDEX IF NOT EXISTS one_active ON attempts ((1))
              WHERE state IN ('claimed', 'running', 'recovery-required');
            """);
        ExecuteNonQuery(tx, """
            CREATE TABLE IF NOT EXISTS history (
              event INTEGER PRIMARY KEY AUTOINCREMENT,
              fence INTEGER NOT NULL REFERENCES attempts(fence),
              state TEXT NOT NULL,
              at_utc_ms INTEGER NOT NULL
            );
            """);
        ExecuteNonQuery(tx, """
            CREATE TABLE IF NOT EXISTS outbox (
              fence INTEGER PRIMARY KEY REFERENCES attempts(fence),
              evidence_id TEXT NOT NULL UNIQUE,
              payload BLOB NOT NULL
            );
            """);
        ExecuteNonQuery(tx, """
            CREATE TABLE IF NOT EXISTS recovery_diagnostics (
              fence INTEGER PRIMARY KEY REFERENCES attempts(fence),
              diagnostic_id TEXT NOT NULL UNIQUE,
              payload BLOB NOT NULL,
              recorded_utc_ticks INTEGER NOT NULL
            );
            """);
        ExecuteNonQuery(tx, """
            CREATE TRIGGER IF NOT EXISTS attempts_grant_immutable
            BEFORE UPDATE OF grant_expires_utc_ticks ON attempts
            WHEN OLD.grant_expires_utc_ticks IS NOT NEW.grant_expires_utc_ticks
            BEGIN
              SELECT RAISE(ABORT, 'grant-expiry-immutable');
            END;
            """);
    }

    private void MigrateMissing(ImmediateTransaction tx, SchemaState state)
    {
        // Additive migration only: leave existing legacy rows NULL and never invent grant authority.
        if (!state.HasGrantExpiresColumn)
            ExecuteNonQuery(tx, "ALTER TABLE attempts ADD COLUMN grant_expires_utc_ticks INTEGER;");
        if (!state.HasDeadlineTicksColumn)
            ExecuteNonQuery(tx, "ALTER TABLE attempts ADD COLUMN deadline_utc_ticks INTEGER;");
        if (!state.HasLastObservedTicksColumn)
            ExecuteNonQuery(tx, "ALTER TABLE attempts ADD COLUMN last_observed_utc_ticks INTEGER;");
        if (!state.HasDiagnosticsTable)
            ExecuteNonQuery(tx, """
                CREATE TABLE IF NOT EXISTS recovery_diagnostics (
                  fence INTEGER PRIMARY KEY REFERENCES attempts(fence),
                  diagnostic_id TEXT NOT NULL UNIQUE,
                  payload BLOB NOT NULL,
                  recorded_utc_ticks INTEGER NOT NULL
                );
                """);
        if (!state.HasGrantImmutableTrigger)
            ExecuteNonQuery(tx, """
                CREATE TRIGGER IF NOT EXISTS attempts_grant_immutable
                BEFORE UPDATE OF grant_expires_utc_ticks ON attempts
                WHEN OLD.grant_expires_utc_ticks IS NOT NEW.grant_expires_utc_ticks
                BEGIN
                  SELECT RAISE(ABORT, 'grant-expiry-immutable');
                END;
                """);
    }

    public DispatchResult Claim(DispatchIdentity task, DateTimeOffset now, TimeSpan lease, DateTimeOffset grantExpiry)
    {
        EnsureUsable();
        Contract.Require(lease > TimeSpan.Zero, "invalid-lease");
        using var tx = BeginImmediate("claim", grantExpiry, CancellationToken.None);
        var obs = ObserveTime(now, null, null);
        if (obs.Regressed)
            throw new ProtocolException("clock-regression");
        Expire(tx, obs.EffectiveTicks);

        var matches = QueryRows(tx,
            "SELECT fence, task_key, state FROM attempts WHERE logical_key = $logical;",
            static stmt => (Fence: raw.sqlite3_column_int64(stmt, 0), Key: ColumnString(stmt, 1), State: ColumnString(stmt, 2)),
            ("$logical", task.LogicalKey));

        DispatchResult? previous = null;
        if (matches.Count > 0)
        {
            var match = matches[0];
            previous = match.Key != task.Key
                ? new("revision-conflict", match.Fence)
                : new(match.State switch
                {
                    "claimed" or "running" => "dispatcher-busy",
                    "recovery-required" => "recovery-required",
                    _ => "duplicate"
                }, match.Fence);
        }

        var active = previous ?? Active(tx);
        if (active is not null)
        {
            CommitPlain(tx);
            return active;
        }

        var grantTicks = grantExpiry.UtcTicks;
        Contract.Require(grantTicks > obs.EffectiveTicks, "approval-not-current");
        var deadlineTicks = CapDeadlineTicks(obs.EffectiveTicks, lease, grantTicks);
        var fence = ExecuteScalarLong(tx, """
            INSERT INTO attempts (task_key, logical_key, state, deadline, grant_expires_utc_ticks, deadline_utc_ticks, last_observed_utc_ticks)
            VALUES ($key, $logical, 'claimed', $deadline, $grant, $deadline_ticks, $observed)
            RETURNING fence;
            """,
            ("$key", task.Key),
            ("$logical", task.LogicalKey),
            ("$deadline", ToLegacyUnixMs(deadlineTicks)),
            ("$grant", grantTicks),
            ("$deadline_ticks", deadlineTicks),
            ("$observed", obs.EffectiveTicks))
            ?? throw new InvalidOperationException("claim-insert-failed");
        Record(tx, fence, "claimed", obs.EffectiveTicks);
        CommitPlain(tx);
        UpdateHighWater(fence, obs.EffectiveTicks);
        return new("claimed", fence);
    }

    public bool Start(long fence, DateTimeOffset now, TimeSpan? lease = null, DateTimeOffset? notAfter = null) =>
        Start(fence, now, lease, notAfter, CancellationToken.None) == StartOutcome.Started;

    internal StartOutcome Start(long fence, DateTimeOffset now, TimeSpan? lease, DateTimeOffset? notAfter,
        CancellationToken cancellationToken)
    {
        EnsureUsable();
        if (lease is { } check)
            Contract.Require(check > TimeSpan.Zero, "invalid-lease");

        long txObservedTicks = 0;
        CommitOutcome outcome;
        using (var tx = BeginImmediate("start", notAfter, cancellationToken))
        {
            var attempt = ReadAttempt(tx, fence);
            var obs = ObserveTime(now, fence, attempt?.LastObservedUtcTicks);
            if (attempt is null || attempt.State != "claimed")
            {
                Expire(tx, obs.EffectiveTicks);
                CommitPlain(tx);
                return StartOutcome.Unavailable;
            }

            if (attempt.GrantExpiresUtcTicks is not { } persistedGrantTicks)
            {
                UpdateState(tx, fence, "claimed", "recovery-required", obs.EffectiveTicks);
                CommitPlain(tx);
                UpdateHighWater(fence, obs.EffectiveTicks);
                return StartOutcome.Unavailable;
            }

            var effectiveGrantTicks = EffectiveGrantTicks(persistedGrantTicks, notAfter);
            if (obs.Regressed)
            {
                UpdateState(tx, fence, "claimed", "recovery-required", obs.EffectiveTicks);
                CommitPlain(tx);
                UpdateHighWater(fence, obs.EffectiveTicks);
                return StartOutcome.ClockRegression;
            }

            if (cancellationToken.IsCancellationRequested)
            {
                UpdateState(tx, fence, "claimed", "abandoned", obs.EffectiveTicks);
                CommitPlain(tx);
                UpdateHighWater(fence, obs.EffectiveTicks);
                return StartOutcome.Cancelled;
            }

            if (obs.EffectiveTicks >= effectiveGrantTicks)
            {
                if (attempt.EffectiveDeadlineTicks < effectiveGrantTicks && obs.EffectiveTicks >= attempt.EffectiveDeadlineTicks)
                {
                    UpdateState(tx, fence, "claimed", "recovery-required", obs.EffectiveTicks);
                    CommitPlain(tx);
                    UpdateHighWater(fence, obs.EffectiveTicks);
                    return StartOutcome.Unavailable;
                }

                // No call has begun, so an absolute-expiry refusal releases the claim without a start.
                UpdateState(tx, fence, "claimed", "abandoned", obs.EffectiveTicks);
                CommitPlain(tx);
                UpdateHighWater(fence, obs.EffectiveTicks);
                return StartOutcome.Expired;
            }

            if (obs.EffectiveTicks >= attempt.EffectiveDeadlineTicks)
            {
                UpdateState(tx, fence, "claimed", "recovery-required", obs.EffectiveTicks);
                CommitPlain(tx);
                UpdateHighWater(fence, obs.EffectiveTicks);
                return StartOutcome.Unavailable;
            }

            txObservedTicks = obs.EffectiveTicks;
            var priorLeaseDeadlineTicks = attempt.EffectiveDeadlineTicks;
            var newDeadlineTicks = lease is { } window
                ? CapDeadlineTicks(obs.EffectiveTicks, window, effectiveGrantTicks)
                : Math.Min(priorLeaseDeadlineTicks, effectiveGrantTicks);

            var changed = ExecuteNonQuery(tx, """
                UPDATE attempts
                SET state = 'running',
                    deadline = $deadline,
                    deadline_utc_ticks = $deadline_ticks,
                    last_observed_utc_ticks = $observed
                WHERE fence = $fence AND state = 'claimed';
                """,
                ("$deadline", ToLegacyUnixMs(newDeadlineTicks)),
                ("$deadline_ticks", newDeadlineTicks),
                ("$observed", obs.EffectiveTicks),
                ("$fence", fence));
            if (changed != 1)
            {
                CommitPlain(tx);
                return StartOutcome.Unavailable;
            }

            Record(tx, fence, "running", obs.EffectiveTicks);
            hooks?.AfterStateWrite?.Invoke("start");
            outcome = CommitWithGate(tx, "start", fence, true, obs.EffectiveTicks,
                effectiveGrantTicks, priorLeaseDeadlineTicks, now, cancellationToken);
        }

        if (outcome.Committed)
        {
            if (outcome.FollowUpTicks > txObservedTicks)
                AdvancePersistedObservedTicks(fence, outcome.FollowUpTicks);
            return StartOutcome.Started;
        }

        if (outcome.CallbackFailed)
        {
            FollowUpTransition("start-followup", fence, "claimed", "recovery-required", outcome.FollowUpTicks);
            throw new ProtocolException("commit-hook-callback-failed");
        }

        return outcome.GateStatus switch
        {
            CommitGateStatus.RejectedCancelled => FinishStartRejection(fence, "abandoned", outcome.FollowUpTicks, StartOutcome.Cancelled),
            CommitGateStatus.RejectedGrantExpired => FinishStartRejection(fence, "abandoned", outcome.FollowUpTicks, StartOutcome.Expired),
            CommitGateStatus.RejectedLeaseExpired => FinishStartRejection(fence, "recovery-required", outcome.FollowUpTicks, StartOutcome.Unavailable),
            CommitGateStatus.RejectedClockRegression => FinishStartRejection(fence, "recovery-required", outcome.FollowUpTicks, StartOutcome.ClockRegression),
            _ => StartOutcome.Unavailable
        };
    }

    private StartOutcome FinishStartRejection(long fence, string to, long ticks, StartOutcome result)
    {
        FollowUpTransition("start-followup", fence, "claimed", to, ticks);
        return result;
    }

    public bool Renew(long fence, DateTimeOffset now, TimeSpan lease, DateTimeOffset? notAfter = null,
        CancellationToken cancellationToken = default)
    {
        EnsureUsable();
        Contract.Require(lease > TimeSpan.Zero, "invalid-lease");
        long txObservedTicks = 0;
        CommitOutcome outcome;
        using (var tx = BeginImmediate("renew", notAfter, cancellationToken))
        {
            var attempt = ReadAttempt(tx, fence);
            var obs = ObserveTime(now, fence, attempt?.LastObservedUtcTicks);
            Expire(tx, obs.EffectiveTicks);
            attempt = ReadAttempt(tx, fence);
            if (attempt is null || attempt.State != "running")
            {
                CommitPlain(tx);
                return false;
            }

            if (attempt.GrantExpiresUtcTicks is not { } persistedGrantTicks)
            {
                UpdateState(tx, fence, "running", "recovery-required", obs.EffectiveTicks);
                CommitPlain(tx);
                UpdateHighWater(fence, obs.EffectiveTicks);
                return false;
            }

            var effectiveGrantTicks = EffectiveGrantTicks(persistedGrantTicks, notAfter);
            if (obs.Regressed || obs.EffectiveTicks >= effectiveGrantTicks || obs.EffectiveTicks >= attempt.EffectiveDeadlineTicks)
            {
                UpdateState(tx, fence, "running", "recovery-required", obs.EffectiveTicks);
                CommitPlain(tx);
                UpdateHighWater(fence, obs.EffectiveTicks);
                return false;
            }

            if (cancellationToken.IsCancellationRequested)
            {
                CommitPlain(tx);
                return false;
            }

            txObservedTicks = obs.EffectiveTicks;
            var priorLeaseDeadlineTicks = attempt.EffectiveDeadlineTicks;
            var proposedTicks = CapDeadlineTicks(obs.EffectiveTicks, lease, effectiveGrantTicks);
            var newDeadlineTicks = Math.Min(Math.Max(priorLeaseDeadlineTicks, proposedTicks), effectiveGrantTicks);
            var changed = ExecuteNonQuery(tx, """
                UPDATE attempts
                SET deadline = $deadline,
                    deadline_utc_ticks = $deadline_ticks,
                    last_observed_utc_ticks = $observed
                WHERE fence = $fence AND state = 'running';
                """,
                ("$deadline", ToLegacyUnixMs(newDeadlineTicks)),
                ("$deadline_ticks", newDeadlineTicks),
                ("$observed", obs.EffectiveTicks),
                ("$fence", fence));
            if (changed != 1)
            {
                CommitPlain(tx);
                return false;
            }

            Record(tx, fence, "heartbeat", obs.EffectiveTicks);
            hooks?.AfterStateWrite?.Invoke("renew");
            outcome = CommitWithGate(tx, "renew", fence, true, obs.EffectiveTicks,
                effectiveGrantTicks, priorLeaseDeadlineTicks, now, cancellationToken);
        }

        if (outcome.Committed)
        {
            if (outcome.FollowUpTicks > txObservedTicks)
                AdvancePersistedObservedTicks(fence, outcome.FollowUpTicks);
            return true;
        }

        if (outcome.CallbackFailed)
        {
            FollowUpTransition("renew-followup", fence, "running", "recovery-required", outcome.FollowUpTicks);
            throw new ProtocolException("commit-hook-callback-failed");
        }

        if (outcome.GateStatus is CommitGateStatus.RejectedGrantExpired
            or CommitGateStatus.RejectedLeaseExpired
            or CommitGateStatus.RejectedClockRegression)
        {
            FollowUpTransition("renew-followup", fence, "running", "recovery-required", outcome.FollowUpTicks);
        }

        return false;
    }

    public void CancelBeforeStart(long fence, DateTimeOffset now) =>
        Change(fence, now, "claimed", "abandoned");

    public bool Complete(long fence, DateTimeOffset now, byte[] evidence, DateTimeOffset? notAfter = null,
        CancellationToken cancellationToken = default)
    {
        EnsureUsable();
        var safe = normalize(evidence, "qa-ready");
        CommitOutcome outcome;
        using (var tx = BeginImmediate("complete", notAfter, cancellationToken))
        {
            var attempt = ReadAttempt(tx, fence);
            var obs = ObserveTime(now, fence, attempt?.LastObservedUtcTicks);
            Expire(tx, obs.EffectiveTicks);
            attempt = ReadAttempt(tx, fence);
            if (attempt is null || attempt.State != "running")
            {
                CommitPlain(tx);
                return false;
            }

            if (attempt.GrantExpiresUtcTicks is not { } persistedGrantTicks)
            {
                UpdateState(tx, fence, "running", "recovery-required", obs.EffectiveTicks);
                CommitPlain(tx);
                UpdateHighWater(fence, obs.EffectiveTicks);
                return false;
            }

            var effectiveGrantTicks = EffectiveGrantTicks(persistedGrantTicks, notAfter);
            if (obs.Regressed || cancellationToken.IsCancellationRequested ||
                obs.EffectiveTicks >= effectiveGrantTicks || obs.EffectiveTicks >= attempt.EffectiveDeadlineTicks)
            {
                // A call may have run. Late, cancelled, or regressed publication is refused and requires manual recovery.
                UpdateState(tx, fence, "running", "recovery-required", obs.EffectiveTicks);
                CommitPlain(tx);
                UpdateHighWater(fence, obs.EffectiveTicks);
                return false;
            }

            var priorLeaseDeadlineTicks = attempt.EffectiveDeadlineTicks;
            var changed = ExecuteNonQuery(tx, """
                UPDATE attempts
                SET state = 'qa-ready',
                    last_observed_utc_ticks = $observed
                WHERE fence = $fence AND state = 'running';
                """,
                ("$observed", obs.EffectiveTicks),
                ("$fence", fence));
            if (changed != 1)
            {
                CommitPlain(tx);
                return false;
            }

            Record(tx, fence, "qa-ready", obs.EffectiveTicks);
            hooks?.AfterStateWrite?.Invoke("complete");
            AddOutbox(tx, fence, safe);
            hooks?.AfterOutboxWrite?.Invoke("complete");
            outcome = CommitWithGate(tx, "complete", fence, true, obs.EffectiveTicks,
                effectiveGrantTicks, priorLeaseDeadlineTicks, now, cancellationToken);
        }

        if (outcome.Committed)
            return true;

        FollowUpTransition("complete-followup", fence, "running", "recovery-required", outcome.FollowUpTicks);
        if (outcome.CallbackFailed)
            throw new ProtocolException("commit-hook-callback-failed");
        return false;
    }

    public bool RequireRecovery(long fence, DateTimeOffset now, byte[]? diagnostic = null)
    {
        EnsureUsable();
        var safe = diagnostic is null ? null : OutboxEvidence.NormalizeRecoveryDiagnostic(diagnostic);
        using var tx = BeginImmediate("require-recovery", null, CancellationToken.None);
        var attempt = ReadAttempt(tx, fence);
        var obs = ObserveTime(now, fence, attempt?.LastObservedUtcTicks);
        Expire(tx, obs.EffectiveTicks);
        attempt = ReadAttempt(tx, fence);
        if (attempt is null)
        {
            CommitPlain(tx);
            return false;
        }

        if (attempt.State == "running")
        {
            UpdateState(tx, fence, "running", "recovery-required", obs.EffectiveTicks);
            if (safe is not null)
                AddRecoveryDiagnostic(tx, fence, safe, obs.EffectiveTicks);
            CommitPlain(tx);
            UpdateHighWater(fence, obs.EffectiveTicks);
            return true;
        }

        if (attempt.State == "recovery-required")
        {
            if (safe is not null && !HasRunningHistory(tx, fence))
            {
                CommitPlain(tx);
                UpdateHighWater(fence, obs.EffectiveTicks);
                return false;
            }

            if (safe is not null)
                AddRecoveryDiagnostic(tx, fence, safe, obs.EffectiveTicks);
            CommitPlain(tx);
            UpdateHighWater(fence, obs.EffectiveTicks);
            return true;
        }

        CommitPlain(tx);
        return false;
    }

    private void AddOutbox(ImmediateTransaction tx, long fence, byte[] evidence)
    {
        var inserted = ExecuteNonQuery(tx, """
            INSERT INTO outbox (fence, evidence_id, payload)
            SELECT fence, 'qa-' || task_key, $payload FROM attempts WHERE fence = $fence AND state = 'qa-ready';
            """, ("$payload", evidence), ("$fence", fence));
        Contract.Require(inserted == 1, "evidence-write-failed");
    }

    private void AddRecoveryDiagnostic(ImmediateTransaction tx, long fence, byte[] diagnostic, long recordedTicks)
    {
        ExecuteNonQuery(tx, """
            INSERT INTO recovery_diagnostics (fence, diagnostic_id, payload, recorded_utc_ticks)
            SELECT fence, 'recovery-' || task_key, $payload, $recorded
            FROM attempts
            WHERE fence = $fence AND state = 'recovery-required'
              AND EXISTS (SELECT 1 FROM history h WHERE h.fence = attempts.fence AND h.state = 'running')
              AND NOT EXISTS (SELECT 1 FROM recovery_diagnostics WHERE fence = $fence);
            """, ("$payload", diagnostic), ("$recorded", recordedTicks), ("$fence", fence));
    }

    private bool HasRunningHistory(ImmediateTransaction? tx, long fence) =>
        ExecuteScalarLong(tx, "SELECT 1 FROM history WHERE fence = $fence AND state = 'running' LIMIT 1;",
            ("$fence", fence)) is not null;

    private bool HasOutboxRow(ImmediateTransaction? tx, long fence) =>
        ExecuteScalarLong(tx, "SELECT 1 FROM outbox WHERE fence = $fence LIMIT 1;",
            ("$fence", fence)) is not null;

    public bool AbandonUncertain(long fence, DateTimeOffset now) =>
        Change(fence, now, "recovery-required", "abandoned");

    public DispatchResult? Observe(DateTimeOffset now)
    {
        EnsureUsable();
        using var tx = BeginImmediate("observe", null, CancellationToken.None);
        var obs = ObserveTime(now, null, null);
        Expire(tx, obs.EffectiveTicks);
        var active = Active(tx);
        CommitPlain(tx);
        return active;
    }

    public IReadOnlyList<string> ReadHistory(long fence)
    {
        EnsureAutocommitReadable();
        var history = QueryRows(null, "SELECT state FROM history WHERE fence = $fence ORDER BY event;",
            static stmt => ColumnString(stmt, 0),
            ("$fence", fence));
        foreach (var state in history)
            Contract.Require(state is "claimed" or "running" or "recovery-required" or "qa-ready" or "abandoned" or "heartbeat",
                "invalid-dispatch-history");
        return history;
    }

    public OutboxEntry? ReadEvidence(long fence)
    {
        EnsureAutocommitReadable();
        var rows = QueryRows(null, """
            SELECT o.evidence_id, o.payload, a.task_key
            FROM outbox o
            JOIN attempts a ON a.fence = o.fence
            WHERE o.fence = $fence AND a.state = 'qa-ready';
            """,
            static stmt => (Id: ColumnString(stmt, 0), Payload: ColumnBlob(stmt, 1), TaskKey: ColumnString(stmt, 2)),
            ("$fence", fence));
        if (rows.Count == 0)
            return null;
        var row = rows[0];
        Contract.Require(row.Id == "qa-" + row.TaskKey, "evidence-not-public");
        var normalized = OutboxEvidence.Normalize(row.Payload, "qa-ready");
        return new(row.Id, normalized);
    }

    public DiagnosticEntry? ReadRecoveryDiagnostic(long fence)
    {
        EnsureAutocommitReadable();
        if (!TableExists(null, "recovery_diagnostics"))
            return null;
        var rows = QueryRows(null, """
            SELECT d.diagnostic_id, d.payload, a.task_key
            FROM recovery_diagnostics d
            JOIN attempts a ON a.fence = d.fence
            WHERE d.fence = $fence
              AND a.state IN ('recovery-required', 'abandoned')
              AND EXISTS (SELECT 1 FROM history h WHERE h.fence = a.fence AND h.state = 'running');
            """,
            static stmt => (Id: ColumnString(stmt, 0), Payload: ColumnBlob(stmt, 1), TaskKey: ColumnString(stmt, 2)),
            ("$fence", fence));
        if (rows.Count == 0)
            return null;
        var row = rows[0];
        Contract.Require(row.Id == "recovery-" + row.TaskKey, "evidence-not-public");
        var normalized = OutboxEvidence.NormalizeRecoveryDiagnostic(row.Payload);
        return new(row.Id, normalized);
    }

    private bool Change(long fence, DateTimeOffset now, string from, string to)
    {
        EnsureUsable();
        using var tx = BeginImmediate($"change-{from}-{to}", null, CancellationToken.None);
        var attempt = ReadAttempt(tx, fence);
        var obs = ObserveTime(now, fence, attempt?.LastObservedUtcTicks);
        Expire(tx, obs.EffectiveTicks);
        var updated = UpdateState(tx, fence, from, to, obs.EffectiveTicks);
        CommitPlain(tx);
        if (updated)
            UpdateHighWater(fence, obs.EffectiveTicks);
        return updated;
    }

    private void AdvancePersistedObservedTicks(long fence, long observedTicks)
    {
        EnsureUsable();
        using var tx = BeginImmediate("advance-observed", null, CancellationToken.None);
        ExecuteNonQuery(tx, """
            UPDATE attempts
            SET last_observed_utc_ticks = $observed
            WHERE fence = $fence
              AND state = 'running'
              AND (last_observed_utc_ticks IS NULL OR last_observed_utc_ticks < $observed);
            """, ("$observed", observedTicks), ("$fence", fence));
        CommitPlain(tx);
        UpdateHighWater(fence, observedTicks);
    }

    private void FollowUpTransition(string operation, long fence, string from, string to, long ticks)
    {
        EnsureUsable();
        using var tx = BeginImmediate(operation, null, CancellationToken.None);
        var attempt = ReadAttempt(tx, fence);
        var effectiveTicks = attempt?.LastObservedUtcTicks is { } persisted && persisted > ticks ? persisted : ticks;
        UpdateState(tx, fence, from, to, effectiveTicks);
        CommitPlain(tx);
        UpdateHighWater(fence, effectiveTicks);
    }

    private CommitOutcome CommitWithGate(
        ImmediateTransaction tx,
        string operation,
        long fence,
        bool stateMatches,
        long txObservedTicks,
        long effectiveGrantTicks,
        long priorLeaseDeadlineTicks,
        DateTimeOffset supplied,
        CancellationToken cancellationToken)
    {
        var gateStatus = CommitGateStatus.NotEvaluated;
        var hookObservedTicks = txObservedTicks;
        Exception? hookException = null;

        // Pure in-memory commit callback: zero SQL queries and zero connection reentry.
        delegate_commit hook = _ =>
        {
            try
            {
                hooks?.BeforeCommitHookEvaluate?.Invoke(operation);
                if (!stateMatches)
                {
                    gateStatus = CommitGateStatus.RejectedInvalidState;
                    return 1;
                }

                if (cancellationToken.IsCancellationRequested)
                {
                    gateStatus = CommitGateStatus.RejectedCancelled;
                    return 1;
                }

                var commitNowTicks = (time is null ? supplied : time.GetUtcNow()).UtcTicks;
                hookObservedTicks = commitNowTicks;
                if (commitNowTicks < txObservedTicks)
                {
                    gateStatus = CommitGateStatus.RejectedClockRegression;
                    return 1;
                }

                if (commitNowTicks >= effectiveGrantTicks)
                {
                    gateStatus = CommitGateStatus.RejectedGrantExpired;
                    return 1;
                }

                if (commitNowTicks >= priorLeaseDeadlineTicks)
                {
                    gateStatus = CommitGateStatus.RejectedLeaseExpired;
                    return 1;
                }

                // Final cancellation recheck immediately after the time sample and before hook approval.
                if (cancellationToken.IsCancellationRequested)
                {
                    gateStatus = CommitGateStatus.RejectedCancelled;
                    return 1;
                }

                gateStatus = CommitGateStatus.Allowed;
                return 0;
            }
            catch (Exception ex)
            {
                hookException = ex;
                gateStatus = CommitGateStatus.CallbackException;
                return 1;
            }
        };

        var simulated = hooks?.SimulatePostHookCommitFailure?.Invoke(operation);
        var (rc, ext, error) = tx.TryCommit(hook, simulated);
        var followUpTicks = Math.Max(txObservedTicks, hookObservedTicks);
        if (rc == raw.SQLITE_OK)
        {
            UpdateHighWater(fence, followUpTicks);
            hooks?.AfterCommitSuccess?.Invoke(operation);
            return new(true, false, gateStatus, followUpTicks);
        }

        if (gateStatus == CommitGateStatus.Allowed)
        {
            _ = tx.EnsureRolledBack();
            PoisonAndClose();
            throw new ProtocolException("uncertain-commit");
        }

        if (!tx.EnsureRolledBack())
            throw new ProtocolException("rollback-unconfirmed");

        UpdateHighWater(fence, followUpTicks);

        if (gateStatus == CommitGateStatus.CallbackException || hookException is not null)
            return new(false, true, CommitGateStatus.CallbackException, followUpTicks);

        if (rc == raw.SQLITE_CONSTRAINT && ext == raw.SQLITE_CONSTRAINT_COMMITHOOK &&
            gateStatus is CommitGateStatus.RejectedGrantExpired
                or CommitGateStatus.RejectedLeaseExpired
                or CommitGateStatus.RejectedCancelled
                or CommitGateStatus.RejectedClockRegression
                or CommitGateStatus.RejectedInvalidState &&
            IsAutocommit)
        {
            return new(false, false, gateStatus, followUpTicks);
        }

        throw new SqliteException(error, rc, ext);
    }

    private ObservedTime ObserveTime(DateTimeOffset supplied, long? fence, long? persistedLastObservedTicks)
    {
        var rawNow = time is null ? supplied : time.GetUtcNow();
        var rawTicks = rawNow.UtcTicks;
        var floorTicks = persistedLastObservedTicks ?? long.MinValue;
        if (fence is { } f && highWaterTicks.TryGetValue(f, out var memTicks))
            floorTicks = Math.Max(floorTicks, memTicks);
        if (time is not null && supplied != default)
            floorTicks = Math.Max(floorTicks, supplied.UtcTicks);

        if (rawTicks < floorTicks)
            return new(true, floorTicks, rawTicks);

        if (fence is { } tracked)
            UpdateHighWater(tracked, rawTicks);
        return new(false, rawTicks, rawTicks);
    }

    private void UpdateHighWater(long fence, long ticks)
    {
        if (!highWaterTicks.TryGetValue(fence, out var current) || ticks > current)
            highWaterTicks[fence] = ticks;
    }

    private static long EffectiveGrantTicks(long persistedGrantTicks, DateTimeOffset? callerLimit) =>
        callerLimit is { } limit && limit.UtcTicks < persistedGrantTicks ? limit.UtcTicks : persistedGrantTicks;

    private static long CapDeadlineTicks(long currentTicks, TimeSpan lease, long grantExpiresTicks)
    {
        Contract.Require(lease > TimeSpan.Zero, "invalid-lease");
        var maxTicks = DateTimeOffset.MaxValue.UtcTicks;
        var rawDeadline = currentTicks <= maxTicks - lease.Ticks ? currentTicks + lease.Ticks : maxTicks;
        return Math.Min(rawDeadline, grantExpiresTicks);
    }

    private static long ToLegacyUnixMs(long utcTicks) =>
        new DateTimeOffset(utcTicks, TimeSpan.Zero).ToUnixTimeMilliseconds();

    private AttemptRow? ReadAttempt(ImmediateTransaction? tx, long fence)
    {
        var rows = QueryRows(tx, """
            SELECT fence, task_key, logical_key, state, deadline,
                   grant_expires_utc_ticks, deadline_utc_ticks, last_observed_utc_ticks
            FROM attempts
            WHERE fence = $fence;
            """,
            static stmt => new AttemptRow(
                raw.sqlite3_column_int64(stmt, 0),
                ColumnString(stmt, 1),
                ColumnString(stmt, 2),
                ColumnString(stmt, 3),
                raw.sqlite3_column_int64(stmt, 4),
                ColumnNullableLong(stmt, 5),
                ColumnNullableLong(stmt, 6),
                ColumnNullableLong(stmt, 7)),
            ("$fence", fence));
        return rows.Count == 0 ? null : rows[0];
    }

    private void Expire(ImmediateTransaction tx, long nowTicks)
    {
        var fence = ExecuteScalarLong(tx, """
            UPDATE attempts
            SET state = 'recovery-required',
                last_observed_utc_ticks = CASE
                  WHEN last_observed_utc_ticks IS NULL OR last_observed_utc_ticks < $now_ticks THEN $now_ticks
                  ELSE last_observed_utc_ticks
                END
            WHERE state IN ('claimed', 'running')
              AND (
                grant_expires_utc_ticks IS NULL
                OR grant_expires_utc_ticks <= $now_ticks
                OR COALESCE(deadline_utc_ticks, deadline * 10000 + $epoch_ticks) <= $now_ticks
              )
            RETURNING fence;
            """, ("$now_ticks", nowTicks), ("$epoch_ticks", UnixEpochTicks));
        if (fence is { } expiredFence)
        {
            Record(tx, expiredFence, "recovery-required", nowTicks);
            UpdateHighWater(expiredFence, nowTicks);
        }
    }

    private DispatchResult? Active(ImmediateTransaction tx)
    {
        var rows = QueryRows(tx,
            "SELECT fence, state FROM attempts WHERE state IN ('claimed','running','recovery-required');",
            static stmt => (Fence: raw.sqlite3_column_int64(stmt, 0), State: ColumnString(stmt, 1)));
        if (rows.Count == 0)
            return null;
        return new(rows[0].State == "recovery-required" ? "recovery-required" : "dispatcher-busy", rows[0].Fence);
    }

    private bool UpdateState(ImmediateTransaction tx, long fence, string from, string to, long nowTicks)
    {
        var changed = ExecuteNonQuery(tx, """
            UPDATE attempts
            SET state = $to,
                last_observed_utc_ticks = CASE
                  WHEN last_observed_utc_ticks IS NULL OR last_observed_utc_ticks < $now_ticks THEN $now_ticks
                  ELSE last_observed_utc_ticks
                END
            WHERE fence = $fence AND state = $from;
            """, ("$to", to), ("$now_ticks", nowTicks), ("$fence", fence), ("$from", from));
        if (changed != 1)
            return false;
        Record(tx, fence, to, nowTicks);
        return true;
    }

    private void Record(ImmediateTransaction tx, long fence, string state, long nowTicks) =>
        ExecuteNonQuery(tx, "INSERT INTO history (fence, state, at_utc_ms) VALUES ($fence, $state, $time);",
            ("$fence", fence), ("$state", state), ("$time", ToLegacyUnixMs(nowTicks)));

    private ImmediateTransaction BeginImmediate(string operation, DateTimeOffset? deadline, CancellationToken cancellationToken)
    {
        EnsureUsable();
        var handle = RequireHandle();
        raw.sqlite3_busy_timeout(handle, 0);
        var timeout = hooks?.BusyTimeout ?? TimeSpan.FromSeconds(3);
        var maxRetries = hooks?.MaxBusyRetries ?? 200;
        var stopwatch = Stopwatch.StartNew();
        var attempt = 0;
        var triedAfterStop = false;

        while (true)
        {
            var rc = raw.sqlite3_exec(handle, "BEGIN IMMEDIATE;");
            if (rc == raw.SQLITE_OK)
                return new(handle, operation, deadline, cancellationToken, hooks?.OverrideRollback, PoisonAndClose);

            var ext = raw.sqlite3_extended_errcode(handle);
            var error = raw.sqlite3_errmsg(handle).utf8_to_string();
            var primary = rc & 0xff;
            if (primary is not (raw.SQLITE_BUSY or raw.SQLITE_LOCKED))
                throw new SqliteException(error, rc, ext);

            attempt++;
            hooks?.OnBusy?.Invoke(operation, attempt);

            if (attempt > maxRetries || stopwatch.Elapsed >= timeout)
                throw new SqliteException(error, rc, ext);

            var cancelled = cancellationToken.IsCancellationRequested;
            var expired = deadline is { } limit && time is not null && time.GetUtcNow() >= limit;
            if (cancelled || expired)
            {
                if (triedAfterStop)
                    throw new SqliteException(error, rc, ext);
                triedAfterStop = true;
                continue;
            }

            WaitRetry(timeout - stopwatch.Elapsed, cancellationToken);
            if (cancellationToken.IsCancellationRequested || (deadline is { } waitLimit && time is not null && time.GetUtcNow() >= waitLimit))
                throw new SqliteException(error, rc, ext);
        }
    }

    private int ExecuteNonQuery(ImmediateTransaction? tx, string sql, params (string Name, object? Value)[] parameters)
    {
        var handle = RequireHandle();
        var operation = tx?.Operation ?? "query";
        var deadline = tx?.Deadline;
        var cancellationToken = tx?.CancellationToken ?? CancellationToken.None;
        return ExecuteWithBoundedWait(handle, operation, sql, parameters, deadline, cancellationToken, static stmt =>
        {
            var rc = raw.sqlite3_step(stmt);
            return rc == raw.SQLITE_DONE ? (true, rc, 0) : (false, rc, 0);
        }, _ => raw.sqlite3_changes(handle));
    }

    private long? ExecuteScalarLong(ImmediateTransaction? tx, string sql, params (string Name, object? Value)[] parameters)
    {
        var rows = QueryRows(tx, sql, static stmt => ColumnNullableLong(stmt, 0), parameters);
        return rows.Count == 0 ? null : rows[0];
    }

    private List<T> QueryRows<T>(ImmediateTransaction? tx, string sql, Func<sqlite3_stmt, T> read,
        params (string Name, object? Value)[] parameters)
    {
        var handle = RequireHandle();
        var operation = tx?.Operation ?? "query";
        var deadline = tx?.Deadline;
        var cancellationToken = tx?.CancellationToken ?? CancellationToken.None;
        var timeout = hooks?.BusyTimeout ?? TimeSpan.FromSeconds(3);
        var maxRetries = hooks?.MaxBusyRetries ?? 200;
        var stopwatch = Stopwatch.StartNew();
        var attempt = 0;

        while (true)
        {
            EnsureUsable();
            var rc = raw.sqlite3_prepare_v2(handle, sql, out var stmt);
            if (rc != raw.SQLITE_OK)
            {
                stmt?.Dispose();
                var ext = raw.sqlite3_extended_errcode(handle);
                var error = raw.sqlite3_errmsg(handle).utf8_to_string();
                if (!IsRetryableLock(rc))
                    throw new SqliteException(error, rc, ext);
                HandleStatementBusy(operation, rc, ext, error, ref attempt, maxRetries, stopwatch, timeout, deadline, cancellationToken);
                continue;
            }

            using (stmt)
            {
                BindParameters(handle, stmt, parameters);
                var stepRc = raw.sqlite3_step(stmt);
                if (IsRetryableLock(stepRc))
                {
                    var ext = raw.sqlite3_extended_errcode(handle);
                    var error = raw.sqlite3_errmsg(handle).utf8_to_string();
                    raw.sqlite3_reset(stmt);
                    HandleStatementBusy(operation, stepRc, ext, error, ref attempt, maxRetries, stopwatch, timeout, deadline, cancellationToken);
                    continue;
                }

                var results = new List<T>();
                while (stepRc == raw.SQLITE_ROW)
                {
                    results.Add(read(stmt));
                    stepRc = raw.sqlite3_step(stmt);
                }

                if (stepRc != raw.SQLITE_DONE)
                {
                    var ext = raw.sqlite3_extended_errcode(handle);
                    var error = raw.sqlite3_errmsg(handle).utf8_to_string();
                    throw new SqliteException(error, stepRc, ext);
                }

                return results;
            }
        }
    }

    private T ExecuteWithBoundedWait<T>(
        sqlite3 handle,
        string operation,
        string sql,
        (string Name, object? Value)[] parameters,
        DateTimeOffset? deadline,
        CancellationToken cancellationToken,
        Func<sqlite3_stmt, (bool Done, int Rc, int Unused)> step,
        Func<sqlite3_stmt, T> resultSelector)
    {
        var timeout = hooks?.BusyTimeout ?? TimeSpan.FromSeconds(3);
        var maxRetries = hooks?.MaxBusyRetries ?? 200;
        var stopwatch = Stopwatch.StartNew();
        var attempt = 0;

        while (true)
        {
            EnsureUsable();
            var rc = raw.sqlite3_prepare_v2(handle, sql, out var stmt);
            if (rc != raw.SQLITE_OK)
            {
                stmt?.Dispose();
                var ext = raw.sqlite3_extended_errcode(handle);
                var error = raw.sqlite3_errmsg(handle).utf8_to_string();
                if (!IsRetryableLock(rc))
                    throw new SqliteException(error, rc, ext);
                HandleStatementBusy(operation, rc, ext, error, ref attempt, maxRetries, stopwatch, timeout, deadline, cancellationToken);
                continue;
            }

            using (stmt)
            {
                BindParameters(handle, stmt, parameters);
                var (_, stepRc, _) = step(stmt);
                if (stepRc == raw.SQLITE_DONE)
                    return resultSelector(stmt);

                var ext = raw.sqlite3_extended_errcode(handle);
                var error = raw.sqlite3_errmsg(handle).utf8_to_string();
                if (!IsRetryableLock(stepRc))
                    throw new SqliteException(error, stepRc, ext);
                raw.sqlite3_reset(stmt);
                HandleStatementBusy(operation, stepRc, ext, error, ref attempt, maxRetries, stopwatch, timeout, deadline, cancellationToken);
            }
        }
    }

    private void HandleStatementBusy(
        string operation,
        int rc,
        int ext,
        string error,
        ref int attempt,
        int maxRetries,
        Stopwatch stopwatch,
        TimeSpan timeout,
        DateTimeOffset? deadline,
        CancellationToken cancellationToken)
    {
        attempt++;
        hooks?.OnBusy?.Invoke(operation + "-stmt", attempt);

        if (cancellationToken.IsCancellationRequested ||
            (deadline is { } limit && time is not null && time.GetUtcNow() >= limit) ||
            attempt > maxRetries ||
            stopwatch.Elapsed >= timeout)
        {
            throw new SqliteException(error, rc, ext);
        }

        WaitRetry(timeout - stopwatch.Elapsed, cancellationToken);

        if (cancellationToken.IsCancellationRequested ||
            (deadline is { } waitLimit && time is not null && time.GetUtcNow() >= waitLimit))
        {
            throw new SqliteException(error, rc, ext);
        }
    }

    private static void WaitRetry(TimeSpan remaining, CancellationToken cancellationToken)
    {
        var remainingMs = Math.Max(1, Math.Min(15, (int)remaining.TotalMilliseconds));
        if (cancellationToken.CanBeCanceled)
            cancellationToken.WaitHandle.WaitOne(remainingMs);
        else
            Thread.Sleep(remainingMs);
    }

    private static bool IsRetryableLock(int rc) => (rc & 0xff) is raw.SQLITE_BUSY or raw.SQLITE_LOCKED;

    private static void BindParameters(sqlite3 handle, sqlite3_stmt stmt, (string Name, object? Value)[] parameters)
    {
        foreach (var (name, value) in parameters)
        {
            var index = raw.sqlite3_bind_parameter_index(stmt, name);
            if (index <= 0)
                throw new InvalidOperationException($"sqlite-parameter-not-found:{name}");

            var rc = value switch
            {
                null => raw.sqlite3_bind_null(stmt, index),
                string s => raw.sqlite3_bind_text(stmt, index, s),
                long l => raw.sqlite3_bind_int64(stmt, index, l),
                byte[] b => raw.sqlite3_bind_blob(stmt, index, b),
                _ => throw new InvalidOperationException($"sqlite-parameter-type-unsupported:{name}")
            };
            if (rc != raw.SQLITE_OK)
                throw new SqliteException(raw.sqlite3_errmsg(handle).utf8_to_string(), rc, raw.sqlite3_extended_errcode(handle));
        }
    }

    private static string ColumnString(sqlite3_stmt stmt, int col) =>
        raw.sqlite3_column_type(stmt, col) == raw.SQLITE_NULL ? "" : raw.sqlite3_column_text(stmt, col).utf8_to_string();

    private static long? ColumnNullableLong(sqlite3_stmt stmt, int col) =>
        raw.sqlite3_column_type(stmt, col) == raw.SQLITE_NULL ? null : raw.sqlite3_column_int64(stmt, col);

    private static byte[] ColumnBlob(sqlite3_stmt stmt, int col) =>
        raw.sqlite3_column_type(stmt, col) == raw.SQLITE_NULL ? [] : raw.sqlite3_column_blob(stmt, col).ToArray();

    private void CommitPlain(ImmediateTransaction tx)
    {
        var (rc, ext, error) = tx.TryCommit(null, null);
        if (rc != raw.SQLITE_OK)
        {
            if (!tx.EnsureRolledBack())
                throw new ProtocolException("rollback-unconfirmed");
            throw new SqliteException(error, rc, ext);
        }
    }

    private sqlite3 RequireHandle()
    {
        EnsureUsable();
        return db.Handle is { IsInvalid: false, IsClosed: false } handle
            ? handle
            : throw new InvalidOperationException("sqlite-handle-unavailable");
    }

    public void Dispose()
    {
        if (poisoned)
            return;
        try
        {
            if (db.Handle is { IsInvalid: false, IsClosed: false } handle)
                raw.sqlite3_commit_hook(handle, null, null);
        }
        catch
        {
            // Dispose still completes.
        }
        db.Dispose();
    }

    private enum CommitGateStatus
    {
        NotEvaluated,
        Allowed,
        RejectedInvalidState,
        RejectedCancelled,
        RejectedClockRegression,
        RejectedGrantExpired,
        RejectedLeaseExpired,
        CallbackException
    }

    private sealed record CommitOutcome(bool Committed, bool CallbackFailed, CommitGateStatus GateStatus, long FollowUpTicks);
    private sealed record ObservedTime(bool Regressed, long EffectiveTicks, long RawTicks);

    private sealed record SchemaState(
        bool HasAttempts,
        bool HasGrantExpiresColumn,
        bool HasDeadlineTicksColumn,
        bool HasLastObservedTicksColumn,
        bool HasDiagnosticsTable,
        bool HasGrantImmutableTrigger)
    {
        public bool IsComplete => HasAttempts && HasGrantExpiresColumn && HasDeadlineTicksColumn &&
            HasLastObservedTicksColumn && HasDiagnosticsTable && HasGrantImmutableTrigger;
    }

    private sealed record AttemptRow(
        long Fence,
        string TaskKey,
        string LogicalKey,
        string State,
        long LegacyDeadlineMs,
        long? GrantExpiresUtcTicks,
        long? DeadlineUtcTicks,
        long? LastObservedUtcTicks)
    {
        public long EffectiveDeadlineTicks =>
            DeadlineUtcTicks ?? (UnixEpochTicks + LegacyDeadlineMs * TimeSpan.TicksPerMillisecond);
    }

    private sealed class ImmediateTransaction(
        sqlite3 handle,
        string operation,
        DateTimeOffset? deadline,
        CancellationToken cancellationToken,
        Func<int>? overrideRollback,
        Action onUnconfirmedRollback) : IDisposable
    {
        private bool completed;

        public string Operation { get; } = operation;
        public DateTimeOffset? Deadline { get; } = deadline;
        public CancellationToken CancellationToken { get; } = cancellationToken;

        public (int Rc, int Ext, string Error) TryCommit(
            delegate_commit? hook,
            (int Rc, int Ext, string Error, PostHookCommitSimulation Mode)? simulated)
        {
            if (simulated is { Mode: PostHookCommitSimulation.FailedRolledBackAfterHook } simFail && hook is not null)
            {
                var decision = hook(null);
                if (decision != 0)
                {
                    _ = EnsureRolledBack();
                    return (raw.SQLITE_CONSTRAINT, raw.SQLITE_CONSTRAINT_COMMITHOOK, "commit-hook-rejected");
                }

                _ = EnsureRolledBack();
                return (simFail.Rc, simFail.Ext, simFail.Error);
            }

            if (hook is not null)
                raw.sqlite3_commit_hook(handle, hook, null);
            try
            {
                var rc = raw.sqlite3_exec(handle, "COMMIT;");
                var ext = rc == raw.SQLITE_OK ? raw.SQLITE_OK : raw.sqlite3_extended_errcode(handle);
                var error = rc == raw.SQLITE_OK ? "" : raw.sqlite3_errmsg(handle).utf8_to_string();
                completed = rc == raw.SQLITE_OK;
                if (completed && simulated is { Mode: PostHookCommitSimulation.LostAckAfterCommit } simLost)
                    return (simLost.Rc, simLost.Ext, simLost.Error);
                return (rc, ext, error);
            }
            finally
            {
                if (hook is not null)
                {
                    raw.sqlite3_commit_hook(handle, null, null);
                    GC.KeepAlive(hook);
                }
            }
        }

        public bool EnsureRolledBack()
        {
            if (completed)
                return true;
            if (handle.IsInvalid || handle.IsClosed || raw.sqlite3_get_autocommit(handle) != 0)
            {
                completed = true;
                return true;
            }

            int rc;
            try
            {
                rc = overrideRollback is { } inject ? inject() : raw.sqlite3_exec(handle, "ROLLBACK;");
            }
            catch
            {
                completed = true;
                onUnconfirmedRollback();
                return false;
            }

            var confirmed = rc == raw.SQLITE_OK &&
                !handle.IsInvalid &&
                !handle.IsClosed &&
                raw.sqlite3_get_autocommit(handle) != 0;
            completed = true;
            if (!confirmed)
                onUnconfirmedRollback();
            return confirmed;
        }

        public void Dispose() => _ = EnsureRolledBack();
    }
}
