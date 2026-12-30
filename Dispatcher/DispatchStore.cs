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

internal sealed record DispatchStoreHooks(
    Action<string, int>? OnBusy = null,
    Action<string>? AfterStateWrite = null,
    Action<string>? AfterOutboxWrite = null,
    Action<string>? BeforeCommitHookEvaluate = null,
    Action<string>? AfterCommitSuccess = null,
    Func<string, (int Rc, int Ext, string Error)?>? SimulatePostHookCommitFailure = null,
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
            Pooling = false,
            DefaultTimeout = 3
        }.ToString());
        try
        {
            db.Open();
            using var command = Command("PRAGMA foreign_keys = ON;");
            command.ExecuteNonQuery();
            if (!readOnly)
                EnsureSchema(create);
        }
        catch
        {
            db.Dispose();
            throw;
        }
    }

    internal bool IsAutocommit =>
        db.Handle is { IsInvalid: false, IsClosed: false } handle && raw.sqlite3_get_autocommit(handle) != 0;

    private void EnsureSchema(bool create)
    {
        var state = ReadSchemaState();
        if (!state.HasAttempts)
        {
            if (!create)
                return;
            using var tx = BeginImmediate("init", null, CancellationToken.None);
            state = ReadSchemaState();
            if (!state.HasAttempts)
                Initialize();
            else
                MigrateMissing(state);
            CommitPlain(tx);
            return;
        }

        if (state.IsComplete)
            return;

        using var migration = BeginImmediate("migrate", null, CancellationToken.None);
        state = ReadSchemaState();
        if (state.HasAttempts && !state.IsComplete)
            MigrateMissing(state);
        CommitPlain(migration);
    }

    private SchemaState ReadSchemaState()
    {
        var hasAttempts = TableExists("attempts");
        if (!hasAttempts)
            return new(false, false, false, false, false, false);

        var columns = new HashSet<string>(StringComparer.Ordinal);
        using (var info = Command("PRAGMA table_info(attempts);"))
        using (var reader = info.ExecuteReader())
        {
            while (reader.Read())
                columns.Add(reader.GetString(1));
        }

        var hasDiagnostics = TableExists("recovery_diagnostics");
        var hasTrigger = TriggerExists("attempts_grant_immutable");
        return new(
            true,
            columns.Contains("grant_expires_utc_ticks"),
            columns.Contains("deadline_utc_ticks"),
            columns.Contains("last_observed_utc_ticks"),
            hasDiagnostics,
            hasTrigger);
    }

    private bool TableExists(string name)
    {
        using var query = Command("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = $name;", ("$name", name));
        return query.ExecuteScalar() is not null;
    }

    private bool TriggerExists(string name)
    {
        using var query = Command("SELECT 1 FROM sqlite_master WHERE type = 'trigger' AND name = $name;", ("$name", name));
        return query.ExecuteScalar() is not null;
    }

    private void Initialize()
    {
        using var command = Command("""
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
            CREATE UNIQUE INDEX IF NOT EXISTS one_active ON attempts ((1))
              WHERE state IN ('claimed', 'running', 'recovery-required');
            CREATE TABLE IF NOT EXISTS history (
              event INTEGER PRIMARY KEY AUTOINCREMENT,
              fence INTEGER NOT NULL REFERENCES attempts(fence),
              state TEXT NOT NULL,
              at_utc_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS outbox (
              fence INTEGER PRIMARY KEY REFERENCES attempts(fence),
              evidence_id TEXT NOT NULL UNIQUE,
              payload BLOB NOT NULL
            );
            CREATE TABLE IF NOT EXISTS recovery_diagnostics (
              fence INTEGER PRIMARY KEY REFERENCES attempts(fence),
              diagnostic_id TEXT NOT NULL UNIQUE,
              payload BLOB NOT NULL,
              recorded_utc_ticks INTEGER NOT NULL
            );
            CREATE TRIGGER IF NOT EXISTS attempts_grant_immutable
            BEFORE UPDATE OF grant_expires_utc_ticks ON attempts
            WHEN OLD.grant_expires_utc_ticks IS NOT NEW.grant_expires_utc_ticks
            BEGIN
              SELECT RAISE(ABORT, 'grant-expiry-immutable');
            END;
            """);
        command.ExecuteNonQuery();
    }

    private void MigrateMissing(SchemaState state)
    {
        // Additive migration only: leave existing legacy rows NULL and never invent grant authority.
        if (!state.HasGrantExpiresColumn)
            ExecuteNonQuery("ALTER TABLE attempts ADD COLUMN grant_expires_utc_ticks INTEGER;");
        if (!state.HasDeadlineTicksColumn)
            ExecuteNonQuery("ALTER TABLE attempts ADD COLUMN deadline_utc_ticks INTEGER;");
        if (!state.HasLastObservedTicksColumn)
            ExecuteNonQuery("ALTER TABLE attempts ADD COLUMN last_observed_utc_ticks INTEGER;");
        if (!state.HasDiagnosticsTable)
            ExecuteNonQuery("""
                CREATE TABLE IF NOT EXISTS recovery_diagnostics (
                  fence INTEGER PRIMARY KEY REFERENCES attempts(fence),
                  diagnostic_id TEXT NOT NULL UNIQUE,
                  payload BLOB NOT NULL,
                  recorded_utc_ticks INTEGER NOT NULL
                );
                """);
        if (!state.HasGrantImmutableTrigger)
            ExecuteNonQuery("""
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
        Contract.Require(lease > TimeSpan.Zero, "invalid-lease");
        using var tx = BeginImmediate("claim", grantExpiry, CancellationToken.None);
        var obs = ObserveTime(now, null, null);
        if (obs.Regressed)
            throw new ProtocolException("clock-regression");
        Expire(obs.EffectiveTicks);
        DispatchResult? previous = null;
        using (var query = Command("""
            SELECT fence, task_key, state FROM attempts WHERE logical_key = $logical;
            """, ("$logical", task.LogicalKey)))
        using (var row = query.ExecuteReader())
        {
            if (row.Read())
                previous = row.GetString(1) != task.Key ? new("revision-conflict", row.GetInt64(0))
                    : new(row.GetString(2) switch
                    {
                        "claimed" or "running" => "dispatcher-busy",
                        "recovery-required" => "recovery-required",
                        _ => "duplicate"
                    }, row.GetInt64(0));
        }

        var active = previous ?? Active();
        if (active is not null)
        {
            CommitPlain(tx);
            return active;
        }

        var grantTicks = grantExpiry.UtcTicks;
        Contract.Require(grantTicks > obs.EffectiveTicks, "approval-not-current");
        var deadlineTicks = CapDeadlineTicks(obs.EffectiveTicks, lease, grantTicks);
        using var insert = Command("""
            INSERT INTO attempts (task_key, logical_key, state, deadline, grant_expires_utc_ticks, deadline_utc_ticks, last_observed_utc_ticks)
            VALUES ($key, $logical, 'claimed', $deadline, $grant, $deadline_ticks, $observed)
            RETURNING fence;
            """,
            ("$key", task.Key),
            ("$logical", task.LogicalKey),
            ("$deadline", ToLegacyUnixMs(deadlineTicks)),
            ("$grant", grantTicks),
            ("$deadline_ticks", deadlineTicks),
            ("$observed", obs.EffectiveTicks));
        var fence = (long)insert.ExecuteScalar()!;
        Record(fence, "claimed", obs.EffectiveTicks);
        CommitPlain(tx);
        UpdateHighWater(fence, obs.EffectiveTicks);
        return new("claimed", fence);
    }

    public bool Start(long fence, DateTimeOffset now, TimeSpan? lease = null, DateTimeOffset? notAfter = null) =>
        Start(fence, now, lease, notAfter, CancellationToken.None) == StartOutcome.Started;

    internal StartOutcome Start(long fence, DateTimeOffset now, TimeSpan? lease, DateTimeOffset? notAfter,
        CancellationToken cancellationToken)
    {
        if (lease is { } check)
            Contract.Require(check > TimeSpan.Zero, "invalid-lease");

        CommitOutcome outcome;
        using (var tx = BeginImmediate("start", notAfter, cancellationToken))
        {
            var attempt = ReadAttempt(fence);
            var obs = ObserveTime(now, fence, attempt?.LastObservedUtcTicks);
            if (attempt is null || attempt.State != "claimed")
            {
                Expire(obs.EffectiveTicks);
                CommitPlain(tx);
                return StartOutcome.Unavailable;
            }

            if (attempt.GrantExpiresUtcTicks is not { } persistedGrantTicks)
            {
                UpdateState(fence, "claimed", "recovery-required", obs.EffectiveTicks);
                CommitPlain(tx);
                UpdateHighWater(fence, obs.EffectiveTicks);
                return StartOutcome.Unavailable;
            }

            var effectiveGrantTicks = EffectiveGrantTicks(persistedGrantTicks, notAfter);
            if (obs.Regressed)
            {
                UpdateState(fence, "claimed", "recovery-required", obs.EffectiveTicks);
                CommitPlain(tx);
                UpdateHighWater(fence, obs.EffectiveTicks);
                return StartOutcome.ClockRegression;
            }

            if (cancellationToken.IsCancellationRequested)
            {
                UpdateState(fence, "claimed", "abandoned", obs.EffectiveTicks);
                CommitPlain(tx);
                UpdateHighWater(fence, obs.EffectiveTicks);
                return StartOutcome.Cancelled;
            }

            if (obs.EffectiveTicks >= effectiveGrantTicks)
            {
                if (attempt.EffectiveDeadlineTicks < effectiveGrantTicks && obs.EffectiveTicks >= attempt.EffectiveDeadlineTicks)
                {
                    UpdateState(fence, "claimed", "recovery-required", obs.EffectiveTicks);
                    CommitPlain(tx);
                    UpdateHighWater(fence, obs.EffectiveTicks);
                    return StartOutcome.Unavailable;
                }

                // No call has begun, so an absolute-expiry refusal releases the claim without a start.
                UpdateState(fence, "claimed", "abandoned", obs.EffectiveTicks);
                CommitPlain(tx);
                UpdateHighWater(fence, obs.EffectiveTicks);
                return StartOutcome.Expired;
            }

            if (obs.EffectiveTicks >= attempt.EffectiveDeadlineTicks)
            {
                UpdateState(fence, "claimed", "recovery-required", obs.EffectiveTicks);
                CommitPlain(tx);
                UpdateHighWater(fence, obs.EffectiveTicks);
                return StartOutcome.Unavailable;
            }

            var priorLeaseDeadlineTicks = attempt.EffectiveDeadlineTicks;
            var newDeadlineTicks = lease is { } window
                ? CapDeadlineTicks(obs.EffectiveTicks, window, effectiveGrantTicks)
                : Math.Min(priorLeaseDeadlineTicks, effectiveGrantTicks);

            using var update = Command("""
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
            if (update.ExecuteNonQuery() != 1)
            {
                CommitPlain(tx);
                return StartOutcome.Unavailable;
            }

            Record(fence, "running", obs.EffectiveTicks);
            hooks?.AfterStateWrite?.Invoke("start");
            outcome = CommitWithGate(tx, "start", fence, true, obs.EffectiveTicks,
                effectiveGrantTicks, priorLeaseDeadlineTicks, now, cancellationToken);
        }

        if (outcome.Committed)
            return StartOutcome.Started;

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
        Contract.Require(lease > TimeSpan.Zero, "invalid-lease");
        CommitOutcome outcome;
        using (var tx = BeginImmediate("renew", notAfter, cancellationToken))
        {
            var attempt = ReadAttempt(fence);
            var obs = ObserveTime(now, fence, attempt?.LastObservedUtcTicks);
            Expire(obs.EffectiveTicks);
            attempt = ReadAttempt(fence);
            if (attempt is null || attempt.State != "running")
            {
                CommitPlain(tx);
                return false;
            }

            if (attempt.GrantExpiresUtcTicks is not { } persistedGrantTicks)
            {
                UpdateState(fence, "running", "recovery-required", obs.EffectiveTicks);
                CommitPlain(tx);
                UpdateHighWater(fence, obs.EffectiveTicks);
                return false;
            }

            var effectiveGrantTicks = EffectiveGrantTicks(persistedGrantTicks, notAfter);
            if (obs.Regressed || obs.EffectiveTicks >= effectiveGrantTicks || obs.EffectiveTicks >= attempt.EffectiveDeadlineTicks)
            {
                UpdateState(fence, "running", "recovery-required", obs.EffectiveTicks);
                CommitPlain(tx);
                UpdateHighWater(fence, obs.EffectiveTicks);
                return false;
            }

            if (cancellationToken.IsCancellationRequested)
            {
                CommitPlain(tx);
                return false;
            }

            var priorLeaseDeadlineTicks = attempt.EffectiveDeadlineTicks;
            var proposedTicks = CapDeadlineTicks(obs.EffectiveTicks, lease, effectiveGrantTicks);
            var newDeadlineTicks = Math.Min(Math.Max(priorLeaseDeadlineTicks, proposedTicks), effectiveGrantTicks);
            using var update = Command("""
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
            if (update.ExecuteNonQuery() != 1)
            {
                CommitPlain(tx);
                return false;
            }

            Record(fence, "heartbeat", obs.EffectiveTicks);
            hooks?.AfterStateWrite?.Invoke("renew");
            outcome = CommitWithGate(tx, "renew", fence, true, obs.EffectiveTicks,
                effectiveGrantTicks, priorLeaseDeadlineTicks, now, cancellationToken);
        }

        if (outcome.Committed)
            return true;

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
        var safe = normalize(evidence, "qa-ready");
        CommitOutcome outcome;
        using (var tx = BeginImmediate("complete", notAfter, cancellationToken))
        {
            var attempt = ReadAttempt(fence);
            var obs = ObserveTime(now, fence, attempt?.LastObservedUtcTicks);
            Expire(obs.EffectiveTicks);
            attempt = ReadAttempt(fence);
            if (attempt is null || attempt.State != "running")
            {
                CommitPlain(tx);
                return false;
            }

            if (attempt.GrantExpiresUtcTicks is not { } persistedGrantTicks)
            {
                UpdateState(fence, "running", "recovery-required", obs.EffectiveTicks);
                CommitPlain(tx);
                UpdateHighWater(fence, obs.EffectiveTicks);
                return false;
            }

            var effectiveGrantTicks = EffectiveGrantTicks(persistedGrantTicks, notAfter);
            if (obs.Regressed || cancellationToken.IsCancellationRequested ||
                obs.EffectiveTicks >= effectiveGrantTicks || obs.EffectiveTicks >= attempt.EffectiveDeadlineTicks)
            {
                // A call may have run. Late, cancelled, or regressed publication is refused and requires manual recovery.
                UpdateState(fence, "running", "recovery-required", obs.EffectiveTicks);
                CommitPlain(tx);
                UpdateHighWater(fence, obs.EffectiveTicks);
                return false;
            }

            var priorLeaseDeadlineTicks = attempt.EffectiveDeadlineTicks;
            using var update = Command("""
                UPDATE attempts
                SET state = 'qa-ready',
                    last_observed_utc_ticks = $observed
                WHERE fence = $fence AND state = 'running';
                """,
                ("$observed", obs.EffectiveTicks),
                ("$fence", fence));
            if (update.ExecuteNonQuery() != 1)
            {
                CommitPlain(tx);
                return false;
            }

            Record(fence, "qa-ready", obs.EffectiveTicks);
            hooks?.AfterStateWrite?.Invoke("complete");
            AddOutbox(fence, safe);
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
        var safe = diagnostic is null ? null : OutboxEvidence.NormalizeRecoveryDiagnostic(diagnostic);
        using var tx = BeginImmediate("require-recovery", null, CancellationToken.None);
        var attempt = ReadAttempt(fence);
        var obs = ObserveTime(now, fence, attempt?.LastObservedUtcTicks);
        Expire(obs.EffectiveTicks);
        attempt = ReadAttempt(fence);
        if (attempt is null)
        {
            CommitPlain(tx);
            return false;
        }

        if (attempt.State == "running")
        {
            UpdateState(fence, "running", "recovery-required", obs.EffectiveTicks);
            if (safe is not null)
                AddRecoveryDiagnostic(fence, safe, obs.EffectiveTicks);
            CommitPlain(tx);
            UpdateHighWater(fence, obs.EffectiveTicks);
            return true;
        }

        if (attempt.State == "recovery-required")
        {
            if (safe is not null)
                AddRecoveryDiagnostic(fence, safe, obs.EffectiveTicks);
            CommitPlain(tx);
            UpdateHighWater(fence, obs.EffectiveTicks);
            return true;
        }

        CommitPlain(tx);
        return false;
    }

    private void AddOutbox(long fence, byte[] evidence)
    {
        using var insert = Command("""
            INSERT INTO outbox (fence, evidence_id, payload)
            SELECT fence, 'qa-' || task_key, $payload FROM attempts WHERE fence = $fence AND state = 'qa-ready';
            """, ("$payload", evidence), ("$fence", fence));
        Contract.Require(insert.ExecuteNonQuery() == 1, "evidence-write-failed");
    }

    private void AddRecoveryDiagnostic(long fence, byte[] diagnostic, long recordedTicks)
    {
        using var insert = Command("""
            INSERT INTO recovery_diagnostics (fence, diagnostic_id, payload, recorded_utc_ticks)
            SELECT fence, 'recovery-' || task_key, $payload, $recorded
            FROM attempts
            WHERE fence = $fence AND state = 'recovery-required'
              AND NOT EXISTS (SELECT 1 FROM recovery_diagnostics WHERE fence = $fence);
            """, ("$payload", diagnostic), ("$recorded", recordedTicks), ("$fence", fence));
        insert.ExecuteNonQuery();
    }

    public bool AbandonUncertain(long fence, DateTimeOffset now) =>
        Change(fence, now, "recovery-required", "abandoned");

    public DispatchResult? Observe(DateTimeOffset now)
    {
        using var tx = BeginImmediate("observe", null, CancellationToken.None);
        var obs = ObserveTime(now, null, null);
        Expire(obs.EffectiveTicks);
        var active = Active();
        CommitPlain(tx);
        return active;
    }

    public IReadOnlyList<string> ReadHistory(long fence)
    {
        using var query = Command("SELECT state FROM history WHERE fence = $fence ORDER BY event;", ("$fence", fence));
        using var row = query.ExecuteReader();
        var history = new List<string>();
        while (row.Read())
        {
            var state = row.GetString(0);
            Contract.Require(state is "claimed" or "running" or "recovery-required" or "qa-ready" or "abandoned" or "heartbeat",
                "invalid-dispatch-history");
            history.Add(state);
        }

        return history;
    }

    public OutboxEntry? ReadEvidence(long fence)
    {
        using var query = Command("""
            SELECT o.evidence_id, o.payload, a.task_key
            FROM outbox o
            JOIN attempts a ON a.fence = o.fence
            WHERE o.fence = $fence AND a.state = 'qa-ready';
            """, ("$fence", fence));
        using var row = query.ExecuteReader();
        if (!row.Read())
            return null;
        var id = row.GetString(0);
        var payload = (byte[])row.GetValue(1);
        var taskKey = row.GetString(2);
        Contract.Require(id == "qa-" + taskKey, "evidence-not-public");
        var normalized = OutboxEvidence.Normalize(payload, "qa-ready");
        return new(id, normalized);
    }

    public DiagnosticEntry? ReadRecoveryDiagnostic(long fence)
    {
        if (!TableExists("recovery_diagnostics"))
            return null;
        using var query = Command("""
            SELECT d.diagnostic_id, d.payload, a.task_key
            FROM recovery_diagnostics d
            JOIN attempts a ON a.fence = d.fence
            WHERE d.fence = $fence AND a.state IN ('recovery-required', 'abandoned');
            """, ("$fence", fence));
        using var row = query.ExecuteReader();
        if (!row.Read())
            return null;
        var id = row.GetString(0);
        var payload = (byte[])row.GetValue(1);
        var taskKey = row.GetString(2);
        Contract.Require(id == "recovery-" + taskKey, "evidence-not-public");
        var normalized = OutboxEvidence.NormalizeRecoveryDiagnostic(payload);
        return new(id, normalized);
    }

    private bool Change(long fence, DateTimeOffset now, string from, string to)
    {
        using var tx = BeginImmediate($"change-{from}-{to}", null, CancellationToken.None);
        var attempt = ReadAttempt(fence);
        var obs = ObserveTime(now, fence, attempt?.LastObservedUtcTicks);
        Expire(obs.EffectiveTicks);
        var updated = UpdateState(fence, from, to, obs.EffectiveTicks);
        CommitPlain(tx);
        if (updated)
            UpdateHighWater(fence, obs.EffectiveTicks);
        return updated;
    }

    private void FollowUpTransition(string operation, long fence, string from, string to, long ticks)
    {
        using var tx = BeginImmediate(operation, null, CancellationToken.None);
        var attempt = ReadAttempt(fence);
        var effectiveTicks = attempt?.LastObservedUtcTicks is { } persisted && persisted > ticks ? persisted : ticks;
        UpdateState(fence, from, to, effectiveTicks);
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

        var (rc, ext, error) = tx.TryCommit(hook);
        if (rc == raw.SQLITE_OK && hooks?.SimulatePostHookCommitFailure?.Invoke(operation) is { } simulated)
            (rc, ext, error) = simulated;
        var followUpTicks = Math.Max(txObservedTicks, hookObservedTicks);
        if (rc == raw.SQLITE_OK)
        {
            UpdateHighWater(fence, followUpTicks);
            hooks?.AfterCommitSuccess?.Invoke(operation);
            return new(true, false, gateStatus, followUpTicks);
        }

        tx.EnsureRolledBack();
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

        if (gateStatus == CommitGateStatus.Allowed)
            throw new ProtocolException("uncertain-commit");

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

    private AttemptRow? ReadAttempt(long fence)
    {
        using var query = Command("""
            SELECT fence, task_key, logical_key, state, deadline,
                   grant_expires_utc_ticks, deadline_utc_ticks, last_observed_utc_ticks
            FROM attempts
            WHERE fence = $fence;
            """, ("$fence", fence));
        using var row = query.ExecuteReader();
        if (!row.Read())
            return null;
        return new(
            row.GetInt64(0),
            row.GetString(1),
            row.GetString(2),
            row.GetString(3),
            row.GetInt64(4),
            row.IsDBNull(5) ? null : row.GetInt64(5),
            row.IsDBNull(6) ? null : row.GetInt64(6),
            row.IsDBNull(7) ? null : row.GetInt64(7));
    }

    private void Expire(long nowTicks)
    {
        using var query = Command("""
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
        if (query.ExecuteScalar() is long fence)
        {
            Record(fence, "recovery-required", nowTicks);
            UpdateHighWater(fence, nowTicks);
        }
    }

    private DispatchResult? Active()
    {
        using var query = Command("""
            SELECT fence, state FROM attempts WHERE state IN ('claimed','running','recovery-required');
            """);
        using var row = query.ExecuteReader();
        return row.Read()
            ? new(row.GetString(1) == "recovery-required" ? "recovery-required" : "dispatcher-busy", row.GetInt64(0))
            : null;
    }

    private bool UpdateState(long fence, string from, string to, long nowTicks)
    {
        using var command = Command("""
            UPDATE attempts
            SET state = $to,
                last_observed_utc_ticks = CASE
                  WHEN last_observed_utc_ticks IS NULL OR last_observed_utc_ticks < $now_ticks THEN $now_ticks
                  ELSE last_observed_utc_ticks
                END
            WHERE fence = $fence AND state = $from;
            """, ("$to", to), ("$now_ticks", nowTicks), ("$fence", fence), ("$from", from));
        if (command.ExecuteNonQuery() != 1)
            return false;
        Record(fence, to, nowTicks);
        return true;
    }

    private void Record(long fence, string state, long nowTicks)
    {
        using var insert = Command("INSERT INTO history (fence, state, at_utc_ms) VALUES ($fence, $state, $time);",
            ("$fence", fence), ("$state", state), ("$time", ToLegacyUnixMs(nowTicks)));
        insert.ExecuteNonQuery();
    }

    private ImmediateTransaction BeginImmediate(string operation, DateTimeOffset? deadline, CancellationToken cancellationToken)
    {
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
                return new(handle);

            var ext = raw.sqlite3_extended_errcode(handle);
            var primary = rc & 0xff;
            if (primary is not (raw.SQLITE_BUSY or raw.SQLITE_LOCKED))
                throw new SqliteException(raw.sqlite3_errmsg(handle).utf8_to_string(), rc, ext);

            attempt++;
            hooks?.OnBusy?.Invoke(operation, attempt);

            if (attempt > maxRetries || stopwatch.Elapsed >= timeout)
                throw new SqliteException(raw.sqlite3_errmsg(handle).utf8_to_string(), rc, ext);

            var cancelled = cancellationToken.IsCancellationRequested;
            var expired = deadline is { } limit && time is not null && time.GetUtcNow() >= limit;
            if (cancelled || expired)
            {
                if (triedAfterStop)
                    throw new SqliteException(raw.sqlite3_errmsg(handle).utf8_to_string(), rc, ext);
                triedAfterStop = true;
                continue;
            }

            var remainingMs = Math.Max(1, Math.Min(15, (int)(timeout - stopwatch.Elapsed).TotalMilliseconds));
            if (cancellationToken.CanBeCanceled)
                cancellationToken.WaitHandle.WaitOne(remainingMs);
            else
                Thread.Sleep(remainingMs);
        }
    }

    private void CommitPlain(ImmediateTransaction tx)
    {
        var (rc, ext, error) = tx.TryCommit(null);
        if (rc != raw.SQLITE_OK)
        {
            tx.EnsureRolledBack();
            throw new SqliteException(error, rc, ext);
        }
    }

    private sqlite3 RequireHandle() =>
        db.Handle is { IsInvalid: false, IsClosed: false } handle
            ? handle
            : throw new InvalidOperationException("sqlite-handle-unavailable");

    private void ExecuteNonQuery(string sql)
    {
        using var command = Command(sql);
        command.ExecuteNonQuery();
    }

    private SqliteCommand Command(string sql, params (string Name, object Value)[] parameters)
    {
        var command = db.CreateCommand();
        command.CommandText = sql;
        foreach (var (name, value) in parameters)
            command.Parameters.AddWithValue(name, value);
        return command;
    }

    public void Dispose()
    {
        if (db.Handle is { IsInvalid: false, IsClosed: false } handle)
            raw.sqlite3_commit_hook(handle, null, null);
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

    private sealed class ImmediateTransaction(sqlite3 handle) : IDisposable
    {
        private bool completed;

        public (int Rc, int Ext, string Error) TryCommit(delegate_commit? hook)
        {
            if (hook is not null)
                raw.sqlite3_commit_hook(handle, hook, null);
            try
            {
                var rc = raw.sqlite3_exec(handle, "COMMIT;");
                var ext = rc == raw.SQLITE_OK ? raw.SQLITE_OK : raw.sqlite3_extended_errcode(handle);
                var error = rc == raw.SQLITE_OK ? "" : raw.sqlite3_errmsg(handle).utf8_to_string();
                completed = rc == raw.SQLITE_OK;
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

        public void EnsureRolledBack()
        {
            if (!completed && !handle.IsInvalid && !handle.IsClosed && raw.sqlite3_get_autocommit(handle) == 0)
            {
                raw.sqlite3_exec(handle, "ROLLBACK;");
                completed = true;
            }
        }

        public void Dispose() => EnsureRolledBack();
    }
}
