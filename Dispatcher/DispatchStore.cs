using System.Globalization;
using System.Text;
using DevFlow.Protocol;
using Microsoft.Data.Sqlite;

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
internal enum StartOutcome { Started, Unavailable, Expired, Cancelled }

internal interface IDispatchStore
{
    DispatchResult Claim(DispatchIdentity task, DateTimeOffset now, TimeSpan lease);
    bool Start(long fence, DateTimeOffset now, TimeSpan? lease = null, DateTimeOffset? notAfter = null);
    bool Renew(long fence, DateTimeOffset now, TimeSpan lease, DateTimeOffset? notAfter = null,
        CancellationToken cancellationToken = default);
    void CancelBeforeStart(long fence, DateTimeOffset now);
    bool Complete(long fence, DateTimeOffset now, byte[] evidence, DateTimeOffset? notAfter = null,
        CancellationToken cancellationToken = default);
    void RequireRecovery(long fence, DateTimeOffset now, byte[]? evidence = null);
}

internal sealed class DispatchStore : IDispatchStore, IDisposable
{
    private static readonly Lazy<bool> Provider = new(() =>
    {
        SQLitePCL.Batteries_V2.Init();
        return true;
    });

    private readonly SqliteConnection db;
    private readonly TimeProvider? time;
    private readonly Func<byte[], string, byte[]> normalize;

    public DispatchStore(OwnerFiles files, bool create, bool readOnly = false, TimeProvider? time = null,
        Func<byte[], string, byte[]>? normalize = null)
    {
        this.time = time;
        this.normalize = normalize ?? ((bytes, outcome) => OutboxEvidence.Normalize(bytes, outcome));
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
            using var command = Command(null, "PRAGMA foreign_keys = ON;");
            command.ExecuteNonQuery();
            if (create)
                Initialize();
        }
        catch
        {
            db.Dispose();
            throw;
        }
    }

    private void Initialize()
    {
        using var command = Command(null, """
            CREATE TABLE IF NOT EXISTS attempts (
              fence INTEGER PRIMARY KEY AUTOINCREMENT,
              task_key TEXT NOT NULL UNIQUE,
              logical_key TEXT NOT NULL UNIQUE,
              state TEXT NOT NULL CHECK (state IN ('claimed','running','recovery-required','qa-ready','abandoned')),
              deadline INTEGER NOT NULL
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
            """);
        command.ExecuteNonQuery();
    }

    public DispatchResult Claim(DispatchIdentity task, DateTimeOffset now, TimeSpan lease)
    {
        using var transaction = db.BeginTransaction(deferred: false);
        var current = FreshNow(now);
        Expire(transaction, current);
        DispatchResult? previous = null;
        using (var query = Command(transaction, """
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

        var active = previous ?? Active(transaction);
        if (active is not null)
        {
            transaction.Commit();
            return active;
        }

        using var insert = Command(transaction, """
            INSERT INTO attempts (task_key, logical_key, state, deadline) VALUES ($key, $logical, 'claimed', $deadline)
            RETURNING fence;
            """, ("$key", task.Key), ("$logical", task.LogicalKey), ("$deadline", current.Add(lease).ToUnixTimeMilliseconds()));
        var fence = (long)insert.ExecuteScalar()!;
        Record(transaction, fence, "claimed", current);
        transaction.Commit();
        return new("claimed", fence);
    }

    public bool Start(long fence, DateTimeOffset now, TimeSpan? lease = null, DateTimeOffset? notAfter = null) =>
        Start(fence, now, lease, notAfter, CancellationToken.None) == StartOutcome.Started;

    internal StartOutcome Start(long fence, DateTimeOffset now, TimeSpan? lease, DateTimeOffset? notAfter,
        CancellationToken cancellationToken)
    {
        using var transaction = db.BeginTransaction(deferred: false);
        var current = FreshNow(now);
        Expire(transaction, current);
        if (cancellationToken.IsCancellationRequested)
        {
            var cancelled = Update(transaction, fence, "claimed", "abandoned", current);
            transaction.Commit();
            return cancelled ? StartOutcome.Cancelled : StartOutcome.Unavailable;
        }

        if (notAfter is { } limit && current >= limit)
        {
            // No call has begun, so an absolute-expiry refusal releases the claim without a start.
            var abandoned = Update(transaction, fence, "claimed", "abandoned", current);
            transaction.Commit();
            return abandoned ? StartOutcome.Expired : StartOutcome.Unavailable;
        }

        var started = Update(transaction, fence, "claimed", "running", current);
        if (started && lease is { } window)
            SetDeadline(transaction, fence, current.Add(window), replace: true);
        transaction.Commit();
        return started ? StartOutcome.Started : StartOutcome.Unavailable;
    }

    public bool Renew(long fence, DateTimeOffset now, TimeSpan lease, DateTimeOffset? notAfter = null,
        CancellationToken cancellationToken = default)
    {
        using var transaction = db.BeginTransaction(deferred: false);
        var current = FreshNow(now);
        Expire(transaction, current);
        if (cancellationToken.IsCancellationRequested || (notAfter is { } limit && current >= limit))
        {
            transaction.Commit();
            return false;
        }

        var renewed = SetDeadline(transaction, fence, current.Add(lease), replace: false);
        if (renewed)
            Record(transaction, fence, "heartbeat", current);
        transaction.Commit();
        return renewed;
    }

    private bool SetDeadline(SqliteTransaction transaction, long fence, DateTimeOffset expiry, bool replace)
    {
        using var update = Command(transaction, """
            UPDATE attempts SET deadline = CASE WHEN $replace THEN $deadline ELSE max(deadline, $deadline) END
            WHERE fence = $fence AND state = 'running';
            """, ("$fence", fence), ("$deadline", expiry.ToUnixTimeMilliseconds()), ("$replace", replace));
        return update.ExecuteNonQuery() == 1;
    }

    public void CancelBeforeStart(long fence, DateTimeOffset now) =>
        Change(fence, now, "claimed", "abandoned");

    public bool Complete(long fence, DateTimeOffset now, byte[] evidence, DateTimeOffset? notAfter = null,
        CancellationToken cancellationToken = default)
    {
        var safe = normalize(evidence, "qa-ready");
        using var transaction = db.BeginTransaction(deferred: false);
        var current = FreshNow(now);
        Expire(transaction, current);
        if (cancellationToken.IsCancellationRequested || (notAfter is { } limit && current >= limit))
        {
            // A call may have run. Late or cancelled publication is refused and requires manual recovery, never a retry.
            Update(transaction, fence, "running", "recovery-required", current);
            transaction.Commit();
            return false;
        }

        var updated = Update(transaction, fence, "running", "qa-ready", current);
        if (updated)
            AddOutbox(transaction, fence, safe);
        transaction.Commit();
        return updated;
    }

    public void RequireRecovery(long fence, DateTimeOffset now, byte[]? evidence = null)
    {
        var safe = evidence is null ? null : normalize(evidence, "recovery-required");
        using var transaction = db.BeginTransaction(deferred: false);
        var current = FreshNow(now);
        Expire(transaction, current);
        if (Update(transaction, fence, "running", "recovery-required", current) && safe is not null)
            AddOutbox(transaction, fence, safe);
        transaction.Commit();
    }

    private void AddOutbox(SqliteTransaction transaction, long fence, byte[] evidence)
    {
        using var insert = Command(transaction, """
            INSERT INTO outbox (fence, evidence_id, payload)
            SELECT fence, 'qa-' || task_key, $payload FROM attempts WHERE fence = $fence;
            """, ("$payload", evidence), ("$fence", fence));
        insert.ExecuteNonQuery();
    }

    public bool AbandonUncertain(long fence, DateTimeOffset now) =>
        Change(fence, now, "recovery-required", "abandoned");

    public DispatchResult? Observe(DateTimeOffset now)
    {
        using var transaction = db.BeginTransaction(deferred: false);
        var current = FreshNow(now);
        Expire(transaction, current);
        var active = Active(transaction);
        transaction.Commit();
        return active;
    }

    public IReadOnlyList<string> ReadHistory(long fence)
    {
        using var query = Command(null, "SELECT state FROM history WHERE fence = $fence ORDER BY event;", ("$fence", fence));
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
        using var query = Command(null, "SELECT evidence_id, payload FROM outbox WHERE fence = $fence;", ("$fence", fence));
        using var row = query.ExecuteReader();
        return row.Read() ? new(row.GetString(0), (byte[])row.GetValue(1)) : null;
    }

    private bool Change(long fence, DateTimeOffset now, string from, string to)
    {
        using var transaction = db.BeginTransaction(deferred: false);
        var current = FreshNow(now);
        Expire(transaction, current);
        var updated = Update(transaction, fence, from, to, current);
        transaction.Commit();
        return updated;
    }

    private DateTimeOffset FreshNow(DateTimeOffset supplied)
    {
        if (time is null)
            return supplied;
        var current = time.GetUtcNow();
        return supplied != default && supplied > current ? supplied : current;
    }

    private void Expire(SqliteTransaction transaction, DateTimeOffset now)
    {
        using var query = Command(transaction, """
            UPDATE attempts SET state = 'recovery-required'
            WHERE state IN ('claimed','running') AND deadline <= $now RETURNING fence;
            """, ("$now", now.ToUnixTimeMilliseconds()));
        if (query.ExecuteScalar() is long fence)
            Record(transaction, fence, "recovery-required", now);
    }

    private DispatchResult? Active(SqliteTransaction transaction)
    {
        using var query = Command(transaction, """
            SELECT fence, state FROM attempts WHERE state IN ('claimed','running','recovery-required');
            """);
        using var row = query.ExecuteReader();
        return row.Read() ? new(row.GetString(1) == "recovery-required" ? "recovery-required" : "dispatcher-busy", row.GetInt64(0)) : null;
    }

    private bool Update(SqliteTransaction transaction, long fence, string from, string to, DateTimeOffset now)
    {
        using var command = Command(transaction, """
            UPDATE attempts SET state = $to WHERE fence = $fence AND state = $from;
            """, ("$to", to), ("$fence", fence), ("$from", from));
        if (command.ExecuteNonQuery() != 1)
            return false;
        Record(transaction, fence, to, now);
        return true;
    }

    private void Record(SqliteTransaction transaction, long fence, string state, DateTimeOffset now)
    {
        using var insert = Command(transaction, "INSERT INTO history (fence, state, at_utc_ms) VALUES ($fence, $state, $time);",
            ("$fence", fence), ("$state", state), ("$time", now.ToUnixTimeMilliseconds()));
        insert.ExecuteNonQuery();
    }

    private SqliteCommand Command(SqliteTransaction? transaction, string sql, params (string Name, object Value)[] parameters)
    {
        var command = db.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = sql;
        foreach (var (name, value) in parameters)
            command.Parameters.AddWithValue(name, value);
        return command;
    }

    public void Dispose() => db.Dispose();
}
