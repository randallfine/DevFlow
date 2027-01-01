using System.Diagnostics;
using DevFlow.Dispatcher;
using DevFlow.Protocol;
using Microsoft.Data.Sqlite;

namespace DevFlow.Tests;

public sealed class GuardCoordinationTests
{
    private static readonly DateTimeOffset BaseTime = SyntheticFixture.Now;
    private static readonly DateTimeOffset Expiry = BaseTime.AddMinutes(30);

    [Fact]
    public void CompetingDirectReadWriteStoreIsBlockedWithDispatcherBusyWithoutLedgerMutation()
    {
        using var f = new SyntheticFixture();
        using (var setupGuard = DispatchService.Acquire(f.Files))
        using (var setupStore = new DispatchStore(f.Files, create: true, time: new FixtureClock(BaseTime), guard: setupGuard))
        {
            Assert.Equal(new DispatchResult("claimed", 1), setupStore.Claim(new("a", "a"), BaseTime, TimeSpan.FromSeconds(5), Expiry));
            Assert.True(setupStore.Start(1, BaseTime, TimeSpan.FromSeconds(5), Expiry));
        }

        // Simulate an active dispatcher holding dispatch.lock past the lease deadline.
        var pastLease = BaseTime.AddSeconds(10);
        using var activeGuard = DispatchService.Acquire(f.Files);

        var ex = Assert.Throws<ProtocolException>(() =>
            new DispatchStore(f.Files, create: false, time: new FixtureClock(pastLease)));
        Assert.Equal("dispatcher-busy", ex.Message);

        // Verify the ledger was NOT mutated (still 'running', no recovery-required history event).
        Assert.Equal("running", ReadState(f, 1));
        using var ro = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Equal(new[] { "claimed", "running" }, ro.ReadHistory(1));
        Assert.Equal(new DispatchResult("dispatcher-busy", 1), ro.Observe(pastLease));
    }

    [Fact]
    public void CompetingDirectStoreCannotInitializeOrMigrateSchemaWhileGuardHeld()
    {
        using var f = new SyntheticFixture();
        using var activeGuard = DispatchService.Acquire(f.Files);

        var ex = Assert.Throws<ProtocolException>(() =>
            new DispatchStore(f.Files, create: true, time: new FixtureClock(BaseTime)));
        Assert.Equal("dispatcher-busy", ex.Message);
        Assert.False(File.Exists(f.Files.StatePath("dispatcher.db")));
    }

    [Fact]
    public void CompetingDirectStoreCannotMigrateLegacyLedgerWhileGuardHeld()
    {
        using var f = new SyntheticFixture();
        using (var db = OpenRaw(f))
        {
            using var cmd = db.CreateCommand();
            cmd.CommandText = """
                CREATE TABLE attempts (
                  fence INTEGER PRIMARY KEY AUTOINCREMENT,
                  task_key TEXT NOT NULL UNIQUE,
                  logical_key TEXT NOT NULL UNIQUE,
                  state TEXT NOT NULL CHECK (state IN ('claimed','running','recovery-required','qa-ready','abandoned')),
                  deadline INTEGER NOT NULL
                );
                CREATE TABLE history (
                  event INTEGER PRIMARY KEY AUTOINCREMENT,
                  fence INTEGER NOT NULL REFERENCES attempts(fence),
                  state TEXT NOT NULL,
                  at_utc_ms INTEGER NOT NULL
                );
                CREATE TABLE outbox (
                  fence INTEGER PRIMARY KEY REFERENCES attempts(fence),
                  evidence_id TEXT NOT NULL UNIQUE,
                  payload BLOB NOT NULL
                );
                INSERT INTO attempts (task_key, logical_key, state, deadline)
                VALUES ('legacy-a', 'legacy-a', 'running', $deadline);
                """;
            cmd.Parameters.AddWithValue("$deadline", BaseTime.AddMinutes(5).ToUnixTimeMilliseconds());
            cmd.ExecuteNonQuery();
        }

        using var activeGuard = DispatchService.Acquire(f.Files);
        var ex = Assert.Throws<ProtocolException>(() =>
            new DispatchStore(f.Files, create: false, time: new FixtureClock(BaseTime)));
        Assert.Equal("dispatcher-busy", ex.Message);

        // Verify schema was NOT migrated while guard was held.
        using var check = OpenRaw(f, readOnly: true);
        using var tables = check.CreateCommand();
        tables.CommandText = "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'ledger_meta';";
        Assert.Equal(0L, (long)tables.ExecuteScalar()!);
    }

    [Fact]
    public void AutoAcquiredGuardSerializesAgainstExternalAcquireAndReleasesOnDispose()
    {
        using var f = new SyntheticFixture();
        using (var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(BaseTime)))
        {
            Assert.Null(DispatchGuard.TryAcquire(f.Files));
            Assert.Equal("dispatcher-busy", Assert.Throws<ProtocolException>(() => DispatchService.Acquire(f.Files)).Message);
            Assert.Equal("dispatcher-busy", Assert.Throws<ProtocolException>(() =>
                new DispatchStore(f.Files, create: false, time: new FixtureClock(BaseTime))).Message);
            Assert.Equal(new DispatchResult("claimed", 1), store.Claim(new("a", "a"), BaseTime, TimeSpan.FromMinutes(1), Expiry));
        }

        // After disposal, the auto-acquired guard must be released cleanly.
        using var nextGuard = DispatchService.Acquire(f.Files);
        using var nextStore = new DispatchStore(f.Files, create: false, time: new FixtureClock(BaseTime), guard: nextGuard);
        Assert.Equal(new DispatchResult("dispatcher-busy", 1), nextStore.Observe(BaseTime));
    }

    [Fact]
    public void AutoAcquiredGuardIsReleasedWhenPoisonedStoreDisposes()
    {
        using var f = new SyntheticFixture();
        var hooks = new DispatchStoreHooks(SimulatePostHookCommitFailure: op =>
            op == "start-finalize"
                ? (SQLitePCL.raw.SQLITE_IOERR, SQLitePCL.raw.SQLITE_IOERR, "lost-ack",
                    PostHookCommitSimulation.LostAckAfterCommit)
                : null);

        using (var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(BaseTime), hooks: hooks))
        {
            Assert.Equal("claimed", store.Claim(new("a", "a"), BaseTime, TimeSpan.FromMinutes(1), Expiry).Status);
            Assert.Equal("uncertain-commit", Assert.Throws<ProtocolException>(() =>
                store.Start(1, BaseTime, TimeSpan.FromMinutes(1), Expiry)).Message);
            Assert.True(store.IsPoisoned);
            // Option 1A strict recovery ran under the store's still-held guard before returning.
            Assert.Equal("recovery-required", ReadState(f, 1));
            Assert.Null(DispatchGuard.TryAcquire(f.Files));
        }

        // Once the poisoned store is disposed, the auto-acquired guard is released.
        using var after = DispatchGuard.TryAcquire(f.Files);
        Assert.NotNull(after);
    }

    [Fact]
    public void ReadOnlyStoreAllowsObservationAndBlocksAllMutationsWhileGuardHeld()
    {
        using var f = new SyntheticFixture();
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());
        using (var guard = DispatchService.Acquire(f.Files))
        using (var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(BaseTime), guard: guard))
        {
            Assert.Equal(new DispatchResult("claimed", 1), store.Claim(new("a", "a"), BaseTime, TimeSpan.FromSeconds(5), Expiry));
            Assert.True(store.Start(1, BaseTime, TimeSpan.FromSeconds(5), Expiry));
        }

        var pastLease = BaseTime.AddSeconds(10);
        using var activeGuard = DispatchService.Acquire(f.Files);
        using var ro = new DispatchStore(f.Files, create: false, readOnly: true, time: new FixtureClock(pastLease));

        // Read-only observation works while another dispatcher holds dispatch.lock and never mutates.
        Assert.Equal(new DispatchResult("dispatcher-busy", 1), ro.Observe(pastLease));
        Assert.Equal(new[] { "claimed", "running" }, ro.ReadHistory(1));
        Assert.Null(ro.ReadEvidence(1));
        Assert.Null(ro.ReadRecoveryDiagnostic(1));
        Assert.Equal("running", ReadState(f, 1));

        // Every mutation method fails closed on a read-only store.
        Assert.Equal("dispatch-store-readonly", Assert.Throws<ProtocolException>(() =>
            ro.Claim(new("b", "b"), pastLease, TimeSpan.FromSeconds(5), Expiry)).Message);
        Assert.Equal("dispatch-store-readonly", Assert.Throws<ProtocolException>(() =>
            ro.Start(1, pastLease, TimeSpan.FromSeconds(5), Expiry)).Message);
        Assert.Equal("dispatch-store-readonly", Assert.Throws<ProtocolException>(() =>
            ro.Renew(1, pastLease, TimeSpan.FromSeconds(5), Expiry)).Message);
        Assert.Equal("dispatch-store-readonly", Assert.Throws<ProtocolException>(() =>
            ro.CancelBeforeStart(1, pastLease)).Message);
        Assert.Equal("dispatch-store-readonly", Assert.Throws<ProtocolException>(() =>
            ro.Complete(1, pastLease, evidence, Expiry)).Message);
        Assert.Equal("dispatch-store-readonly", Assert.Throws<ProtocolException>(() =>
            ro.RequireRecovery(1, pastLease)).Message);
        Assert.Equal("dispatch-store-readonly", Assert.Throws<ProtocolException>(() =>
            ro.AbandonUncertain(1, pastLease)).Message);

        Assert.Equal("running", ReadState(f, 1));
        Assert.Equal(new[] { "claimed", "running" }, ro.ReadHistory(1));
    }

    [Fact]
    public void ReadOnlyObserveOnMissingAttemptsTableReturnsNull()
    {
        using var f = new SyntheticFixture();
        using (var db = OpenRaw(f))
            Assert.NotNull(db);

        using var ro = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Null(ro.Observe(BaseTime));
    }

    [Fact]
    public void ReadOnlyCreateFlagsFailClosedBeforeAnyFilesystemMutation()
    {
        using var f = new SyntheticFixture();
        var beforeMissing = Directory.GetFileSystemEntries(f.Root).Order(StringComparer.Ordinal).ToArray();

        // Missing ledger, unheld guard: must reject before creating db, lock, directories, or sidecars.
        var exMissing = Assert.Throws<ProtocolException>(() =>
            new DispatchStore(f.Files, create: true, readOnly: true, time: new FixtureClock(BaseTime)));
        Assert.Equal("dispatch-store-readonly-create", exMissing.Message);
        Assert.Equal(beforeMissing, Directory.GetFileSystemEntries(f.Root).Order(StringComparer.Ordinal).ToArray());

        // Missing ledger, held guard: must still fail with dispatch-store-readonly-create before guard check.
        using (var activeGuard = DispatchService.Acquire(f.Files))
        {
            var beforeHeld = Directory.GetFileSystemEntries(f.Root).Order(StringComparer.Ordinal).ToArray();
            var exHeld = Assert.Throws<ProtocolException>(() =>
                new DispatchStore(f.Files, create: true, readOnly: true, time: new FixtureClock(BaseTime)));
            Assert.Equal("dispatch-store-readonly-create", exHeld.Message);
            Assert.Equal(beforeHeld, Directory.GetFileSystemEntries(f.Root).Order(StringComparer.Ordinal).ToArray());

            // Also reject when caller passes a valid or invalid guard.
            var exWithGuard = Assert.Throws<ProtocolException>(() =>
                new DispatchStore(f.Files, create: true, readOnly: true, time: new FixtureClock(BaseTime), guard: activeGuard));
            Assert.Equal("dispatch-store-readonly-create", exWithGuard.Message);
            Assert.Equal(beforeHeld, Directory.GetFileSystemEntries(f.Root).Order(StringComparer.Ordinal).ToArray());
        }

        // Existing ledger: must reject without touching the ledger or creating sidecars.
        using (var setup = new DispatchStore(f.Files, create: true, time: new FixtureClock(BaseTime)))
            Assert.Equal(new DispatchResult("claimed", 1), setup.Claim(new("a", "a"), BaseTime, TimeSpan.FromMinutes(1), Expiry));

        var dbPath = f.Files.StatePath("dispatcher.db");
        var beforeExistingEntries = Directory.GetFileSystemEntries(f.Root).Order(StringComparer.Ordinal).ToArray();
        var beforeBytes = File.ReadAllBytes(dbPath);
        var beforeWriteTime = File.GetLastWriteTimeUtc(dbPath);

        var exExisting = Assert.Throws<ProtocolException>(() =>
            new DispatchStore(f.Files, create: true, readOnly: true, time: new FixtureClock(BaseTime)));
        Assert.Equal("dispatch-store-readonly-create", exExisting.Message);
        Assert.Equal(beforeExistingEntries, Directory.GetFileSystemEntries(f.Root).Order(StringComparer.Ordinal).ToArray());
        Assert.Equal(beforeBytes, File.ReadAllBytes(dbPath));
        Assert.Equal(beforeWriteTime, File.GetLastWriteTimeUtc(dbPath));
    }

    [Fact]
    public void ReadOnlyOpenOnMissingLedgerCreatesNoFilesDirectoriesOrSidecars()
    {
        using var f = new SyntheticFixture();
        var beforeEntries = Directory.GetFileSystemEntries(f.Root).Order(StringComparer.Ordinal).ToArray();

        // Missing ledger, unheld guard.
        var ex = Assert.Throws<SqliteException>(() =>
            new DispatchStore(f.Files, create: false, readOnly: true, time: new FixtureClock(BaseTime)));
        Assert.Equal(14, ex.SqliteErrorCode);
        Assert.Equal(beforeEntries, Directory.GetFileSystemEntries(f.Root).Order(StringComparer.Ordinal).ToArray());
        Assert.False(File.Exists(f.Files.StatePath("dispatcher.db")));
        Assert.False(File.Exists(f.Files.StatePath("dispatch.lock")));
        Assert.False(File.Exists(f.Files.StatePath("dispatcher.db-journal")));
        Assert.False(File.Exists(f.Files.StatePath("dispatcher.db-wal")));
        Assert.False(File.Exists(f.Files.StatePath("dispatcher.db-shm")));

        // Missing ledger, held guard.
        using var activeGuard = DispatchService.Acquire(f.Files);
        var beforeHeldEntries = Directory.GetFileSystemEntries(f.Root).Order(StringComparer.Ordinal).ToArray();
        var exHeld = Assert.Throws<SqliteException>(() =>
            new DispatchStore(f.Files, create: false, readOnly: true, time: new FixtureClock(BaseTime)));
        Assert.Equal(14, exHeld.SqliteErrorCode);
        Assert.Equal(beforeHeldEntries, Directory.GetFileSystemEntries(f.Root).Order(StringComparer.Ordinal).ToArray());
        Assert.False(File.Exists(f.Files.StatePath("dispatcher.db")));
    }

    [Fact]
    public void ReadOnlyCliCommandsFailClosedWithoutCreatingFilesAndReadUnderHeldGuard()
    {
        using var missing = new SyntheticFixture();
        var beforeMissing = Directory.GetFileSystemEntries(missing.Root).Order(StringComparer.Ordinal).ToArray();

        var statusOutput = new StringWriter();
        Assert.Equal(1, DispatchCli.Run(["status", missing.Root, "1"], statusOutput));
        Assert.Equal("blocked: local-dispatch-state-or-input-unavailable", statusOutput.ToString().Trim());
        Assert.Equal(beforeMissing, Directory.GetFileSystemEntries(missing.Root).Order(StringComparer.Ordinal).ToArray());

        var evidenceOutput = new StringWriter();
        Assert.Equal(1, DispatchCli.Run(["evidence", missing.Root, "1"], evidenceOutput));
        Assert.Equal("blocked: local-dispatch-state-or-input-unavailable", evidenceOutput.ToString().Trim());
        Assert.Equal(beforeMissing, Directory.GetFileSystemEntries(missing.Root).Order(StringComparer.Ordinal).ToArray());

        // Existing ledger with completed attempt and held guard: read-only CLI commands succeed without mutation.
        using var existing = new SyntheticFixture();
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());
        using (var store = new DispatchStore(existing.Files, create: true, time: new FixtureClock(BaseTime)))
        {
            Assert.Equal(new DispatchResult("claimed", 1), store.Claim(new("a", "a"), BaseTime, TimeSpan.FromMinutes(1), Expiry));
            Assert.True(store.Start(1, BaseTime, TimeSpan.FromMinutes(1), Expiry));
            Assert.True(store.Complete(1, BaseTime, evidence, Expiry));
        }

        using var activeGuard = DispatchService.Acquire(existing.Files);
        var beforeEntries = Directory.GetFileSystemEntries(existing.Root).Order(StringComparer.Ordinal).ToArray();

        var existingStatus = new StringWriter();
        Assert.Equal(0, DispatchCli.Run(["status", existing.Root, "1"], existingStatus));
        Assert.Equal("claimed -> running -> qa-ready", existingStatus.ToString().Trim());

        var existingEvidence = new StringWriter();
        Assert.Equal(0, DispatchCli.Run(["evidence", existing.Root, "1"], existingEvidence));
        Assert.Contains("qa-ready", existingEvidence.ToString());

        var mutatingObserve = new StringWriter();
        Assert.Equal(1, DispatchCli.Run(["status", existing.Root], mutatingObserve));
        Assert.Equal("blocked: dispatcher-busy", mutatingObserve.ToString().Trim());

        Assert.Equal(beforeEntries, Directory.GetFileSystemEntries(existing.Root).Order(StringComparer.Ordinal).ToArray());
    }

    [Fact]
    public void ReconcileUncertainCompletionWithoutGuardFailsClosedWhenAnotherDispatcherHoldsLock()
    {
        using var f = new SyntheticFixture();
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());
        using (var guard = DispatchService.Acquire(f.Files))
        using (var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(BaseTime), guard: guard))
        {
            Assert.Equal("claimed", store.Claim(new("a", "a"), BaseTime, TimeSpan.FromMinutes(1), Expiry).Status);
            Assert.True(store.Start(1, BaseTime, TimeSpan.FromMinutes(1), Expiry));
        }

        // Another dispatcher holds the lock.
        using var activeGuard = DispatchService.Acquire(f.Files);
        var result = DispatchStore.ReconcileUncertainCompletion(f.Files, 1, evidence, BaseTime, new FixtureClock(BaseTime));
        Assert.Equal(CommitReconciliationStatus.Ambiguous, result.Status);
        Assert.Equal("running", ReadState(f, 1));

        // Passing an invalid (disposed) guard also fails closed without mutating.
        using var disposedFixture = new SyntheticFixture();
        var disposedGuard = DispatchService.Acquire(disposedFixture.Files);
        disposedGuard.Dispose();
        var invalidResult = DispatchStore.ReconcileUncertainCompletion(
            f.Files, 1, evidence, BaseTime, new FixtureClock(BaseTime), guard: disposedGuard);
        Assert.Equal(CommitReconciliationStatus.Ambiguous, invalidResult.Status);
        Assert.Equal("running", ReadState(f, 1));
    }

    [Fact]
    public void ReconcileUncertainCompletionWithInvalidGuardDoesNotQuarantineOrMutate()
    {
        using var f = new SyntheticFixture();
        using var other = new SyntheticFixture();
        var expected = DispatchEvidence.FromResult(new FakeExecutor().Execute());
        var otherValid = ProtocolJson.Write(new CodexMockEvidence(1, "codex-mock", "qa-ready", "completed", 1, 0, null, 7, 3, null));
        using (var guard = DispatchService.Acquire(f.Files))
        using (var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(BaseTime), guard: guard))
        {
            Assert.Equal("claimed", store.Claim(new("a", "a"), BaseTime, TimeSpan.FromMinutes(1), Expiry).Status);
            Assert.True(store.Start(1, BaseTime, TimeSpan.FromMinutes(1), Expiry));
            Assert.True(store.Complete(1, BaseTime, otherValid, Expiry));
        }

        using var wrongGuard = DispatchService.Acquire(other.Files);
        var result = DispatchStore.ReconcileUncertainCompletion(
            f.Files, 1, expected, BaseTime, new FixtureClock(BaseTime), guard: wrongGuard);
        Assert.Equal(CommitReconciliationStatus.Ambiguous, result.Status);

        using var db = OpenRaw(f, readOnly: true);
        using var count = db.CreateCommand();
        count.CommandText = "SELECT COUNT(*) FROM evidence_quarantine;";
        Assert.Equal(0L, (long)count.ExecuteScalar()!);
    }

    [Fact]
    public void DisposedGuardBlocksEverySupportedMutationIncludingObserve()
    {
        using var f = new SyntheticFixture();
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());
        using var guard = DispatchService.Acquire(f.Files);
        using var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(BaseTime), guard: guard);
        Assert.Equal(new DispatchResult("claimed", 1), store.Claim(new("a", "a"), BaseTime, TimeSpan.FromMinutes(1), Expiry));

        guard.Dispose();

        Assert.Equal("dispatch-guard-invalid", Assert.Throws<ProtocolException>(() =>
            store.Claim(new("b", "b"), BaseTime, TimeSpan.FromMinutes(1), Expiry)).Message);
        Assert.Equal("dispatch-guard-invalid", Assert.Throws<ProtocolException>(() =>
            store.Start(1, BaseTime, TimeSpan.FromMinutes(1), Expiry)).Message);
        Assert.Equal("dispatch-guard-invalid", Assert.Throws<ProtocolException>(() =>
            store.Renew(1, BaseTime, TimeSpan.FromMinutes(1), Expiry)).Message);
        Assert.Equal("dispatch-guard-invalid", Assert.Throws<ProtocolException>(() =>
            store.CancelBeforeStart(1, BaseTime)).Message);
        Assert.Equal("dispatch-guard-invalid", Assert.Throws<ProtocolException>(() =>
            store.Complete(1, BaseTime, evidence, Expiry)).Message);
        Assert.Equal("dispatch-guard-invalid", Assert.Throws<ProtocolException>(() =>
            store.RequireRecovery(1, BaseTime)).Message);
        Assert.Equal("dispatch-guard-invalid", Assert.Throws<ProtocolException>(() =>
            store.AbandonUncertain(1, BaseTime)).Message);
        Assert.Equal("dispatch-guard-invalid", Assert.Throws<ProtocolException>(() =>
            store.Observe(BaseTime)).Message);

        Assert.Equal("claimed", ReadState(f, 1));
    }

    [Fact]
    public async Task DeterministicConcurrentContendersAllowExactlyOneOwnerAndZeroDuplicateMutations()
    {
        using var f = new SyntheticFixture();
        var ready = new CountdownEvent(8);
        var go = new ManualResetEventSlim(false);
        var entered = new ManualResetEventSlim(false);
        var release = new ManualResetEventSlim(false);
        var owners = 0;
        var busy = 0;
        var unexpected = new List<Exception>();

        var tasks = Enumerable.Range(0, 8).Select(i => Task.Run(() =>
        {
            ready.Signal();
            go.Wait();
            try
            {
                using var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(BaseTime));
                if (Interlocked.Increment(ref owners) == 1)
                {
                    Assert.Equal(new DispatchResult("claimed", 1),
                        store.Claim(new("same", "same"), BaseTime, TimeSpan.FromMinutes(1), Expiry));
                    entered.Set();
                    Assert.True(release.Wait(TimeSpan.FromSeconds(10)));
                }
            }
            catch (ProtocolException ex) when (ex.Message == "dispatcher-busy")
            {
                Interlocked.Increment(ref busy);
            }
            catch (Exception ex)
            {
                lock (unexpected) unexpected.Add(ex);
            }
        })).ToArray();

        Assert.True(ready.Wait(TimeSpan.FromSeconds(5)));
        go.Set();
        Assert.True(entered.Wait(TimeSpan.FromSeconds(10)));
        release.Set();
        await Task.WhenAll(tasks).WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Empty(unexpected);
        Assert.Equal(1, owners);
        Assert.Equal(7, busy);

        using var ro = new DispatchStore(f.Files, create: false, readOnly: true);
        Assert.Equal(new[] { "claimed" }, ro.ReadHistory(1));
    }

    [Fact]
    public async Task ConcurrentDirectMutationAndReadOnlyObservationProduceConsistentSnapshot()
    {
        using var f = new SyntheticFixture();
        using var guard = DispatchService.Acquire(f.Files);
        using var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(BaseTime), guard: guard);
        Assert.Equal("claimed", store.Claim(new("a", "a"), BaseTime, TimeSpan.FromSeconds(5), Expiry).Status);

        var entered = new ManualResetEventSlim(false);
        var release = new ManualResetEventSlim(false);
        var observedDuring = new List<DispatchResult?>();
        var competingBusy = 0;

        var startTask = Task.Run(() =>
        {
            var hooks = new DispatchStoreHooks(AfterFirstCommitBeforeFinalize: op =>
            {
                if (op == "start")
                {
                    entered.Set();
                    Assert.True(release.Wait(TimeSpan.FromSeconds(10)));
                }
            });
            using var guarded = new DispatchStore(f.Files, create: false, time: new FixtureClock(BaseTime), hooks: hooks, guard: guard);
            Assert.True(guarded.Start(1, BaseTime, TimeSpan.FromSeconds(5), Expiry));
        });

        Assert.True(entered.Wait(TimeSpan.FromSeconds(10)));

        // Competing read-write stores must fail closed with dispatcher-busy without mutating.
        for (var i = 0; i < 3; i++)
        {
            var ex = Assert.Throws<ProtocolException>(() =>
                new DispatchStore(f.Files, create: false, time: new FixtureClock(BaseTime.AddSeconds(30))));
            Assert.Equal("dispatcher-busy", ex.Message);
            competingBusy++;
        }

        // Read-only observers succeed without mutating even past lease deadline while lock is held.
        using (var ro = new DispatchStore(f.Files, create: false, readOnly: true))
        {
            observedDuring.Add(ro.Observe(BaseTime.AddSeconds(30)));
            Assert.Equal("running", ReadState(f, 1));
            Assert.Equal(new[] { "claimed", "running" }, ro.ReadHistory(1));
        }

        release.Set();
        await startTask.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(3, competingBusy);
        Assert.All(observedDuring, r => Assert.Equal(new DispatchResult("dispatcher-busy", 1), r));
    }

    [Fact]
    public void OpenRawCreatesPrivateMode0600DatabaseRegardlessOfUmask()
    {
        using var f = new SyntheticFixture();
        using (var db = OpenRaw(f))
            Assert.NotNull(db);

        if (!OperatingSystem.IsWindows())
        {
            var mode = File.GetUnixFileMode(f.Files.StatePath("dispatcher.db"));
            var shared = UnixFileMode.GroupRead | UnixFileMode.GroupWrite | UnixFileMode.GroupExecute |
                UnixFileMode.OtherRead | UnixFileMode.OtherWrite | UnixFileMode.OtherExecute;
            Assert.Equal(UnixFileMode.None, mode & shared);
            Assert.Equal(UnixFileMode.UserRead | UnixFileMode.UserWrite, mode);
        }
    }

    private static string? ReadState(SyntheticFixture f, long fence)
    {
        using var db = OpenRaw(f, readOnly: true);
        using var cmd = db.CreateCommand();
        cmd.CommandText = "SELECT state FROM attempts WHERE fence = $fence;";
        cmd.Parameters.AddWithValue("$fence", fence);
        return cmd.ExecuteScalar() as string;
    }

    private static SqliteConnection OpenRaw(SyntheticFixture f, bool readOnly = false)
    {
        if (!readOnly && !File.Exists(f.Files.StatePath("dispatcher.db")))
        {
            using var created = f.Files.OpenStateFile("dispatcher.db", FileShare.ReadWrite);
        }
        var db = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = f.Files.StatePath("dispatcher.db"),
            Mode = readOnly ? SqliteOpenMode.ReadOnly : SqliteOpenMode.ReadWriteCreate,
            Pooling = false,
            DefaultTimeout = 3
        }.ToString());
        db.Open();
        return db;
    }
}
