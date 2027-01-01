using System.Diagnostics;
using System.Security.Cryptography;
using System.Text;
using DevFlow.Dispatcher;
using DevFlow.Protocol;
using Microsoft.Data.Sqlite;

namespace DevFlow.Tests;

public sealed class WalReadOnlyTests
{
    private static readonly DateTimeOffset BaseTime = SyntheticFixture.Now;
    private static readonly DateTimeOffset Expiry = BaseTime.AddMinutes(30);

    private sealed record TreeEntrySnapshot(string RelativePath, bool IsDirectory, long Size, long LastWriteUtcTicks, string? Sha256);

    private static TreeEntrySnapshot[] SnapshotTree(string root)
    {
        var entries = new List<TreeEntrySnapshot>();
        foreach (var path in Directory.GetFileSystemEntries(root, "*", SearchOption.AllDirectories)
                     .Order(StringComparer.Ordinal))
        {
            var rel = Path.GetRelativePath(root, path);
            var attrs = File.GetAttributes(path);
            if (attrs.HasFlag(FileAttributes.Directory))
            {
                entries.Add(new(rel, true, 0, Directory.GetLastWriteTimeUtc(path).Ticks, null));
            }
            else
            {
                var info = new FileInfo(path);
                string hash;
                try
                {
                    using var fs = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
                    hash = Convert.ToHexStringLower(SHA256.HashData(fs));
                }
                catch (IOException) when (string.Equals(rel, "dispatch.lock", StringComparison.Ordinal))
                {
                    hash = "<exclusively-locked>";
                }
                entries.Add(new(rel, false, info.Length, info.LastWriteTimeUtc.Ticks, hash));
            }
        }
        return entries.ToArray();
    }

    private static void SwitchToWalViaExternalProcess(string dbPath, string insertSql, bool keepWalOpen = false)
    {
        var script = keepWalOpen
            ? """
              import sqlite3, sys
              db, sql = sys.argv[1], sys.argv[2]
              con = sqlite3.connect(db, isolation_level=None)
              con.execute("PRAGMA wal_autocheckpoint = 0;")
              con.execute("PRAGMA journal_mode = WAL;")
              if sql:
                  con.execute(sql)
              con.close()
              """
            : """
              import sqlite3, sys
              db, sql = sys.argv[1], sys.argv[2]
              con = sqlite3.connect(db, isolation_level=None)
              con.execute("PRAGMA journal_mode = WAL;")
              if sql:
                  con.execute(sql)
              con.close()
              """;
        var psi = new ProcessStartInfo("python3")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false
        };
        psi.ArgumentList.Add("-c");
        psi.ArgumentList.Add(script);
        psi.ArgumentList.Add(dbPath);
        psi.ArgumentList.Add(insertSql);
        using var proc = Process.Start(psi) ?? throw new InvalidOperationException("failed-to-start-python3");
        var stderr = proc.StandardError.ReadToEnd();
        Assert.True(proc.WaitForExit(10_000), "external wal writer timed out");
        Assert.True(proc.ExitCode == 0, $"external wal writer failed ({proc.ExitCode}): {stderr}");
    }

    private static void CreateRollbackLedgerWithQaReady(SyntheticFixture f, out byte[] evidence)
    {
        evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());
        using var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(BaseTime));
        Assert.Equal(new DispatchResult("claimed", 1), store.Claim(new("a", "a"), BaseTime, TimeSpan.FromMinutes(5), Expiry));
        Assert.True(store.Start(1, BaseTime, TimeSpan.FromMinutes(5), Expiry));
        Assert.True(store.Complete(1, BaseTime, evidence, Expiry));
    }

    private static void CreateRollbackLedgerWithRunning(SyntheticFixture f)
    {
        using var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(BaseTime));
        Assert.Equal(new DispatchResult("claimed", 1), store.Claim(new("a", "a"), BaseTime, TimeSpan.FromMinutes(5), Expiry));
        Assert.True(store.Start(1, BaseTime, TimeSpan.FromMinutes(5), Expiry));
    }

    [Fact]
    public void ReadOnlyOpenFailsClosedOnWalWithMissingSidecarsWithoutMutation()
    {
        using var f = new SyntheticFixture();
        CreateRollbackLedgerWithQaReady(f, out _);
        var dbPath = f.Files.StatePath("dispatcher.db");
        var walPath = f.Files.StatePath("dispatcher.db-wal");
        var shmPath = f.Files.StatePath("dispatcher.db-shm");

        // Convert to WAL externally and remove sidecars cleanly after closing (simulating WAL DB with missing sidecars).
        SwitchToWalViaExternalProcess(dbPath, "");
        if (File.Exists(walPath)) File.Delete(walPath);
        if (File.Exists(shmPath)) File.Delete(shmPath);
        Assert.False(File.Exists(walPath));
        Assert.False(File.Exists(shmPath));

        var before = SnapshotTree(f.Root);

        // Unheld guard.
        var ex = Assert.Throws<ProtocolException>(() => new DispatchStore(f.Files, create: false, readOnly: true));
        Assert.Equal("wal-mode-unsupported", ex.Message);
        Assert.Equal(before, SnapshotTree(f.Root));

        // CLI read paths.
        var statusOut = new StringWriter();
        Assert.Equal(1, DispatchCli.Run(["status", f.Root, "1"], statusOut));
        Assert.Contains("wal-mode-unsupported", statusOut.ToString(), StringComparison.Ordinal);

        var evidenceOut = new StringWriter();
        Assert.Equal(1, DispatchCli.Run(["evidence", f.Root, "1"], evidenceOut));
        Assert.Contains("wal-mode-unsupported", evidenceOut.ToString(), StringComparison.Ordinal);
        Assert.Equal(before, SnapshotTree(f.Root));

        // Held guard.
        using (var held = DispatchService.Acquire(f.Files))
        {
            var beforeHeld = SnapshotTree(f.Root);
            var exHeld = Assert.Throws<ProtocolException>(() => new DispatchStore(f.Files, create: false, readOnly: true));
            Assert.Equal("wal-mode-unsupported", exHeld.Message);
            Assert.Equal(beforeHeld, SnapshotTree(f.Root));
        }
    }

    [Fact]
    public void ReadOnlyOpenFailsClosedOnWalWithExistingSidecarsAndUncheckpointedFrames()
    {
        using var f = new SyntheticFixture();
        CreateRollbackLedgerWithRunning(f);
        var dbPath = f.Files.StatePath("dispatcher.db");
        var walPath = f.Files.StatePath("dispatcher.db-wal");
        var shmPath = f.Files.StatePath("dispatcher.db-shm");

        // Keep an active WAL writer open with uncheckpointed WAL-only frames.
        using var writer = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = dbPath,
            Mode = SqliteOpenMode.ReadWrite,
            Pooling = false
        }.ToString());
        writer.Open();
        using (var cmd = writer.CreateCommand())
        {
            cmd.CommandText = "PRAGMA wal_autocheckpoint = 0;";
            cmd.ExecuteNonQuery();
        }
        using (var cmd = writer.CreateCommand())
        {
            cmd.CommandText = "PRAGMA journal_mode = WAL;";
            Assert.Equal("wal", (string)cmd.ExecuteScalar()!);
        }
        using (var cmd = writer.CreateCommand())
        {
            cmd.CommandText = "INSERT INTO history (fence, state, at_utc_ms) VALUES (1, 'heartbeat', 12345);";
            Assert.Equal(1, cmd.ExecuteNonQuery());
        }
        Assert.True(File.Exists(walPath));
        Assert.True(new FileInfo(walPath).Length > 0);
        Assert.True(File.Exists(shmPath));

        var before = SnapshotTree(f.Root);

        // Read-only store and both CLI read paths must fail closed with zero mutation.
        var ex = Assert.Throws<ProtocolException>(() => new DispatchStore(f.Files, create: false, readOnly: true));
        Assert.Equal("wal-mode-unsupported", ex.Message);

        var statusOut = new StringWriter();
        Assert.Equal(1, DispatchCli.Run(["status", f.Root, "1"], statusOut));
        Assert.Contains("wal-mode-unsupported", statusOut.ToString(), StringComparison.Ordinal);

        var evidenceOut = new StringWriter();
        Assert.Equal(1, DispatchCli.Run(["evidence", f.Root, "1"], evidenceOut));
        Assert.Contains("wal-mode-unsupported", evidenceOut.ToString(), StringComparison.Ordinal);

        Assert.Equal(before, SnapshotTree(f.Root));

        // Writer continues unaffected and can commit another uncheckpointed frame.
        using (var cmd = writer.CreateCommand())
        {
            cmd.CommandText = "INSERT INTO history (fence, state, at_utc_ms) VALUES (1, 'heartbeat', 12346);";
            Assert.Equal(1, cmd.ExecuteNonQuery());
        }
        using (var cmd = writer.CreateCommand())
        {
            cmd.CommandText = "SELECT COUNT(*) FROM history WHERE state = 'heartbeat';";
            Assert.Equal(2L, (long)cmd.ExecuteScalar()!);
        }
    }

    [Fact]
    public void ReadOnlyOpenFailsClosedOnOrphanedWalOrShmSidecarWithRollbackHeader()
    {
        using var f = new SyntheticFixture();
        CreateRollbackLedgerWithQaReady(f, out _);
        var walPath = f.Files.StatePath("dispatcher.db-wal");
        var shmPath = f.Files.StatePath("dispatcher.db-shm");

        File.WriteAllBytes(walPath, [1, 2, 3, 4]);
        SetPrivate(walPath);
        var beforeWal = SnapshotTree(f.Root);
        Assert.Equal("wal-mode-unsupported",
            Assert.Throws<ProtocolException>(() => new DispatchStore(f.Files, create: false, readOnly: true)).Message);
        Assert.Equal(beforeWal, SnapshotTree(f.Root));
        File.Delete(walPath);

        File.WriteAllBytes(shmPath, [5, 6, 7, 8]);
        SetPrivate(shmPath);
        var beforeShm = SnapshotTree(f.Root);
        Assert.Equal("wal-mode-unsupported",
            Assert.Throws<ProtocolException>(() => new DispatchStore(f.Files, create: false, readOnly: true)).Message);
        Assert.Equal(beforeShm, SnapshotTree(f.Root));
    }

    [Fact]
    public void ReadOnlyOpenFailsClosedOnTruncatedCorruptOrUnknownJournalHeader()
    {
        using var f = new SyntheticFixture();
        var dbPath = f.Files.StatePath("dispatcher.db");

        // Truncated header.
        File.WriteAllBytes(dbPath, [1, 2, 3]);
        SetPrivate(dbPath);
        var beforeTrunc = SnapshotTree(f.Root);
        Assert.Equal("journal-state-unsafe",
            Assert.Throws<ProtocolException>(() => new DispatchStore(f.Files, create: false, readOnly: true)).Message);
        Assert.Equal(beforeTrunc, SnapshotTree(f.Root));

        // Bad magic bytes.
        var badMagic = new byte[100];
        Encoding.ASCII.GetBytes("Not SQLite DB!\0\0").CopyTo(badMagic, 0);
        File.WriteAllBytes(dbPath, badMagic);
        var beforeBad = SnapshotTree(f.Root);
        Assert.Equal("journal-state-unsafe",
            Assert.Throws<ProtocolException>(() => new DispatchStore(f.Files, create: false, readOnly: true)).Message);
        Assert.Equal(beforeBad, SnapshotTree(f.Root));

        // Valid magic, unknown write/read version (3, 3).
        var unknownVer = new byte[100];
        Encoding.ASCII.GetBytes("SQLite format 3\0").CopyTo(unknownVer, 0);
        unknownVer[18] = 3;
        unknownVer[19] = 3;
        File.WriteAllBytes(dbPath, unknownVer);
        var beforeVer = SnapshotTree(f.Root);
        Assert.Equal("journal-state-unsafe",
            Assert.Throws<ProtocolException>(() => new DispatchStore(f.Files, create: false, readOnly: true)).Message);
        Assert.Equal(beforeVer, SnapshotTree(f.Root));
    }

    [Fact]
    public void CrossProcessWalSwitchBetweenPrecheckAndOpenFailsClosedWithoutMutation()
    {
        using var f = new SyntheticFixture();
        CreateRollbackLedgerWithRunning(f);
        var dbPath = f.Files.StatePath("dispatcher.db");

        TreeEntrySnapshot[]? afterExternalSwitch = null;
        var hooks = new DispatchStoreHooks(AfterReadOnlyPrecheck: () =>
        {
            // External writer ignores dispatch.lock and switches the live ledger to WAL between precheck and db.Open().
            SwitchToWalViaExternalProcess(dbPath,
                "INSERT INTO history (fence, state, at_utc_ms) VALUES (1, 'heartbeat', 77777);",
                keepWalOpen: true);
            afterExternalSwitch = SnapshotTree(f.Root);
        });

        var deniedBefore = ReadOnlyNoWalVfs.DeniedHeaderReads + ReadOnlyNoWalVfs.DeniedSidecarOpens;
        using (var ro = OpenOrExpectWalFailure(f, hooks, out var openEx))
        {
            if (openEx is not null)
            {
                Assert.Equal("wal-mode-unsupported", openEx.Message);
            }
            else
            {
                Assert.NotNull(ro);
                var queryEx = Assert.Throws<ProtocolException>(() => ro.Observe(BaseTime));
                Assert.Equal("wal-mode-unsupported", queryEx.Message);
            }
        }

        Assert.NotNull(afterExternalSwitch);
        Assert.Equal(afterExternalSwitch, SnapshotTree(f.Root));
        Assert.True(ReadOnlyNoWalVfs.DeniedHeaderReads + ReadOnlyNoWalVfs.DeniedSidecarOpens > deniedBefore);

        // External writer continues unaffected.
        SwitchToWalViaExternalProcess(dbPath,
            "INSERT INTO history (fence, state, at_utc_ms) VALUES (1, 'heartbeat', 77778);",
            keepWalOpen: true);
    }

    [Fact]
    public void CrossProcessWalSwitchBetweenOpenAndQueryFailsClosedWithoutMutation()
    {
        using var f = new SyntheticFixture();
        CreateRollbackLedgerWithQaReady(f, out _);
        var dbPath = f.Files.StatePath("dispatcher.db");

        TreeEntrySnapshot[]? afterExternalSwitch = null;
        var hooks = new DispatchStoreHooks(AfterReadOnlyOpen: () =>
        {
            // External writer switches to WAL AFTER db.Open() succeeded, BEFORE any read query executes.
            SwitchToWalViaExternalProcess(dbPath,
                "INSERT INTO history (fence, state, at_utc_ms) VALUES (1, 'heartbeat', 88888);",
                keepWalOpen: true);
            afterExternalSwitch = SnapshotTree(f.Root);
        });

        using var ro = new DispatchStore(f.Files, create: false, readOnly: true, hooks: hooks);
        Assert.NotNull(afterExternalSwitch);

        Assert.Equal("wal-mode-unsupported", Assert.Throws<ProtocolException>(() => ro.Observe(BaseTime)).Message);
        Assert.Equal("wal-mode-unsupported", Assert.Throws<ProtocolException>(() => ro.ReadHistory(1)).Message);
        Assert.Equal("wal-mode-unsupported", Assert.Throws<ProtocolException>(() => ro.ReadEvidence(1)).Message);
        Assert.Equal(afterExternalSwitch, SnapshotTree(f.Root));
    }

    [Fact]
    public void RollbackJournalCliStatusAndEvidenceWorkUnderCrossProcessHeldGuardWithoutMutation()
    {
        using var f = new SyntheticFixture();
        CreateRollbackLedgerWithQaReady(f, out _);
        var lockPath = f.Files.StatePath("dispatch.lock");

        // Hold dispatch.lock exclusively in a separate process.
        using var holder = new Process
        {
            StartInfo = new ProcessStartInfo("python3")
            {
                RedirectStandardInput = true,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false
            }
        };
        holder.StartInfo.ArgumentList.Add("-c");
        holder.StartInfo.ArgumentList.Add("""
            import fcntl, os, sys
            fd = os.open(sys.argv[1], os.O_RDWR | os.O_CREAT, 0o600)
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            print("LOCKED", flush=True)
            sys.stdin.readline()
            """);
        holder.StartInfo.ArgumentList.Add(lockPath);
        holder.Start();
        try
        {
            Assert.Equal("LOCKED", holder.StandardOutput.ReadLine());
            var before = SnapshotTree(f.Root);

            var statusOut = new StringWriter();
            Assert.Equal(0, DispatchCli.Run(["status", f.Root, "1"], statusOut));
            Assert.Contains("claimed -> running -> qa-ready", statusOut.ToString(), StringComparison.Ordinal);

            var evidenceOut = new StringWriter();
            Assert.Equal(0, DispatchCli.Run(["evidence", f.Root, "1"], evidenceOut));
            Assert.Contains("\"qa-ready\"", evidenceOut.ToString(), StringComparison.Ordinal);

            using var ro = new DispatchStore(f.Files, create: false, readOnly: true);
            Assert.Null(ro.Observe(BaseTime.AddHours(1)));
            Assert.Equal(new[] { "claimed", "running", "qa-ready" }, ro.ReadHistory(1));
            Assert.NotNull(ro.ReadEvidence(1));

            Assert.Equal(before, SnapshotTree(f.Root));
        }
        finally
        {
            holder.StandardInput.WriteLine();
            holder.WaitForExit(5000);
        }
    }

    [Fact]
    public void ReconcileUncertainCompletionFailsClosedOnWalWithoutMutatingOrQuarantining()
    {
        using var f = new SyntheticFixture();
        CreateRollbackLedgerWithQaReady(f, out var evidence);
        var dbPath = f.Files.StatePath("dispatcher.db");
        SwitchToWalViaExternalProcess(dbPath, "", keepWalOpen: true);

        var before = SnapshotTree(f.Root);
        var result = DispatchStore.ReconcileUncertainCompletion(f.Files, 1, evidence, BaseTime.AddSeconds(5));
        Assert.Equal(CommitReconciliationStatus.Ambiguous, result.Status);
        Assert.Null(result.Evidence);
        Assert.Equal(before, SnapshotTree(f.Root));
    }

    [Fact]
    public void OwnedGuardReleasedWhenProviderInitializationThrows()
    {
        using var f = new SyntheticFixture();
        var hooks = new DispatchStoreHooks(InitializeProvider: () => throw new InvalidOperationException("provider-boom"));

        var ex = Assert.Throws<InvalidOperationException>(() =>
            new DispatchStore(f.Files, create: true, time: new FixtureClock(BaseTime), hooks: hooks));
        Assert.Equal("provider-boom", ex.Message);

        // Guard must be immediately reacquirable.
        using var reacquired = DispatchGuard.TryAcquire(f.Files);
        Assert.NotNull(reacquired);
    }

    [Fact]
    public void OwnedGuardReleasedWhenSqliteOpenOrSchemaInitFails()
    {
        using var f = new SyntheticFixture();
        var dbPath = f.Files.StatePath("dispatcher.db");
        File.WriteAllBytes(dbPath, Encoding.ASCII.GetBytes("not a sqlite database file at all - corrupt header bytes"));
        SetPrivate(dbPath);

        Assert.ThrowsAny<Exception>(() =>
            new DispatchStore(f.Files, create: false, time: new FixtureClock(BaseTime)));

        // Guard must be immediately reacquirable after failed constructor.
        using var reacquired = DispatchGuard.TryAcquire(f.Files);
        Assert.NotNull(reacquired);
    }

    [Fact]
    public void ReconcileUncertainFinalizationFailsClosedOnWalWithoutMutating()
    {
        using var f = new SyntheticFixture();
        var dbPath = f.Files.StatePath("dispatcher.db");
        TreeEntrySnapshot[]? afterWalSwitch = null;

        var hooks = new DispatchStoreHooks(
            SimulatePostHookCommitFailure: op => op == "start-finalize"
                ? (SQLitePCL.raw.SQLITE_IOERR, SQLitePCL.raw.SQLITE_IOERR, "lost-ack",
                    PostHookCommitSimulation.LostAckAfterCommit)
                : null,
            AfterUncertainFinalizeBeforeRecovery: _ =>
            {
                SwitchToWalViaExternalProcess(dbPath,
                    "INSERT INTO history (fence, state, at_utc_ms) VALUES (1, 'heartbeat', 99999);",
                    keepWalOpen: true);
                afterWalSwitch = SnapshotTree(f.Root);
            });

        using (var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(BaseTime), hooks: hooks))
        {
            Assert.Equal("claimed", store.Claim(new("a", "a"), BaseTime, TimeSpan.FromMinutes(5), Expiry).Status);
            var ex = Assert.Throws<ProtocolException>(() => store.Start(1, BaseTime, TimeSpan.FromMinutes(5), Expiry));
            Assert.Equal("uncertain-commit", ex.Message);
            Assert.True(store.IsPoisoned);
            Assert.NotNull(afterWalSwitch);
            Assert.Equal(afterWalSwitch, SnapshotTree(f.Root));
        }

        // After store disposal, owned guard is cleanly released.
        using var reacquired = DispatchGuard.TryAcquire(f.Files);
        Assert.NotNull(reacquired);
    }

    [Fact]
    public void ReconcileUncertainCompletionFailsClosedOnRoToRwWalSwitchWithoutMutationOrQuarantine()
    {
        using var f = new SyntheticFixture();
        CreateRollbackLedgerWithRunning(f);
        var evidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());
        var dbPath = f.Files.StatePath("dispatcher.db");
        TreeEntrySnapshot[]? afterSwitch = null;

        var hooks = new DispatchStoreHooks(AfterReconcileReadBeforeWrite: () =>
        {
            // External writer ignores dispatch.lock and converts to WAL strictly between ro.Dispose() and rw.Open().
            SwitchToWalViaExternalProcess(dbPath,
                "INSERT INTO history (fence, state, at_utc_ms) VALUES (1, 'heartbeat', 55555);",
                keepWalOpen: true);
            afterSwitch = SnapshotTree(f.Root);
        });

        var result = DispatchStore.ReconcileUncertainCompletion(f.Files, 1, evidence, BaseTime.AddSeconds(5), hooks: hooks);
        Assert.Equal(CommitReconciliationStatus.Ambiguous, result.Status);
        Assert.Null(result.Evidence);
        Assert.NotNull(afterSwitch);
        var afterReturn = SnapshotTree(f.Root);
        Assert.Equal(
            afterSwitch.Where(e => e.RelativePath != "dispatch.lock"),
            afterReturn.Where(e => e.RelativePath != "dispatch.lock"));
        var lockBefore = afterSwitch.Single(e => e.RelativePath == "dispatch.lock");
        var lockAfter = afterReturn.Single(e => e.RelativePath == "dispatch.lock");
        Assert.Equal(lockBefore.Size, lockAfter.Size);
        Assert.Equal(lockBefore.LastWriteUtcTicks, lockAfter.LastWriteUtcTicks);
        using (var reacquired = DispatchGuard.TryAcquire(f.Files))
            Assert.NotNull(reacquired);

        // External writer continues unaffected.
        SwitchToWalViaExternalProcess(dbPath,
            "INSERT INTO history (fence, state, at_utc_ms) VALUES (1, 'heartbeat', 55556);",
            keepWalOpen: true);
    }

    [Fact]
    public void ReconcileUncertainFinalizationFailsClosedOnRoToRwWalSwitchWithoutMutation()
    {
        using var f = new SyntheticFixture();
        var dbPath = f.Files.StatePath("dispatcher.db");
        TreeEntrySnapshot[]? afterSwitch = null;

        var hooks = new DispatchStoreHooks(
            SimulatePostHookCommitFailure: op => op == "start-finalize"
                ? (SQLitePCL.raw.SQLITE_IOERR, SQLitePCL.raw.SQLITE_IOERR, "lost-ack",
                    PostHookCommitSimulation.LostAckAfterCommit)
                : null,
            AfterReconcileReadBeforeWrite: () =>
            {
                SwitchToWalViaExternalProcess(dbPath,
                    "INSERT INTO history (fence, state, at_utc_ms) VALUES (1, 'heartbeat', 66666);",
                    keepWalOpen: true);
                afterSwitch = SnapshotTree(f.Root);
            });

        using (var store = new DispatchStore(f.Files, create: true, time: new FixtureClock(BaseTime), hooks: hooks))
        {
            Assert.Equal("claimed", store.Claim(new("a", "a"), BaseTime, TimeSpan.FromMinutes(5), Expiry).Status);
            var ex = Assert.Throws<ProtocolException>(() => store.Start(1, BaseTime, TimeSpan.FromMinutes(5), Expiry));
            Assert.Equal("uncertain-commit", ex.Message);
            Assert.True(store.IsPoisoned);
            Assert.NotNull(afterSwitch);
            Assert.Equal(afterSwitch, SnapshotTree(f.Root));
        }

        using var reacquired = DispatchGuard.TryAcquire(f.Files);
        Assert.NotNull(reacquired);
    }

    [Fact]
    public void TryQuarantineFailsClosedOnWalSwitchWithoutMutatingOrCheckpointing()
    {
        using var f = new SyntheticFixture();
        CreateRollbackLedgerWithQaReady(f, out var evidence);
        var dbPath = f.Files.StatePath("dispatcher.db");
        var wrongEvidence = DispatchEvidence.FromResult(new FakeExecutor().Execute());
        // Flip a field or use a different payload hash by switching to WAL before rw open in quarantine.
        SwitchToWalViaExternalProcess(dbPath,
            "INSERT INTO history (fence, state, at_utc_ms) VALUES (1, 'heartbeat', 44444);",
            keepWalOpen: true);

        using var guard = DispatchService.Acquire(f.Files);
        var before = SnapshotTree(f.Root);
        var ex = Assert.Throws<ProtocolException>(() =>
            new DispatchStore(f.Files, create: false, readOnly: false, guard: guard));
        Assert.Equal("wal-mode-unsupported", ex.Message);
        Assert.Equal(before, SnapshotTree(f.Root));

        // Verify TryQuarantine via ReconcileUncertainCompletion on WAL also stays Ambiguous with zero mutation.
        var res = DispatchStore.ReconcileUncertainCompletion(f.Files, 1, wrongEvidence, BaseTime.AddSeconds(5), guard: guard);
        Assert.Equal(CommitReconciliationStatus.Ambiguous, res.Status);
        Assert.Null(res.Evidence);
        Assert.Equal(before, SnapshotTree(f.Root));
        _ = evidence;
    }

    private static void SetPrivate(string path)
    {
        if (!OperatingSystem.IsWindows())
            File.SetUnixFileMode(path, UnixFileMode.UserRead | UnixFileMode.UserWrite);
    }

    private static DispatchStore? OpenOrExpectWalFailure(SyntheticFixture f, DispatchStoreHooks hooks, out ProtocolException? ex)
    {
        try
        {
            ex = null;
            return new DispatchStore(f.Files, create: false, readOnly: true, hooks: hooks);
        }
        catch (ProtocolException pex)
        {
            ex = pex;
            return null;
        }
    }
}
