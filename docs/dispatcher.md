# Manual dispatcher

The dispatcher validates a pinned GitHub issue envelope, gets a local claim and calls the bundled fake executor once. It keeps a local QA-ready record and an evidence preview. No real provider adapter is installed or invoked. Use an existing authenticated GitHub CLI session on macOS or Linux.

## Owner setup

1. Select the exact issue, comment, update timestamp and task revision. Read the envelope and verify its exact SHA-256 digest before signing with the owner-controlled P-256 key. Keep the key outside the runtime directory and outside Git.
2. Prepare the protected runtime directory and owner policy, signed approval and input receipt described in the [handoff protocol](protocol.md). Use approval mode `owner`. The authenticated comment supplies task content. The owner supplies approval independently.
3. Create `dispatch.json` as an owner-only file in that directory. This example uses generic values. Use the actual full fingerprint in `ownerKeySha256`, which is the lowercase SHA-256 of the exact UTF-8 `publicKeyPem` text in the local policy, including any newline. Pin the owner's key independently of the issue response.

```json
{
  "version": 1,
  "source": {
    "repository": "example/tasks",
    "issue": 42,
    "comment": 123456789,
    "updatedAt": "2026-01-01T00:00:00Z",
    "revision": 1
  },
  "ownerKeySha256": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
  "provider": "fake",
  "role": "synthetic",
  "dataAccess": "synthetic-only",
  "allowance": "unknown",
  "additionalSpendCents": 0
}
```

4. Create a clean, detached linked worktree from the approved commit using the trusted checkout. Supply its physical absolute path. Origin and HEAD must match the signed envelope. Untracked and ignored files, index entries marked assume-unchanged or skip-worktree, submodules, and configured external filters are rejected. Git inspection disables optional index writes and external fsmonitor hooks. Keep build products in the implementation checkout.

## Run and inspect

Build DevFlow in a separate implementation checkout. Set `owner_dir` and `target_worktree` to the protected owner directory and the clean detached target.

```sh
dotnet run --no-build -- dispatch retrieve "$owner_dir"
dotnet run --no-build -- dispatch dry-run "$owner_dir" "$target_worktree"
dotnet run --no-build -- dispatch run "$owner_dir" "$target_worktree"
dotnet run --no-build -- dispatch status "$owner_dir" 1
dotnet run --no-build -- dispatch evidence "$owner_dir" 1
```

`retrieve` makes one read-only request for the pinned comment using existing authentication. It verifies the comment ID, issue, timestamp and revision, and prints only the envelope digest. `dry-run` also verifies owner approval, receipt and checkout without creating dispatcher files. `run` returns exit 0 on QA-ready and exit 1 on duplicate, busy, recovery-required or rejection. Read the fence written by the run, and substitute it for `1` when inspecting history or evidence. The final command is a local publication preview for the strict synthetic evidence shape. It never publishes.

## State, recovery and boundaries

```mermaid
flowchart LR
  S["GitHubIssueSource: exact GET and metadata pin"] --> P["DispatchService.Preflight"]
  O["OwnerFiles, ApprovalGate, IsolatedWorktree"] --> P
  P --> C["DispatchStore.Claim: process guard and SQLite transaction"]
  C --> V["Preflight again: policy, signature, receipt and source"]
  V --> F["DispatchStore.Start: current fence"]
  F --> E["IAgentExecutor: fake, no files or input handles"]
  E --> Q["DispatchStore.Complete: QA-ready + outbox in one transaction"]
  F --> R["Expired or uncertain: recovery-required"]
  R --> H["Owner acknowledges no retry"]
```

Use one protected runtime directory per dispatcher. The process guard covers claim, verification, execution, completion and manual recovery. SQLite separately enforces one active attempt for that ledger. The logical key covers repository, task and revision, and the task key adds the exact digest. The attempt fence increases with each new claim. History stores states and timestamps, not envelope, receipt, private input, credentials or executor stdout.

```mermaid
stateDiagram-v2
  [*] --> Claimed: transactional claim
  Claimed --> Running: fresh validation and current fence
  Claimed --> Abandoned: rejection before invocation
  Running --> QaReady: atomic state and evidence
  Claimed --> RecoveryRequired: expired attempt
  Running --> RecoveryRequired: interruption or uncertainty
  RecoveryRequired --> Abandoned: owner acknowledges no retry
  QaReady --> QaReady: repeat reports duplicate
```

After an interruption, use `dispatch status "$owner_dir"` to observe the current lease and mark a stale attempt recovery-required. A stale fence cannot publish a result or release itself. After confirming the previous process has stopped and inspecting any effects, an owner can run `dispatch recover "$owner_dir" <fence> acknowledge-no-retry`. This abandons the uncertain revision and preserves its history. It never reruns the abandoned revision. A new task or separately approved revision requires a new claim. A crash after the atomic QA-ready commit retains the outbox and reports duplicate on restart. These controls provide durable local coordination. Exactly-once external effects are outside this slice.

Before the fake step, the dispatcher retrieves the exact comment again, checks the current local public-key pin, signature, expiry and revocation, hashes the private input against the current receipt, checks the checkout, and compares the receipt digest and local settings with the first validation. It does not retain transferable input snapshots. The bundled fake receives no task text, input bytes, handles, worktree path or credentials. A future real runner will need immutable input staging or verified file handles, independent process isolation and least-privilege credentials. A process with equivalent privileges to the owner can still change local files or influence binaries after a check. Mode bits, Git cleanliness and AGENTS guidance are not a sandbox.

The fake executor uses zero AI calls and zero additional spend. Provider, role and data access must match local settings. Unknown or exhausted real allowance is blocked, and even an included allowance cannot enable a real executor in this build. There is no fallback, paid purchase, polling or automatic retry. The outbox accepts only fixed synthetic fields and known values. It is not a general sanitizer. QA and any subsequent decisions are manual.

## Reproducible tests

```sh
dotnet build
dotnet test --no-build
dotnet test --no-build --filter FullyQualifiedName~ProcessDispatchTests --logger 'console;verbosity=detailed'
```

The subprocess tests use synthetic approvals and a fixture source. They demonstrate lock contention for the same and a different task, worker termination and explicit no-retry recovery. Those tests are distinct from a live GitHub retrieval and an independently owner-signed run.

For async execution, the running fence receives transactional heartbeat renewals capped by the tick-exact, immutable persisted grant expiry while the explicit command is active. `Start`, `Renew`, and `Complete` perform fresh in-transaction checks and a final `sqlite3_commit_hook` check against grant expiry, prior lease deadline, cancellation (rechecked after the final time sample and before hook approval), nondecreasing observed time, and fence/state. `Start` and `Renew` atomically persist `high_water_pending = 1` with an originating token and clear it only through a guarded `FinalizeHighWater` transaction recording `finalized_token` and a conservative `finalized_bound_utc_ticks` ceiling. Under owner-approved **Option 1A** strict recovery, an uncertain `Start`/`Renew` finalization commit poisons and closes the original connection, independently verifies durable state on a fresh read-only connection, attempts fenced recovery (`running -> recovery-required`) while holding the verified `DispatchGuard` regardless of committed vs. rolled-back classification, and always blocks the caller with `uncertain-commit` without retrying. Guard ownership is enforced via a verifiable `DispatchGuard` capability on every read-write `DispatchStore` (including schema initialization/migration, `Claim`, `Start`, `Renew`, `CancelBeforeStart`, `Complete`, `RequireRecovery`, `AbandonUncertain`, follow-up transitions, and non-read-only `Observe`), and every `BEGIN IMMEDIATE` transaction re-verifies the guard. When a read-write store is constructed without a caller-supplied guard, it acquires `dispatch.lock` before opening or creating the database (failing closed with `dispatcher-busy` and zero ledger mutation if held) and deterministically releases that owned guard on `Dispose()` and on any constructor exception (including provider initialization, pre-open validation, SQLite opening, or schema initialization failures). `ReconcileUncertainCompletion` likewise requires a verified caller-supplied or acquired `DispatchGuard` for recovery and quarantine writes, failing closed as `Ambiguous` without mutating when unavailable or invalid. Read-only stores (`readOnly: true`) require no guard and support non-mutating `Observe`, `ReadHistory`, `ReadEvidence`, and `ReadRecoveryDiagnostic` (rejecting mutations with `dispatch-store-readonly`). Combining `create: true` with `readOnly: true` fails closed with `dispatch-store-readonly-create` before any filesystem access or guard acquisition, and read-only opens (`create: false, readOnly: true`) never create the ledger, directories, lock file, or sidecars. Supported read-only journal mode is rollback journal only (`writeVersion == 1`, `readVersion == 1`, with no `-wal`/`-shm` sidecars). WAL mode (with missing or present sidecars) and unprovably safe journal states fail closed with `wal-mode-unsupported` or `journal-state-unsafe` without enabling WAL, using `immutable=1`, or auto-checkpointing. Read-only connections bind a private, non-default `devflow-ro-nowal` SQLite VFS wrapper that blocks `CREATE`/`READWRITE`/`EXCLUSIVE`/`DELETEONCLOSE`/`WAL` opens, `-wal`/`-shm` opens and existing `-wal`/`-shm` sidecar access, `xDelete`, `xWrite`, `xTruncate`, `xSync`, SHM methods (`iVersion = 1`), and `mmap`, and inspects header bytes 18–19 inside the exact `xRead` buffer SQLite receives—eliminating TOCTOU races between journal inspection and SQLite parsing, even against external writers ignoring `dispatch.lock`. `ReconcileUncertainCompletion`, `ReconcileUncertainFinalization`, and `TryQuarantine` fail closed without opening read-write or mutating/checkpointing WAL or unsafe-journal ledgers. Read-write `DispatchStore` opens likewise bind a private, non-default `devflow-rw-nowal` SQLite VFS (`makeDflt = 0`) that permits normal rollback-journal reads, writes, locks, and `-journal` operations while unconditionally denying `SQLITE_OPEN_WAL`, `-wal`/`-shm` opens and existing sidecar access, SHM methods (`iVersion = 1`), `mmap`, and main-DB header bytes `18–19 != (1, 1)` inside `xRead`; `ReconcileUncertainCompletion` and `ReconcileUncertainFinalization` also call `ValidateBeforeOpen` before any read-write open, separating connection opening from mutation authorization. All existing `devflow-ro-nowal` read-only guarantees and ordinary SQLite connections (default VFS) remain unchanged. Filesystem integrity tests compare directory entries, sizes, mtimes, and SHA-256 digests under `umask 077`; note that `atime` may change on reads depending on mount flags (`relatime`/`noatime`) and filesystem timestamp resolution varies by OS/filesystem. In-flight finalizations are tracked per `(canonicalLedgerPath, fence, token)`. Guarded `Observe` and `Claim` (acquiring `dispatch.lock` before `BEGIN IMMEDIATE`) immediately fence orphaned `high_water_pending = 1` attempts to `recovery-required` even with remaining lease, without preempting legitimate in-flight finalizations. Additive migration adds immutable `ledger_meta`, `attempts.attempt_format` (`1` Phase 2A, `2` early Phase 2B, `3` Option 3.1 `aa1256e` with `finalized_token IS NULL`, `4` Option 1A requiring valid `finalized_token`), and immutability triggers; active legacy attempts (`attempt_format IS NULL` or `!= 4`) fail closed to `recovery-required`. `Complete` requires `attempt_format = 4` and a valid `finalized_token`, and atomically binds `attempts.evidence_sha256` to the normalized `qa-ready` payload. After an uncertain `Complete` commit, the original connection is poisoned and closed and a fresh independent connection reconciles durable `qa-ready` evidence vs. confirmed rollback (`recovery-required`), persisting sticky `evidence_quarantine` on ambiguity without retrying the executor. Evidence and diagnostic readers enforce single-snapshot consistency, full cross-column format/ledger provenance, and strict SQLite `BLOB`/`TEXT` storage classes (no coercion), rejecting partial metadata loss or tampered `ledger_meta` even if quarantine persistence fails, while keeping properly hook-authorized `qa-ready` evidence and genuine historical completed evidence readable. SQLite transaction and statement waits (including shared-cache table locks) are bounded and deadline/cancellation-aware, verifying native transaction ownership before prepare, step, retry, and commit; transaction loss or unconfirmed rollback poisons and closes the connection immediately. The executor has a bounded relative deadline and receives cancellation, including from Ctrl+C. Failure diagnostics are isolated in `recovery_diagnostics` (store-level access only, no new CLI command), require fenced `running` history provenance, and never enter the QA `outbox`. Under the approved mock-only MVP contract (Option 1 / Option 1A), unavoidable scheduling/fsync *after* the hook's final check may become visible after expiry, a crash or recovery-write failure after `FinalizeHighWater` durably commits (`high_water_pending = 0`) and before recovery fencing leaves a fresh caller observing `dispatcher-busy` until lease expiry (while blocking the current caller with `uncertain-commit`), process entry and best-effort termination retain OS scheduling gaps, and host UTC clock trust remains bounded across restarts. See [Codex readiness](codex-readiness.md) for the mock adapter and live admission limits.
