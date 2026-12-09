# Phase 1 handoff protocol

Phase 1 validates task identity, approval and local input evidence. The synthetic fixture demonstrates the handoff and state transitions using one fake work step. Independent QA and owner acceptance remain manual.

## Retrieve one exact revision

Use the issue repository, issue number, comment ID, comment update timestamp and task revision from the owner-approved handoff. The comment body must be a single JSON envelope. Execute the following locally with an existing GitHub CLI session and a private directory supplied by the owner. From the target checkout, set `devflow_dll` to the built DevFlow CLI path. The script writes the envelope only inside the protected directory. Bash and jq are needed for this retrieval example.

```bash
set -euo pipefail
umask 077
envelope=$(mktemp "$owner_dir/issue-envelope.XXXXXX")
trap 'rm -f "$envelope"' EXIT
gh api "repos/$issue_repository/issues/comments/$comment_id" |
  jq -erj --arg issue "https://api.github.com/repos/$issue_repository/issues/$issue_number" \
    --arg updated "$approved_updated_at" --argjson revision "$approved_revision" '
      select(.issue_url == $issue and .updated_at == $updated)
      | .body | select((fromjson | .revision) == $revision)
    ' > "$envelope"
dotnet "$devflow_dll" protocol validate "$envelope" "$owner_dir"
```

An example manual instruction for Codex is “Use the named issue, comment, timestamp and revision from my approved handoff. Retrieve that envelope, validate it using my local approval and receipt, and stop at the specified independent QA gate.” Never use an arbitrary latest comment or treat GitHub identity, labels, or comment text as owner authorization. The shell checks pin the source comment and reject changes to its timestamp. The CLI validates exact bytes against the local signature and current policy. Do not evaluate or execute remote text as shell code. The fixture adapter below demonstrates retrieval and replay without contacting GitHub.

## JSON contract

Use UTF-8 JSON. The SHA-256 digest is lowercase hexadecimal over the exact envelope bytes, including whitespace and newline bytes. A changed byte requires a new approval. Protocol documents require all declared fields, accept their exact camelCase names and reject duplicate or unknown properties.

```json
{
  "version": 1,
  "taskId": "demo-task",
  "revision": 1,
  "repository": "example/devflow-fixture",
  "commit": "1111111111111111111111111111111111111111",
  "goal": "Validate a synthetic task",
  "scope": ["Run a fake work step"],
  "exclusions": ["No real execution"],
  "acceptanceCriteria": ["Fake work runs once"],
  "requiredInputs": ["sample-input"],
  "tests": ["Check replay"],
  "evidence": ["Synthetic evidence only"],
  "stopCondition": "independent-qa",
  "allowedEffects": ["inspect-input", "simulate-work", "prepare-qa-evidence"]
}
```

Version 1 recognizes `inspect-input`, `simulate-work` and `prepare-qa-evidence`. Required inputs need the `inspect-input` effect. The policy may allow a subset and the signed approval must match the exact effect set requested. Owner-mode preflight checks the local GitHub origin and the exact checked-out commit.

### Owner approval and inputs

Use an owner-controlled absolute directory outside any Git checkout. Use the physical path with no symlink components. Directory permissions are owner-only, normally `0700`. Files are owner-only, normally `0600`. The owner supplies the trusted P-256 public key out of band and keeps the signing key outside DevFlow. The following files form the local boundary.

| File | Version 1 fields and verification |
| --- | --- |
| `policy.json` | `version`, `mode`, `taskId`, `revision`, `repository`, `commit`, `digest`, `approvalId`, `allowedEffects`, `revokedApprovalIds`, `publicKeyPem`. The policy pins one active task revision and approval ID. The key must be one PEM `PUBLIC KEY` block. A newer policy takes the old revision out of effect. To revoke an approval, include its ID in `revokedApprovalIds`. |
| `approval.json` | `claims` and `signature`, each Base64. Decode the claims as exact signed UTF-8 JSON. Claims contain `version`, `mode`, `decision`, `approvalId`, `taskId`, `revision`, `repository`, `commit`, `digest`, `allowedEffects`, `expiresAt`. The owner signs the claims bytes with ECDSA P-256 and SHA-256, using a DER signature. Use decision `approved` and mode `owner` for a real handoff. Mode `simulation` is only a fixture. |
| `receipt.json` | `version`, `taskId`, `revision`, `digest`, and `inputs`, a list of objects with `alias` and `sha256`. Required only when the envelope has input aliases. Aliases must match the envelope exactly, once each. |
| `inputs/<alias>` | Owner-provided regular file. The alias is a lowercase slug, with no path separator. The CLI verifies the file SHA-256 against the receipt without printing its path or content. |

A missing or unreadable input or receipt, a revision mismatch, or wrong content hash blocks validation. The owner can provide a matching receipt and run the gate again. An expired, revoked, draft, malformed or mismatched approval fails closed. A policy or key provided by the same untrusted source as the envelope cannot establish owner approval. The local boundary assumes the invoking OS account and chosen directory are trusted. It does not protect against another process with equivalent access to that account. Protected validation is implemented and tested on POSIX-style permissions. Windows protected storage is outside this slice.

## Execution and readiness

```mermaid
flowchart LR
  S["Exact issue comment or fixture adapter"] --> J["ProtocolJson: strict schema and SHA-256"]
  J --> A["ApprovalGate: active policy and signed claims"]
  G["GitTarget: local origin and HEAD for owner mode"] --> V["Validation result"]
  A --> V
  R["OwnerFiles: receipt and file fingerprints"] --> V
  V --> F["Synthetic only: Simulation.RunOnce"]
  F --> Q["EvidenceGate: synthetic publication"]
```

```mermaid
stateDiagram-v2
  [*] --> Blocked: input or allowance unavailable
  Blocked --> Claimed: matching receipt and allowance
  [*] --> Claimed: approved with inputs
  Claimed --> Running: fake runner
  Running --> QaReady: handoff
  QaReady --> Accepted: simulated QA decision
  Accepted --> Done
  QaReady --> Rework: simulated QA decision
  Rework --> Claimed: newer signed revision with inputs
  Blocked --> Cancelled: manual cancellation
  QaReady --> Cancelled: manual cancellation
```

`Simulation` keys replay by repository, task ID, revision and exact envelope digest. The sample uses one in-memory session with one active task. Replaying the same approved revision in the session does not invoke the fake runner again. A new revision in the rework path needs a new matching signature and current policy. Claims and deduplication are not durable across process exits and do not coordinate concurrent sessions. No dispatch, polling, automatic merge or next-phase action is attached to these states.

### Checkpoints and evidence

| Checkpoint | Evidence for the approved coordination channel |
| --- | --- |
| Start | Approved task and revision, baseline commit and worktree, proposed files and method flow, required inputs and blockers. |
| Milestone | Actual changed files or reviewable diff, acceptance and negative cases exercised, pending verification and blockers. |
| QA-ready | Task revision, exact review commit and diff, method and test trace, reproducible actual synthetic output, blockers and decision boundaries. Stop for independent QA. |

The public CLI validator accepts only the fixed synthetic evidence shape, with three checkpoint names, known trace and blocker values, the synthetic task identity, fake run count and zero AI calls. Extra fields and arbitrary values fail the gate. Real task metadata belongs in an approved private channel. Manually redact paths, task payloads and identifiers from shared evidence. No publication is automated.

### Reproduce the demo

```sh
dotnet build
dotnet test --no-build
dotnet run --no-build -- protocol demo
```

The local fixture simulates missing receipt → blocked, matching receipt → claimed → running → QA-ready, duplicate retrieval → no extra work, and a simulated acceptance → done. A signed draft is rejected. The test suite also covers rework, cancellation, exhausted or unknown allowance, wrong target, changed or revoked approval, receipt mismatch, unsafe publication and legacy commands.

Additional authorized spend is zero. Routine retrieval, validation, state and tests make zero AI calls. The demo plans and observes one fake work invocation. Real entitlement and usage are unknown to the CLI. If allowance is exhausted or unknown, pause work without paid API fallback, credit purchases, subscriptions or automatic AI retries. Synthetic replay is manual. No credentials are collected by the protocol.
