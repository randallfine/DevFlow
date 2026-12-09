# DevFlow

DevFlow is a .NET 10 console app for preparing development tasks and validating a human-approved handoff. The protocol validates local inputs and the approved revision. The demo uses a synthetic in-memory runner.

## Commands

```sh
dotnet build
dotnet test --no-build
dotnet run --no-build -- init
dotnet run --no-build -- task "Synthetic task"
dotnet run --no-build -- protocol demo
```

- `init` creates `AGENTS.md` if missing and ensures `docs/ai/_templates/` exists.
- `task` creates a dated folder with five task templates under `docs/ai/`.
- `protocol validate <envelope.json> <local-owner-directory>` validates an exact approved task and local input receipt. Run owner-mode validation from the target GitHub checkout. The command exits at validation.
- `protocol evidence <report.json>` validates the public synthetic report against its fixed allowlist.

See the [Phase 1 protocol](docs/protocol.md) for the contract, exact-issue retrieval, protected approval and receipt procedure, and the synthetic QA walkthrough.

The [manual dispatcher](docs/dispatcher.md) adds exact live retrieval, a no-write dry run, SQLite-backed claims, and a fake-only run-once command. See the dispatcher guide for protected setup and recovery before using it.

The [Codex readiness and mock adapter guide](docs/codex-readiness.md) explains the separate review authorization, subprocess tests, and blocked live admission.
