# DevFlow

DevFlow is a .NET 10 console app for managing AI-driven development workflow tasks.

## Commands

- `devflow init` - creates `AGENTS.md` and `/docs/ai/_templates/`
- `devflow task "<title>"` - creates a dated AI task folder with standard template files

## Getting started

Use the local .NET SDK in the repository:

```bash
export PATH="$PWD/../.dotnet:$PATH"
dotnet run -- init
```
