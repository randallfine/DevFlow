using DevFlow.Protocol;

namespace DevFlow.Dispatcher;

internal interface IDispatchTarget
{
    void Verify(TaskEnvelope task);
}

internal sealed class IsolatedWorktree(string directory) : IDispatchTarget
{
    public void Verify(TaskEnvelope task)
    {
        var root = Path.TrimEndingDirectorySeparator(Path.GetFullPath(directory));
        for (DirectoryInfo? part = new(root); part is not null; part = part.Parent)
            Contract.Require(part.Exists && part.LinkTarget is null, "target-path-unsafe");

        string Git(params string[] args) => GitTarget.Read(root,
            ["--no-optional-locks", "-c", "core.fsmonitor=false", "-c", "core.hooksPath=/dev/null", ..args]);

        Contract.Require(File.Exists(Path.Combine(root, ".git")) &&
            Git("rev-parse", "--show-toplevel") == root &&
            Git("rev-parse", "--abbrev-ref", "HEAD") == "HEAD", "target-not-detached-worktree");
        var common = Path.GetFullPath(Git("rev-parse", "--git-common-dir"), root);
        var actual = Git("rev-parse", "--absolute-git-dir");
        Contract.Require(Path.GetDirectoryName(actual) == Path.Combine(common, "worktrees"), "target-not-linked-worktree");
        GitTarget.Verify(task, root);

        var settings = Git("config", "--name-only", "--list").Split('\n', StringSplitOptions.RemoveEmptyEntries);
        Contract.Require(!settings.Any(key => key.StartsWith("filter.", StringComparison.OrdinalIgnoreCase)),
            "target-external-filter-unsupported");
        var entries = Git("ls-files", "--stage").Split('\n', StringSplitOptions.RemoveEmptyEntries);
        Contract.Require(!entries.Any(line => line.StartsWith("160000 ", StringComparison.Ordinal)),
            "target-submodule-unsupported");
        var flags = Git("ls-files", "-v").Split('\n', StringSplitOptions.RemoveEmptyEntries);
        Contract.Require(!flags.Any(line => char.IsLower(line[0]) || line[0] == 'S'), "target-hidden-index-entries");
        var changes = Git("status", "--porcelain=v1", "--untracked-files=all", "--ignored=matching", "--ignore-submodules=none");
        Contract.Require(changes.Length == 0, "target-not-clean");
    }
}
