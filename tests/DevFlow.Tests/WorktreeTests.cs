using DevFlow.Dispatcher;
using DevFlow.Protocol;

namespace DevFlow.Tests;

public sealed class WorktreeTests
{
    [Fact]
    public void RejectsDirtyIgnoredSubmoduleAndHiddenIndexEntries()
    {
        using var fixture = new SyntheticFixture();
        var root = Directory.CreateDirectory(Path.Combine(fixture.Root, "repository")).FullName;
        var target = Path.Combine(fixture.Root, "target");
        GitTarget.Read(root, "init", "--quiet");
        File.WriteAllText(Path.Combine(root, "tracked"), "synthetic");
        File.WriteAllText(Path.Combine(root, ".gitignore"), "ignored\n");
        GitTarget.Read(root, "add", "--", "tracked", ".gitignore");
        Commit(root);
        GitTarget.Read(root, "remote", "add", "origin", "https://github.com/example/devflow-fixture.git");
        var task = fixture.Task with { Commit = GitTarget.Read(root, "rev-parse", "HEAD") };
        GitTarget.Read(root, "worktree", "add", "--detach", target, task.Commit);
        var worktree = new IsolatedWorktree(target);
        worktree.Verify(task);
        Reject("target-not-detached-worktree", () => new IsolatedWorktree(root).Verify(task));
        GitTarget.Read(root, "config", "filter.fixture.clean", "synthetic-command");
        Reject("target-external-filter-unsupported", () => worktree.Verify(task));
        GitTarget.Read(root, "config", "--unset", "filter.fixture.clean");

        foreach (var name in new[] { "untracked", "ignored", "tracked" })
        {
            File.WriteAllText(Path.Combine(target, name), "dirty");
            Reject("target-not-clean", () => worktree.Verify(task));
            if (name == "tracked")
                File.WriteAllText(Path.Combine(target, name), "synthetic");
            else
                File.Delete(Path.Combine(target, name));
        }

        GitTarget.Read(target, "update-index", "--assume-unchanged", "tracked");
        Reject("target-hidden-index-entries", () => worktree.Verify(task));
        GitTarget.Read(target, "update-index", "--no-assume-unchanged", "tracked");
        GitTarget.Read(target, "update-index", "--add", "--cacheinfo", "160000", task.Commit, "fixture-submodule");
        Reject("target-submodule-unsupported", () => worktree.Verify(task));
    }

    private static void Commit(string root) => GitTarget.Read(root, "-c", "user.name=Synthetic",
        "-c", "user.email=fixture@example.invalid", "commit", "--quiet", "-m", "Synthetic worktree fixture");

    private static void Reject(string reason, Action action) =>
        Assert.Equal(reason, Assert.Throws<ProtocolException>(action).Message);
}
