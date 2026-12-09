using DevFlow.Protocol;

namespace DevFlow.Tests;

public sealed class GitTargetTests
{
    [Fact]
    public void LocalGitTargetRejectsWrongCommitAndAmbiguousOrWrongOrigin()
    {
        using var fixture = new SyntheticFixture();
        var folder = fixture.Root;
        GitTarget.Read(folder, "init", "--quiet");
        GitTarget.Read(folder, "-c", "user.name=Synthetic", "-c", "user.email=fixture@example.invalid",
            "commit", "--allow-empty", "--quiet", "-m", "Synthetic baseline");
        var commit = GitTarget.Read(folder, "rev-parse", "HEAD");
        GitTarget.Read(folder, "remote", "add", "origin", "https://github.com/example/devflow-fixture.git");
        var expected = fixture.Task with { Commit = commit };
        GitTarget.Verify(expected, folder);

        Assert.Equal("checkout-target-mismatch", Assert.Throws<ProtocolException>(() =>
            GitTarget.Verify(expected with { Commit = new string('f', 40) }, folder)).Message);
        Assert.Equal("checkout-target-mismatch", Assert.Throws<ProtocolException>(() =>
            GitTarget.Verify(expected with { Repository = "example/wrong" }, folder)).Message);
        GitTarget.Read(folder, "config", "--add", "remote.origin.url", "git@github.com:example/other.git");
        Assert.Equal("checkout-target-mismatch", Assert.Throws<ProtocolException>(() =>
            GitTarget.Verify(expected, folder)).Message);
    }
}
