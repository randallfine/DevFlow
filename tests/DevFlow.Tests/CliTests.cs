using System.Diagnostics;
using DevFlow.Protocol;

namespace DevFlow.Tests;

public sealed class CliTests
{
    [Fact]
    public async Task InitAndTaskPreserveExistingFilesAndCreateTaskTemplates()
    {
        var root = Directory.CreateTempSubdirectory("devflow-cli-test-");
        try
        {
            var agents = Path.Combine(root.FullName, "AGENTS.md");
            await File.WriteAllTextAsync(agents, "synthetic existing instructions");
            Assert.Equal(0, (await Run(root.FullName, "init")).Exit);
            Assert.Equal("synthetic existing instructions", await File.ReadAllTextAsync(agents));
            Assert.True(Directory.Exists(Path.Combine(root.FullName, "docs", "ai", "_templates")));
            Assert.Equal(0, (await Run(root.FullName, "task", "Synthetic task")).Exit);
            var taskDir = Assert.Single(Directory.GetDirectories(Path.Combine(root.FullName, "docs", "ai"), "*-synthetic-task"));
            Assert.Equal(5, Directory.GetFiles(taskDir).Length);
            var goal = Path.Combine(taskDir, "01-goal.md");
            Assert.Contains("Synthetic task", await File.ReadAllTextAsync(goal));
            await File.WriteAllTextAsync(goal, "synthetic edited goal");
            Assert.Contains("already exists", (await Run(root.FullName, "task", "Synthetic task")).Error);
            Assert.Equal("synthetic edited goal", await File.ReadAllTextAsync(goal));
        }
        finally { root.Delete(recursive: true); }
    }

    [Fact]
    public async Task DemoRunsThroughActualCliAndRepeatsDeterministically()
    {
        var first = await Run(AppContext.BaseDirectory, "protocol", "demo");
        var repeat = await Run(AppContext.BaseDirectory, "protocol", "demo");
        Assert.Equal(0, first.Exit);
        Assert.Empty(first.Error);
        Assert.Equal(first, repeat);
        Assert.Contains("receipt supplied: claimed -> running -> qa-ready", first.Output);
        Assert.Contains("repeat retrieval: duplicate", first.Output);
    }

    [Fact]
    public async Task ValidationDoesNotRevealPrivateArguments()
    {
        using var fixture = new SyntheticFixture();
        var envelope = Path.Combine(fixture.Root, "envelope.json");
        fixture.WriteBytes("envelope.json", fixture.EnvelopeBytes);
        fixture.Sign(fixture.Claims with { Decision = "draft", ExpiresAt = DateTimeOffset.MaxValue });
        var result = await Run(AppContext.BaseDirectory, "protocol", "validate", envelope, fixture.Root);
        Assert.Equal(1, result.Exit);
        Assert.Equal("blocked: approval-not-current", result.Output.Trim());
        Assert.Empty(result.Error);
    }

    [Fact]
    public async Task ValidationRequiresReceiptAndLabelsSyntheticApproval()
    {
        using var fixture = new SyntheticFixture();
        var envelope = Path.Combine(fixture.Root, "envelope.json");
        fixture.WriteBytes("envelope.json", fixture.EnvelopeBytes);
        fixture.Sign(fixture.Claims with { ExpiresAt = DateTimeOffset.MaxValue });
        var missing = await Run(AppContext.BaseDirectory, "protocol", "validate", envelope, fixture.Root);
        Assert.Equal(1, missing.Exit);
        Assert.Equal("blocked: input-or-receipt-unavailable", missing.Output.Trim());
        fixture.SupplyInput();
        var verified = await Run(AppContext.BaseDirectory, "protocol", "validate", envelope, fixture.Root);
        Assert.Equal(0, verified.Exit);
        Assert.Equal("validated: simulation; no execution", verified.Output.Trim());
    }

    private static async Task<(int Exit, string Output, string Error)> Run(string folder, params string[] args)
    {
        var info = new ProcessStartInfo(Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") ?? "dotnet")
        {
            WorkingDirectory = folder, RedirectStandardOutput = true, RedirectStandardError = true
        };
        info.ArgumentList.Add(typeof(ProtocolCli).Assembly.Location);
        foreach (var arg in args)
            info.ArgumentList.Add(arg);
        using var process = Process.Start(info)!;
        var output = process.StandardOutput.ReadToEndAsync();
        var error = process.StandardError.ReadToEndAsync();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        try { await process.WaitForExitAsync(timeout.Token); }
        catch (OperationCanceledException)
        {
            if (!process.HasExited)
                process.Kill(entireProcessTree: true);
            throw;
        }
        return (process.ExitCode, await output, await error);
    }
}
