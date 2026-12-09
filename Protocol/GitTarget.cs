using System.ComponentModel;
using System.Diagnostics;

namespace DevFlow.Protocol;

internal static class GitTarget
{
    public static void Verify(TaskEnvelope task, string directory)
    {
        var origin = Read(directory, "config", "--local", "--get-all", "remote.origin.url");
        var commit = Read(directory, "rev-parse", "--verify", "HEAD");
        Contract.Require(string.Equals(Repository(origin), task.Repository, StringComparison.OrdinalIgnoreCase) &&
            commit == task.Commit, "checkout-target-mismatch");
    }

    private static string? Repository(string origin)
    {
        if (origin.Contains('\n') || origin.Contains('\r'))
            return null;
        foreach (var prefix in new[] { "https://github.com/", "git@github.com:", "ssh://git@github.com/" })
        {
            if (!origin.StartsWith(prefix, StringComparison.OrdinalIgnoreCase))
                continue;
            var path = origin[prefix.Length..];
            return path.EndsWith(".git", StringComparison.OrdinalIgnoreCase) ? path[..^4] : path;
        }

        return null;
    }

    internal static string Read(string directory, params string[] args)
    {
        try
        {
            var start = new ProcessStartInfo("git")
            {
                WorkingDirectory = directory, RedirectStandardOutput = true, RedirectStandardError = true
            };
            // Do not let inherited repository-location environment variables redirect the local check.
            foreach (var key in new[] { "GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR", "GIT_CONFIG_PARAMETERS", "GIT_CONFIG_COUNT",
                "GIT_INDEX_FILE", "GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_NAMESPACE",
                "GIT_CONFIG", "GIT_CONFIG_GLOBAL", "GIT_CONFIG_SYSTEM" })
                start.Environment.Remove(key);
            start.Environment["GIT_OPTIONAL_LOCKS"] = "0";
            start.Environment["GIT_CONFIG_NOSYSTEM"] = "1";
            start.Environment["GIT_CONFIG_GLOBAL"] = "/dev/null";
            foreach (var arg in args)
                start.ArgumentList.Add(arg);
            using var git = Process.Start(start) ?? throw new ProtocolException("checkout-unavailable");
            var output = git.StandardOutput.ReadToEndAsync();
            var error = git.StandardError.ReadToEndAsync();
            if (!git.WaitForExit(4000))
            {
                git.Kill(entireProcessTree: true);
                throw new ProtocolException("checkout-unavailable");
            }

            error.GetAwaiter().GetResult();
            Contract.Require(git.ExitCode == 0, "checkout-unavailable");
            return output.GetAwaiter().GetResult().Trim();
        }
        catch (Win32Exception)
        {
            throw new ProtocolException("checkout-unavailable");
        }
    }
}
