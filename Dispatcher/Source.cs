using System.ComponentModel;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using DevFlow.Protocol;

namespace DevFlow.Dispatcher;

internal sealed record IssueSource(string Repository, int Issue, long Comment, DateTimeOffset UpdatedAt, int Revision)
{
    public void Validate() => Contract.Require(Contract.ValidRepository(Repository) && Issue > 0 && Comment > 0 &&
        Revision > 0 && UpdatedAt != default, "invalid-issue-pin");
}

internal sealed record DispatchSettings(int Version, IssueSource Source, string OwnerKeySha256,
    string Provider, string Role, string DataAccess, string Allowance, int AdditionalSpendCents)
{
    public static DispatchSettings Read(OwnerFiles files)
    {
        var config = ProtocolJson.Read<DispatchSettings>(files.Read("dispatch.json"));
        Contract.Require(config.Version == 1 && config.Source is not null && Contract.ValidDigest(config.OwnerKeySha256),
            "invalid-dispatch-settings");
        config.Source!.Validate();
        return config;
    }
}

internal interface IEnvelopeSource
{
    byte[] Read(IssueSource source);
}

internal sealed class GitHubIssueSource : IEnvelopeSource
{
    public byte[] Read(IssueSource source)
    {
        source.Validate();
        var bytes = ReadGitHub(source);
        return ParseMetadata(bytes, source);
    }

    internal static byte[] ParseMetadata(byte[] response, IssueSource source)
    {
        try
        {
            using var document = JsonDocument.Parse(response, new JsonDocumentOptions { MaxDepth = 16 });
            var root = document.RootElement;
            var issue = $"https://api.github.com/repos/{source.Repository}/issues/{source.Issue}";
            foreach (var key in new[] { "id", "issue_url", "updated_at", "body" })
                Contract.Require(root.EnumerateObject().Count(property => property.NameEquals(key)) == 1,
                    "issue-pin-mismatch");
            Contract.Require(root.GetProperty("id").GetInt64() == source.Comment &&
                string.Equals(root.GetProperty("issue_url").GetString(), issue, StringComparison.OrdinalIgnoreCase) &&
                root.GetProperty("updated_at").GetDateTimeOffset() == source.UpdatedAt, "issue-pin-mismatch");

            var bytes = Encoding.UTF8.GetBytes(root.GetProperty("body").GetString() ?? "");
            var task = ProtocolJson.Read<TaskEnvelope>(bytes);
            Contract.Validate(task);
            Contract.Require(task.Revision == source.Revision, "issue-revision-mismatch");
            return bytes;
        }
        catch (Exception failure) when (failure is JsonException or InvalidOperationException or FormatException)
        {
            throw new ProtocolException("issue-response-invalid");
        }
    }

    private static byte[] ReadGitHub(IssueSource source)
    {
        try
        {
            var info = new ProcessStartInfo("gh")
            {
                RedirectStandardOutput = true, RedirectStandardError = true, RedirectStandardInput = true
            };
            info.Environment["GH_PROMPT_DISABLED"] = "1";
            info.Environment.Remove("GH_DEBUG");
            info.Environment.Remove("GH_FORCE_TTY");
            foreach (var arg in new[] { "api", "--hostname", "github.com", "--method", "GET",
                $"repos/{source.Repository}/issues/comments/{source.Comment}" })
                info.ArgumentList.Add(arg);

            using var process = Process.Start(info) ?? throw new ProtocolException("issue-retrieval-unavailable");
            process.StandardInput.Close();
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
            try
            {
                var error = process.StandardError.BaseStream.CopyToAsync(Stream.Null, timeout.Token);
                var output = ReadResponse(process.StandardOutput.BaseStream, timeout.Token);
                Task.WhenAll(output, error, process.WaitForExitAsync(timeout.Token)).GetAwaiter().GetResult();
                Contract.Require(process.ExitCode == 0, "issue-retrieval-unavailable");
                return output.GetAwaiter().GetResult();
            }
            catch (Exception failure) when (failure is OperationCanceledException or IOException or ProtocolException)
            {
                if (!process.HasExited)
                    process.Kill(entireProcessTree: true);
                throw new ProtocolException("issue-retrieval-unavailable");
            }
        }
        catch (Win32Exception)
        {
            throw new ProtocolException("issue-retrieval-unavailable");
        }
    }

    private static async Task<byte[]> ReadResponse(Stream input, CancellationToken cancellationToken)
    {
        const int limit = 512 * 1024;
        using var output = new MemoryStream();
        var buffer = new byte[8192];
        while (true)
        {
            var count = await input.ReadAsync(buffer, cancellationToken);
            if (count == 0)
                return output.ToArray();
            Contract.Require(output.Length + count <= limit, "issue-response-too-large");
            output.Write(buffer, 0, count);
        }
    }
}
