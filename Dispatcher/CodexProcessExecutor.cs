using System.Text;
using System.Text.Json;
using DevFlow.Protocol;

namespace DevFlow.Dispatcher;

internal sealed class CodexProcessExecutor(string mockExecutable, string workspace) : IAgentExecutor
{
    public ExecutorCapability Capability => new("codex", "synthetic-review", "synthetic-only", false);

    // Only the fixture harness constructs this adapter. There is deliberately no live CLI registration.
    public async Task<ExecutionResult> ExecuteAsync(ApprovedReview? review, CancellationToken token)
    {
        Contract.Require(review is not null && review.Input == CodexAuthorization.SyntheticInput,
            "codex-review-not-authorized");
        var command = BuildMockCommand(mockExecutable, workspace, review!);
        try
        {
            var result = await BoundedProcess.RunAsync(command, token);
            return ToResult(ReadResult(result));
        }
        catch (ProcessFailure failure)
        {
            return ToResult(CodexMockEvidence.Failed(failure.Message, failure.Started ? 1 : 0));
        }
    }

    internal static ProcessCommand BuildMockCommand(string executable, string directory, ApprovedReview review)
    {
        Contract.Require(Path.IsPathFullyQualified(executable) && Path.IsPathFullyQualified(directory),
            "unsafe-mock-process-path");
        const string prompt = "Read only the following synthetic fixture. Do not use tools. " +
            "Return only JSON containing readyCount and pendingCount.\n";
        return new(executable, directory,
            ["--ask-for-approval", "never", "exec", "--sandbox", "read-only", "--skip-git-repo-check",
                "--ignore-user-config", "--ignore-rules", "--ephemeral", "--color", "never", "--json", "-"],
            new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["HOME"] = directory, ["CODEX_HOME"] = directory, ["TMPDIR"] = directory,
                ["PATH"] = "/usr/bin:/bin", ["LANG"] = "C"
            },
            Encoding.UTF8.GetBytes(prompt + review.Input));
    }

    private static ExecutionResult ToResult(CodexMockEvidence evidence) =>
        new(evidence.Outcome, 0, 0, 0, evidence);

    private static CodexMockEvidence ReadResult(ProcessResult result)
    {
        try
        {
            using var reader = new StreamReader(new MemoryStream(result.Output), new UTF8Encoding(false, true), detectEncodingFromByteOrderMarks: false);
            FixtureSummary? summary = null;
            TokenUsage? usage = null;
            var completed = false;
            var started = false;
            var thread = false;
            var quota = false;
            var failed = false;
            while (reader.ReadLine() is { } line)
            {
                using var document = JsonDocument.Parse(line, new JsonDocumentOptions { MaxDepth = 8 });
                ProtocolJson.CheckProperties(document.RootElement);
                var root = document.RootElement;
                Contract.Require(!completed && !failed, "unexpected-provider-event");
                switch (root.GetProperty("type").GetString())
                {
                    case "thread.started" when !thread && !started:
                        thread = true;
                        continue;
                    case "turn.started" when !started:
                        started = true;
                        continue;
                    case "item.completed" when started && summary is null:
                        var item = root.GetProperty("item");
                        Contract.Require(item.GetProperty("type").GetString() == "agent_message", "unsafe-provider-event");
                        summary = ProtocolJson.Read<FixtureSummary>(Encoding.UTF8.GetBytes(item.GetProperty("text").GetString() ?? ""));
                        Contract.Require(summary is { ReadyCount: 1, PendingCount: 1 }, "malformed-result");
                        continue;
                    case "turn.completed" when started:
                        completed = true;
                        if (root.TryGetProperty("usage", out var rawUsage))
                        {
                            usage = ProtocolJson.Read<TokenUsage>(Encoding.UTF8.GetBytes(rawUsage.GetRawText()));
                            Contract.Require(usage.InputTokens >= 0 && usage.OutputTokens >= 0 &&
                                usage.CachedInputTokens >= 0 && usage.CachedInputTokens <= usage.InputTokens, "malformed-result");
                        }
                        continue;
                    case "turn.failed":
                    case "error":
                        failed = true;
                        quota = root.TryGetProperty("error", out var error) && error.ValueKind == JsonValueKind.Object &&
                            error.TryGetProperty("code", out var code) && code.ValueKind == JsonValueKind.String &&
                            code.GetString() is "insufficient_quota" or "usage_limit_reached";
                        continue;
                    default:
                        throw new ProtocolException("unsafe-provider-event");
                }
            }

            if (quota)
                return CodexMockEvidence.Failed("quota", 1);
            if (result.ExitCode != 0 || failed)
                return CodexMockEvidence.Failed("nonzero-exit", 1);
            Contract.Require(summary is not null && completed, "malformed-result");
            return new(1, "codex-mock", "qa-ready", "completed", 1, 0,
                null, usage?.InputTokens, usage?.OutputTokens, null);
        }
        catch (Exception failure) when (failure is JsonException or InvalidOperationException or KeyNotFoundException
            or DecoderFallbackException or ProtocolException)
        {
            return CodexMockEvidence.Failed(result.ExitCode == 0 ?
                failure is ProtocolException { Message: "unsafe-provider-event" } ? "unsafe-provider-event" : "malformed-result"
                : "nonzero-exit", 1);
        }
    }

    private sealed record FixtureSummary(int ReadyCount, int PendingCount);
    private sealed record TokenUsage(
        [property: System.Text.Json.Serialization.JsonPropertyName("input_tokens")] int InputTokens,
        [property: System.Text.Json.Serialization.JsonPropertyName("cached_input_tokens")] int CachedInputTokens,
        [property: System.Text.Json.Serialization.JsonPropertyName("output_tokens")] int OutputTokens);
}

internal sealed record CodexMockEvidence(int Version, string Mode, string Outcome, string Reason,
    int MockInvocations, int RealInvocations, string? Model, int? InputTokens, int? OutputTokens, int? CostCents)
{
    public static CodexMockEvidence Failed(string reason, int calls) =>
        new(1, "codex-mock", "recovery-required", reason, calls, 0, null, null, null, null);

    public static CodexMockEvidence Read(byte[] bytes)
    {
        var item = ProtocolJson.Read<CodexMockEvidence>(bytes);
        Contract.Require(item is { Version: 1, Mode: "codex-mock", RealInvocations: 0, Model: null, CostCents: null } &&
            (item.Outcome == "qa-ready"
                ? item.Reason == "completed" && item.MockInvocations == 1 &&
                    ((item.InputTokens is >= 0 && item.OutputTokens is >= 0) ||
                     (item.InputTokens is null && item.OutputTokens is null))
                : item.Outcome == "recovery-required" && item.InputTokens is null && item.OutputTokens is null &&
                    (item.MockInvocations == 0 && item.Reason == "launch-failed" ||
                     item.MockInvocations == 1 && item.Reason is "quota" or "nonzero-exit" or "malformed-result" or
                         "unsafe-provider-event" or "output-limit" or "cancelled" or "termination-unverified" or
                         "process-io-failure" or "timed-out")), "evidence-not-public");
        return item;
    }
}
