using DevFlow.Protocol;

namespace DevFlow.Dispatcher;

internal sealed record ExecutorCapability(string Provider, string Role, string DataAccess, bool UsesAi);
internal sealed record ExecutionResult(string Outcome, int FakeCalls, int AiCalls, int AdditionalSpendCents, CodexMockEvidence? Mock = null);

internal interface IAgentExecutor
{
    ExecutorCapability Capability { get; }
    Task<ExecutionResult> ExecuteAsync(ApprovedReview? review, CancellationToken token);
}

internal sealed class FakeExecutor : IAgentExecutor
{
    public ExecutorCapability Capability => new("fake", "synthetic", "synthetic-only", false);
    public ExecutionResult Execute() => new("qa-ready", 1, 0, 0);

    public Task<ExecutionResult> ExecuteAsync(ApprovedReview? review, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        return Task.FromResult(Execute());
    }
}

internal static class ExecutionPolicy
{
    public static void Verify(DispatchSettings settings, ExecutorCapability capability, bool simulation = false)
    {
        Contract.Require(settings.AdditionalSpendCents == 0 && settings.Allowance is "unknown" or "exhausted" or "included",
            "dispatch-spend-or-allowance-invalid");
        Contract.Require(settings.Provider == capability.Provider && settings.Role == capability.Role &&
            settings.DataAccess == capability.DataAccess, "executor-not-authorized");
        if (capability.UsesAi)
        {
            Contract.Require(settings.Allowance == "included", "ai-allowance-unavailable");
            throw new ProtocolException("real-executor-disabled");
        }
        Contract.Require(capability == new ExecutorCapability("fake", "synthetic", "synthetic-only", false) ||
            simulation && capability == new ExecutorCapability("codex", "synthetic-review", "synthetic-only", false),
            "executor-not-authorized");
    }
}

internal sealed record DispatchEvidence(int Version, string Mode, string Outcome, int FakeCalls, int AiCalls, int AdditionalSpendCents)
{
    public static byte[] FromResult(ExecutionResult result)
    {
        var bytes = ProtocolJson.Write(new DispatchEvidence(1, "synthetic", result.Outcome,
            result.FakeCalls, result.AiCalls, result.AdditionalSpendCents));
        Validate(bytes);
        return bytes;
    }

    public static DispatchEvidence Validate(byte[] bytes)
    {
        var evidence = ProtocolJson.Read<DispatchEvidence>(bytes);
        Contract.Require(evidence is { Version: 1, Mode: "synthetic", Outcome: "qa-ready",
            FakeCalls: 1, AiCalls: 0, AdditionalSpendCents: 0 }, "evidence-not-public");
        return evidence;
    }
}

internal static class OutboxEvidence
{
    public static byte[] FromResult(ExecutionResult result) => result.Mock is { } mock
        ? Normalize(ProtocolJson.Write(mock), result.Outcome)
        : DispatchEvidence.FromResult(result);

    public static byte[] Normalize(byte[] bytes, string? outcome = null)
    {
        Contract.Require(bytes.Length is > 0 and <= ProtocolJson.MaxDocumentBytes, "evidence-not-public");
        try
        {
            using var document = System.Text.Json.JsonDocument.Parse(bytes);
            if (document.RootElement.GetProperty("mode").GetString() == "codex-mock")
            {
                var mock = CodexMockEvidence.Read(bytes);
                Contract.Require(outcome is null || outcome == mock.Outcome, "evidence-not-public");
                return ProtocolJson.Write(mock);
            }

            Contract.Require(outcome is null or "qa-ready", "evidence-not-public");
            return ProtocolJson.Write(DispatchEvidence.Validate(bytes));
        }
        catch (Exception failure) when (failure is System.Text.Json.JsonException or InvalidOperationException or KeyNotFoundException)
        {
            throw new ProtocolException("evidence-not-public");
        }
    }

    public static byte[] NormalizeRecoveryDiagnostic(byte[] bytes)
    {
        Contract.Require(bytes.Length is > 0 and <= ProtocolJson.MaxDocumentBytes, "evidence-not-public");
        try
        {
            using var document = System.Text.Json.JsonDocument.Parse(bytes);
            Contract.Require(document.RootElement.GetProperty("mode").GetString() == "codex-mock", "evidence-not-public");
            var mock = CodexMockEvidence.Read(bytes);
            Contract.Require(mock.Outcome == "recovery-required", "evidence-not-public");
            return ProtocolJson.Write(mock);
        }
        catch (Exception failure) when (failure is System.Text.Json.JsonException or InvalidOperationException or KeyNotFoundException)
        {
            throw new ProtocolException("evidence-not-public");
        }
    }
}
