using DevFlow.Protocol;

namespace DevFlow.Dispatcher;

internal sealed record ExecutorCapability(string Provider, string Role, string DataAccess, bool UsesAi);
internal sealed record ExecutionResult(string Outcome, int FakeCalls, int AiCalls, int AdditionalSpendCents);

internal interface IAgentExecutor
{
    ExecutorCapability Capability { get; }
    ExecutionResult Execute();
}

internal sealed class FakeExecutor : IAgentExecutor
{
    public ExecutorCapability Capability => new("fake", "synthetic", "synthetic-only", false);
    public ExecutionResult Execute() => new("qa-ready", 1, 0, 0);
}

internal static class ExecutionPolicy
{
    public static void Verify(DispatchSettings settings, ExecutorCapability capability)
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
        Contract.Require(capability == new ExecutorCapability("fake", "synthetic", "synthetic-only", false),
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
