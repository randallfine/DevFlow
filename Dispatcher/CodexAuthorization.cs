using DevFlow.Protocol;

namespace DevFlow.Dispatcher;

internal sealed record CodexClaims(
    int Version, string Mode, string Decision, string ApprovalId, string TaskId, int Revision,
    string Repository, string Commit, string Digest, string Provider, string Role, string DataAccess,
    string[] AllowedEffects, string InputSha256, int MaximumInvocations, int TimeoutSeconds,
    int AdditionalSpendCents, DateTimeOffset ExpiresAt);

internal sealed record ApprovedReview(string AuthorizationDigest, string Input, TimeSpan Timeout, DateTimeOffset ExpiresAt);

internal static class CodexAuthorization
{
    internal const string InputAlias = "synthetic-review";
    internal const string SyntheticInput = "Demo item A: ready. Demo item B: pending.\n";
    internal static readonly string[] Effects = ["inspect-input", "codex-read-review", "prepare-qa-evidence"];

    public static ApprovedReview Verify(VerifiedTask verified, OwnerFiles local, DateTimeOffset now)
    {
        var bytes = local.Read("codex-approval.json");
        var claims = ApprovalGate.ReadSigned<CodexClaims>(ProtocolJson.Read<SignedApproval>(bytes), verified.PublicKeyPem);
        var task = verified.Envelope;
        Contract.Require(claims is { Version: 1, Decision: "approved", Provider: "codex",
                Role: "synthetic-review", DataAccess: "synthetic-only", MaximumInvocations: 1,
                TimeoutSeconds: >= 1 and <= 60, AdditionalSpendCents: 0 } &&
            claims.Mode == verified.Mode && claims.ApprovalId == verified.Approval.ApprovalId &&
            claims.TaskId == task.TaskId && claims.Revision == task.Revision && claims.Repository == task.Repository &&
            claims.Commit == task.Commit && claims.Digest == verified.Digest &&
            claims.ExpiresAt > now && claims.ExpiresAt <= verified.Approval.ExpiresAt &&
            Contract.ValidEffects(claims.AllowedEffects) && Contract.SameSet(claims.AllowedEffects, Effects) &&
            Contract.SameSet(task.AllowedEffects, Effects) && task.RequiredInputs is [InputAlias],
            "codex-authorization-mismatch");

        var input = local.ReadInput(InputAlias);
        Contract.Require(input.AsSpan().SequenceEqual(System.Text.Encoding.UTF8.GetBytes(SyntheticInput)) &&
            ProtocolJson.Digest(input) == claims.InputSha256, "codex-input-not-approved-synthetic-fixture");

        var receipt = ProtocolJson.Read<InputReceipt>(local.Read("receipt.json"));
        Contract.Require(receipt.Version == 1 && receipt.TaskId == task.TaskId && receipt.Revision == task.Revision &&
            receipt.Digest == verified.Digest && receipt.Inputs is [{ Alias: InputAlias } entry] &&
            entry.Sha256 == claims.InputSha256, "receipt-mismatched");
        return new(ProtocolJson.Digest(bytes), SyntheticInput, TimeSpan.FromSeconds(claims.TimeoutSeconds), claims.ExpiresAt);
    }
}

internal sealed record CodexReadinessEvidence(int Version, string Mode, string Status, string[] Blockers,
    int MockInvocations, int RealInvocations, string? Model, int? InputTokens, int? OutputTokens, int? CostCents);

internal static class CodexReadiness
{
    // There is no installed authority for included-only admission and credential/transport isolation.
    // A local flag, signed task, login status, or balance observation cannot supply either guarantee.
    public static CodexReadinessEvidence Inspect() => new(1, "codex-readiness", "blocked",
        ["included-only-spend-unverified", "provider-isolation-unverified"], 0, 0, null, null, null, null);
}
