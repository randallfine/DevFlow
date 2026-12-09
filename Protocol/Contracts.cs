using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.RegularExpressions;

namespace DevFlow.Protocol;

internal sealed record TaskEnvelope(
    int Version, string TaskId, int Revision, string Repository, string Commit, string Goal,
    string[] Scope, string[] Exclusions, string[] AcceptanceCriteria, string[] RequiredInputs,
    string[] Tests, string[] Evidence, string StopCondition, string[] AllowedEffects);

internal sealed record OwnerPolicy(
    int Version, string Mode, string TaskId, int Revision, string Repository, string Commit,
    string Digest, string ApprovalId, string[] AllowedEffects, string[] RevokedApprovalIds, string PublicKeyPem);

internal sealed record SignedApproval(string Claims, string Signature);

internal sealed record ApprovalClaims(
    int Version, string Mode, string Decision, string ApprovalId, string TaskId, int Revision,
    string Repository, string Commit, string Digest, string[] AllowedEffects, DateTimeOffset ExpiresAt);

internal sealed record InputReceipt(int Version, string TaskId, int Revision, string Digest, InputEntry[] Inputs);
internal sealed record InputEntry(string Alias, string Sha256);
internal sealed record VerifiedTask(TaskEnvelope Envelope, string Digest, string Mode, ApprovalClaims Approval, string PublicKeyPem)
{
    public string ExecutionKey => $"{Envelope.Repository}/{Envelope.TaskId}/{Envelope.Revision}/{Digest}";
}

internal sealed class ProtocolException(string reason) : Exception(reason);

internal static class ProtocolJson
{
    public const int MaxDocumentBytes = 64 * 1024;
    private static readonly JsonSerializerOptions Options = new(JsonSerializerDefaults.Web)
    {
        PropertyNameCaseInsensitive = false,
        UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow,
        RespectRequiredConstructorParameters = true,
        MaxDepth = 16
    };

    public static byte[] Write<T>(T value) => JsonSerializer.SerializeToUtf8Bytes(value, Options);

    public static T Read<T>(byte[] bytes)
    {
        if (bytes.Length == 0 || bytes.Length > MaxDocumentBytes)
            throw new ProtocolException("invalid-document-size");
        try
        {
            using var document = JsonDocument.Parse(bytes, new JsonDocumentOptions { MaxDepth = 16 });
            CheckProperties(document.RootElement);
            return document.RootElement.Deserialize<T>(Options) ?? throw new ProtocolException("invalid-document");
        }
        catch (JsonException)
        {
            throw new ProtocolException("invalid-document");
        }
    }

    internal static void CheckProperties(JsonElement element)
    {
        if (element.ValueKind == JsonValueKind.Object)
        {
            var seen = new HashSet<string>(StringComparer.Ordinal);
            foreach (var property in element.EnumerateObject())
            {
                if (!seen.Add(property.Name))
                    throw new ProtocolException("duplicate-property");
                CheckProperties(property.Value);
            }
        }
        else if (element.ValueKind == JsonValueKind.Array)
            foreach (var item in element.EnumerateArray())
                CheckProperties(item);
    }

    public static string Digest(byte[] bytes) => Convert.ToHexStringLower(SHA256.HashData(bytes));
}

internal static partial class Contract
{
    private static readonly string[] Effects = ["inspect-input", "prepare-qa-evidence", "simulate-work", "codex-read-review"];

    public static void Validate(TaskEnvelope task)
    {
        Require(task.Version == 1, "unknown-version");
        Require(ValidAlias(task.TaskId) && task.Revision > 0 && ValidRepository(task.Repository) &&
            Commit().IsMatch(task.Commit ?? ""), "invalid-task-identity");
        Require(Text(task.Goal) && TextList(task.Scope) && TextList(task.Exclusions) &&
            TextList(task.AcceptanceCriteria) && TextList(task.Tests) && TextList(task.Evidence) &&
            task.StopCondition == "independent-qa", "invalid-task-scope");
        Require(Unique(task.RequiredInputs, ValidAlias), "invalid-input-alias");
        Require(ValidEffects(task.AllowedEffects) &&
            (task.RequiredInputs.Length == 0 || task.AllowedEffects.Contains("inspect-input")), "effect-not-allowed");
    }

    public static bool ValidRepository(string? value) => value is { Length: <= 200 } && Repository().IsMatch(value) &&
        !value.EndsWith("/.", StringComparison.Ordinal) && !value.EndsWith("/..", StringComparison.Ordinal);
    public static bool ValidAlias(string? value) => Alias().IsMatch(value ?? "");
    public static bool ValidDigest(string? value) => Digest().IsMatch(value ?? "");
    public static bool ValidEffects(string[]? effects) => Unique(effects, effect => Effects.Contains(effect));
    public static bool SameSet(string[] first, string[] second) => first.ToHashSet(StringComparer.Ordinal).SetEquals(second);

    public static bool Unique(string[]? values, Func<string, bool> valid) =>
        values is { Length: <= 32 } && values.All(valid) && values.Distinct(StringComparer.Ordinal).Count() == values.Length;

    public static void Require(bool condition, string reason)
    {
        if (!condition)
            throw new ProtocolException(reason);
    }

    private static bool Text(string? value) => !string.IsNullOrWhiteSpace(value) && value.Length <= 2000;
    private static bool TextList(string[]? value) => value is { Length: > 0 } && Unique(value, Text);

    [GeneratedRegex(@"\A[a-z0-9][a-z0-9-]{0,63}\z", RegexOptions.CultureInvariant)]
    private static partial Regex Alias();

    [GeneratedRegex(@"\A[A-Za-z0-9_-]+/[A-Za-z0-9_.-]+\z", RegexOptions.CultureInvariant)]
    private static partial Regex Repository();

    [GeneratedRegex(@"\A[0-9a-f]{40}\z", RegexOptions.CultureInvariant)]
    private static partial Regex Commit();

    [GeneratedRegex(@"\A[0-9a-f]{64}\z", RegexOptions.CultureInvariant)]
    private static partial Regex Digest();
}
