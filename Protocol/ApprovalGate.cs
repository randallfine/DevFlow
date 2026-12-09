using System.Security.Cryptography;

namespace DevFlow.Protocol;

internal static class ApprovalGate
{
    public static VerifiedTask Verify(byte[] bytes, OwnerFiles local, DateTimeOffset now, string? ownerKeySha256 = null)
    {
        var task = ProtocolJson.Read<TaskEnvelope>(bytes);
        Contract.Validate(task);
        var digest = ProtocolJson.Digest(bytes);
        var policy = ProtocolJson.Read<OwnerPolicy>(local.Read("policy.json"));
        Contract.Require(policy.Version == 1 && policy.Mode is "owner" or "simulation" &&
            Contract.ValidAlias(policy.ApprovalId) && Contract.ValidDigest(policy.Digest) &&
            Contract.ValidEffects(policy.AllowedEffects) && Contract.Unique(policy.RevokedApprovalIds, Contract.ValidAlias) &&
            !string.IsNullOrWhiteSpace(policy.PublicKeyPem), "invalid-owner-policy");
        if (ownerKeySha256 is not null)
            Contract.Require(ProtocolJson.Digest(System.Text.Encoding.UTF8.GetBytes(policy.PublicKeyPem)) == ownerKeySha256,
                "owner-key-pin-mismatch");
        Contract.Require(policy.TaskId == task.TaskId && policy.Revision == task.Revision &&
            policy.Repository == task.Repository && policy.Commit == task.Commit && policy.Digest == digest,
            "inactive-or-edited-task");
        Contract.Require(!policy.RevokedApprovalIds.Contains(policy.ApprovalId), "approval-revoked");
        Contract.Require(task.AllowedEffects.All(policy.AllowedEffects.Contains), "effect-not-allowed");

        var signed = ProtocolJson.Read<SignedApproval>(local.Read("approval.json"));
        var claims = ReadSigned<ApprovalClaims>(signed, policy.PublicKeyPem);
        Contract.Require(claims.Version == 1 && claims.Decision == "approved" && claims.Mode == policy.Mode &&
            claims.ApprovalId == policy.ApprovalId && claims.TaskId == task.TaskId && claims.Revision == task.Revision &&
            claims.Repository == task.Repository && claims.Commit == task.Commit && claims.Digest == digest &&
            Contract.ValidEffects(claims.AllowedEffects) && Contract.SameSet(claims.AllowedEffects, task.AllowedEffects) &&
            claims.ExpiresAt > now, "approval-not-current");
        return new(task, digest, policy.Mode, claims, policy.PublicKeyPem);
    }

    public static string? VerifyInputs(VerifiedTask verified, OwnerFiles local)
    {
        if (verified.Envelope.RequiredInputs.Length == 0)
            return null;

        try
        {
            var receiptBytes = local.Read("receipt.json");
            var receipt = ProtocolJson.Read<InputReceipt>(receiptBytes);
            var task = verified.Envelope;
            Contract.Require(receipt.Version == 1 && receipt.TaskId == task.TaskId &&
                receipt.Revision == task.Revision && receipt.Digest == verified.Digest &&
                receipt.Inputs is { Length: <= 32 } &&
                receipt.Inputs.All(i => i is not null && Contract.ValidAlias(i.Alias) && Contract.ValidDigest(i.Sha256)),
                "receipt-mismatched");
            var aliases = receipt.Inputs.Select(i => i.Alias).ToArray();
            Contract.Require(Contract.Unique(aliases, Contract.ValidAlias) &&
                Contract.SameSet(aliases, task.RequiredInputs), "receipt-mismatched");
            foreach (var entry in receipt.Inputs)
                Contract.Require(local.InputDigest(entry.Alias) == entry.Sha256, "input-digest-mismatch");
            return ProtocolJson.Digest(receiptBytes);
        }
        catch (Exception error) when (error is IOException or UnauthorizedAccessException)
        {
            throw new ProtocolException("input-or-receipt-unavailable");
        }
    }

    internal static T ReadSigned<T>(SignedApproval approval, string publicKey)
    {
        try
        {
            var claims = Convert.FromBase64String(approval.Claims);
            var signature = Convert.FromBase64String(approval.Signature);
            using var key = ECDsa.Create();
            var pem = publicKey.AsSpan().Trim();
            Contract.Require(PemEncoding.TryFind(pem, out var fields) && pem[fields.Location].Length == pem.Length &&
                pem[fields.Label].SequenceEqual("PUBLIC KEY"), "invalid-owner-key");
            key.ImportFromPem(pem);
            Contract.Require(key.ExportParameters(false).Curve.Oid.Value == ECCurve.NamedCurves.nistP256.Oid.Value &&
                key.VerifyData(claims, signature, HashAlgorithmName.SHA256, DSASignatureFormat.Rfc3279DerSequence), "invalid-owner-signature");
            return ProtocolJson.Read<T>(claims);
        }
        catch (Exception error) when (error is FormatException or ArgumentException or CryptographicException)
        {
            throw new ProtocolException("invalid-owner-signature");
        }
    }
}
