using System.Security.Cryptography;

namespace DevFlow.Protocol;

internal sealed class SyntheticFixture : IDisposable
{
    public const string TaskId = "demo-task";
    public const string Commit = "1111111111111111111111111111111111111111";
    public static readonly DateTimeOffset Now = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private const string Alias = "sample-input";
    private static readonly byte[] Input = "synthetic input only\n"u8.ToArray();
    private readonly ECDsa signer = ECDsa.Create(ECCurve.NamedCurves.nistP256);

    public SyntheticFixture()
    {
        if (OperatingSystem.IsWindows())
            throw new PlatformNotSupportedException();
        var path = Directory.CreateTempSubdirectory("devflow-simulation-").FullName;
        Root = OperatingSystem.IsMacOS() && (path.StartsWith("/var/", StringComparison.Ordinal) ||
            path.StartsWith("/tmp/", StringComparison.Ordinal)) ? "/private" + path : path;
        Task = new(1, TaskId, 1, "example/devflow-fixture", Commit,
            "Validate a synthetic task", ["Run a fake work step"], ["No real execution"], ["Fake work runs once"],
            [Alias], ["Check replay"], ["Synthetic evidence only"], "independent-qa",
            ["inspect-input", "simulate-work", "prepare-qa-evidence"]);
        EnvelopeBytes = ProtocolJson.Write(Task);
        PublishApproval();
    }

    public string Root { get; }
    public TaskEnvelope Task { get; private set; }
    public byte[] EnvelopeBytes { get; private set; }
    public OwnerFiles Files => new(Root);
    public OwnerPolicy Policy => new(1, "simulation", Task.TaskId, Task.Revision, Task.Repository, Task.Commit,
        ProtocolJson.Digest(EnvelopeBytes), "synthetic-approval", Task.AllowedEffects, [], signer.ExportSubjectPublicKeyInfoPem());
    public ApprovalClaims Claims => new(1, "simulation", "approved", Policy.ApprovalId, Task.TaskId, Task.Revision,
        Task.Repository, Task.Commit, Policy.Digest, Task.AllowedEffects, Now.AddDays(1));

    public void SetTask(TaskEnvelope task)
    {
        Task = task;
        EnvelopeBytes = ProtocolJson.Write(task);
    }

    public void PublishApproval()
    {
        Write("policy.json", Policy);
        Sign(Claims);
    }

    public void Sign(ApprovalClaims claims) => SignAdditional("approval.json", claims);

    internal void SignAdditional<T>(string name, T claims)
    {
        var bytes = ProtocolJson.Write(claims);
        Write(name, new SignedApproval(Convert.ToBase64String(bytes),
            Convert.ToBase64String(signer.SignData(bytes, HashAlgorithmName.SHA256, DSASignatureFormat.Rfc3279DerSequence))));
    }

    public void SupplyInput()
    {
        if (OperatingSystem.IsWindows())
            throw new PlatformNotSupportedException();
        Directory.CreateDirectory(Path.Combine(Root, "inputs"), UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        WriteBytes("inputs/" + Alias, Input);
        Write("receipt.json", new InputReceipt(1, Task.TaskId, Task.Revision, Policy.Digest,
            [new(Alias, ProtocolJson.Digest(Input))]));
    }

    public void Write<T>(string name, T value) => WriteBytes(name, ProtocolJson.Write(value));

    public void WriteBytes(string name, byte[] bytes)
    {
        if (OperatingSystem.IsWindows())
            throw new PlatformNotSupportedException();
        using var file = new FileStream(Path.Combine(Root, name), new FileStreamOptions
        {
            Mode = FileMode.Create, Access = FileAccess.Write,
            UnixCreateMode = UnixFileMode.UserRead | UnixFileMode.UserWrite
        });
        file.Write(bytes);
    }

    public void Dispose()
    {
        signer.Dispose();
        Directory.Delete(Root, recursive: true);
    }
}
