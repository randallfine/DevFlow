using System.Security.Cryptography;

namespace DevFlow.Protocol;

internal sealed class OwnerFiles
{
    private const UnixFileMode Shared = UnixFileMode.GroupRead | UnixFileMode.GroupWrite | UnixFileMode.GroupExecute |
        UnixFileMode.OtherRead | UnixFileMode.OtherWrite | UnixFileMode.OtherExecute;
    private readonly string root;

    public OwnerFiles(string directory)
    {
        if (!OperatingSystem.IsMacOS() && !OperatingSystem.IsLinux())
            throw new ProtocolException("owner-storage-platform-unsupported");

        Contract.Require(Path.IsPathFullyQualified(directory), "owner-storage-must-be-absolute");
        root = Path.GetFullPath(directory);
        for (DirectoryInfo? ancestor = new(root); ancestor is not null; ancestor = ancestor.Parent)
        {
            Contract.Require(ancestor.Exists && ancestor.LinkTarget is null, "unsafe-owner-storage-path");
            var git = Path.Combine(ancestor.FullName, ".git");
            Contract.Require(!Directory.Exists(git) && !File.Exists(git), "owner-storage-in-checkout");
        }
        RequirePrivate(root, directory: true);
    }

    public byte[] Read(string name)
    {
        var path = Path.Combine(root, name);
        RequirePrivate(path, directory: false);
        return ReadDocument(path);
    }

    public string StatePath(string name)
    {
        Contract.Require(name is "dispatcher.db" or "dispatch.lock" or "dispatcher.db-journal" or "dispatcher.db-wal" or "dispatcher.db-shm", "invalid-state-file");
        var path = Path.Combine(root, name);
        // Reject links even if their target is missing.
        if (new FileInfo(path).LinkTarget != null || File.Exists(path) || Directory.Exists(path))
            RequirePrivate(path, directory: false);
        return path;
    }

    public FileStream OpenStateFile(string name, FileShare share)
    {
        if (OperatingSystem.IsWindows())
            throw new ProtocolException("owner-storage-platform-unsupported");
        return new FileStream(StatePath(name), new FileStreamOptions
        {
            Mode = FileMode.OpenOrCreate, Access = FileAccess.ReadWrite, Share = share,
            UnixCreateMode = UnixFileMode.UserRead | UnixFileMode.UserWrite
        });
    }

    public byte[] ReadInput(string alias) => ReadDocument(InputPath(alias));

    public string InputDigest(string alias)
    {
        using var stream = File.OpenRead(InputPath(alias));
        return Convert.ToHexStringLower(SHA256.HashData(stream));
    }

    private string InputPath(string alias)
    {
        Contract.Require(Contract.ValidAlias(alias), "invalid-input-alias");
        var inputs = Path.Combine(root, "inputs");
        RequirePrivate(inputs, directory: true);
        var file = Path.Combine(inputs, alias);
        RequirePrivate(file, directory: false);
        return file;
    }

    public static byte[] ReadDocument(string path)
    {
        using var file = File.OpenRead(path);
        Contract.Require(file.Length is > 0 and <= ProtocolJson.MaxDocumentBytes, "invalid-document-size");
        var bytes = new byte[(int)file.Length];
        file.ReadExactly(bytes);
        Contract.Require(file.ReadByte() < 0, "document-changed");
        return bytes;
    }

    private static void RequirePrivate(string path, bool directory)
    {
        if (OperatingSystem.IsWindows())
            throw new ProtocolException("owner-storage-platform-unsupported");
        var attributes = File.GetAttributes(path);
        Contract.Require(!attributes.HasFlag(FileAttributes.ReparsePoint) &&
            !attributes.HasFlag(FileAttributes.Device) &&
            attributes.HasFlag(FileAttributes.Directory) == directory, "unsafe-owner-storage-path");
        Contract.Require((File.GetUnixFileMode(path) & Shared) == 0, "owner-storage-not-private");
    }
}
