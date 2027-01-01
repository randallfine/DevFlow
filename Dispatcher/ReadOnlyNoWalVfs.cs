using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using DevFlow.Protocol;
using SQLitePCL;

namespace DevFlow.Dispatcher;

/// <summary>
/// Read-only, no-WAL SQLite VFS wrapper registered under a private name (never as default).
/// Guarantees at the VFS boundary that read-only DispatchStore connections cannot:
/// - open or create -wal / -shm sidecars or any file with CREATE/READWRITE/EXCLUSIVE/DELETEONCLOSE/WAL flags;
/// - call xWrite, xTruncate, xSync, xDelete, or shared-memory (SHM) methods (iVersion = 1);
/// - bypass xRead via mmap (SQLITE_FCNTL_MMAP_SIZE is refused/zeroed);
/// - consume SQLite header bytes 18-19 representing WAL (2, 2) or any non-rollback journal mode (!= 1, 1).
/// </summary>
internal static unsafe class ReadOnlyNoWalVfs
{
    public const string VfsName = "devflow-ro-nowal";
    public const string ReadWriteVfsName = "devflow-rw-nowal";

    private const int SqliteOk = 0;
    private const int SqliteIoErr = 10;
    private const int SqliteReadOnly = 8;
    private const int SqliteCantOpen = 14;
    private const int SqliteNotFound = 12;
    private const int SqliteIoErrRead = SqliteIoErr | (1 << 8);

    private const int SqliteOpenReadOnly = 0x00000001;
    private const int SqliteOpenReadWrite = 0x00000002;
    private const int SqliteOpenCreate = 0x00000004;
    private const int SqliteOpenDeleteOnClose = 0x00000008;
    private const int SqliteOpenExclusive = 0x00000010;
    private const int SqliteOpenMainDb = 0x00000100;
    private const int SqliteOpenMainJournal = 0x00000800;
    private const int SqliteOpenWal = 0x00080000;

    private const int SqliteAccessExists = 0;
    private const int SqliteAccessReadWrite = 1;
    private const int SqliteAccessRead = 2;

    private const int SqliteFcntlMmapSize = 18;
    private const int SqliteFcntlSync = 21;
    private const int SqliteFcntlCommitPhaseTwo = 22;
    private const int SqliteFcntlSizeHint = 5;
    private const int SqliteFcntlChunkSize = 6;
    private const int SqliteFcntlBeginAtomicWrite = 31;
    private const int SqliteFcntlCommitAtomicWrite = 32;
    private const int SqliteFcntlRollbackAtomicWrite = 33;

    private static readonly byte[] SqliteMagic = Encoding.ASCII.GetBytes("SQLite format 3\0");
    private static readonly object InitLock = new();
    private static bool registered;
    private static SqliteVfs* baseVfs;
    private static SqliteVfs* customVfs;
    private static SqliteIoMethods* customIoMethods;
    private static byte* customVfsNameUtf8;
    private static SqliteVfs* customRwVfs;
    private static SqliteIoMethods* customRwIoMethods;
    private static byte* customRwVfsNameUtf8;
    private static int realMethodsOffset;
    private static int fileFlagsOffset;

    [ThreadStatic]
    private static string? lastViolation;

    // Static test/diagnostic counters (atomic).
    private static long deniedSidecarOpens;
    private static long deniedWriteOps;
    private static long deniedHeaderReads;

    internal static long DeniedSidecarOpens => Interlocked.Read(ref deniedSidecarOpens);
    internal static long DeniedWriteOps => Interlocked.Read(ref deniedWriteOps);
    internal static long DeniedHeaderReads => Interlocked.Read(ref deniedHeaderReads);

    internal static void ClearLastViolation() => lastViolation = null;

    internal static string? ConsumeLastViolation()
    {
        var value = lastViolation;
        lastViolation = null;
        return value;
    }

    /// <summary>
    /// Ensures the private read-only no-WAL VFS is registered with SQLite (never as default).
    /// Must be called after SQLitePCL provider initialization.
    /// </summary>
    public static void EnsureRegistered()
    {
        if (Volatile.Read(ref registered))
            return;

        lock (InitLock)
        {
            if (registered)
                return;

            var existingBase = sqlite3_vfs_find(null);
            if (existingBase is null)
                throw new ProtocolException("journal-state-unsafe");

            baseVfs = existingBase;
            realMethodsOffset = Align8(baseVfs->szOsFile);
            fileFlagsOffset = realMethodsOffset + IntPtr.Size;
            var wrapperFileSize = realMethodsOffset + IntPtr.Size;
            var wrapperRwFileSize = fileFlagsOffset + sizeof(int);

            var nameBytes = Encoding.UTF8.GetBytes(VfsName + "\0");
            customVfsNameUtf8 = (byte*)NativeMemory.Alloc((nuint)nameBytes.Length);
            nameBytes.CopyTo(new Span<byte>(customVfsNameUtf8, nameBytes.Length));

            customIoMethods = (SqliteIoMethods*)NativeMemory.AllocZeroed((nuint)sizeof(SqliteIoMethods));
            customIoMethods->iVersion = 1;
            customIoMethods->xClose = &FileClose;
            customIoMethods->xRead = &FileRead;
            customIoMethods->xWrite = &FileWrite;
            customIoMethods->xTruncate = &FileTruncate;
            customIoMethods->xSync = &FileSync;
            customIoMethods->xFileSize = &FileSize;
            customIoMethods->xLock = &FileLock;
            customIoMethods->xUnlock = &FileUnlock;
            customIoMethods->xCheckReservedLock = &FileCheckReservedLock;
            customIoMethods->xFileControl = &FileControl;
            customIoMethods->xSectorSize = &FileSectorSize;
            customIoMethods->xDeviceCharacteristics = &FileDeviceCharacteristics;

            customVfs = (SqliteVfs*)NativeMemory.AllocZeroed((nuint)sizeof(SqliteVfs));
            customVfs->iVersion = Math.Min(baseVfs->iVersion, 3);
            customVfs->szOsFile = wrapperFileSize;
            customVfs->mxPathname = baseVfs->mxPathname;
            customVfs->zName = customVfsNameUtf8;
            customVfs->pAppData = null;
            customVfs->xOpen = &VfsOpen;
            customVfs->xDelete = &VfsDelete;
            customVfs->xAccess = &VfsAccess;
            customVfs->xFullPathname = &VfsFullPathname;
            customVfs->xDlOpen = baseVfs->xDlOpen;
            customVfs->xDlError = baseVfs->xDlError;
            customVfs->xDlSym = baseVfs->xDlSym;
            customVfs->xDlClose = baseVfs->xDlClose;
            customVfs->xRandomness = baseVfs->xRandomness;
            customVfs->xSleep = baseVfs->xSleep;
            customVfs->xCurrentTime = baseVfs->xCurrentTime;
            customVfs->xGetLastError = baseVfs->xGetLastError;
            customVfs->xCurrentTimeInt64 = baseVfs->iVersion >= 2 ? baseVfs->xCurrentTimeInt64 : null;
            customVfs->xSetSystemCall = baseVfs->iVersion >= 3 ? baseVfs->xSetSystemCall : null;
            customVfs->xGetSystemCall = baseVfs->iVersion >= 3 ? baseVfs->xGetSystemCall : null;
            customVfs->xNextSystemCall = baseVfs->iVersion >= 3 ? baseVfs->xNextSystemCall : null;

            var rc = sqlite3_vfs_register(customVfs, 0);
            if (rc != SqliteOk)
                throw new ProtocolException("journal-state-unsafe");

            // Private, non-default read-write no-WAL VFS (allows rollback-journal writes/deletes
            // while denying WAL/SHM opens, existing sidecar access, SHM methods, mmap, and non-rollback headers).
            var rwNameBytes = Encoding.UTF8.GetBytes(ReadWriteVfsName + "\0");
            customRwVfsNameUtf8 = (byte*)NativeMemory.Alloc((nuint)rwNameBytes.Length);
            rwNameBytes.CopyTo(new Span<byte>(customRwVfsNameUtf8, rwNameBytes.Length));

            customRwIoMethods = (SqliteIoMethods*)NativeMemory.AllocZeroed((nuint)sizeof(SqliteIoMethods));
            customRwIoMethods->iVersion = 1;
            customRwIoMethods->xClose = &FileClose;
            customRwIoMethods->xRead = &FileRwRead;
            customRwIoMethods->xWrite = &FileRwWrite;
            customRwIoMethods->xTruncate = &FileRwTruncate;
            customRwIoMethods->xSync = &FileRwSync;
            customRwIoMethods->xFileSize = &FileSize;
            customRwIoMethods->xLock = &FileLock;
            customRwIoMethods->xUnlock = &FileUnlock;
            customRwIoMethods->xCheckReservedLock = &FileCheckReservedLock;
            customRwIoMethods->xFileControl = &FileRwFileControl;
            customRwIoMethods->xSectorSize = &FileSectorSize;
            customRwIoMethods->xDeviceCharacteristics = &FileDeviceCharacteristics;

            customRwVfs = (SqliteVfs*)NativeMemory.AllocZeroed((nuint)sizeof(SqliteVfs));
            customRwVfs->iVersion = Math.Min(baseVfs->iVersion, 3);
            customRwVfs->szOsFile = wrapperRwFileSize;
            customRwVfs->mxPathname = baseVfs->mxPathname;
            customRwVfs->zName = customRwVfsNameUtf8;
            customRwVfs->pAppData = null;
            customRwVfs->xOpen = &VfsRwOpen;
            customRwVfs->xDelete = &VfsRwDelete;
            customRwVfs->xAccess = &VfsAccess;
            customRwVfs->xFullPathname = &VfsFullPathname;
            customRwVfs->xDlOpen = baseVfs->xDlOpen;
            customRwVfs->xDlError = baseVfs->xDlError;
            customRwVfs->xDlSym = baseVfs->xDlSym;
            customRwVfs->xDlClose = baseVfs->xDlClose;
            customRwVfs->xRandomness = baseVfs->xRandomness;
            customRwVfs->xSleep = baseVfs->xSleep;
            customRwVfs->xCurrentTime = baseVfs->xCurrentTime;
            customRwVfs->xGetLastError = baseVfs->xGetLastError;
            customRwVfs->xCurrentTimeInt64 = baseVfs->iVersion >= 2 ? baseVfs->xCurrentTimeInt64 : null;
            customRwVfs->xSetSystemCall = baseVfs->iVersion >= 3 ? baseVfs->xSetSystemCall : null;
            customRwVfs->xGetSystemCall = baseVfs->iVersion >= 3 ? baseVfs->xGetSystemCall : null;
            customRwVfs->xNextSystemCall = baseVfs->iVersion >= 3 ? baseVfs->xNextSystemCall : null;

            var rwRc = sqlite3_vfs_register(customRwVfs, 0);
            if (rwRc != SqliteOk)
                throw new ProtocolException("journal-state-unsafe");

            Volatile.Write(ref registered, true);
        }
    }

    /// <summary>
    /// Builds a SQLite URI that pins the connection to read-only mode and our no-WAL VFS.
    /// </summary>
    public static string BuildReadOnlyUri(string absolutePath) =>
        BuildUri(absolutePath, "ro", VfsName);

    public static string BuildReadWriteNoWalUri(string absolutePath) =>
        BuildUri(absolutePath, "rw", ReadWriteVfsName);

    private static string BuildUri(string absolutePath, string mode, string vfsName)
    {
        var full = Path.GetFullPath(absolutePath);
        // RFC 3986 percent-encoding suitable for SQLite file: URI paths on POSIX.
        var sb = new StringBuilder(full.Length + 32);
        sb.Append("file:");
        foreach (var b in Encoding.UTF8.GetBytes(full))
        {
            if (b is (>= (byte)'A' and <= (byte)'Z') or (>= (byte)'a' and <= (byte)'z')
                or (>= (byte)'0' and <= (byte)'9') or (byte)'/' or (byte)'-' or (byte)'_' or (byte)'.' or (byte)'~')
            {
                sb.Append((char)b);
            }
            else
            {
                sb.Append('%');
                sb.Append(b.ToString("X2", System.Globalization.CultureInfo.InvariantCulture));
            }
        }
        sb.Append("?mode=");
        sb.Append(mode);
        sb.Append("&vfs=");
        sb.Append(vfsName);
        return sb.ToString();
    }

    /// <summary>
    /// Pre-open read-only validation of the database header and WAL/SHM sidecar presence.
    /// This is a fast-fail defense-in-depth layer; the authoritative race-free enforcement
    /// is inside ReadOnlyNoWalVfs (xOpen, xDelete, xWrite/xTruncate/xSync, iVersion=1, and xRead header check).
    /// </summary>
    public static void ValidateBeforeOpen(OwnerFiles files)
    {
        var dbPath = files.StatePath("dispatcher.db");
        var walPath = files.StatePath("dispatcher.db-wal");
        var shmPath = files.StatePath("dispatcher.db-shm");

        if (File.Exists(walPath) || File.Exists(shmPath))
            throw new ProtocolException("wal-mode-unsupported");

        if (!File.Exists(dbPath))
            return;

        byte[] header = new byte[100];
        int bytesRead;
        try
        {
            using var fs = new FileStream(dbPath, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
            if (fs.Length == 0)
                return;
            if (fs.Length < 100)
                throw new ProtocolException("journal-state-unsafe");
            bytesRead = ReadUpTo(fs, header);
        }
        catch (ProtocolException)
        {
            throw;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            throw new ProtocolException("journal-state-unsafe");
        }

        if (bytesRead < 100)
            throw new ProtocolException("journal-state-unsafe");

        var violation = InspectHeader(header);
        if (violation is not null)
            throw new ProtocolException(violation);
    }

    private static int ReadUpTo(FileStream fs, byte[] buffer)
    {
        var total = 0;
        while (total < buffer.Length)
        {
            var n = fs.Read(buffer, total, buffer.Length - total);
            if (n == 0)
                break;
            total += n;
        }
        return total;
    }

    private static string? InspectHeader(ReadOnlySpan<byte> header)
    {
        if (header.Length < 20)
            return "journal-state-unsafe";
        if (!header[..16].SequenceEqual(SqliteMagic))
            return "journal-state-unsafe";
        var writeVersion = header[18];
        var readVersion = header[19];
        if (writeVersion == 2 || readVersion == 2)
            return "wal-mode-unsupported";
        if (writeVersion != 1 || readVersion != 1)
            return "journal-state-unsafe";
        return null;
    }

    private static bool IsWalOrShmPath(byte* zName)
    {
        if (zName is null)
            return false;
        var name = Marshal.PtrToStringUTF8((IntPtr)zName);
        if (name is null)
            return false;
        return name.EndsWith("-wal", StringComparison.Ordinal) ||
               name.EndsWith("-shm", StringComparison.Ordinal);
    }

    private static int Align8(int value) => (value + 7) & ~7;

    private static SqliteIoMethods* GetRealMethods(SqliteFile* file) =>
        *(SqliteIoMethods**)((byte*)file + realMethodsOffset);

    private static void SetRealMethods(SqliteFile* file, SqliteIoMethods* methods) =>
        *(SqliteIoMethods**)((byte*)file + realMethodsOffset) = methods;

    private static int GetFileFlags(SqliteFile* file) =>
        *(int*)((byte*)file + fileFlagsOffset);

    private static void SetFileFlags(SqliteFile* file, int flags) =>
        *(int*)((byte*)file + fileFlagsOffset) = flags;

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int VfsRwOpen(SqliteVfs* vfs, byte* zName, SqliteFile* file, int flags, int* pOutFlags)
    {
        if ((flags & SqliteOpenWal) != 0 || IsWalOrShmPath(zName))
        {
            Interlocked.Increment(ref deniedSidecarOpens);
            lastViolation = "wal-mode-unsupported";
            return SqliteCantOpen;
        }

        var rc = baseVfs->xOpen(baseVfs, zName, file, flags, pOutFlags);
        if (rc != SqliteOk)
            return rc;

        var real = file->pMethods;
        if (real is null)
            return SqliteCantOpen;

        SetRealMethods(file, real);
        SetFileFlags(file, flags);
        file->pMethods = customRwIoMethods;
        return SqliteOk;
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int VfsRwDelete(SqliteVfs* vfs, byte* zName, int syncDir)
    {
        if (IsWalOrShmPath(zName))
        {
            Interlocked.Increment(ref deniedSidecarOpens);
            lastViolation = "wal-mode-unsupported";
            return SqliteReadOnly;
        }
        return baseVfs->xDelete(baseVfs, zName, syncDir);
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int FileRwRead(SqliteFile* file, void* buf, int iAmt, long iOfst)
    {
        var real = GetRealMethods(file);
        var rc = real->xRead(file, buf, iAmt, iOfst);
        if (rc != SqliteOk)
            return rc;

        // Enforce header bytes 18-19 == (1, 1) on the main DB inside the exact buffer SQLite receives.
        if ((GetFileFlags(file) & SqliteOpenMainDb) != 0 &&
            iOfst >= 0 && iAmt > 0 && iOfst < 20 && iOfst + iAmt > 18)
        {
            var span = new ReadOnlySpan<byte>(buf, iAmt);
            if (iOfst == 0 && iAmt >= 20)
            {
                var violation = InspectHeader(span);
                if (violation is not null)
                {
                    Interlocked.Increment(ref deniedHeaderReads);
                    lastViolation = violation;
                    return SqliteIoErrRead;
                }
            }
            else
            {
                if (18 >= iOfst && 18 < iOfst + iAmt)
                {
                    var writeVer = span[(int)(18 - iOfst)];
                    if (writeVer == 2)
                    {
                        Interlocked.Increment(ref deniedHeaderReads);
                        lastViolation = "wal-mode-unsupported";
                        return SqliteIoErrRead;
                    }
                    if (writeVer != 1)
                    {
                        Interlocked.Increment(ref deniedHeaderReads);
                        lastViolation = "journal-state-unsafe";
                        return SqliteIoErrRead;
                    }
                }
                if (19 >= iOfst && 19 < iOfst + iAmt)
                {
                    var readVer = span[(int)(19 - iOfst)];
                    if (readVer == 2)
                    {
                        Interlocked.Increment(ref deniedHeaderReads);
                        lastViolation = "wal-mode-unsupported";
                        return SqliteIoErrRead;
                    }
                    if (readVer != 1)
                    {
                        Interlocked.Increment(ref deniedHeaderReads);
                        lastViolation = "journal-state-unsafe";
                        return SqliteIoErrRead;
                    }
                }
            }
        }

        return SqliteOk;
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int FileRwWrite(SqliteFile* file, void* buf, int iAmt, long iOfst) =>
        GetRealMethods(file)->xWrite(file, buf, iAmt, iOfst);

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int FileRwTruncate(SqliteFile* file, long size) =>
        GetRealMethods(file)->xTruncate(file, size);

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int FileRwSync(SqliteFile* file, int flags) =>
        GetRealMethods(file)->xSync(file, flags);

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int FileRwFileControl(SqliteFile* file, int op, void* pArg)
    {
        // Refuse mmap so every byte SQLite reads from the main DB passes through FileRwRead.
        if (op == SqliteFcntlMmapSize)
        {
            if (pArg is not null)
                *(long*)pArg = 0;
            return SqliteNotFound;
        }
        return GetRealMethods(file)->xFileControl(file, op, pArg);
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int VfsOpen(SqliteVfs* vfs, byte* zName, SqliteFile* file, int flags, int* pOutFlags)
    {
        if ((flags & (SqliteOpenCreate | SqliteOpenReadWrite | SqliteOpenDeleteOnClose | SqliteOpenExclusive)) != 0)
        {
            Interlocked.Increment(ref deniedWriteOps);
            if ((flags & SqliteOpenWal) != 0 || IsWalOrShmPath(zName))
            {
                Interlocked.Increment(ref deniedSidecarOpens);
                lastViolation = "wal-mode-unsupported";
                return SqliteCantOpen;
            }
            lastViolation = "journal-state-unsafe";
            return SqliteReadOnly;
        }

        if ((flags & SqliteOpenWal) != 0 || IsWalOrShmPath(zName))
        {
            Interlocked.Increment(ref deniedSidecarOpens);
            lastViolation = "wal-mode-unsupported";
            return SqliteCantOpen;
        }

        if ((flags & (SqliteOpenMainDb | SqliteOpenMainJournal)) == 0)
        {
            Interlocked.Increment(ref deniedWriteOps);
            lastViolation = "journal-state-unsafe";
            return SqliteReadOnly;
        }

        var roFlags = (flags & ~SqliteOpenReadWrite) | SqliteOpenReadOnly;
        var rc = baseVfs->xOpen(baseVfs, zName, file, roFlags, pOutFlags);
        if (rc != SqliteOk)
            return rc;

        var real = file->pMethods;
        if (real is null)
            return SqliteCantOpen;

        SetRealMethods(file, real);
        file->pMethods = customIoMethods;
        if (pOutFlags is not null)
            *pOutFlags = (*pOutFlags & ~SqliteOpenReadWrite) | SqliteOpenReadOnly;
        return SqliteOk;
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int VfsDelete(SqliteVfs* vfs, byte* zName, int syncDir)
    {
        Interlocked.Increment(ref deniedWriteOps);
        lastViolation = "journal-state-unsafe";
        return SqliteReadOnly;
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int VfsAccess(SqliteVfs* vfs, byte* zName, int flags, int* pResOut)
    {
        if (flags == SqliteAccessReadWrite)
        {
            if (pResOut is not null)
                *pResOut = 0;
            return SqliteOk;
        }

        if (IsWalOrShmPath(zName))
        {
            int exists = 0;
            var checkRc = baseVfs->xAccess(baseVfs, zName, SqliteAccessExists, &exists);
            if (checkRc == SqliteOk && exists != 0)
            {
                Interlocked.Increment(ref deniedSidecarOpens);
                lastViolation = "wal-mode-unsupported";
                if (pResOut is not null)
                    *pResOut = 0;
                return SqliteCantOpen;
            }
            if (pResOut is not null)
                *pResOut = 0;
            return checkRc;
        }

        return baseVfs->xAccess(baseVfs, zName, flags, pResOut);
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int VfsFullPathname(SqliteVfs* vfs, byte* zName, int nOut, byte* zOut) =>
        baseVfs->xFullPathname(baseVfs, zName, nOut, zOut);

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int FileClose(SqliteFile* file)
    {
        var real = GetRealMethods(file);
        SetRealMethods(file, null);
        file->pMethods = real;
        return real is not null ? real->xClose(file) : SqliteOk;
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int FileRead(SqliteFile* file, void* buf, int iAmt, long iOfst)
    {
        var real = GetRealMethods(file);
        var rc = real->xRead(file, buf, iAmt, iOfst);
        if (rc != SqliteOk)
            return rc;

        // Inspect header bytes 18-19 (write/read version) inside the exact buffer SQLite receives.
        // This atomically eliminates any TOCTOU window between journal-mode inspection and SQLite parsing.
        if (iOfst >= 0 && iAmt > 0 && iOfst < 20 && iOfst + iAmt > 18)
        {
            var span = new ReadOnlySpan<byte>(buf, iAmt);
            if (iOfst == 0 && iAmt >= 20)
            {
                var violation = InspectHeader(span);
                if (violation is not null)
                {
                    Interlocked.Increment(ref deniedHeaderReads);
                    lastViolation = violation;
                    return SqliteIoErrRead;
                }
            }
            else
            {
                if (18 >= iOfst && 18 < iOfst + iAmt)
                {
                    var writeVer = span[(int)(18 - iOfst)];
                    if (writeVer == 2)
                    {
                        Interlocked.Increment(ref deniedHeaderReads);
                        lastViolation = "wal-mode-unsupported";
                        return SqliteIoErrRead;
                    }
                    if (writeVer != 1)
                    {
                        Interlocked.Increment(ref deniedHeaderReads);
                        lastViolation = "journal-state-unsafe";
                        return SqliteIoErrRead;
                    }
                }
                if (19 >= iOfst && 19 < iOfst + iAmt)
                {
                    var readVer = span[(int)(19 - iOfst)];
                    if (readVer == 2)
                    {
                        Interlocked.Increment(ref deniedHeaderReads);
                        lastViolation = "wal-mode-unsupported";
                        return SqliteIoErrRead;
                    }
                    if (readVer != 1)
                    {
                        Interlocked.Increment(ref deniedHeaderReads);
                        lastViolation = "journal-state-unsafe";
                        return SqliteIoErrRead;
                    }
                }
            }
        }

        return SqliteOk;
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int FileWrite(SqliteFile* file, void* buf, int iAmt, long iOfst)
    {
        Interlocked.Increment(ref deniedWriteOps);
        lastViolation = "journal-state-unsafe";
        return SqliteReadOnly;
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int FileTruncate(SqliteFile* file, long size)
    {
        Interlocked.Increment(ref deniedWriteOps);
        lastViolation = "journal-state-unsafe";
        return SqliteReadOnly;
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int FileSync(SqliteFile* file, int flags)
    {
        Interlocked.Increment(ref deniedWriteOps);
        lastViolation = "journal-state-unsafe";
        return SqliteReadOnly;
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int FileSize(SqliteFile* file, long* pSize) =>
        GetRealMethods(file)->xFileSize(file, pSize);

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int FileLock(SqliteFile* file, int eLock) =>
        GetRealMethods(file)->xLock(file, eLock);

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int FileUnlock(SqliteFile* file, int eLock) =>
        GetRealMethods(file)->xUnlock(file, eLock);

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int FileCheckReservedLock(SqliteFile* file, int* pResOut) =>
        GetRealMethods(file)->xCheckReservedLock(file, pResOut);

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int FileControl(SqliteFile* file, int op, void* pArg)
    {
        // Refuse mmap so every byte SQLite reads passes through FileRead's header check.
        if (op == SqliteFcntlMmapSize)
        {
            if (pArg is not null)
                *(long*)pArg = 0;
            return SqliteNotFound;
        }
        if (op is SqliteFcntlSync or SqliteFcntlCommitPhaseTwo or SqliteFcntlSizeHint or SqliteFcntlChunkSize
            or SqliteFcntlBeginAtomicWrite or SqliteFcntlCommitAtomicWrite or SqliteFcntlRollbackAtomicWrite)
        {
            return SqliteNotFound;
        }
        return GetRealMethods(file)->xFileControl(file, op, pArg);
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int FileSectorSize(SqliteFile* file) =>
        GetRealMethods(file)->xSectorSize(file);

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int FileDeviceCharacteristics(SqliteFile* file) =>
        GetRealMethods(file)->xDeviceCharacteristics(file);

    [DllImport("e_sqlite3", CallingConvention = CallingConvention.Cdecl)]
    private static extern SqliteVfs* sqlite3_vfs_find(byte* zVfsName);

    [DllImport("e_sqlite3", CallingConvention = CallingConvention.Cdecl)]
    private static extern int sqlite3_vfs_register(SqliteVfs* pVfs, int makeDflt);

    [StructLayout(LayoutKind.Sequential)]
    private struct SqliteFile
    {
        public SqliteIoMethods* pMethods;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct SqliteIoMethods
    {
        public int iVersion;
        public delegate* unmanaged[Cdecl]<SqliteFile*, int> xClose;
        public delegate* unmanaged[Cdecl]<SqliteFile*, void*, int, long, int> xRead;
        public delegate* unmanaged[Cdecl]<SqliteFile*, void*, int, long, int> xWrite;
        public delegate* unmanaged[Cdecl]<SqliteFile*, long, int> xTruncate;
        public delegate* unmanaged[Cdecl]<SqliteFile*, int, int> xSync;
        public delegate* unmanaged[Cdecl]<SqliteFile*, long*, int> xFileSize;
        public delegate* unmanaged[Cdecl]<SqliteFile*, int, int> xLock;
        public delegate* unmanaged[Cdecl]<SqliteFile*, int, int> xUnlock;
        public delegate* unmanaged[Cdecl]<SqliteFile*, int*, int> xCheckReservedLock;
        public delegate* unmanaged[Cdecl]<SqliteFile*, int, void*, int> xFileControl;
        public delegate* unmanaged[Cdecl]<SqliteFile*, int> xSectorSize;
        public delegate* unmanaged[Cdecl]<SqliteFile*, int> xDeviceCharacteristics;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct SqliteVfs
    {
        public int iVersion;
        public int szOsFile;
        public int mxPathname;
        public SqliteVfs* pNext;
        public byte* zName;
        public void* pAppData;
        public delegate* unmanaged[Cdecl]<SqliteVfs*, byte*, SqliteFile*, int, int*, int> xOpen;
        public delegate* unmanaged[Cdecl]<SqliteVfs*, byte*, int, int> xDelete;
        public delegate* unmanaged[Cdecl]<SqliteVfs*, byte*, int, int*, int> xAccess;
        public delegate* unmanaged[Cdecl]<SqliteVfs*, byte*, int, byte*, int> xFullPathname;
        public void* xDlOpen;
        public void* xDlError;
        public void* xDlSym;
        public void* xDlClose;
        public void* xRandomness;
        public void* xSleep;
        public void* xCurrentTime;
        public void* xGetLastError;
        public void* xCurrentTimeInt64;
        public void* xSetSystemCall;
        public void* xGetSystemCall;
        public void* xNextSystemCall;
    }
}
