namespace Collector.Infrastructure;

/// <summary>Publishes a complete directory and restores the previous one if publication fails.</summary>
public static class AtomicDirectoryPublisher
{
    public static void Publish(string stagingDirectory, string targetDirectory)
    {
        var staging = Path.GetFullPath(stagingDirectory);
        var target = Path.GetFullPath(targetDirectory);
        if (!Directory.Exists(staging))
            throw new DirectoryNotFoundException($"Временный каталог не найден: {staging}");

        var parentDirectory = Path.GetDirectoryName(target)!;
        Directory.CreateDirectory(parentDirectory);
        var backupDirectory = target + $".{Guid.NewGuid():N}.backup";
        var hadPreviousOutput = Directory.Exists(target);
        if (hadPreviousOutput) Directory.Move(target, backupDirectory);

        try
        {
            Directory.Move(staging, target);
        }
        catch
        {
            if (hadPreviousOutput && Directory.Exists(backupDirectory) && !Directory.Exists(target))
                Directory.Move(backupDirectory, target);
            throw;
        }

        if (hadPreviousOutput) Directory.Delete(backupDirectory, recursive: true);
    }
}
