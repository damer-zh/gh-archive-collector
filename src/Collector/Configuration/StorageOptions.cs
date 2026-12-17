namespace Collector.Configuration;

public sealed record StorageOptions(
    string RawDirectory,
    string ParquetDirectory,
    string SchemaDirectory,
    double RawLimitGb)
{
    public string LakeDirectory => Path.GetFullPath(Path.Combine(RawDirectory, "..", "lake"));

    public void Validate()
    {
        if (string.IsNullOrWhiteSpace(RawDirectory)) throw new ArgumentException("COLLECTOR_RAW_DIR не может быть пустым.");
        if (string.IsNullOrWhiteSpace(ParquetDirectory)) throw new ArgumentException("COLLECTOR_PARQUET_DIR не может быть пустым.");
        if (string.IsNullOrWhiteSpace(SchemaDirectory)) throw new ArgumentException("COLLECTOR_SCHEMA_DIR не может быть пустым.");
        if (!double.IsFinite(RawLimitGb) || RawLimitGb <= 0) throw new ArgumentOutOfRangeException(nameof(RawLimitGb), "COLLECTOR_RAW_LIMIT_GB должен быть конечным числом больше нуля.");
    }
}
