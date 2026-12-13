using System.Buffers;
using System.Data;
using BenchmarkDotNet.Attributes;

namespace Relayer.Benchmarks;

// Isolate the warm row copy and header decode from database I/O and command creation.
[MemoryDiagnoser]
public class OutboxRowBufferBenchmarks
{
    private readonly DurableOutboxRowBuffer _slot = new();
    private DataTableReader _reader = null!;

    [Params(1024, 65536)]
    public int BodyBytes
    {
        get;
        set;
    }

    [GlobalSetup]
    public void Setup()
    {
        var headers = new ArrayBufferWriter<byte>();
        DurableOutboxHeaderCodec.Write(headers, [new("ce_id", new("01900000-0000-7000-8000-000000000001"))]);
        using var table = new DataTable();
        table.Columns.Add("id");
        table.Columns.Add("transport");
        table.Columns.Add("message_type");
        table.Columns.Add("destination");
        table.Columns.Add("body", typeof(byte[]));
        table.Columns.Add("headers", typeof(byte[]));
        table.Rows.Add("1", "events", "order", "orders", new byte[BodyBytes], headers.WrittenSpan.ToArray());
        _reader = table.CreateDataReader();
        _reader.Read();
        ReadRow();
    }

    [Benchmark]
    public int ReadRow()
    {
        return _slot.ReadHeaders(_reader, null).Length + _slot.ReadBody(_reader).Length;
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _reader.Dispose();
    }
}
