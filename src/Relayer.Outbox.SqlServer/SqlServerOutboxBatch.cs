using System.Collections;
using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Text;
using Microsoft.Data.SqlClient;

namespace Relayer.Outbox.SqlServer;

// SqlBulkCopy consumes this reusable DbDataReader directly. No DataTable, parameter-per-row SQL or private batching engine.
internal sealed class SqlServerOutboxBatch : DbDataReader, IOutboxBatch
{
    private const int SequenceColumn = 11;
    private static readonly string[] s_columns = ["id", "lane", "ordering_key", "transport", "destination", "message_type", "headers", "body", "created_at", "deliver_at", "tenant_id"];

    private readonly List<BufferedOutboxMessage> _rows = [];
    private SqlTransaction? _transaction;
    private string _table = "";
    private string _sequenceName = "";
    private bool _ordered;
    private int _index = -1;
    private long _firstSequence;

    // Bulk copy writes each value before it reads the next row, so one set of boxed fields serves every row.
    private readonly byte[] _id = new byte[16];
    private readonly object _lane = 0;
    private readonly object _createdAt = default(DateTimeOffset);
    private readonly object _deliverAt = default(DateTimeOffset);
    private readonly object _sequence = 0L;
    private char[] _key = [];
    private readonly PayloadTextReader _text;
    private readonly PayloadStream _stream;

    internal SqlServerOutboxBatch(CompletedReads? reads = null)
    {
        reads ??= new CompletedReads();
        _text = new(reads);
        _stream = new(reads);
    }

    internal void Prepare(SqlTransaction transaction, string table, string sequence)
    {
        Clear();
        _transaction = transaction;
        _table = table;
        _sequenceName = sequence;
    }

    // Borrows the rows until execution finishes.
    public void AddRange(ReadOnlySpan<BufferedOutboxMessage> rows)
    {
        foreach (var row in rows)
        {
            _rows.Add(row);
            _ordered |= row.Lane is not null;
        }
    }

    private SqlBulkCopy CreateCopy()
    {
        var copy = new SqlBulkCopy(_transaction!.Connection!, SqlBulkCopyOptions.CheckConstraints | SqlBulkCopyOptions.FireTriggers, _transaction)
        {
            DestinationTableName = _table,
            EnableStreaming = true
        };

        // Explicit mappings omit server-owned defaults (attempts, status and fencing).
        for (var i = 0; i < s_columns.Length; i++)
        {
            copy.ColumnMappings.Add(i, s_columns[i]);
        }

        if (_ordered)
        {
            copy.ColumnMappings.Add(SequenceColumn, "seq");
        }

        return copy;
    }

    // sp_sequence_get_range is the native range allocator. Assign its values by the reader's
    // send position, independent of the query planner or bulk-copy insertion order.
    private SqlCommand CreateReserve()
    {
        var reserve = new SqlCommand("sys.sp_sequence_get_range", _transaction!.Connection, _transaction) { CommandType = CommandType.StoredProcedure };
        reserve.Parameters.Add("@sequence_name", SqlDbType.NVarChar, 776).Value = _sequenceName;
        reserve.Parameters.Add("@range_size", SqlDbType.BigInt).Value = (long)_rows.Count;
        reserve.Parameters.Add("@range_first_value", SqlDbType.Variant).Direction = ParameterDirection.Output;
        return reserve;
    }

    public void Execute()
    {
        try
        {
            if (_ordered)
            {
                using var reserve = CreateReserve();
                reserve.ExecuteNonQuery();
                _firstSequence = (long)reserve.Parameters["@range_first_value"].Value;
            }

            using var copy = CreateCopy();
            copy.WriteToServer(this);
        }
        finally
        {
            Clear();
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask ExecuteAsync(CancellationToken cancellationToken)
    {
        try
        {
            if (_ordered)
            {
                using var reserve = CreateReserve();
                await reserve.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                _firstSequence = (long)reserve.Parameters["@range_first_value"].Value;
            }

            using var copy = CreateCopy();
            await copy.WriteToServerAsync(this, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            Clear();
        }
    }

    private void Clear()
    {
        _transaction = null;
        _text.Reset(default);
        _stream.Reset(default);
        _rows.Clear();
        OutboxBufferRetention.Trim(_rows);
        _ordered = false;
        _index = -1;

        if (_key.Length > 4096)
        {
            _key = [];
        }
    }

    public override bool Read()
    {
        return ++_index < _rows.Count;
    }

    public override object GetValue(int i)
    {
        var row = _rows[_index];

        switch (i)
        {
            case 0:
                row.Id.TryWriteBytes(_id, bigEndian: true, out _);
                return _id;
            case 1:
                return row.Lane is { } lane ? Box(_lane, lane) : DBNull.Value;
            case 2:
                return row.OrderingKey is null ? DBNull.Value : _text;
            case 3:
                return row.Transport;
            case 4:
                return row.Destination;
            case 5:
                return row.MessageType;
            // Bulk copy streams the max-length columns through GetStream and GetTextReader.
            case 6:
            case 7:
                return _stream;
            case 8:
                return Box(_createdAt, row.CreatedAt);
            case 9:
                return row.DeliverAt is { } deliverAt ? Box(_deliverAt, deliverAt) : DBNull.Value;
            case 10:
                return (object?)row.TenantId ?? DBNull.Value;
            case SequenceColumn:
                return Box(_sequence, checked(_firstSequence + _index));
            default:
                throw new ArgumentOutOfRangeException(nameof(i));
        }
    }

    private static object Box<T>(object box, T value) where T : struct
    {
        Unsafe.Unbox<T>(box) = value;
        return box;
    }

    public override bool IsDBNull(int i)
    {
        return GetValue(i) == DBNull.Value;
    }

    public override int FieldCount => _ordered ? 12 : 11;

    public override bool IsClosed => false;

    public override bool HasRows => _rows.Count != 0;

    public override IEnumerator GetEnumerator()
    {
        throw new NotSupportedException();
    }

    public override int Depth => 0;

    public override int RecordsAffected => -1;

    public override bool NextResult()
    {
        return false;
    }

    public override void Close()
    {
    }

    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            Clear();
        }

        base.Dispose(disposing);
    }

    public override Stream GetStream(int ordinal)
    {
        _stream.Reset(ordinal == 6 ? _rows[_index].Headers : _rows[_index].Body);
        return _stream;
    }

    public override TextReader GetTextReader(int ordinal)
    {
        _text.Reset(ordinal == 2 ? DecodeKey(_rows[_index].OrderingKey!.Value.Span) : ((string)GetValue(ordinal)).AsMemory());
        return _text;
    }

    private ReadOnlyMemory<char> DecodeKey(ReadOnlySpan<byte> utf8)
    {
        // UTF-8 never decodes to more UTF-16 code units than it has bytes.
        if (_key.Length < utf8.Length)
        {
            _key = new char[utf8.Length];
        }

        return _key.AsMemory(0, Encoding.UTF8.GetChars(utf8, _key));
    }

    // Native bulk copy uses ordinal mappings, scalar GetValue and sequential streams for max-length columns.
    public override DataTable? GetSchemaTable()
    {
        throw new NotSupportedException();
    }

    public override string GetName(int i)
    {
        throw new NotSupportedException();
    }

    public override int GetOrdinal(string name)
    {
        throw new NotSupportedException();
    }

    [return: DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicFields | DynamicallyAccessedMemberTypes.PublicProperties)]
    public override Type GetFieldType(int i)
    {
        throw new NotSupportedException();
    }

    public override string GetDataTypeName(int i)
    {
        throw new NotSupportedException();
    }

    public override int GetValues(object[] values)
    {
        throw new NotSupportedException();
    }

    public override object this[int i]
    {
        get
        {
            return GetValue(i);
        }
    }

    public override object this[string name]
    {
        get
        {
            throw new NotSupportedException();
        }
    }

    public override bool GetBoolean(int i)
    {
        throw new NotSupportedException();
    }

    public override byte GetByte(int i)
    {
        throw new NotSupportedException();
    }

    public override long GetBytes(int i, long fieldOffset, byte[]? buffer, int bufferoffset, int length)
    {
        throw new NotSupportedException();
    }

    public override char GetChar(int i)
    {
        throw new NotSupportedException();
    }

    public override long GetChars(int i, long fieldoffset, char[]? buffer, int bufferoffset, int length)
    {
        throw new NotSupportedException();
    }

    public override Guid GetGuid(int i)
    {
        throw new NotSupportedException();
    }

    public override short GetInt16(int i)
    {
        throw new NotSupportedException();
    }

    public override int GetInt32(int i)
    {
        throw new NotSupportedException();
    }

    public override long GetInt64(int i)
    {
        throw new NotSupportedException();
    }

    public override float GetFloat(int i)
    {
        throw new NotSupportedException();
    }

    public override double GetDouble(int i)
    {
        throw new NotSupportedException();
    }

    public override string GetString(int i)
    {
        throw new NotSupportedException();
    }

    public override decimal GetDecimal(int i)
    {
        throw new NotSupportedException();
    }

    public override DateTime GetDateTime(int i)
    {
        throw new NotSupportedException();
    }

    // SqlClient streams 4096 bytes or characters through Task-returning methods.
    // Share completed tasks across scopes without keeping process-wide mutable state.
    internal sealed class CompletedReads
    {
        private Task<int>?[]? _results;

        internal Task<int> Get(int count)
        {
            if (count > 4096)
            {
                return Task.FromResult(count);
            }

            var results = LazyInitializer.EnsureInitialized(ref _results, static () => new Task<int>?[4097]);
            ref var slot = ref results[count];
            var cached = Volatile.Read(ref slot);

            if (cached is not null)
            {
                return cached;
            }

            var task = Task.FromResult(count);
            return Interlocked.CompareExchange(ref slot, task, null) ?? task;
        }
    }

    private sealed class PayloadStream(CompletedReads reads) : Stream
    {
        private ReadOnlyMemory<byte> _memory;
        private int _position;

        internal void Reset(ReadOnlyMemory<byte> memory)
        {
            _memory = memory;
            _position = 0;
        }

        public override int Read(byte[] buffer, int offset, int count)
        {
            return Read(buffer.AsSpan(offset, count));
        }

        public override int Read(Span<byte> buffer)
        {
            var count = Math.Min(buffer.Length, _memory.Length - _position);
            _memory.Span.Slice(_position, count).CopyTo(buffer);
            _position += count;
            return count;
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return reads.Get(Read(buffer.AsSpan(offset, count)));
        }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return new(Read(buffer.Span));
        }

        public override bool CanRead => true;

        public override bool CanSeek => false;

        public override bool CanWrite => false;

        public override long Length => _memory.Length;

        public override long Position
        {
            get
            {
                return _position;
            }
            set
            {
                throw new NotSupportedException();
            }
        }

        public override void Flush()
        {
        }

        public override long Seek(long offset, SeekOrigin origin)
        {
            throw new NotSupportedException();
        }

        public override void SetLength(long value)
        {
            throw new NotSupportedException();
        }

        public override void Write(byte[] buffer, int offset, int count)
        {
            throw new NotSupportedException();
        }
    }

    private sealed class PayloadTextReader(CompletedReads reads) : TextReader
    {
        private ReadOnlyMemory<char> _memory;
        private int _position;

        internal void Reset(ReadOnlyMemory<char> memory)
        {
            _memory = memory;
            _position = 0;
        }

        public override int Peek()
        {
            return _position < _memory.Length ? _memory.Span[_position] : -1;
        }

        public override int Read()
        {
            return _position < _memory.Length ? _memory.Span[_position++] : -1;
        }

        public override int Read(char[] buffer, int index, int count)
        {
            return Read(buffer.AsSpan(index, count));
        }

        public override int Read(Span<char> buffer)
        {
            var count = Math.Min(buffer.Length, _memory.Length - _position);
            _memory.Span.Slice(_position, count).CopyTo(buffer);
            _position += count;
            return count;
        }

        public override Task<int> ReadAsync(char[] buffer, int index, int count)
        {
            return reads.Get(Read(buffer.AsSpan(index, count)));
        }

        public override Task<int> ReadBlockAsync(char[] buffer, int index, int count)
        {
            return ReadAsync(buffer, index, count);
        }

        public override int ReadBlock(char[] buffer, int index, int count)
        {
            return Read(buffer, index, count);
        }

        public override ValueTask<int> ReadAsync(Memory<char> buffer, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return new(Read(buffer.Span));
        }
    }
}
