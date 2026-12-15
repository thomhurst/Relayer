using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.InteropServices;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;
using Relayer.Outbox;
using Relayer.Transports;

namespace Relayer.Outbox.SqlServer;

/// <summary>Scoped SQL Server transaction enlistment. Dispatch workers are configured separately.</summary>
/// <remarks>Use one unit at a time in a scope. Commit through the returned transaction, and use its Connection for Dapper commands.</remarks>
public sealed class SqlServerOutbox : IOutboxEnlistment, IOutboxSchedulingGuidance, IDisposable, IAsyncDisposable
{
    private readonly List<BufferedOutboxMessage> _rows = [];
    private readonly SqlServerOutboxBatch.CompletedReads? _reads;
    private SqlServerOutboxBatch? _batch;
    private readonly string _table;
    private readonly string _sequence;
    private readonly int _lanes;
    private readonly RelayerInstrumentation? _instrumentation;
    private readonly SqlServerDirectDispatcher? _dispatcher;
    private readonly OutboxScheduling<SqlConnection>? _scheduling;
    private readonly string _schema;
    private readonly string _tablePrefix;
    private readonly (bool Unordered, bool Ordered) _configuredScheduling;
    private SqlServerOutboxTransaction? _transaction;
    private int _count;
    private bool _disposed;

    /// <summary>Creates a scoped SQL Server enlistment using validated options.</summary>
    [RequiresUnreferencedCode("SqlClient runtime trimming is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    [RequiresDynamicCode("SqlClient runtime Native AOT is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    public SqlServerOutbox(IOptionsSnapshot<SqlServerOutboxOptions> options, RelayerInstrumentation? instrumentation = null)
        : this(options, instrumentation, null)
    {
    }

    [RequiresUnreferencedCode("SqlClient runtime trimming is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    [RequiresDynamicCode("SqlClient runtime Native AOT is unsupported; see https://github.com/dotnet/SqlClient/issues/1947.")]
    internal SqlServerOutbox(IOptionsSnapshot<SqlServerOutboxOptions> options, RelayerInstrumentation? instrumentation,
        SqlServerDirectDispatcher? dispatcher, SqlServerOutboxBatch.CompletedReads? reads = null, OutboxScheduling<SqlConnection>? scheduling = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        ValidateOptions(options.Value);

        if (options.Value.DispatchStoreName is not null && dispatcher is null)
        {
            throw new InvalidOperationException("Resolve a SQL Server outbox with DispatchStoreName through its registered service provider.");
        }

        _reads = reads;
        _dispatcher = dispatcher;
        dispatcher?.ValidateStore(options.Value.Schema, options.Value.TablePrefix);
        _lanes = options.Value.Lanes;
        _instrumentation = instrumentation;
        _table = SqlServerOutboxSchema.Table(options.Value);
        _sequence = SqlServerOutboxSchema.Sequence(options.Value);
        _scheduling = scheduling;
        _schema = options.Value.Schema ?? "dbo";
        _tablePrefix = options.Value.TablePrefix;
        // Startup can check the worker topology. The application chooses the database when it begins a transaction.
        _configuredScheduling = scheduling?.GetCapabilities(_schema, _tablePrefix, _lanes) ?? default;
        (SupportsScheduling, SupportsOrderedScheduling) = _configuredScheduling;
    }

    /// <summary>The active borrowed transaction. Create business commands through its Connection; consumer middleware owns completion.</summary>
    public DbTransaction? CurrentTransaction => _transaction is { IsActive: true } ? _transaction : null;

    internal string Table => _table;

    /// <inheritdoc />
    public bool SupportsScheduling
    {
        get; private set;
    }

    /// <inheritdoc />
    public bool SupportsOrderedScheduling
    {
        get; private set;
    }

    string IOutboxSchedulingGuidance.GetSchedulingGuidance(bool ordered)
    {
        return SqlServerSchedulingWorker.Guidance(ordered);
    }

    /// <inheritdoc />
    public bool IsActive => _transaction is { IsActive: true };

    /// <summary>Begins a transaction on an already open, caller-owned connection.</summary>
    /// <remarks>The caller must not complete the native transaction or close the connection behind this wrapper.</remarks>
    public async ValueTask<DbTransaction> BeginTransactionAsync(SqlConnection connection,
        IsolationLevel isolationLevel = IsolationLevel.Unspecified, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        EnsureAvailable();
        RejectAmbientTransaction();
        _dispatcher?.ValidateConnection(connection);
        var native = (SqlTransaction)await connection.BeginTransactionAsync(isolationLevel, cancellationToken).ConfigureAwait(false);
        return Begin(native, connection, null);
    }

    /// <summary>Opens and owns a connection using the native connection string unchanged.</summary>
    public async ValueTask<DbTransaction> BeginTransactionAsync(string connectionString,
        IsolationLevel isolationLevel = IsolationLevel.Unspecified, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        EnsureAvailable();
        RejectAmbientTransaction();
        var connection = new SqlConnection(connectionString);

        try
        {
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
            _dispatcher?.ValidateConnection(connection);
            var native = (SqlTransaction)await connection.BeginTransactionAsync(isolationLevel, cancellationToken).ConfigureAwait(false);
            return Begin(native, connection, connection);
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    private SqlServerOutboxTransaction Begin(SqlTransaction native, SqlConnection writer, SqlConnection? owned)
    {
        if (_configuredScheduling != default)
        {
            (SupportsScheduling, SupportsOrderedScheduling) = _scheduling!.GetCapabilities(_schema, _tablePrefix, _lanes, writer);
        }

        return _transaction = new(this, native, owned);
    }

    private void EnsureAvailable()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        if (_transaction is not null)
        {
            throw new InvalidOperationException("Complete or dispose the current SQL Server outbox transaction before beginning another.");
        }
    }

    /// <inheritdoc />
    public ValueTask EnlistAsync(OutboxRecord record, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        cancellationToken.ThrowIfCancellationRequested();

        if (!IsActive)
        {
            throw new InvalidOperationException("Begin a SQL Server outbox transaction before sending via the outbox.");
        }

        BufferedOutboxMessage.Validate(record);

        if (_count == _rows.Count)
        {
            _rows.Add(new());
        }

        _rows[_count].Copy(record, _lanes);
        _count++;
        return ValueTask.CompletedTask;
    }

    internal SqlServerOutboxBatch? Prepare(SqlTransaction transaction)
    {
        if (_count == 0)
        {
            return null;
        }

        _batch ??= new(_reads);
        _batch.Prepare(transaction, _table, _sequence);
        _batch.AddRange(CollectionsMarshal.AsSpan(_rows)[.._count]);
        return _batch;
    }

    internal OutboxCommitObservation? ObserveCommit()
    {
        return _instrumentation?.ObserveOutboxCommit(_rows, _count);
    }

    internal void Committed()
    {
        if (_count == 0)
        {
            return;
        }

        _instrumentation?.AddOutboxPending(_count);
        _dispatcher?.Committed(_rows, _count);
    }

    internal void Ended(SqlServerOutboxTransaction transaction)
    {
        if (!ReferenceEquals(_transaction, transaction))
        {
            return;
        }

        for (var i = 0; i < _count; i++)
        {
            _rows[i].Clear();
        }

        OutboxBufferRetention.Trim(_rows);
        _count = 0;
        (SupportsScheduling, SupportsOrderedScheduling) = _configuredScheduling;
        _transaction = null;
    }

    private static void RejectAmbientTransaction()
    {
        if (System.Transactions.Transaction.Current is not null)
        {
            throw new InvalidOperationException("SQL Server outbox enlistment requires an explicit local transaction; ambient TransactionScope is unsupported.");
        }
    }

    internal static void ValidateOptions(SqlServerOutboxOptions options)
    {
        SqlServerOutboxSchema.ValidateIdentifiers(options.Schema, options.TablePrefix);

        if (options.DispatchStoreName is not null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(options.DispatchStoreName);
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxDispatchAttempts);

        if (options.Lanes <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "Lanes must be positive.");
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        try
        {
            _transaction?.Dispose();
        }
        finally
        {
            _disposed = true;
            _batch?.Dispose();
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        try
        {
            if (_transaction is not null)
            {
                await _transaction.DisposeAsync().ConfigureAwait(false);
            }
        }
        finally
        {
            _disposed = true;
            _batch?.Dispose();
        }
    }
}
