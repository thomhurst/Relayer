using System.Data;
using System.Data.Common;
using Microsoft.Extensions.Options;
using Npgsql;
using Relayer.Outbox;
using Relayer.Transports;

namespace Relayer.Outbox.PostgreSql;

/// <summary>Scoped PostgreSQL transaction enlistment. Dispatch workers are configured separately.</summary>
/// <remarks>Use one unit at a time in a scope. Commit through the returned transaction, and use its Connection for Dapper commands.</remarks>
public sealed class PostgreSqlOutbox : IOutboxEnlistment, IOutboxSchedulingGuidance, IDisposable, IAsyncDisposable
{
    private readonly List<BufferedOutboxMessage> _rows = [];
    private readonly PostgreSqlOutboxBatchPool _batches;
    private readonly string _insertSql;
    private readonly int _lanes;
    private readonly RelayerInstrumentation? _instrumentation;
    private readonly PostgreSqlDirectDispatcher? _dispatcher;
    private readonly PostgreSqlLocalStore[] _localStores;
    private readonly PostgreSqlOutboxOptions _options;
    private readonly IEnumerable<PostgreSqlSchedulingRegistration> _workers;
    private readonly (bool Unordered, bool Ordered) _configuredScheduling;
    private PostgreSqlOutboxTransaction? _transaction;
    private readonly OutboxTenantBinding? _tenant;
    private bool _failed;
    private int _count;
    private bool _disposed;

    /// <summary>Creates an enlistment using this scope's validated options.</summary>
    public PostgreSqlOutbox(IOptionsSnapshot<PostgreSqlOutboxOptions> options, RelayerInstrumentation? instrumentation = null)
        : this(options, [], instrumentation)
    {
    }

    internal PostgreSqlOutbox(IOptionsSnapshot<PostgreSqlOutboxOptions> options,
        IEnumerable<PostgreSqlSchedulingRegistration> workers, RelayerInstrumentation? instrumentation = null,
        PostgreSqlDirectDispatcher? dispatcher = null, PostgreSqlLocalStore[]? localStores = null,
        PostgreSqlOutboxBatchPool? batches = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        var value = options.Value;
        ValidateOptions(value);
        _options = value;
        _localStores = localStores ?? [];
        _tenant = value.TenantBinding;
        _tenant?.Validate();
        _lanes = value.Lanes;
        _workers = workers;
        // Startup can check the worker topology. The application chooses the database when it begins a transaction.
        _configuredScheduling = PostgreSqlSchedulingRegistration.GetCapabilities(workers, value.Schema, value.TablePrefix, _lanes);
        (SupportsScheduling, SupportsOrderedScheduling) = _configuredScheduling;
        _instrumentation = instrumentation;
        _dispatcher = dispatcher;
        dispatcher?.ValidateStore(value.Schema, value.TablePrefix);
        _batches = batches ?? new();
        _insertSql = _batches.GetInsertSql(value.Schema, value.TablePrefix);
    }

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
        return PostgreSqlSchedulingRegistration.Guidance(ordered);
    }

    internal string? Schema => _options.Schema;

    internal string TablePrefix => _options.TablePrefix;

    /// <summary>The active transaction for ADO.NET/Dapper business commands, or null outside a unit.</summary>
    /// <remarks>During consumer handling Relayer owns completion. Use Connection to create commands; do not dispose or complete the transaction.</remarks>
    public DbTransaction? CurrentTransaction => IsActive ? _transaction : null;

    /// <inheritdoc />
    public bool IsActive => _transaction is { IsActive: true };

    /// <summary>Begins a transaction on an already open, caller-owned connection.</summary>
    /// <remarks>The caller must not complete the native transaction or close the connection behind this wrapper.</remarks>
    public async ValueTask<DbTransaction> BeginTransactionAsync(NpgsqlConnection connection,
        IsolationLevel isolationLevel = IsolationLevel.Unspecified, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        EnsureAvailable();
        _dispatcher?.ValidateConnection(connection);
        PostgreSqlLocalStore.ValidateWriterConnection(_localStores, _options.Schema, _options.TablePrefix, _lanes,
            connection, static writer => writer.ConnectionString);
        var scheduling = GetScheduling(connection);
        var native = await connection.BeginTransactionAsync(isolationLevel, cancellationToken).ConfigureAwait(false);
        var transaction = new PostgreSqlOutboxTransaction(this, native, null);
        (SupportsScheduling, SupportsOrderedScheduling) = scheduling;
        return _transaction = transaction;
    }

    /// <summary>Opens a connection from an application-owned data source. The transaction owns that connection only.</summary>
    public async ValueTask<DbTransaction> BeginTransactionAsync(NpgsqlDataSource dataSource,
        IsolationLevel isolationLevel = IsolationLevel.Unspecified, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        EnsureAvailable();
        PostgreSqlLocalStore.ValidateWriterConnection(_localStores, _options.Schema, _options.TablePrefix, _lanes,
            dataSource, static writer => writer.ConnectionString);
        var connection = dataSource.CreateConnection();

        try
        {
            _dispatcher?.ValidateConnection(connection);
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
            var scheduling = GetScheduling(connection);
            var native = await connection.BeginTransactionAsync(isolationLevel, cancellationToken).ConfigureAwait(false);
            var transaction = new PostgreSqlOutboxTransaction(this, native, connection);
            (SupportsScheduling, SupportsOrderedScheduling) = scheduling;
            return _transaction = transaction;
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    private (bool Unordered, bool Ordered) GetScheduling(NpgsqlConnection connection)
    {
        return _configuredScheduling == default
            ? default
            : PostgreSqlSchedulingRegistration.GetCapabilities(_workers, _options.Schema, _options.TablePrefix, _lanes, connection);
    }

    private void EnsureAvailable()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        _tenant?.Validate();

        if (_transaction is not null)
        {
            throw new InvalidOperationException("Complete or dispose the current PostgreSQL outbox transaction before beginning another.");
        }
    }

    /// <inheritdoc />
    public ValueTask EnlistAsync(OutboxRecord record, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        cancellationToken.ThrowIfCancellationRequested();

        if (!IsActive)
        {
            throw new InvalidOperationException("Begin a PostgreSQL outbox transaction before sending via the outbox.");
        }

        if (_failed)
        {
            throw new InvalidOperationException("Roll back the failed outbox transaction before sending again.");
        }

        if (_tenant is not null)
        {
            try
            {
                record = _tenant.Bind(record);
            }
            catch
            {
                _failed = true;
                throw;
            }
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

    internal PostgreSqlOutboxBatch? Prepare(NpgsqlTransaction transaction)
    {
        if (_failed)
        {
            throw new InvalidOperationException("This outbox unit failed. Roll back and retry the complete unit of work.");
        }

        _tenant?.Validate();

        if (_count == 0)
        {
            return null;
        }

        var batch = _batches.Rent();
        batch.Prepare(transaction, _insertSql);

        for (var i = 0; i < _count; i++)
        {
            batch.Add(_rows[i]);
        }

        return batch;
    }

    /// <summary>Shares a prepared batch again. Call it only after the batch has executed without an error.</summary>
    internal void Release(PostgreSqlOutboxBatch batch)
    {
        _batches.Return(batch);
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

    internal void Ended(PostgreSqlOutboxTransaction transaction)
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
        _failed = false;
        (SupportsScheduling, SupportsOrderedScheduling) = _configuredScheduling;
        _transaction = null;
    }

    internal static void ValidateOptions(PostgreSqlOutboxOptions options)
    {
        PostgreSqlOutboxSchema.ValidateIdentifiers(options.Schema, options.TablePrefix);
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
        }
    }
}
