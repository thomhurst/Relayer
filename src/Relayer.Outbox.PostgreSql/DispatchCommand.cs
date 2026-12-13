using Npgsql;
using NpgsqlTypes;

namespace Relayer.Outbox.PostgreSql;

// Each SQL statement binds a fixed sequence of typed parameters. Dispose ends one use of the
// command, including failed executions. Data-source commands open and close their own connection.
internal sealed class DispatchCommand(NpgsqlCommand native) : IDisposable
{
    private int _next = -1;
    private bool _bound;
    private NpgsqlParameter<string>? _error;

    internal NpgsqlCommand Native => native;

    internal void Bind(NpgsqlConnection? connection, NpgsqlTransaction? transaction)
    {
        if (_next >= 0)
        {
            throw new InvalidOperationException("Await the active PostgreSQL outbox operation before reusing its command.");
        }

        if (connection is not null)
        {
            native.Connection = connection;
            native.Transaction = transaction;
            _bound = true;
        }

        _next = 0;
    }

    internal void Set<T>(string name, NpgsqlDbType type, T value)
    {
        var parameters = native.Parameters;

        if (_next == parameters.Count)
        {
            var parameter = new NpgsqlParameter<T>(name, type);
            parameters.Add(parameter);

            if (parameter is NpgsqlParameter<string> error)
            {
                _error = error;
            }
        }

        ((NpgsqlParameter<T>)parameters[_next++]).TypedValue = value;
    }

    public void Dispose()
    {
        if (_bound)
        {
            native.Transaction = null;
            native.Connection = null;
            _bound = false;
        }

        if (_error is not null)
        {
            _error.TypedValue = null;
        }

        _next = -1;
    }
}
