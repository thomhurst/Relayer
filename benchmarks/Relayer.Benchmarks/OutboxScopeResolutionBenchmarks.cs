using BenchmarkDotNet.Attributes;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MySqlConnector;
using Npgsql;
using Relayer.InMemory;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Outbox.MySql;
using Relayer.Outbox.PostgreSql;
using Relayer.Outbox.SqlServer;
using Relayer.Transports;

namespace Relayer.Benchmarks;

/// <summary>Default capability discovery in the delivery scope, without a DbContext or database I/O.</summary>
[MemoryDiagnoser]
public class OutboxScopeResolutionBenchmarks
{
    private NpgsqlDataSource _dataSource = null!;
    private ServiceProvider _legacy = null!;
    private ServiceProvider _cached = null!;

    [GlobalSetup]
    public void Setup()
    {
        _dataSource = NpgsqlDataSource.Create("Host=unused");
        var legacy = Services(_dataSource);
        // Reproduce the previous factory, including snapshot validation and SQL generation per scope.
        legacy.AddScoped<EntityFrameworkCoreOutbox>(static provider =>
        {
            var configuration = new PostgreSqlOutboxConfiguration(
                provider.GetRequiredService<IOptionsSnapshot<EntityFrameworkCoreOutboxOptions>>().Value,
                workers: provider.GetServices<PostgreSqlSchedulingRegistration>());
            var (unordered, ordered) = configuration.RegisteredScheduling;
            return new(unordered, ordered);
        });
        _legacy = legacy.BuildServiceProvider();
        _cached = Services(_dataSource).BuildServiceProvider();
        _ = Resolve(_legacy);
        _ = Resolve(_cached);
    }

    private static IServiceCollection Services(NpgsqlDataSource dataSource)
    {
        var services = new ServiceCollection().AddRelayerEntityFrameworkCoreOutbox();
        services.AddSingleton(new PostgreSqlSchedulingRegistration(dataSource, null, "relayer_"));
        return services;
    }

    [Benchmark(Baseline = true)]
    public bool PreviousFactory()
    {
        return Resolve(_legacy);
    }

    [Benchmark]
    public bool CachedCapabilities()
    {
        return Resolve(_cached);
    }

    private static bool Resolve(ServiceProvider provider)
    {
        using var scope = provider.CreateScope();
        return scope.ServiceProvider.GetRequiredService<IOutboxEnlistment>().SupportsScheduling;
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _legacy.Dispose();
        _cached.Dispose();
        _dataSource.Dispose();
    }
}

[MemoryDiagnoser]
public class OutboxWriterScopeBenchmarks
{
    private readonly SqlServerOutboxBatch.CompletedReads _reads = new();
    private readonly InMemoryTransport _transport = new("events", new Dictionary<string, InMemoryEndpointOptions>());
    private readonly NpgsqlDataSource _source = NpgsqlDataSource.Create("Host=unused;Database=orders;Pooling=false");
    private readonly MySqlDataSource _mysql = new("Server=localhost;Database=orders");
    private readonly MySqlConnection _writer = new("Server=localhost;Database=orders;User ID=writer");
    private ServiceProvider _postgres = null!;
    private ServiceProvider _sqlServer = null!;
    private PostgreSqlTenantDispatcher _tenants = null!;
    private MySqlDirectDispatcher _dispatcher = null!;

    [GlobalSetup]
    public void Setup()
    {
        _postgres = new ServiceCollection().AddRelayerEntityFrameworkCoreOutbox().BuildServiceProvider();
        _sqlServer = new ServiceCollection().AddRelayerSqlServerOutbox().BuildServiceProvider();
        var entries = new PostgreSqlTenantStore[100];

        for (var i = 0; i < entries.Length; i++)
        {
            var options = new PostgreSqlOutboxOptions { Schema = $"store{i}" };
            entries[i] = new($"tenant{i}", _source, options);
        }

        _tenants = new(new Catalog(entries), new(), [_transport], NullLoggerFactory.Instance);
        _dispatcher = new(_mysql, new(), new(), [_transport], NullLogger<MySqlDirectDispatcher>.Instance);
        TenantLookup();
        ValidateWriter();
        ReadChunk();
    }

    [Benchmark]
    public object TenantLookup()
    {
        return _tenants.GetDispatcher("tenant99");
    }

    [Benchmark]
    public void ValidateWriter()
    {
        _dispatcher.ValidateConnection(_writer);
    }

    [Benchmark]
    public Task<int> ReadChunk()
    {
        return _reads.Get(4096);
    }

    [Benchmark]
    public void ConfigureContext()
    {
        using var scope = _postgres.CreateScope();
        new DbContextOptionsBuilder().AddRelayerOutbox(scope.ServiceProvider);
    }

    [Benchmark]
    public void ResolveSqlServer()
    {
        using var scope = _sqlServer.CreateScope();
        scope.ServiceProvider.GetRequiredService<SqlServerOutbox>();
    }

    [GlobalCleanup]
    public async Task Cleanup()
    {
        await _tenants.ReleaseAllAsync();
        _tenants.Dispose();
        _dispatcher.Dispose();
        _writer.Dispose();
        _mysql.Dispose();
        _source.Dispose();
        _postgres.Dispose();
        _sqlServer.Dispose();
        await _transport.DisposeAsync();
    }

    private sealed class Catalog(PostgreSqlTenantStore[] entries) : ITenantSource
    {
        public IReadOnlyList<PostgreSqlTenantStore> GetTenants()
        {
            return entries;
        }
    }
}
