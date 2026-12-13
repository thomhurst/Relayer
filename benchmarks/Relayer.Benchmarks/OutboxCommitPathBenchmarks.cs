using System.Data;
using System.Data.Common;
using BenchmarkDotNet.Attributes;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Relayer.Outbox.EntityFrameworkCore;
using Relayer.Outbox.SqlServer;
using Relayer.Transports;

namespace Relayer.Benchmarks;

// Isolate interceptor callbacks and post-commit buffer work from database and EF change tracking costs.
[MemoryDiagnoser]
public class OutboxCommitPathBenchmarks
{
    private readonly DbContext _context = new(new DbContextOptionsBuilder().UseNpgsql("Host=unused").Options);
    private readonly EntityFrameworkCoreOutbox _outbox = new();
    private readonly PostgreSqlOutboxConfiguration _configuration = new(new());
    private readonly Transaction _transaction = new();
    private readonly SqlServerBufferedMessage _sql = new();
    private readonly OutboxRecord _record = new(Guid.CreateVersion7(), "events", "order",
        new OutgoingMessage("orders", new byte[256], new KeyValuePair<string, WireString>[] { new("ce_type", new("order")), new("custom", new("abc")) }), DateTimeOffset.UtcNow);
    private DbContextEventData _saving = null!;
    private SaveChangesCompletedEventData _saved = null!;
    private OutboxSaveChangesInterceptor _interceptor = null!;

    [GlobalSetup]
    public async Task Setup()
    {
        _saving = new(null!, null!, _context);
        _saved = new(null!, null!, _context, 1);
        _interceptor = new(_outbox, _configuration, null!);
        await RepeatedEmptySave();
    }

    [Benchmark]
    public async ValueTask FirstEmptySave()
    {
        using var scope = new EntityFrameworkCoreOutbox();
        await Save(new(scope, _configuration, null!));
    }

    [Benchmark]
    public ValueTask RepeatedEmptySave()
    {
        return Save(_interceptor);
    }

    private async ValueTask Save(OutboxSaveChangesInterceptor interceptor)
    {
        await interceptor.SavingChangesAsync(_saving, default);
        await interceptor.SavedChangesAsync(_saved, 1);
    }

    [Benchmark]
    public void PopulatedCommit()
    {
        _outbox.Started(_context, _configuration, _transaction, true);
        _outbox.Get(_context, _configuration).Add(_record, 1);
        _outbox.Committed(_transaction);
    }

    [Benchmark]
    public int SqlServerHeaders()
    {
        _sql.Copy(_record, 32);
        var count = _sql.ToMessage().Headers.Length;
        _sql.Clear();
        return count;
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _outbox.Dispose();
        _context.Dispose();
        _transaction.Dispose();
    }

    private sealed class Transaction : DbTransaction
    {
        public override IsolationLevel IsolationLevel => IsolationLevel.ReadCommitted;

        protected override DbConnection? DbConnection => null;

        public override void Commit()
        {
            throw new NotSupportedException();
        }

        public override void Rollback()
        {
            throw new NotSupportedException();
        }
    }
}
