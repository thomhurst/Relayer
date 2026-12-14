using System.Data.Common;
using System.Diagnostics;
using System.Text.Json.Serialization;
using DotNetCore.CAP;
using MassTransit;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using RabbitMQ.Client;
using Relayer;
using Relayer.Outbox.PostgreSql;
using Relayer.RabbitMQ;

namespace OutboxComparison;

[Message("benchmark.order")]
public sealed record Order([property: JsonPropertyName("id")] int Id,
    [property: JsonPropertyName("customer")] string Customer = "customer-1");

internal sealed class Orders(DbContextOptions<Orders> options) : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.AddInboxStateEntity();
        modelBuilder.AddOutboxMessageEntity();
        modelBuilder.AddOutboxStateEntity();
    }
}

internal sealed class Writers(string name, string connectionString, NpgsqlDataSource source, ConnectionFactory factory, string queue)
{
    private readonly Uri _destination = new("queue:" + queue);

    internal async Task<IHost> StartAsync()
    {
        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
        builder.Logging.ClearProviders();
        var services = builder.Services;

        switch (name)
        {
            case "relayer":
                await using (var schema = source.CreateCommand(PostgreSqlOutboxSchema.CreateScript()))
                {
                    await schema.ExecuteNonQueryAsync();
                }

                services.AddRelayer(bus =>
                {
                    bus.AddMessageTypesFromThisAssembly();
                    bus.RabbitMQ("orders", rabbit =>
                    {
                        rabbit.TopologyMode = TopologyMode.None;
                        rabbit.Options.Configure(options =>
                        {
                            options.ConnectionFactory = factory;
                            options.PublisherCount = 1;
                        });
                        rabbit.Send<Order>(queue);
                    });
                });
                services.AddRelayerPostgreSqlOutbox("orders");
                services.AddRelayerPostgreSqlDirectDispatch("orders", source, dispatchOptions: new()
                {
                    BatchSize = 1
                });
                services.AddRelayerPostgreSqlMaintenance("orders", source);
                break;

            case "cap":
                services.AddCap(options =>
                {
                    options.UsePostgreSql(connectionString);
                    options.UseRabbitMQ(rabbit =>
                    {
                        rabbit.ExchangeName = queue;
                        rabbit.PublishConfirms = true;
                        rabbit.ConnectionFactoryOptions = connection =>
                        {
                            connection.Uri = factory.Uri;
                            connection.AutomaticRecoveryEnabled = false;
                        };
                    });
                    options.EnablePublishParallelSend = false;
                });
                break;

            case "masstransit":
                services.AddDbContext<Orders>(options => options.UseNpgsql(source));
                services.AddMassTransit(bus =>
                {
                    bus.AddEntityFrameworkOutbox<Orders>(options =>
                    {
                        options.UsePostgres();
                        options.QueryDelay = TimeSpan.FromSeconds(1);
                        options.UseBusOutbox(delivery => delivery.MessageDeliveryLimit = 1);
                    });
                    bus.UsingRabbitMq((_, rabbit) =>
                    {
                        rabbit.Host(factory.HostName, (ushort)factory.Port, factory.VirtualHost, host =>
                        {
                            host.Username(factory.UserName);
                            host.Password(factory.Password);
                            host.PublisherConfirmation = true;
                        });
                        rabbit.ConfigureJsonSerializerOptions(options =>
                        {
                            options.WriteIndented = false;
                            return options;
                        });
                        rabbit.UseRawJsonSerializer(isDefault: true);
                    });
                });
                break;

            default:
                throw new ArgumentException("Unknown outbox.", nameof(name));
        }

        var host = builder.Build();

        if (name == "masstransit")
        {
            await using var scope = host.Services.CreateAsyncScope();
            await scope.ServiceProvider.GetRequiredService<Orders>().Database.EnsureCreatedAsync();
        }

        await using var table = source.CreateCommand("CREATE TABLE orders (id integer PRIMARY KEY)");
        await table.ExecuteNonQueryAsync();

        if (name == "cap")
        {
            // CAP normally creates its tables on a background thread after host startup.
            await host.Services.GetRequiredService<IBootstrapper>().BootstrapAsync();
        }

        await host.StartAsync();
        return host;
    }

    internal async Task<long> WriteAsync(IServiceProvider provider, Order order, bool commit = true)
    {
        await using var scope = provider.CreateAsyncScope();
        var services = scope.ServiceProvider;

        if (name == "masstransit")
        {
            var db = services.GetRequiredService<Orders>();
            await using var transaction = await db.Database.BeginTransactionAsync();
            await InsertAsync(db.Database.GetDbConnection(), order.Id);
            var endpoint = await services.GetRequiredService<ISendEndpointProvider>().GetSendEndpoint(_destination);
            await endpoint.Send(order);
            await db.SaveChangesAsync();

            if (commit)
            {
                await transaction.CommitAsync();
            }

            return Stopwatch.GetTimestamp();
        }

        await using var connection = await source.OpenConnectionAsync();

        if (name == "cap")
        {
            var publisher = services.GetRequiredService<ICapPublisher>();
            using var transaction = await connection.BeginTransactionAsync(publisher);
            await InsertAsync(connection, order.Id);
            await publisher.PublishAsync(queue, order);

            if (commit)
            {
                await transaction.CommitAsync();
            }

            return Stopwatch.GetTimestamp();
        }

        var outbox = services.GetRequiredService<PostgreSqlOutbox>();
        await using var write = await outbox.BeginTransactionAsync(connection);
        await InsertAsync(write.Connection!, order.Id);
        await services.GetRequiredService<ISender>().SendAsync(order);

        if (commit)
        {
            await write.CommitAsync();
        }

        return Stopwatch.GetTimestamp();
    }

    // Npgsql enlists commands on the active connection automatically.
    private static async Task InsertAsync(DbConnection connection, int id)
    {
        await using var command = connection.CreateCommand();
        command.CommandText = "INSERT INTO orders VALUES (@id)";
        var parameter = command.CreateParameter();
        parameter.ParameterName = "id";
        parameter.Value = id;
        command.Parameters.Add(parameter);
        await command.ExecuteNonQueryAsync();
    }
}
