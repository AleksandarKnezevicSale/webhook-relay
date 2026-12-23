using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using RabbitMQ.Client;
using Testcontainers.PostgreSql;
using Testcontainers.RabbitMq;
using WebhookRelay.Core.Persistence;
using WebhookRelay.Worker;
using WireMock.Server;

[assembly: AssemblyFixture(typeof(WebhookRelay.Tests.Integration.RelayFixture))]
// The tests share one broker and one dead-letter queue; running them one at a time keeps assertions simple.
[assembly: Xunit.v3.Parallelization(Mode = Xunit.Sdk.ParallelMode.None)]

namespace WebhookRelay.Tests.Integration;

/// <summary>
/// The whole system, for real, once per test run:
///   - PostgreSQL and RabbitMQ in throwaway Docker containers (Testcontainers),
///   - the API in memory (WebApplicationFactory),
///   - the worker as a real generic host with the same DI as production (AddRelayWorker),
///   - WireMock as the webhook receiver, so each test decides how the receiver answers.
/// Nothing is mocked inside our own code: the tests go through HTTP, the database and the broker.
/// </summary>
public sealed class RelayFixture : IAsyncLifetime
{
    /// <summary>Short delays so the retry and dead-letter tests finish in seconds.</summary>
    public const string RetrySchedule = "1s,2s";

    private readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();
    private readonly RabbitMqContainer _rabbit = new RabbitMqBuilder("rabbitmq:4-alpine").Build();
    private WebApplicationFactory<Program>? _api;
    private IHost? _worker;

    public WireMockServer Receiver { get; } = WireMockServer.Start();
    public HttpClient Api { get; private set; } = null!;
    public IConnectionFactory Rabbit { get; private set; } = null!;
    public string DbConnectionString => _postgres.GetConnectionString();

    public async ValueTask InitializeAsync()
    {
        await Task.WhenAll(_postgres.StartAsync(), _rabbit.StartAsync());

        _api = new WebApplicationFactory<Program>().WithWebHostBuilder(b =>
        {
            b.UseSetting("ConnectionStrings:Relay", DbConnectionString);
            b.UseSetting("Database:MigrateOnStartup", "true");
            b.UseSetting("OTEL_EXPORTER_OTLP_ENDPOINT", ""); // spans are created, but not exported anywhere
        });
        Api = _api.CreateClient(); // starts the API, which applies the migrations

        var builder = Host.CreateApplicationBuilder();
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["ConnectionStrings:Relay"] = DbConnectionString,
            ["ConnectionStrings:RabbitMq"] = _rabbit.GetConnectionString(),
            ["Retry:Schedule"] = RetrySchedule,
            ["Outbox:IdleDelay"] = "00:00:00.100",
            ["OTEL_EXPORTER_OTLP_ENDPOINT"] = "",
        });
        builder.Services.AddRelayWorker(builder.Configuration);
        _worker = builder.Build();
        await _worker.StartAsync();

        Rabbit = new ConnectionFactory { Uri = new Uri(_rabbit.GetConnectionString()) };
    }

    /// <summary>A fresh DbContext on the test database, for setting up or checking state directly.</summary>
    public RelayDbContext CreateDb()
    {
        var services = new ServiceCollection()
            .AddDbContext<RelayDbContext>(o => Microsoft.EntityFrameworkCore.NpgsqlDbContextOptionsBuilderExtensions.UseNpgsql(o, DbConnectionString))
            .BuildServiceProvider();
        return services.GetRequiredService<RelayDbContext>();
    }

    public async ValueTask DisposeAsync()
    {
        if (_worker is not null)
        {
            await _worker.StopAsync();
            _worker.Dispose();
        }
        if (_api is not null) await _api.DisposeAsync();
        Receiver.Stop();
        Receiver.Dispose();
        await _rabbit.DisposeAsync();
        await _postgres.DisposeAsync();
    }
}
