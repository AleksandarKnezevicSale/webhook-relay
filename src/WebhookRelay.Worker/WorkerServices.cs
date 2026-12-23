using RabbitMQ.Client;
using WebhookRelay.Core.Messaging;
using WebhookRelay.Core.Observability;
using WebhookRelay.Core.Persistence;
using WebhookRelay.Worker.Delivery;
using WebhookRelay.Worker.Outbox;

namespace WebhookRelay.Worker;

public static class WorkerServices
{
    /// <summary>
    /// Everything the worker needs, in one method, so Program.cs and the integration tests build the exact same
    /// service graph. Tests only swap the configuration (container connection strings, short retry delays).
    /// </summary>
    public static IServiceCollection AddRelayWorker(this IServiceCollection services, IConfiguration config)
    {
        services.AddDbContext<RelayDbContext>(o => o.UseRelayDatabase(config.GetConnectionString("Relay")));
        services.AddRelayTelemetry(config, "webhook-relay-worker");
        services.AddSingleton<IConnectionFactory>(_ => new ConnectionFactory
        {
            Uri = new Uri(config.GetConnectionString("RabbitMq")!),
            AutomaticRecoveryEnabled = true,
        });
        services.AddSingleton(TimeProvider.System);

        services.Configure<OutboxOptions>(config.GetSection("Outbox"));
        services.Configure<RetryOptions>(config.GetSection("Retry"));
        services.AddHostedService<OutboxPublisher>();

        // Typed HttpClient via IHttpClientFactory: pooled handlers (no socket exhaustion) and a hard timeout,
        // so one slow receiver cannot block a consumer slot forever.
        services.AddHttpClient<WebhookSender>(c =>
        {
            c.Timeout = TimeSpan.FromSeconds(10);
            c.DefaultRequestHeaders.UserAgent.ParseAdd("WebhookRelay/1.0");
        });
        services.AddHostedService<DeliveryConsumer>();
        return services;
    }
}
