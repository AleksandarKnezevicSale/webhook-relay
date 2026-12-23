using System.Diagnostics;
using System.Text;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;

namespace WebhookRelay.Core.Observability;

/// <summary>
/// Distributed tracing: one trace follows an event from the HTTP request, through the outbox table and RabbitMQ,
/// to every webhook call, including retries.
///
/// The hard part is the two "gaps" where there is no HTTP call to carry the trace context:
///   1. API → outbox table → publisher: the request's traceparent is stored in outbox_messages.TraceParent.
///   2. publisher → RabbitMQ → consumer: the traceparent travels as an AMQP message header.
/// The format is W3C Trace Context ("00-{trace-id}-{span-id}-01"), the same header HttpClient sends,
/// so the receiver of the webhook gets it too and can continue the same trace.
/// </summary>
public static class RelayTelemetry
{
    public const string SourceName = "WebhookRelay";
    public static readonly ActivitySource Source = new(SourceName);

    public const string TraceParentHeader = "traceparent";
    public const string TraceStateHeader = "tracestate";

    public static IServiceCollection AddRelayTelemetry(this IServiceCollection services, IConfiguration config, string serviceName,
        Action<TracerProviderBuilder>? configure = null)
    {
        services.AddOpenTelemetry()
            .ConfigureResource(r => r.AddService(serviceName))
            .WithTracing(t =>
            {
                t.AddSource(SourceName).AddHttpClientInstrumentation().AddNpgsql();
                configure?.Invoke(t);
                // Export only when a collector is configured (Jaeger in docker-compose). Without one, spans are still
                // created, so trace ids still flow through headers and logs, they just are not sent anywhere.
                if (!string.IsNullOrWhiteSpace(config["OTEL_EXPORTER_OTLP_ENDPOINT"])) t.AddOtlpExporter();
            });
        return services;
    }

    /// <summary>
    /// UseNpgsql plus one tracing rule: only trace SQL that runs inside an operation we care about (a request, a delivery).
    /// Without the filter the outbox poller, which queries every second, would fill the trace store with empty traces.
    /// </summary>
    public static DbContextOptionsBuilder UseRelayDatabase(this DbContextOptionsBuilder options, string? connectionString)
        => options.UseNpgsql(connectionString, npgsql => npgsql.ConfigureDataSource(ds =>
            ds.ConfigureTracing(t => t.ConfigureCommandFilter(_ => Activity.Current is not null))));

    /// <summary>Writes the current trace context into message headers.</summary>
    public static void Inject(Activity? activity, IDictionary<string, object?> headers, string? fallbackTraceParent = null)
    {
        var traceParent = activity?.Id ?? fallbackTraceParent;
        if (traceParent is null) return;
        headers[TraceParentHeader] = traceParent;
        if (activity?.TraceStateString is { } state) headers[TraceStateHeader] = state;
    }

    /// <summary>Reads the trace context from message headers; an empty context (new trace) if there is none.</summary>
    public static ActivityContext Extract(IDictionary<string, object?>? headers)
        => ActivityContext.TryParse(Read(headers, TraceParentHeader), Read(headers, TraceStateHeader), isRemote: true, out var ctx) ? ctx : default;

    // AMQP delivers string headers as byte[].
    private static string? Read(IDictionary<string, object?>? headers, string key)
        => headers is not null && headers.TryGetValue(key, out var v)
            ? v switch { byte[] b => Encoding.UTF8.GetString(b), string s => s, _ => null }
            : null;
}
