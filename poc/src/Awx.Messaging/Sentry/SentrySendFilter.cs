using MassTransit;
using Sentry;

namespace Awx.Messaging.Sentry;

public sealed class SentrySendFilter<T> : IFilter<SendContext<T>>
    where T : class
{
    public void Probe(ProbeContext context) =>
        context.CreateFilterScope("sentry-send");

    public async Task Send(SendContext<T> ctx, IPipe<SendContext<T>> next)
    {
        using (SentrySdk.PushScope())
        {
            SentrySdk.ConfigureScope(s =>
            {
                s.SetTag("messaging.system",    "rabbitmq");
                s.SetTag("messaging.operation", "send");
                s.SetTag("tenant.id",           ctx.Headers.Get<string>("awx.tenant-id") ?? "");
                s.SetTag("message.name",        ctx.Headers.Get<string>("awx.message-name") ?? typeof(T).Name);
                s.SetTag("message.version",     ctx.Headers.Get<string>("awx.schema-version") ?? "");
                s.SetTag("producer",            ctx.Headers.Get<string>("awx.producer") ?? "");
                s.SetTag("correlation.id",      ctx.CorrelationId?.ToString() ?? "");
                s.SetTag("message.id",          ctx.MessageId?.ToString() ?? "");
                s.SetExtra("entity.id",         ctx.Headers.Get<string>("awx.entity-id") ?? "");
                s.SetExtra("entity.version",    ctx.Headers.Get<string>("awx.entity-version") ?? "");
                s.SetExtra("destination",       ctx.DestinationAddress?.ToString() ?? "");
            });

            await next.Send(ctx);
        }
    }
}
