using MassTransit;
using Sentry;

namespace Awx.Messaging.Sentry;

public sealed class SentryConsumeFilter<T> : IFilter<ConsumeContext<T>>
    where T : class
{
    public void Probe(ProbeContext context) =>
        context.CreateFilterScope("sentry");

    public async Task Send(ConsumeContext<T> ctx, IPipe<ConsumeContext<T>> next)
    {
        using (SentrySdk.PushScope())
        {
            SentrySdk.ConfigureScope(s =>
            {
                s.SetTag("messaging.system",  "rabbitmq");
                s.SetTag("tenant.id",         ctx.Headers.Get<string>("awx.tenant-id") ?? "");
                s.SetTag("message.name",      ctx.Headers.Get<string>("awx.message-name") ?? typeof(T).Name);
                s.SetTag("message.version",   ctx.Headers.Get<string>("awx.schema-version") ?? "");
                s.SetTag("producer",          ctx.Headers.Get<string>("awx.producer") ?? "");
                s.SetTag("correlation.id",    ctx.CorrelationId?.ToString() ?? "");
                s.SetTag("message.id",        ctx.MessageId?.ToString() ?? "");
                s.SetExtra("entity.id",       ctx.Headers.Get<string>("awx.entity-id") ?? "");
                s.SetExtra("entity.version",  ctx.Headers.Get<string>("awx.entity-version") ?? "");
                s.SetExtra("causation.id",    ctx.InitiatorId?.ToString() ?? "");
            });

            await next.Send(ctx);
        }
    }
}
