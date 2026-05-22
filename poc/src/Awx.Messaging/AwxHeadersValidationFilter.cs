using MassTransit;

namespace Awx.Messaging;

public sealed class AwxHeadersValidationFilter<T> : IFilter<ConsumeContext<T>>
    where T : class
{
    private static readonly string[] Required =
    [
        "awx.tenant-id",
        "awx.message-name",
        "awx.schema-version",
        "awx.producer"
    ];

    public void Probe(ProbeContext context) =>
        context.CreateFilterScope("awx-headers");

    public async Task Send(ConsumeContext<T> ctx, IPipe<ConsumeContext<T>> next)
    {
        var missing = Required
            .Where(h => ctx.Headers.Get<string>(h) is null)
            .ToArray();

        if (missing.Length > 0)
            throw new PermanentFailureException(
                $"Headers AWX obrigatórios ausentes: {string.Join(", ", missing)}");

        await next.Send(ctx);
    }
}
