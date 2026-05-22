using Awx.Billing.Models;
using Awx.Billing.Notifications;
using Awx.Contracts.Checkout;
using MassTransit;

namespace Awx.Billing.Consumers;

public sealed class OrderCreatedConsumer(
    AppDbContext db,
    InvoiceCreatedNotifier notifier,
    ILogger<OrderCreatedConsumer> logger)
    : IConsumer<OrderCreated>
{
    public async Task Consume(ConsumeContext<OrderCreated> ctx)
    {
        var tenantId      = ctx.Headers.Get<string>("awx.tenant-id")!;
        var messageName   = ctx.Headers.Get<string>("awx.message-name")!;
        var schemaVersion = int.TryParse(ctx.Headers.Get<string>("awx.schema-version"), out var sv) ? sv : 0;

        logger.LogInformation(
            "Processing {MessageName} v{Version} — orderId={OrderId} tenant={TenantId}",
            messageName, schemaVersion, ctx.Message.OrderId, tenantId);

        var invoice = new Invoice(
            Guid.CreateVersion7(),
            ctx.Message.OrderId,
            ctx.Message.TotalAmount,
            tenantId);

        db.Invoices.Add(invoice);

        // Publica InvoiceCreated (não-crítico) via AwxResilientPublisher dentro do consumer.
        // Como usa IBus internamente (não IPublishEndpoint), não entra no Outbox desta transação.
        await notifier.NotifyAsync(invoice, ctx.CancellationToken);

        // InboxState + Invoice vão no mesmo commit — MassTransit garante atomicidade.
        await db.SaveChangesAsync(ctx.CancellationToken);
    }
}
