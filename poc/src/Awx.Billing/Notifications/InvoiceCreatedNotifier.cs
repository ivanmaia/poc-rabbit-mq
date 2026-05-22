using Awx.Billing.Models;
using Awx.Contracts.Billing;
using Awx.Messaging;

namespace Awx.Billing.Notifications;

// Demonstra o caminho não-crítico: direct publish via AwxResilientPublisher (Polly v8).
// Usa IBus internamente — não participa do Outbox mesmo quando há DbContext em escopo.
public sealed class InvoiceCreatedNotifier(AwxResilientPublisher publisher)
{
    public Task NotifyAsync(Invoice invoice, CancellationToken ct)
        => publisher.PublishAsync(
            new InvoiceCreated(invoice.Id, invoice.OrderId, invoice.Amount, invoice.TenantId),
            new AwxMetadata(
                TenantId:      invoice.TenantId,
                Name:          "billing.invoice.created.v1",
                SchemaVersion: 1,
                Producer:      "awx.billing",
                EntityId:      invoice.Id.ToString()),
            ct);
}
