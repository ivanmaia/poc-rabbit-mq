using MassTransit;

namespace Awx.Contracts.Billing;

[MessageUrn("billing.invoice.created.v1")]
public sealed record InvoiceCreated(
    Guid    InvoiceId,
    Guid    OrderId,
    decimal Amount,
    string  TenantId);
