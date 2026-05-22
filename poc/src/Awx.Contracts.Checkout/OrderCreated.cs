using MassTransit;

namespace Awx.Contracts.Checkout;

[MessageUrn("checkout.order.created.v1")]
public sealed record OrderCreated(
    Guid    OrderId,
    string  CustomerId,
    decimal TotalAmount);
