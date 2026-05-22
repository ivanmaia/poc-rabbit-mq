using Awx.Checkout.Models;
using Awx.Contracts.Checkout;
using Awx.Messaging;
using MassTransit;

namespace Awx.Checkout.Handlers;

public sealed record CreateOrderRequest(
    string  CustomerId,
    decimal TotalAmount,
    string  TenantId = "reserva-br");

public sealed class CreateOrderHandler(AppDbContext db, IPublishEndpoint publish)
{
    public async Task<Order> HandleAsync(CreateOrderRequest req, CancellationToken ct)
    {
        var order = new Order(Guid.CreateVersion7(), req.CustomerId, req.TotalAmount, req.TenantId);
        db.Orders.Add(order);

        // Mensagem crítica: publicação via Outbox — atomicidade com SaveChanges
        await publish.PublishAwx(
            new OrderCreated(order.Id, order.CustomerId, order.TotalAmount),
            new AwxMetadata(
                TenantId:      req.TenantId,
                Name:          "checkout.order.created.v1",
                SchemaVersion: 1,
                Producer:      "awx.checkout",
                EntityId:      order.Id.ToString(),
                EntityVersion: 1),
            ct);

        await db.SaveChangesAsync(ct);
        return order;
    }
}
