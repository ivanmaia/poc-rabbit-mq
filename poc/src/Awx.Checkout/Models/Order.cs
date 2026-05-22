namespace Awx.Checkout.Models;

public sealed class Order
{
    public Guid           Id          { get; private set; }
    public string         CustomerId  { get; private set; } = default!;
    public decimal        TotalAmount { get; private set; }
    public string         TenantId    { get; private set; } = default!;
    public DateTimeOffset CreatedAt   { get; private set; }

    private Order() { }

    public Order(Guid id, string customerId, decimal totalAmount, string tenantId)
    {
        Id          = id;
        CustomerId  = customerId;
        TotalAmount = totalAmount;
        TenantId    = tenantId;
        CreatedAt   = DateTimeOffset.UtcNow;
    }
}
