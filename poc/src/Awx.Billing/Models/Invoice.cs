namespace Awx.Billing.Models;

public sealed class Invoice
{
    public Guid           Id          { get; private set; }
    public Guid           OrderId     { get; private set; }
    public decimal        Amount      { get; private set; }
    public string         TenantId    { get; private set; } = default!;
    public DateTimeOffset CreatedAt   { get; private set; }

    private Invoice() { }

    public Invoice(Guid id, Guid orderId, decimal amount, string tenantId)
    {
        Id        = id;
        OrderId   = orderId;
        Amount    = amount;
        TenantId  = tenantId;
        CreatedAt = DateTimeOffset.UtcNow;
    }
}
