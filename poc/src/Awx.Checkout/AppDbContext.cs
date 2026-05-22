using Awx.Checkout.Models;
using MassTransit;
using Microsoft.EntityFrameworkCore;

namespace Awx.Checkout;

public sealed class AppDbContext(DbContextOptions<AppDbContext> opts) : DbContext(opts)
{
    public DbSet<Order> Orders => Set<Order>();

    protected override void OnModelCreating(ModelBuilder b)
    {
        b.AddInboxStateEntity();
        b.AddOutboxMessageEntity();
        b.AddOutboxStateEntity();

        b.Entity<Order>(e =>
        {
            e.HasKey(o => o.Id);
            e.Property(o => o.CustomerId).IsRequired().HasMaxLength(100);
            e.Property(o => o.TenantId).IsRequired().HasMaxLength(100);
            e.Property(o => o.TotalAmount).HasPrecision(18, 2);
        });

        base.OnModelCreating(b);
    }
}
