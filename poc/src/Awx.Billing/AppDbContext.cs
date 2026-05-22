using Awx.Billing.Models;
using MassTransit;
using Microsoft.EntityFrameworkCore;

namespace Awx.Billing;

public sealed class AppDbContext(DbContextOptions<AppDbContext> opts) : DbContext(opts)
{
    public DbSet<Invoice> Invoices => Set<Invoice>();

    protected override void OnModelCreating(ModelBuilder b)
    {
        b.AddInboxStateEntity();
        b.AddOutboxMessageEntity();
        b.AddOutboxStateEntity();

        b.Entity<Invoice>(e =>
        {
            e.HasKey(i => i.Id);
            e.Property(i => i.TenantId).IsRequired().HasMaxLength(100);
            e.Property(i => i.Amount).HasPrecision(18, 2);
        });

        base.OnModelCreating(b);
    }
}
