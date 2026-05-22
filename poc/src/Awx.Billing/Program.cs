using Awx.Billing;
using Awx.Billing.Consumers;
using Awx.Billing.Notifications;
using Awx.Messaging;
using Awx.Messaging.Hosting;
using MassTransit;
using Microsoft.EntityFrameworkCore;
using Sentry;
using Sentry.OpenTelemetry;

var builder = WebApplication.CreateBuilder(args);

builder.WebHost.UseSentry(o =>
{
    o.Dsn                = builder.Configuration["Sentry:Dsn"];
    o.Environment        = builder.Environment.EnvironmentName;
    o.TracesSampleRate   = 1.0;
    o.SendDefaultPii     = false;
    o.UseOpenTelemetry();
});

builder.Logging.AddSentry(o =>
{
    o.MinimumEventLevel      = LogLevel.Error;
    o.MinimumBreadcrumbLevel = LogLevel.Information;
});

builder.Services.AddDbContext<AppDbContext>(o =>
    o.UseNpgsql(builder.Configuration.GetConnectionString("Db")));

builder.Services.AddScoped<InvoiceCreatedNotifier>();

builder.Services.AddAwxMessaging<AppDbContext>(builder.Configuration, m =>
{
    m.ConsumerRegistrations = x =>
    {
        x.AddConsumer<OrderCreatedConsumer>();
    };

    m.EndpointConfig = (ctx, cfg) =>
    {
        // Endpoint crítico — quorum queue + retry com PermanentFailureException bypass + DLQ
        cfg.ReceiveEndpoint("billing.checkout.order.created.v1", e =>
        {
            e.SetQuorumQueue();
            e.PrefetchCount = 10;

            e.UseMessageRetry(r =>
            {
                r.Ignore<PermanentFailureException>();
                r.Exponential(5,
                    TimeSpan.FromSeconds(2),
                    TimeSpan.FromMinutes(2),
                    TimeSpan.FromSeconds(5));
            });

            e.UseDelayedRedelivery(r => r.Intervals(
                TimeSpan.FromMinutes(5),
                TimeSpan.FromMinutes(15),
                TimeSpan.FromHours(1)));

            e.ConfigureConsumer<OrderCreatedConsumer>(ctx);
        });
    };
});

var app = builder.Build();

using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
    await db.Database.EnsureCreatedAsync();
}

app.MapGet("/invoices", async (AppDbContext db) =>
    await db.Invoices.OrderByDescending(i => i.CreatedAt).ToListAsync());

app.MapGet("/invoices/{id:guid}", async (Guid id, AppDbContext db) =>
{
    var invoice = await db.Invoices.FindAsync(id);
    return invoice is null ? Results.NotFound() : Results.Ok(invoice);
});

app.Run();
