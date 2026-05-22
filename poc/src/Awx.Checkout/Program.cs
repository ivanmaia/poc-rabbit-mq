using Awx.Checkout;
using Awx.Checkout.Handlers;
using Awx.Checkout.Models;
using Awx.Messaging.Hosting;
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

builder.Services.AddScoped<CreateOrderHandler>();

builder.Services.AddAwxMessaging<AppDbContext>(builder.Configuration);

var app = builder.Build();

// Garante que o schema existe (POC — em produção usar migrations)
using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
    await db.Database.EnsureCreatedAsync();
}

app.MapGet("/orders", async (AppDbContext db) =>
    await db.Orders.OrderByDescending(o => o.CreatedAt).ToListAsync());

app.MapPost("/orders", async (CreateOrderRequest req, CreateOrderHandler handler, CancellationToken ct) =>
{
    var order = await handler.HandleAsync(req, ct);
    return Results.Created($"/orders/{order.Id}", new
    {
        order.Id,
        order.CustomerId,
        order.TotalAmount,
        order.TenantId,
        order.CreatedAt
    });
});

app.MapGet("/orders/{id:guid}", async (Guid id, AppDbContext db) =>
{
    var order = await db.Orders.FindAsync(id);
    return order is null ? Results.NotFound() : Results.Ok(order);
});

app.Run();
