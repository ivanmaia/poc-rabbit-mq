using Awx.Messaging.Sentry;
using MassTransit;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using OpenTelemetry.Trace;

namespace Awx.Messaging.Hosting;

public static class AwxMessagingServiceCollectionExtensions
{
    public static IServiceCollection AddAwxMessaging<TDbContext>(
        this IServiceCollection services,
        IConfiguration config,
        Action<AwxMessagingBuilder>? configure = null)
        where TDbContext : DbContext
    {
        var builder = new AwxMessagingBuilder();
        configure?.Invoke(builder);

        services.AddOpenTelemetry()
            .WithTracing(t => t
                .AddSource("MassTransit")
                .AddSource("MassTransit.Outbox")
                .AddAspNetCoreInstrumentation()
                .AddHttpClientInstrumentation()
                .AddNpgsql()
                .AddConsoleExporter());  // console exporter para visibilidade no POC

        services.AddMassTransit(x =>
        {
            x.AddEntityFrameworkOutbox<TDbContext>(o =>
            {
                o.UsePostgres();
                o.UseBusOutbox();
                o.QueryDelay               = TimeSpan.FromSeconds(5);
                o.DuplicateDetectionWindow = TimeSpan.FromMinutes(30);
            });

            x.AddConsumeObserver<FaultConsumeObserver>();

            builder.ConsumerRegistrations?.Invoke(x);

            x.UsingRabbitMq((ctx, cfg) =>
            {
                cfg.Host(config["RabbitMq:Host"]!, h =>
                {
                    h.Username(config["RabbitMq:Username"]!);
                    h.Password(config["RabbitMq:Password"]!);
                    h.PublisherConfirmation = true;
                });

                cfg.UseConsumeFilter(typeof(AwxHeadersValidationFilter<>), ctx);
                cfg.UseConsumeFilter(typeof(SentryConsumeFilter<>),        ctx);
                cfg.UsePublishFilter(typeof(SentryPublishFilter<>),        ctx);
                cfg.UseSendFilter(typeof(SentrySendFilter<>),              ctx);

                if (builder.EndpointConfig is not null)
                    builder.EndpointConfig.Invoke(ctx, cfg);
                else
                    cfg.ConfigureEndpoints(ctx);
            });
        });

        services.AddSingleton<AwxResilientPublisher>();

        return services;
    }
}
