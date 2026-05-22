using MassTransit;

namespace Awx.Messaging;

public static class AwxPublishExtensions
{
    public static Task PublishAwx<T>(
        this IPublishEndpoint endpoint,
        T message,
        AwxMetadata meta,
        CancellationToken ct = default) where T : class
        => endpoint.Publish(message, ctx =>
        {
            ctx.MessageId = Guid.CreateVersion7();
            ctx.Headers.Set("awx.tenant-id",      meta.TenantId);
            ctx.Headers.Set("awx.message-name",   meta.Name);
            ctx.Headers.Set("awx.schema-version", meta.SchemaVersion.ToString());
            ctx.Headers.Set("awx.producer",       meta.Producer);
            if (meta.EntityId is not null)
                ctx.Headers.Set("awx.entity-id", meta.EntityId);
            if (meta.EntityVersion is not null)
                ctx.Headers.Set("awx.entity-version", meta.EntityVersion.Value.ToString());
        }, ct);

    public static Task PublishAwx<T>(
        this IPublishEndpoint endpoint,
        T message,
        AwxMetadata meta,
        Action<PublishContext<T>> configureContext,
        CancellationToken ct = default) where T : class
        => endpoint.Publish(message, ctx =>
        {
            ctx.MessageId = Guid.CreateVersion7();
            ctx.Headers.Set("awx.tenant-id",      meta.TenantId);
            ctx.Headers.Set("awx.message-name",   meta.Name);
            ctx.Headers.Set("awx.schema-version", meta.SchemaVersion.ToString());
            ctx.Headers.Set("awx.producer",       meta.Producer);
            if (meta.EntityId is not null)
                ctx.Headers.Set("awx.entity-id", meta.EntityId);
            if (meta.EntityVersion is not null)
                ctx.Headers.Set("awx.entity-version", meta.EntityVersion.Value.ToString());
            configureContext(ctx);
        }, ct);

    public static Task SendAwx<T>(
        this ISendEndpoint endpoint,
        T message,
        AwxMetadata meta,
        CancellationToken ct = default) where T : class
        => endpoint.Send(message, ctx =>
        {
            ctx.MessageId = Guid.CreateVersion7();
            ctx.Headers.Set("awx.tenant-id",      meta.TenantId);
            ctx.Headers.Set("awx.message-name",   meta.Name);
            ctx.Headers.Set("awx.schema-version", meta.SchemaVersion.ToString());
            ctx.Headers.Set("awx.producer",       meta.Producer);
            if (meta.EntityId is not null)
                ctx.Headers.Set("awx.entity-id", meta.EntityId);
            if (meta.EntityVersion is not null)
                ctx.Headers.Set("awx.entity-version", meta.EntityVersion.Value.ToString());
        }, ct);
}
