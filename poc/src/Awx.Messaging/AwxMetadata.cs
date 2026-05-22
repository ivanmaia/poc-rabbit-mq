namespace Awx.Messaging;

public sealed record AwxMetadata(
    string TenantId,
    string Name,
    int SchemaVersion,
    string Producer,
    string? EntityId = null,
    long? EntityVersion = null);
