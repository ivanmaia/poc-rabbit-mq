using MassTransit;
using Microsoft.Extensions.Logging;
using Polly;
using Polly.Retry;

namespace Awx.Messaging;

public sealed record RetryOptions(
    int RetryCount = 3,
    TimeSpan? InitialBackoff = null)
{
    public static readonly RetryOptions Default = new();
    public static readonly RetryOptions None    = new(RetryCount: 0);

    internal TimeSpan ResolvedInitialBackoff =>
        InitialBackoff ?? TimeSpan.FromMilliseconds(250);
}

public sealed class AwxResilientPublisher(
    IBus bus,
    ILogger<AwxResilientPublisher> logger)
{
    public Task PublishAsync<T>(
        T message, AwxMetadata meta, CancellationToken ct = default) where T : class
        => PublishAsync(message, meta, RetryOptions.Default, ct);

    public async Task PublishAsync<T>(
        T message, AwxMetadata meta, RetryOptions options,
        CancellationToken ct = default) where T : class
    {
        var pipeline = BuildPipeline(options);

        try
        {
            await pipeline.ExecuteAsync(
                async c => await bus.PublishAwx(message, meta, c), ct);
        }
        catch (Exception ex)
        {
            logger.LogError(ex,
                "Failed to publish non-critical message {MessageName} after retries",
                meta.Name);
        }
    }

    private ResiliencePipeline BuildPipeline(RetryOptions options)
    {
        if (options.RetryCount <= 0)
            return ResiliencePipeline.Empty;

        var initial = options.ResolvedInitialBackoff;

        return new ResiliencePipelineBuilder()
            .AddRetry(new RetryStrategyOptions
            {
                MaxRetryAttempts = options.RetryCount,
                BackoffType      = DelayBackoffType.Exponential,
                Delay            = initial,
                UseJitter        = true,
                ShouldHandle     = static args =>
                    args.Outcome.Exception is MassTransitException e && IsTransient(e)
                        ? new ValueTask<bool>(true)
                        : new ValueTask<bool>(false),
                OnRetry          = args =>
                {
                    logger.LogWarning(args.Outcome.Exception,
                        "Retry {Attempt} after {Delay}ms publishing message",
                        args.AttemptNumber + 1,
                        args.RetryDelay.TotalMilliseconds);
                    return ValueTask.CompletedTask;
                }
            })
            .Build();
    }

    // Exclui erros de configuração que nunca vão se resolver com retry
    private static bool IsTransient(MassTransitException ex) =>
        ex is not (ConfigurationException or PermanentFailureException);
}
