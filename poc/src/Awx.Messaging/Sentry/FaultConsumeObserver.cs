using MassTransit;
using Microsoft.Extensions.Logging;
using Sentry;

namespace Awx.Messaging.Sentry;

public sealed class FaultConsumeObserver(ILogger<FaultConsumeObserver> logger)
    : IConsumeObserver
{
    public Task PreConsume<T>(ConsumeContext<T> context) where T : class
        => Task.CompletedTask;

    public Task PostConsume<T>(ConsumeContext<T> context) where T : class
        => Task.CompletedTask;

    public Task ConsumeFault<T>(ConsumeContext<T> context, Exception exception)
        where T : class
    {
        logger.LogError(exception,
            "Consumer fault for message {MessageName} id={MessageId}",
            context.Headers.Get<string>("awx.message-name") ?? typeof(T).Name,
            context.MessageId);

        SentrySdk.CaptureException(exception, scope =>
        {
            scope.Level = SentryLevel.Error;
            scope.SetTag("dlq",          "true");
            scope.SetTag("message.name", context.Headers.Get<string>("awx.message-name")
                                         ?? typeof(T).Name);
            scope.SetTag("tenant.id",    context.Headers.Get<string>("awx.tenant-id") ?? "");
            scope.SetExtra("message.id", context.MessageId?.ToString() ?? "");
        });

        return Task.CompletedTask;
    }
}
