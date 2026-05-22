using MassTransit;

namespace Awx.Messaging.Hosting;

public sealed class AwxMessagingBuilder
{
    public Action<IBusRegistrationConfigurator>? ConsumerRegistrations { get; set; }
    public Action<IBusRegistrationContext, IRabbitMqBusFactoryConfigurator>? EndpointConfig { get; set; }
}
