using MassTransit;

namespace Awx.Messaging;

/// <summary>
/// Indica falha definitiva — não deve entrar em ciclo de retry.
/// Configurar com r.Ignore&lt;PermanentFailureException&gt;() em cada UseMessageRetry.
/// </summary>
public sealed class PermanentFailureException : MassTransitException
{
    public PermanentFailureException(string message) : base(message) { }
    public PermanentFailureException(string message, Exception innerException) : base(message, innerException) { }
}
