# AWX Messaging — Stack Obrigatória

A stack abaixo é obrigatória para todo microsserviço novo do AWX. Não é permitido usar bibliotecas alternativas sem RFC aprovado.

| Item | Padrão |
| ---- | ------ |
| Runtime | .NET 10 (LTS) |
| Mensageria (lib) | **MassTransit** (transporte RabbitMQ) |
| Serialização | `System.Text.Json` (camelCase, UTC, ISO 8601) |
| Broker | RabbitMQ 3.13+ com plugins `delayed_message_exchange` e `consistent_hash_exchange` |
| Persistência | PostgreSQL 16+ |
| ORM | EF Core 10 |
| Observabilidade | OpenTelemetry (`ActivitySource`) + W3C Trace Context, com **Sentry** como backend (`Sentry.OpenTelemetry`) |
| ID de mensagem | UUID v7 via `Guid.CreateVersion7()` (.NET 9+) |
| Resiliência | **Polly v8** (`ResiliencePipeline`) |

## Por que MassTransit

* Outbox transacional integrado com EF Core.
* Retry, redelivery e DLQ configuráveis por consumer.
* Sagas e state machines nativos para coreografia/orquestração.
* OpenTelemetry integrado.
* Reduz código boilerplate e padroniza topologia entre squads.

## UUID v7 — gerador obrigatório

O .NET 10 oferece `Guid.CreateVersion7()` nativo (RFC 9562), que deve ser usado como gerador de `MessageId`. O `NewId` do MassTransit gera IDs ordenáveis por tempo, mas no formato COMB — **não é UUID v7 conforme RFC 9562**.

A forma confiável e portável de garantir UUID v7 é atribuir `ctx.MessageId` diretamente nos helpers `PublishAwx`/`SendAwx` (§5 do guia). Isso garante conformidade independentemente da versão do MassTransit instalada:

```csharp
ctx.MessageId = Guid.CreateVersion7();
```

> Essa atribuição ocorre dentro do delegate de configuração do `Publish`/`Send` — o valor sobrescreve qualquer formatter padrão do MassTransit. Todo `MessageId` gerado pelo AWX é, portanto, um UUID v7 válido e inspecionável por timestamp.
