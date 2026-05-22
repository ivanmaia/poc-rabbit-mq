# Guideline AWX para Eventos e Comandos — v4

> **Status:** v4 — aprovação pendente
> **Owner:** Tech Lead AWX
> **Última revisão:** 2026-05-21
> **Alterações v1 → v2:** Correções técnicas — ver changelog ao final.
> **Alterações v2 → v3:** Implementações de `SentryPublishFilter` e `SentrySendFilter` — ver changelog ao final.
> **Alterações v3 → v4:** Topologia migrada para mecanismo nativo do MassTransit — ver changelog ao final.

---

## 1. Objetivo

Definir um padrão simples e objetivo para implementação de mensagens assíncronas entre microsserviços do AWX, usando MassTransit sobre RabbitMQ, com Outbox em PostgreSQL.

Este guia cobre:

* [Stack obrigatória](tech-stack.md)
* Eventos e comandos
* Envelope padrão
* Outbox Pattern
* Idempotência (Inbox)
* Retry e backoff
* DLQ e parking lot
* Reprocessamento manual
* Ordenação por entidade
* Rastreabilidade (correlation, causation, trace)
* Contrato formal das mensagens
* Versionamento
* Topologia RabbitMQ

---

## 2. Stack obrigatória

Ver [tech-stack.md](tech-stack.md).

---

## 3. Conceitos básicos

No AWX, usamos RabbitMQ para dois tipos de mensagem:

| Tipo        | Significado                          | Exemplo                              |
| ----------- | ------------------------------------ | ------------------------------------ |
| **Evento**  | Algo que já aconteceu                | `checkout.order.created.v1`          |
| **Comando** | Pedido para outro serviço fazer algo | `invoice.invoice.issue.requested.v1` |

Regra simples:

```text
Evento é passado.
Comando é intenção.
Não misturar os dois.
```

### Exemplo de evento (mensagem como vai no broker)

```json
{
  "messageId": "01928f6a-7c3b-7a4e-9b1f-2d3e4f5a6b7c",
  "correlationId": "01928f6a-1111-7a4e-9b1f-2d3e4f5a6b7c",
  "sourceAddress": "rabbitmq://broker/awx.checkout",
  "destinationAddress": "rabbitmq://broker/checkout.order.created.v1",
  "messageType": ["urn:message:Awx.Contracts.Checkout:OrderCreated"],
  "sentTime": "2026-05-21T14:32:10.123Z",
  "headers": {
    "awx.tenant-id": "reserva-br",
    "awx.message-name": "checkout.order.created.v1",
    "awx.schema-version": "1",
    "awx.producer": "awx.checkout",
    "awx.entity-id": "order-7e8f1a2b",
    "awx.entity-version": "1"
  },
  "message": {
    "orderId": "7e8f1a2b-3c4d-5e6f-7a8b-9c0d1e2f3a4b",
    "customerId": "123",
    "totalAmount": 199.90
  }
}
```

### Exemplo de comando

```json
{
  "messageId": "01928f6a-8e5c-7a4e-9b1f-3d4e5f6a7b8c",
  "correlationId": "01928f6a-1111-7a4e-9b1f-2d3e4f5a6b7c",
  "initiatorId": "01928f6a-7c3b-7a4e-9b1f-2d3e4f5a6b7c",
  "sourceAddress": "rabbitmq://broker/awx.billing",
  "destinationAddress": "rabbitmq://broker/billing.invoice.invoice.issue.requested.v1",
  "messageType": ["urn:message:Awx.Contracts.Invoice:IssueInvoice"],
  "sentTime": "2026-05-21T14:32:11.456Z",
  "headers": {
    "awx.tenant-id": "reserva-br",
    "awx.message-name": "invoice.invoice.issue.requested.v1",
    "awx.schema-version": "1",
    "awx.producer": "awx.billing",
    "awx.entity-id": "order-7e8f1a2b"
  },
  "message": {
    "orderId": "7e8f1a2b-3c4d-5e6f-7a8b-9c0d1e2f3a4b",
    "invoiceType": "sale"
  }
}
```

> A estrutura externa (`messageId`, `correlationId`, `sentTime`, `messageType`, `headers`, `message`) é o envelope do MassTransit. O `message` é o DTO de negócio puro. Os campos AWX vão em `headers` com prefixo `awx.`. **Todos os headers AWX são serializados como string** — inclusive `awx.schema-version` e `awx.entity-version`. `initiatorId` é o `messageId` da mensagem que originou esta (causation). `traceparent` e `tracestate` são propagados como headers AMQP pelo OpenTelemetry e não aparecem no JSON acima. Veja §5 para o contrato completo.

Eventos podem ter vários consumidores.
Comandos devem ter um único dono claro para processar.

---

## 4. Dono da mensagem

O dono da mensagem é o microsserviço produtor. Quando a mensagem nasce no AWX, o dono é o próprio AWX.

O dono é responsável por:

* Nome da mensagem
* Contrato (DTO + JSON Schema)
* Versão e compatibilidade
* Semântica dos campos
* Documentação em `/docs/messages`
* Estratégia de evolução e sunset de versões antigas

---

## 5. Envelope (MassTransit + headers AWX)

O AWX usa o envelope nativo do MassTransit, estendido com headers padronizados de governança. A mensagem publicada no broker é o **DTO de negócio puro**; os campos de metadados ficam em `ctx.Headers` (mapeados para headers AMQP).

Não há `MessageEnvelope<TPayload>` custom — evita double-enveloping e duplicação de campos com o que o MassTransit já fornece.

### Campos do envelope nativo (MassTransit)

| Campo | Onde acessar no consumer | Origem |
| ----- | ------------------------ | ------ |
| Identificador da mensagem | `ctx.MessageId` (Guid) | MassTransit (UUID v7 via `Guid.CreateVersion7()`) |
| Correlação funcional | `ctx.CorrelationId` | Producer popula ou herda do `ctx.CorrelationId` em consumers |
| Causation | `ctx.InitiatorId` | MassTransit (`messageId` da mensagem que originou esta) |
| Quando ocorreu | `ctx.SentTime` (UTC) | MassTransit |
| Tipo da mensagem | `ctx.SupportedMessageTypes` | MassTransit |
| Endereço de origem / destino | `ctx.SourceAddress`, `ctx.DestinationAddress` | MassTransit |
| W3C `traceparent` / `tracestate` | Headers AMQP propagados pelo OTEL | OpenTelemetry instrumentation |

### Headers AWX (governança)

Adicionados no momento do `Publish`/`Send` e validados no consumer.

> **Importante:** Headers AMQP são sempre serializados como `string`. Ao gravar inteiros (ex: `awx.schema-version`, `awx.entity-version`), converta para string com `.ToString()`. Ao ler, faça parse explícito — não use `ctx.Headers.Get<int>()`, pois pode retornar null silenciosamente se o header foi gravado como string.

| Header | Tipo serializado | Obrigatório | Descrição |
| ------ | ---------------- | ----------- | --------- |
| `awx.tenant-id` | string | sim | identificador da marca/operação |
| `awx.message-name` | string | sim | ex: `checkout.order.created.v1` |
| `awx.schema-version` | string (número) | sim | ex: `"1"` |
| `awx.producer` | string | sim | ex: `awx.checkout` |
| `awx.entity-id` | string | quando ordenado | chave da entidade (usado em consistent hash) |
| `awx.entity-version` | string (número) | quando ordenado | versão da entidade (usado em idempotência por versão) |

Mensagens publicadas sem os headers obrigatórios são rejeitadas em CI (teste de contrato) e em runtime no consumer (filtro de validação envia para DLQ).

### Helper de publicação (pacote `Awx.Messaging`)

```csharp
public sealed record AwxMetadata(
    string TenantId,
    string Name,
    int SchemaVersion,
    string Producer,
    string? EntityId = null,
    long? EntityVersion = null);

public static class AwxPublishExtensions
{
    public static Task PublishAwx<T>(
        this IPublishEndpoint endpoint,
        T message,
        AwxMetadata meta,
        CancellationToken ct = default) where T : class
        => endpoint.Publish(message, ctx =>
        {
            ctx.MessageId = Guid.CreateVersion7();          // UUID v7 (§2)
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
            ctx.MessageId = Guid.CreateVersion7();          // UUID v7 (§2)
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
            ctx.MessageId = Guid.CreateVersion7();          // UUID v7 (§2)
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
```

### Filtro de validação no consumer

```csharp
public sealed class AwxHeadersValidationFilter<T> : IFilter<ConsumeContext<T>>
    where T : class
{
    private static readonly string[] Required =
    [
        "awx.tenant-id",
        "awx.message-name",
        "awx.schema-version",
        "awx.producer"
    ];

    public void Probe(ProbeContext context) =>
        context.CreateFilterScope("awx-headers");

    public async Task Send(ConsumeContext<T> ctx, IPipe<ConsumeContext<T>> next)
    {
        var missing = Required
            .Where(h => ctx.Headers.Get<string>(h) is null)
            .ToArray();

        if (missing.Length > 0)
            throw new PermanentFailureException(
                $"Headers AWX obrigatórios ausentes: {string.Join(", ", missing)}");

        await next.Send(ctx);
    }
}
```

> **`PermanentFailureException` não é do MassTransit.** Deve ser definida no pacote `Awx.Messaging`, herdando de `MassTransitException`:
>
> ```csharp
> public sealed class PermanentFailureException : MassTransitException
> {
>     public PermanentFailureException(string message) : base(message) { }
>     public PermanentFailureException(string message, Exception inner) : base(message, inner) { }
> }
> ```
>
> Só bypassa o retry quando configurada com `r.Ignore<PermanentFailureException>()` em cada `UseMessageRetry`. Sem esse wiring, o MassTransit fará retry normalmente. Veja §13 para a configuração obrigatória.

Registro global em `UsingRabbitMq`:

```csharp
cfg.UseConsumeFilter(typeof(AwxHeadersValidationFilter<>), ctx);
```

### Regras

* `MessageId` é UUID v7 via `Guid.CreateVersion7()` — configurar o formatter no MassTransit (§2).
* `SentTime` é sempre UTC.
* `awx.tenant-id` é obrigatório em **toda** mensagem publicada.
* `CorrelationId` é propagado por toda a jornada funcional — em consumers, o MassTransit propaga automaticamente para publicações subsequentes.
* `awx.entity-id` e `awx.entity-version` são obrigatórios quando a mensagem participa de fluxo ordenado (§14).
* `traceparent` / `tracestate` ficam **fora** dos headers AWX — são gerenciados pelo OpenTelemetry (§15).

---

## 6. Nomenclatura

O MassTransit cria automaticamente uma **exchange fanout** por tipo de mensagem. O AWX padroniza o nome dessa exchange via atributo `[MessageUrn]` no DTO do contrato, garantindo que coincida com o `awx.message-name` header e com os arquivos de documentação.

### Convenção de nomes — eventos (4 partes)

```text
{context}.{entity}.{action}.v{version}
```

Aplicado em: exchange criada pelo MassTransit, header `awx.message-name`, arquivo de documentação.

```text
checkout.order.created.v1
stock.reservation.confirmed.v1
invoice.invoice.issued.v1
shipping.shipment.dispatched.v1
```

> **Atenção:** mesmo quando contexto e entidade têm o mesmo nome (ex: `invoice.invoice.issued.v1`), as 4 partes são mantidas.

### Convenção de nomes — comandos (5 partes)

```text
{target-context}.{target-entity}.{action}.requested.v{version}
```

```text
invoice.invoice.issue.requested.v1
stock.reservation.reserve.requested.v1
```

> O segmento `requested` é fixo e obrigatório — faz parte das **5 partes** do padrão de comandos. Comandos são enviados via `ISendEndpoint` diretamente para a fila do consumer receptor — não publicados em exchange fanout.

### Configuração do nome da exchange no DTO

```csharp
// Awx.Contracts.Checkout/OrderCreated.cs
[MessageUrn("checkout.order.created.v1")]
public sealed record OrderCreated(
    Guid OrderId,
    string CustomerId,
    decimal TotalAmount);
```

Com isso, a exchange criada pelo MassTransit se chamará `checkout.order.created.v1`, coincidindo com o header `awx.message-name` e com `checkout.order.created.v1.md` na documentação.

### Exchanges de infraestrutura (IaC — não gerenciadas pelo MT)

```text
awx.dlx     (type=topic, durable=true)   -- dead letter exchange (broker-level)
awx.parking (type=topic, durable=true)   -- parking lot
```

> As exchanges de mensagem (`checkout.order.created.v1`, etc.) **não aparecem no IaC** — são criadas e gerenciadas pelo MassTransit.

### Nomenclatura de filas

```text
{consumer-service}.{message-name}        -- fila principal (criada pelo MT via ConfigureEndpoints)
{consumer-service}.{message-name}.dlq    -- dead letter queue (IaC, via x-dead-letter-exchange)
{consumer-service}.{message-name}.park   -- parking lot (IaC)
{consumer-service}.{message-name}_error  -- fila de erro do MassTransit (erros de consumer)
```

Exemplo:

```text
billing.checkout.order.created.v1
billing.checkout.order.created.v1.dlq
billing.checkout.order.created.v1.park
billing.checkout.order.created.v1_error
```

---

## 7. Topologia RabbitMQ

### Mecanismo nativo do MassTransit

O MassTransit gerencia automaticamente a topologia de mensageria ao registrar consumers. Para cada tipo de mensagem e consumer, o MT cria na inicialização do serviço:

1. Uma **exchange fanout** nomeada via `[MessageUrn]` no DTO (ex: `checkout.order.created.v1`)
2. A **fila** do consumer (ex: `billing.checkout.order.created.v1`)
3. O **binding** entre a exchange e a fila

Isso acontece inteiramente via `ConfigureEndpoints(ctx)` — sem nenhum código de topologia por tipo de mensagem. Múltiplos consumers em serviços distintos se vinculam à mesma exchange automaticamente.

```text
[Publisher]  bus.Publish<OrderCreated>(...)
                │
                ▼
   Exchange "checkout.order.created.v1"  (fanout — criada pelo MT)
        │               │               │
        ▼               ▼               ▼
  Queue                Queue           Queue
  "billing.            "shipping.      "analytics.
   checkout.            checkout.       checkout.
   order.               order.          order.
   created.v1"          created.v1"     created.v1"
  (billing svc)        (shipping svc)  (analytics svc)
```

Cada serviço declara apenas seu `ReceiveEndpoint` — o MT cuida do binding à exchange correta pelo tipo da mensagem.

### Responsabilidades: MassTransit vs IaC

| Recurso | Criado por | Observação |
| ------- | ---------- | ---------- |
| Exchange por tipo de mensagem (`checkout.order.created.v1`) | **MassTransit** | fanout, durable |
| Fila principal (`billing.checkout.order.created.v1`) | **MassTransit** | via `ReceiveEndpoint` |
| Fila `_error` (`billing.checkout.order.created.v1_error`) | **MassTransit** | automática por endpoint |
| Binding exchange → fila principal | **MassTransit** | automático |
| `awx.dlx` exchange | **IaC** | topic, durable |
| `awx.parking` exchange | **IaC** | topic, durable |
| Fila DLQ (`*.dlq`) | **IaC** | quorum + TTL 7d |
| Argumentos de quorum queue (`x-delivery-limit`, `x-dead-letter-exchange`) | **IaC** | aplicados via policy ou override na definição da fila |

> As exchanges de mensagem **não aparecem no IaC**. O IaC cobre apenas infraestrutura compartilhada e argumentos que o MassTransit não configura nativamente.

### Dois caminhos de DLQ — reconciliação obrigatória

No AWX coexistem dois mecanismos de DLQ com origens distintas. Ambos devem ser cobertos pelo `FaultConsumeObserver` (§15) e pelos alertas de §18:

| Mecanismo | Quando ocorre | Destino |
| --------- | ------------- | ------- |
| **MassTransit `_error`** | Consumer lança exceção após esgotar retries (ou `PermanentFailureException` imediatamente) | Fila `{queue}_error` — criada automaticamente pelo MT |
| **RabbitMQ DLX (`awx.dlx`)** | `x-delivery-limit` excedido no broker (mensagem nunca chegou ao consumer, ex.: worker inativo) | Fila `{queue}.dlq` — via `x-dead-letter-exchange` (IaC) |

O `FaultConsumeObserver` cobre o caminho `_error`. O caminho `*.dlq` deve ser monitorado via consumer dedicado na fila ou via métricas do management API (§18).

### Filas críticas

Tipo: **quorum queue**. Publisher confirms obrigatório.

```csharp
// MassTransit — declara a fila como quorum
e.SetQuorumQueue();
```

Argumentos adicionais aplicados via IaC (RabbitMQ policy ou `definitions.json`) sobre a fila criada pelo MT:

```text
x-delivery-limit          = 5
x-dead-letter-exchange    = awx.dlx
x-dead-letter-routing-key = {queue-name}
```

> O MassTransit cria a fila, mas não configura `x-delivery-limit` nem `x-dead-letter-exchange` nativamente. Esses argumentos são de responsabilidade do IaC — aplicados na mesma fila que o MT criou.

### Filas não-críticas

Tipo: **classic queue**, durável, persistente. Nenhuma configuração adicional de IaC necessária além do padrão do MT.

### DLQ (broker-level — IaC)

Argumentos da fila `*.dlq`:

```text
x-queue-type            = quorum
x-message-ttl           = 604800000   -- 7 dias
x-dead-letter-exchange  = awx.parking
```

### Fila de erro do MassTransit (`_error`)

Criada automaticamente pelo MT para cada `ReceiveEndpoint`. Contém mensagens que falharam após todos os retries ou receberam `PermanentFailureException`. Sem `x-dead-letter-exchange` — mensagens ficam nela aguardando drenagem manual.

### Parking lot

Mensagens que excedem 7 dias na DLQ broker-level ou são marcadas manualmente como "não reprocessáveis" vão para o parking lot. Drenagem exige decisão humana (ticket de operação).

### Declaração

O código de aplicação **não declara** exchanges de mensagem via IaC — o MassTransit é a fonte de verdade para exchanges e filas de mensagem. IaC cobre apenas infraestrutura compartilhada (`awx.dlx`, `awx.parking`, `*.dlq`) e argumentos de quorum queue. **Proibido** criar fila ad-hoc em produção.

---

## 8. Criticidade das mensagens

A criticidade define as garantias técnicas exigidas. Toda mensagem é classificada como **crítica** ou **não-crítica** no momento do desenho do contrato (§16), e a classificação é registrada na documentação.

### Mensagens críticas

Exemplos: financeiro, estoque, pedido, nota fiscal, expedição, status de pagamento.

Critério: a perda silenciosa da mensagem causa inconsistência de dados, perda de receita, ou exposição regulatória.

Obrigatório:

* Outbox Pattern (§9.1)
* Publisher confirms
* Mensagem persistente (`delivery_mode = 2`)
* Quorum queue durável
* Idempotência via `InboxState` do MassTransit
* DLQ broker-level (`*.dlq`) + `_error` do MassTransit + parking lot
* `CorrelationId` propagado
* Trace distribuído
* Alertas de profundidade de fila e idade (§18)

Regra:

```text
Mensagem crítica não pode ser perdida silenciosamente.
```

### Mensagens não-críticas

Exemplos: notificação para o cliente (e-mail, push, SMS), invalidação de cache, telemetria de comportamento, atualização de indicador de presença, broadcast informativo, eventos de UI/analytics.

Critério: a perda eventual de uma mensagem é aceitável — o sistema converge por reexecução, retry no usuário, ou a informação perdeu validade rapidamente.

Obrigatório:

* Envelope com headers AWX (§5) — `awx.tenant-id`, `awx.message-name`, `awx.schema-version`, `awx.producer`
* `CorrelationId` propagado
* Trace distribuído
* Idempotência via `InboxState` (mesma regra da crítica — duplicata é fato da entrega at-least-once)

Dispensado:

* Outbox Pattern — publica direto (§9.2)
* Publisher confirms (opcional)
* Quorum queue — basta classic queue durável
* DLQ obrigatória — opcional, depende do impacto

Regra:

```text
Mensagem não-crítica falha em silêncio é aceitável; falha em massa não é.
```

Alertas continuam aplicáveis pelos limites de §18 (taxa de erros, profundidade), mas com severidade mais baixa.

---

## 9. Publicação de mensagens

A publicação usa um de dois caminhos, conforme a criticidade (§8):

* **§9.1 Outbox** — mensagens críticas que acompanham mudança de estado no banco.
* **§9.2 Direct publish** — mensagens não-críticas, sem acoplamento transacional com banco.

Em ambos os caminhos, o helper `PublishAwx`/`SendAwx` (§5) é usado para garantir headers AWX obrigatórios.

---

### 9.1. Mensagens críticas — Outbox Pattern

Se a mensagem representa mudança de estado persistida no PostgreSQL, usar Outbox.

**Não fazer:**

```csharp
await db.SaveChangesAsync(ct);
await bus.Publish(message, ct); // sem garantia atômica
```

**Fazer (com MassTransit Outbox configurado e helper `PublishAwx`):**

```csharp
public sealed class CreateOrderHandler(
    AppDbContext db,
    IPublishEndpoint publish)
{
    public async Task HandleAsync(CreateOrderCommand cmd, CancellationToken ct)
    {
        var order = new Order(Guid.CreateVersion7(), cmd.CustomerId, cmd.TotalAmount, cmd.TenantId);
        db.Orders.Add(order);

        await publish.PublishAwx(
            new OrderCreated(order.Id, order.CustomerId, order.TotalAmount),
            new AwxMetadata(
                TenantId:      cmd.TenantId,
                Name:          "checkout.order.created.v1",
                SchemaVersion: 1,
                Producer:      "awx.checkout",
                EntityId:      order.Id.ToString(),
                EntityVersion: 1),
            ct);

        await db.SaveChangesAsync(ct);
        // EntityFrameworkOutbox: tudo em uma transação.
        // BusOutboxDeliveryService publica depois.
    }
}
```

> Não abrir transação manual com `BeginTransactionAsync` — o `EntityFrameworkOutbox` já controla atomicidade entre persistência do negócio e gravação na outbox.

### Configuração mínima do Outbox (Program.cs)

```csharp
services.AddMassTransit(x =>
{
    x.AddEntityFrameworkOutbox<AppDbContext>(o =>
    {
        o.UsePostgres();
        o.UseBusOutbox();
        o.QueryDelay              = TimeSpan.FromSeconds(5);   // polling a cada 5s (ver nota abaixo)
        o.DuplicateDetectionWindow = TimeSpan.FromMinutes(30);
    });

    x.UsingRabbitMq((ctx, cfg) =>
    {
        cfg.Host("rabbitmq://...", h => { h.PublisherConfirmation = true; });
        cfg.ConfigureEndpoints(ctx);
    });
});
```

> **QueryDelay:** valor de `5s` é o padrão recomendado em produção. Use `1s` somente em contextos onde latência mínima é crítica — valores muito baixos geram carga de polling contínua no PostgreSQL em alta escala.

### Tabelas Outbox e Inbox

As tabelas `OutboxMessage`, `OutboxState` e `InboxState` são entidades do MassTransit registradas no `DbContext`.

Registro no `DbContext`:

```csharp
protected override void OnModelCreating(ModelBuilder b)
{
    b.AddInboxStateEntity();
    b.AddOutboxMessageEntity();
    b.AddOutboxStateEntity();

    base.OnModelCreating(b);
}
```

### Worker da Outbox

* O `BusOutboxDeliveryService` do MassTransit lê pendentes em ordem de `SequenceNumber`, publica via `publisher confirm` e marca como entregue.
* Retry e backoff seguem o que está configurado em `AddEntityFrameworkOutbox`.
* Ordenação por entidade é resolvida no **consumo** via `consistent_hash_exchange` (ver §14), não na outbox.
* Linhas entregues são removidas pelo MassTransit conforme `DuplicateDetectionWindow`. Job adicional de arquivamento não é necessário.

---

### 9.2. Mensagens não-críticas — Direct publish

Quando a mensagem não acompanha mudança de estado no banco (notificação, telemetria, broadcast informativo), publicar direto via `IBus`, sem Outbox.

Use `IBus` injetado (não `IPublishEndpoint`) para garantir que a publicação **não** seja capturada pelo Outbox quando houver `DbContext` em escopo. A razão: dentro de um consumer ou handler com transação ativa, o `IPublishEndpoint` participa da unidade de trabalho do Outbox — o `IBus` não.

```csharp
public sealed class CustomerSignedUpNotifier(IBus bus)
{
    public Task NotifyAsync(CustomerSignedUp evt, string tenantId, CancellationToken ct)
        => bus.PublishAwx(
            evt,
            new AwxMetadata(
                TenantId:      tenantId,
                Name:          "marketing.customer.signed-up-notified.v1",
                SchemaVersion: 1,
                Producer:      "awx.marketing"),
            ct);
}
```

Características desse caminho:

* Publicação **imediata** — vai ao broker no momento da chamada.
* Falha de broker propaga exceção para o chamador.
* Sem garantia transacional com banco — não usar para mensagens que devem coexistir com `SaveChanges`.
* Headers AWX continuam obrigatórios (validados no consumer pelo `AwxHeadersValidationFilter`).
* `CorrelationId` e trace são propagados pelo MassTransit/OTEL normalmente.

Estratégia de resiliência (retry, timeout, circuit breaker) está em §10.2.

---

## 10. Retry no producer

A estratégia depende do caminho de publicação (§9):

* **§10.1** cobre o caminho Outbox (mensagens críticas).
* **§10.2** cobre o caminho Direct publish (mensagens não-críticas).

### 10.1. Retry no Outbox (mensagens críticas)

O `BusOutboxDeliveryService` aplica retry com backoff exponencial conforme `AddEntityFrameworkOutbox`. Configuração padrão sugerida:

```csharp
x.AddEntityFrameworkOutbox<AppDbContext>(o =>
{
    o.UsePostgres();
    o.UseBusOutbox();
    o.QueryDelay               = TimeSpan.FromSeconds(5);   // polling padrão
    o.DuplicateDetectionWindow = TimeSpan.FromMinutes(30);
});
```

> **Nota:** `IEntityFrameworkOutboxConfigurator` no MassTransit 8.x não expõe `MaxRetryDelay`. O controle de intervalo entre tentativas de entrega é feito internamente pelo `BusOutboxDeliveryService` com base no `QueryDelay`.

Mensagens que não são entregues permanecem em `OutboxMessage` e o worker continua tentando no próximo ciclo. Detecção de mensagens presas e disparo de alertas ficam em §18 (Monitoramento e Alertas).

### 10.2. Retry no Direct publish (mensagens não-críticas)

Sem Outbox, a resiliência é responsabilidade do código de publicação. Estratégia padrão: retry com backoff exponencial via **Polly v8** (`ResiliencePipeline`), encapsulado no `AwxResilientPublisher` do pacote `Awx.Messaging`.

Observabilidade é feita via `ILogger` (abstração padrão do .NET) — não acoplamos o código a um SDK específico. O sink `Logging.AddSentry` configurado em §15 promove `LogWarning` a breadcrumb e `LogError` a evento no Sentry. Se o backend mudar amanhã, o helper não muda.

```csharp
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
            // mensagem é não-crítica: não relança, mas o erro foi registrado.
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
                // Apenas MassTransitException transitória — exceções de broker subjacente
                // (ex: RabbitMQ.Client) já são encapsuladas pelo MassTransit neste tipo.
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

    // ConfigurationException: MassTransit.ConfigurationException (namespace MassTransit)
    // PermanentFailureException: definida em Awx.Messaging — falha definitiva de negócio/schema
    // SerializationException não existe no namespace MassTransit — não usar.
    private static bool IsTransient(MassTransitException ex) =>
        ex is not (ConfigurationException or PermanentFailureException);
}
```

Uso com política padrão:

```csharp
public sealed class CustomerSignedUpNotifier(AwxResilientPublisher publisher)
{
    public Task NotifyAsync(CustomerSignedUp evt, string tenantId, CancellationToken ct)
        => publisher.PublishAsync(
            evt,
            new AwxMetadata(
                TenantId:      tenantId,
                Name:          "marketing.customer.signed-up-notified.v1",
                SchemaVersion: 1,
                Producer:      "awx.marketing"),
            ct);
}
```

Uso com política customizada (5 tentativas, backoff inicial de 500ms):

```csharp
await publisher.PublishAsync(
    evt, meta,
    new RetryOptions(RetryCount: 5, InitialBackoff: TimeSpan.FromMilliseconds(500)),
    ct);
```

Uso sem retry (descartar imediatamente em caso de falha):

```csharp
await publisher.PublishAsync(evt, meta, RetryOptions.None, ct);
```

Política padrão (`RetryOptions.Default` — com jitter, valores aproximados):

| Tentativa | Delay base | Comportamento |
| --------- | ---------- | ------------- |
| 1         | ~250 ms    | + jitter aleatório |
| 2         | ~500 ms    | + jitter aleatório |
| 3         | ~1000 ms   | + jitter aleatório |

Após esgotar o retry:

* Falha é logada via `ILogger.LogError` — vira evento no Sentry pelo sink de §15 (entra nas regras de alerta de §18).
* **Seguir adiante** — a mensagem é não-crítica e não bloqueia o fluxo do producer.
* **Não usar `try/catch` engolindo a exceção sem registrar** — perda silenciosa é o que queremos evitar mesmo no regime não-crítico. O `AwxResilientPublisher` faz isso explicitamente em `LogError`.

Erros classificados como permanentes (serialização, configuração inválida, schema) não entram em retry — propagam direto pelo `LogError`.

#### Quando aumentar o retry

* Integrações com dependências externas instáveis (provedor de e-mail, gateway de SMS): passar `new RetryOptions(RetryCount: 5, InitialBackoff: TimeSpan.FromMilliseconds(500))`.
* Picos previsíveis de broker (deploy, manutenção): aumentar o `QueryDelay` no Outbox em vez de mexer no Direct publish.

#### Quando NÃO usar retry

Passar `RetryOptions.None`:

* Notificações com janela de validade muito curta (ex.: confirmação de OTP) — descartar imediatamente é melhor que entregar atrasado.
* Eventos de UI/analytics de alto volume — perda é aceitável; retry só amplifica carga em falha de broker.

---

## 11. Consumo de mensagens

Consumer usa manual ack (padrão MassTransit). Idempotência e transação são fornecidas pelo `EntityFrameworkOutbox` configurado em §9 — o MassTransit envolve o `Consume` em uma transação, grava em `InboxState` e, se a mesma mensagem chegar de novo dentro da `DuplicateDetectionWindow`, descarta sem reexecutar o handler.

Fluxo:

```text
1. MassTransit recebe a mensagem.
2. Abre transação e verifica InboxState (duplicata?).
3. Se já processada: descarta e ACK.
4. Se nova: executa o handler.
5. Persiste InboxState + alterações do negócio + outbox em uma única transação.
6. ACK após commit.
```

Regra fundamental:

```text
Toda escrita no negócio ocorre via DbContext do consumer.
MassTransit garante atomicidade entre InboxState + negócio + outbox.
ACK só depois do commit.
```

Se o commit falhar, o MassTransit redelivera. Se o ACK falhar após o commit, `InboxState` absorve a duplicata na próxima entrega.

### Exemplo de consumer

```csharp
public sealed class OrderCreatedConsumer(AppDbContext db)
    : IConsumer<OrderCreated>
{
    public async Task Consume(ConsumeContext<OrderCreated> ctx)
    {
        // Metadados AWX — ler como string e fazer parse explícito
        var tenantId      = ctx.Headers.Get<string>("awx.tenant-id")!;
        var messageName   = ctx.Headers.Get<string>("awx.message-name")!;
        var schemaVersion = int.TryParse(
            ctx.Headers.Get<string>("awx.schema-version"), out var sv) ? sv : 0;

        // Campos nativos do MassTransit
        var messageId     = ctx.MessageId!.Value;        // UUID v7
        var correlationId = ctx.CorrelationId;
        var causationId   = ctx.InitiatorId;
        var occurredAt    = ctx.SentTime;                // UTC

        // Negócio — usar tenantId para escopo de dados
        var invoice = new Invoice(
            Guid.CreateVersion7(),
            ctx.Message.OrderId, ctx.Message.TotalAmount, tenantId);
        db.Invoices.Add(invoice);

        // SaveChanges é envolvido pela transação do EntityFrameworkOutbox.
        // InboxState + negócio + outbox vão no mesmo commit.
        await db.SaveChangesAsync(ctx.CancellationToken);
    }
}
```

O DTO é o próprio `OrderCreated`, sem wrapper. A validação de headers obrigatórios é feita pelo `AwxHeadersValidationFilter` global (§5) — se um header estiver ausente, a mensagem nem chega ao handler.

> **Importante:** não abrir transação manualmente com `BeginTransactionAsync` dentro do consumer. O `EntityFrameworkOutbox` já controla a transação.

### Prefetch

| Cenário                        | `PrefetchCount` sugerido |
| ------------------------------ | ------------------------ |
| Consumer ordenado por entidade | 1                        |
| Consumer crítico normal        | 10                       |
| Consumer de alto throughput    | 32–64                    |

---

## 12. Idempotência — `InboxState`

Idempotência é fornecida pela tabela `InboxState` do MassTransit, registrada no `DbContext` em §9.

Configuração relevante em `AddEntityFrameworkOutbox`:

```csharp
o.DuplicateDetectionWindow = TimeSpan.FromMinutes(30);
```

* `InboxState` armazena `MessageId + ConsumerId` durante a janela de detecção.
* Janela padrão: 30 minutos. Aumentar para mensagens com retry de longo prazo (delayed redelivery).
* Linhas antigas são removidas automaticamente pelo MassTransit conforme a janela expira.
* Não é necessário job de limpeza nem particionamento manual.

Auditoria de mensagens consumidas (para investigação de incidentes ou análise por marca) deve ser feita via Sentry (§15), não no banco.

---

## 13. Falhas no consumer

### Erro transitório

Exemplos: timeout, deadlock, banco indisponível, dependência externa fora.

Ação: MassTransit `UseMessageRetry` com backoff exponencial. **Obrigatório** declarar `r.Ignore<PermanentFailureException>()` para que erros definitivos não entrem no ciclo de retry.

> **Prerequisito:** `UseDelayedRedelivery` requer o plugin `delayed_message_exchange` habilitado no broker (declarado na stack obrigatória em §2).

```csharp
cfg.UseMessageRetry(r =>
{
    r.Ignore<PermanentFailureException>(); // erro definitivo → _error imediatamente, sem retry
    r.Exponential(
        retryLimit:    5,
        minInterval:   TimeSpan.FromSeconds(2),
        maxInterval:   TimeSpan.FromMinutes(2),
        intervalDelta: TimeSpan.FromSeconds(5));
});

cfg.UseDelayedRedelivery(r => r.Intervals(   // requer plugin delayed_message_exchange (§2)
    TimeSpan.FromMinutes(5),
    TimeSpan.FromMinutes(15),
    TimeSpan.FromHours(1)));
```

### Erro definitivo

Exemplos: payload inválido, schema incompatível, regra de negócio inválida, envenenamento (poison), header AWX ausente.

Ação:

* Lançar `PermanentFailureException` (ou deixar o `AwxHeadersValidationFilter` lançar automaticamente para headers ausentes).
* Com `r.Ignore<PermanentFailureException>()` configurado, MassTransit envia direto para a fila `_error` sem retry.
* O `FaultConsumeObserver` (§15) captura o fault e materializa evento no Sentry automaticamente.

---

## 14. Ordenação

### Quando NÃO precisa de ordenação

Priorizar throughput: múltiplos consumers, processamento paralelo, `PrefetchCount` alto.

### Quando precisa de ordenação por entidade

Exemplos: pedido, estoque, nota fiscal, expedição.

Headers obrigatórios na publicação: `awx.entity-id` e `awx.entity-version` (via `AwxMetadata`). O `BusOutboxDeliveryService` publica em ordem de `SequenceNumber`, preservando a ordem do producer. A garantia de ordem no consumo é dada por uma das duas estratégias abaixo.

Validar `awx.entity-version` no consumer: se a versão recebida for menor ou igual à última processada para a entidade, descartar (idempotência por versão).

---

### Opção A — Single Active Consumer (padrão recomendado)

**Quando usar:** maioria dos casos. Uma instância ativa por vez; simples, sem IaC extra além do argumento de fila.

**Limitação:** não particiona horizontalmente — escala vertical apenas (uma instância ativa por fila). Para workloads que exigem particionamento por entidade com múltiplas instâncias paralelas, use a Opção B.

```csharp
cfg.ReceiveEndpoint("billing.checkout.order.created.v1", e =>
{
    e.SetQuorumQueue();
    e.PrefetchCount = 1;

    // Single Active Consumer: apenas uma instância processa por vez.
    // RabbitMQ 3.11+ com quorum queues.
    // IaC deve aplicar x-single-active-consumer = true na fila após o MT criá-la.
    e.QueueArguments["x-single-active-consumer"] = true;

    e.UseMessageRetry(r =>
    {
        r.Ignore<PermanentFailureException>();
        r.Exponential(5, TimeSpan.FromSeconds(2), TimeSpan.FromMinutes(2), TimeSpan.FromSeconds(5));
    });

    e.ConfigureConsumer<OrderCreatedConsumer>(ctx);
});
```

> `x-single-active-consumer` é um argumento imutável de fila — deve ser declarado via IaC na mesma fila criada pelo MT, ou configurado antes da primeira inicialização do serviço.

---

### Opção B — Consistent Hash Exchange (particionamento horizontal)

**Quando usar:** múltiplas instâncias do consumer precisam processar entidades diferentes em paralelo, cada instância tratando sua partição em ordem.

**Como funciona com MT nativo:** o producer usa `bus.Publish` normalmente (exchange fanout por tipo). Via IaC, um `x-consistent-hash` exchange por tipo de mensagem é criado e a exchange fanout é vinculada a ele. O consumer desabilita o binding automático e se vincula à exchange de hash — o RabbitMQ roteia pelo `entity-id` garantindo que a mesma entidade sempre vai para a mesma instância.

```text
Exchange "checkout.order.created.v1" (fanout — MT)
    │  binding IaC: fanout → consistent-hash
    ▼
Exchange "checkout.order.created.v1.hash" (x-consistent-hash — IaC)
    ├──→ Queue "billing.checkout.order.created.v1.0"  (instância 0)
    └──→ Queue "billing.checkout.order.created.v1.1"  (instância 1)
```

**Publicação** — usa `bus.Publish` padrão, com routing key = `entity-id` para que o hash particione corretamente:

```csharp
await publish.PublishAwx(
    new OrderCreated(order.Id, order.CustomerId, order.Total),
    new AwxMetadata(
        TenantId:      cmd.TenantId,
        Name:          "checkout.order.created.v1",
        SchemaVersion: 1,
        Producer:      "awx.checkout",
        EntityId:      order.Id.ToString(),
        EntityVersion: order.Version),
    ctx => { ctx.RoutingKey = order.Id.ToString(); },
    ct);
```

**Consumer** — desabilita binding automático e se vincula à exchange de hash:

```csharp
cfg.ReceiveEndpoint("billing.checkout.order.created.v1.0", e =>
{
    e.SetQuorumQueue();
    e.PrefetchCount = 1;

    // Desabilita binding automático à exchange fanout do MT
    e.ConfigureConsumeTopology = false;

    // Binding manual à exchange de hash (criada via IaC)
    // RoutingKey = peso relativo; uniforme entre instâncias
    e.Bind("checkout.order.created.v1.hash", x =>
    {
        x.ExchangeType = "x-consistent-hash";
        x.RoutingKey   = "10";
        x.Durable      = true;
    });

    e.UseMessageRetry(r =>
    {
        r.Ignore<PermanentFailureException>();
        r.Exponential(5, TimeSpan.FromSeconds(2), TimeSpan.FromMinutes(2), TimeSpan.FromSeconds(5));
    });

    e.ConfigureConsumer<OrderCreatedConsumer>(ctx);
});
```

---

Exemplo de headers em mensagem ordenada:

```json
"headers": {
  "awx.entity-id": "order-7e8f1a2b",
  "awx.entity-version": "4"
}
```

---

## 15. Rastreabilidade e observabilidade

Toda mensagem carrega:

* `CorrelationId` (nativo MassTransit) — jornada funcional ponta a ponta.
* `InitiatorId` (nativo MassTransit) — `messageId` da mensagem que originou esta (causation).
* `traceparent` / `tracestate` — W3C Trace Context propagados como headers AMQP pelo OpenTelemetry.

### Stack

* **OpenTelemetry** é a camada de instrumentação.
* **Sentry** é o backend de traces, erros e performance, via `Sentry.OpenTelemetry`.
* Sentry e OTEL não são alternativas — coexistem no mesmo pipeline.

### Propagação

* Producer popula a partir do contexto atual (`Activity.Current`).
* MassTransit + OTEL propagam `traceparent`/`tracestate` automaticamente como headers AMQP.
* Consumer continua o trace sem intervenção manual.
* Não há campos de trace no payload da mensagem — vivem apenas nos headers do transporte.

### Configuração mínima (Program.cs)

> **Atenção sobre dupla instrumentação:** `o.UseOpenTelemetry()` no `UseSentry` e `.AddSentry()` no pipeline OTEL trabalham em conjunto — o primeiro conecta o SDK do Sentry ao OTEL como propagador/sampler; o segundo registra o Sentry como exporter de spans. Esta combinação é a correta e documentada pelo Sentry SDK. **Não adicione** outros exporters de span apontando para o mesmo DSN, pois isso gera spans duplicados.

**Dependências NuGet obrigatórias no microsserviço:**
- `Sentry.AspNetCore` — para `builder.WebHost.UseSentry()`
- `Sentry.OpenTelemetry` — para `o.UseOpenTelemetry()` e `.AddSentry()` no pipeline OTEL
- `Npgsql.OpenTelemetry` — para `AddNpgsql()` no pipeline OTEL

**Usings obrigatórios no `Program.cs`:**
```csharp
using Sentry.OpenTelemetry; // o.UseOpenTelemetry()
using Npgsql;               // AddNpgsql()
```

```csharp
builder.WebHost.UseSentry(o =>
{
    o.Dsn = builder.Configuration["Sentry:Dsn"];
    o.Environment = builder.Environment.EnvironmentName;
    o.Release = typeof(Program).Assembly.GetName().Version?.ToString();
    o.TracesSampleRate = 0.2;          // ajustar por criticidade
    o.ProfilesSampleRate = 0.1;
    o.SendDefaultPii = false;
    o.UseOpenTelemetry();              // requer using Sentry.OpenTelemetry
});

builder.Services.AddOpenTelemetry()
    .WithTracing(t => t
        .AddSource("MassTransit")
        .AddSource("MassTransit.Outbox")
        .AddAspNetCoreInstrumentation()
        .AddHttpClientInstrumentation()
        .AddNpgsql()                   // requer using Npgsql
        .AddSentry());                 // Sentry como exporter de spans

builder.Logging.AddSentry(o =>
{
    o.MinimumEventLevel = LogLevel.Error;
    o.MinimumBreadcrumbLevel = LogLevel.Information;
});
```

### Tags padrão no Sentry

Toda mensagem produzida ou consumida deve enriquecer o escopo do Sentry com as tags abaixo. Implementar em filtro único (`ConsumeFilter` / `PublishFilter`).

> **Importante sobre headers numéricos:** `awx.schema-version` e `awx.entity-version` são gravados como string (§5). Ao ler, use `ctx.Headers.Get<string>()` — nunca `Get<int?>()`.

| Origem | Tipo no Sentry | Tag/Extra |
| ------ | -------------- | --------- |
| `awx.tenant-id` (header) | Tag | `tenant.id` |
| `awx.message-name` (header) | Tag | `message.name` |
| `awx.schema-version` (header) | Tag | `message.version` |
| `awx.producer` (header) | Tag | `producer` |
| `ctx.CorrelationId` | Tag | `correlation.id` |
| `ctx.MessageId` | Tag | `message.id` |
| `awx.entity-id` (header) | Extra | `entity.id` |
| `awx.entity-version` (header) | Extra | `entity.version` |
| `ctx.InitiatorId` | Extra | `causation.id` |

Exemplo de filtro:

```csharp
public sealed class SentryConsumeFilter<T> : IFilter<ConsumeContext<T>>
    where T : class
{
    public void Probe(ProbeContext context) =>
        context.CreateFilterScope("sentry");

    public async Task Send(ConsumeContext<T> ctx, IPipe<ConsumeContext<T>> next)
    {
        // PushScope garante isolamento por mensagem em pipelines async concorrentes.
        // Sem PushScope, tags de uma mensagem podem vazar para o escopo de outra.
        using (SentrySdk.PushScope())
        {
            SentrySdk.ConfigureScope(s =>
            {
                s.SetTag("messaging.system",  "rabbitmq");
                s.SetTag("tenant.id",         ctx.Headers.Get<string>("awx.tenant-id") ?? "");
                s.SetTag("message.name",      ctx.Headers.Get<string>("awx.message-name") ?? typeof(T).Name);
                // awx.schema-version é string — nunca Get<int?>()
                s.SetTag("message.version",   ctx.Headers.Get<string>("awx.schema-version") ?? "");
                s.SetTag("producer",          ctx.Headers.Get<string>("awx.producer") ?? "");
                s.SetTag("correlation.id",    ctx.CorrelationId?.ToString() ?? "");
                s.SetTag("message.id",        ctx.MessageId?.ToString() ?? "");
                s.SetExtra("entity.id",       ctx.Headers.Get<string>("awx.entity-id") ?? "");
                // awx.entity-version é string — nunca Get<long?>()
                s.SetExtra("entity.version",  ctx.Headers.Get<string>("awx.entity-version") ?? "");
                s.SetExtra("causation.id",    ctx.InitiatorId?.ToString() ?? "");
            });

            await next.Send(ctx);
        }
    }
}
```

### `SentryPublishFilter.cs`

Roda quando a aplicação chama `bus.Publish()` / `PublishAwx()`. Os headers AWX **já estão preenchidos** neste momento — o helper `PublishAwx` configura o contexto antes do pipeline de filtros executar.

```csharp
public sealed class SentryPublishFilter<T> : IFilter<PublishContext<T>>
    where T : class
{
    public void Probe(ProbeContext context) =>
        context.CreateFilterScope("sentry-publish");

    public async Task Send(PublishContext<T> ctx, IPipe<PublishContext<T>> next)
    {
        using (SentrySdk.PushScope())
        {
            SentrySdk.ConfigureScope(s =>
            {
                s.SetTag("messaging.system",    "rabbitmq");
                s.SetTag("messaging.operation", "publish");
                s.SetTag("tenant.id",           ctx.Headers.Get<string>("awx.tenant-id") ?? "");
                s.SetTag("message.name",        ctx.Headers.Get<string>("awx.message-name") ?? typeof(T).Name);
                s.SetTag("message.version",     ctx.Headers.Get<string>("awx.schema-version") ?? "");
                s.SetTag("producer",            ctx.Headers.Get<string>("awx.producer") ?? "");
                s.SetTag("correlation.id",      ctx.CorrelationId?.ToString() ?? "");
                s.SetTag("message.id",          ctx.MessageId?.ToString() ?? "");
                s.SetExtra("entity.id",         ctx.Headers.Get<string>("awx.entity-id") ?? "");
                s.SetExtra("entity.version",    ctx.Headers.Get<string>("awx.entity-version") ?? "");
            });

            await next.Send(ctx);
        }
    }
}
```

### `SentrySendFilter.cs`

Roda quando a aplicação chama `bus.Send()` / `SendAwx()` (comandos direcionados). Diferença em relação ao Publish: `DestinationAddress` está sempre disponível e é registrado como extra — útil para rastrear para qual endpoint o comando foi enviado.

```csharp
public sealed class SentrySendFilter<T> : IFilter<SendContext<T>>
    where T : class
{
    public void Probe(ProbeContext context) =>
        context.CreateFilterScope("sentry-send");

    public async Task Send(SendContext<T> ctx, IPipe<SendContext<T>> next)
    {
        using (SentrySdk.PushScope())
        {
            SentrySdk.ConfigureScope(s =>
            {
                s.SetTag("messaging.system",    "rabbitmq");
                s.SetTag("messaging.operation", "send");
                s.SetTag("tenant.id",           ctx.Headers.Get<string>("awx.tenant-id") ?? "");
                s.SetTag("message.name",        ctx.Headers.Get<string>("awx.message-name") ?? typeof(T).Name);
                s.SetTag("message.version",     ctx.Headers.Get<string>("awx.schema-version") ?? "");
                s.SetTag("producer",            ctx.Headers.Get<string>("awx.producer") ?? "");
                s.SetTag("correlation.id",      ctx.CorrelationId?.ToString() ?? "");
                s.SetTag("message.id",          ctx.MessageId?.ToString() ?? "");
                s.SetExtra("entity.id",         ctx.Headers.Get<string>("awx.entity-id") ?? "");
                s.SetExtra("entity.version",    ctx.Headers.Get<string>("awx.entity-version") ?? "");
                s.SetExtra("destination",       ctx.DestinationAddress?.ToString() ?? "");
            });

            await next.Send(ctx);
        }
    }
}
```

### Diferença entre os três filtros Sentry

| | `SentryConsumeFilter` | `SentryPublishFilter` | `SentrySendFilter` |
|--|--|--|--|
| Interface | `IFilter<ConsumeContext<T>>` | `IFilter<PublishContext<T>>` | `IFilter<SendContext<T>>` |
| Quando roda | Mensagem **chegando** da fila | `bus.Publish()` / `PublishAwx()` | `bus.Send()` / `SendAwx()` |
| Headers AWX disponíveis | Sim (vêm do broker) | Sim (setados pelo `PublishAwx` antes do pipeline) | Sim (setados pelo `SendAwx` antes do pipeline) |
| `DestinationAddress` concreto | Sempre presente | Pode ser null (definido pela topologia) | Sempre presente |
| Extra útil adicional | `causation.id` | — | `destination` |

### Registro global em `UsingRabbitMq`

```csharp
cfg.UseConsumeFilter(typeof(SentryConsumeFilter<>), ctx);
cfg.UsePublishFilter(typeof(SentryPublishFilter<>), ctx);
cfg.UseSendFilter(typeof(SentrySendFilter<>), ctx);
```

### Monitoramento de falhas de consumer — `FaultConsumeObserver`

O MassTransit publica `Fault<T>` quando um consumer falha após esgotar retries ou recebe `PermanentFailureException`. Para capturar todos os faults genericamente (sem precisar de um `IConsumer<Fault<T>>` por tipo de mensagem), use um **consume observer**:

```csharp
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
```

Registro no MassTransit:

```csharp
// Em AddMassTransit — antes de UsingRabbitMq
x.AddConsumeObserver<FaultConsumeObserver>();
```

> Este observer cobre o caminho `_error` do MassTransit (erros de consumer). O caminho `awx.dlx` (DLX broker-level — mensagens que nunca chegaram ao consumer) deve ser monitorado separadamente via consumer dedicado na fila `*.dlq` ou via métricas do management API do RabbitMQ (§18).

### Falhas no Outbox

`BusOutboxDeliveryService` loga via `ILogger`. Com `Logging.AddSentry` configurado, falhas de publicação (broker fora, timeout, schema inválido) viram eventos no Sentry com stack e contexto automaticamente.

### Sampling sugerido

| Tipo de mensagem | TracesSampleRate |
| ---------------- | ---------------- |
| Críticas (financeiro, pedido, estoque, NF) | 1.0 |
| Operacionais normais | 0.2 |
| Alto volume (logs, métricas, broadcast) | 0.05 |

Configurar via `TracesSampler` para amostragem dinâmica por nome da mensagem.

### Dados sensíveis

`SendDefaultPii = false` é obrigatório. Payloads não devem ser anexados ao evento Sentry sem filtragem prévia — usar `BeforeSend` para limpar campos sensíveis caso o payload entre no extra.

---

## 16. Contrato formal das mensagens

Cada mensagem possui:

* DTO em C# no projeto `Awx.Contracts.{Context}` (sem envelope custom — apenas o payload de negócio).
* Markdown de documentação.
* Payload de exemplo.
* Metadados: dono, criticidade, exchange, routing key, retry, ordenação, reprocessamento, valores esperados de headers AWX.

Estrutura:

```text
/docs
  /messages
    /events
      checkout.order.created.v1.md
      checkout.order.created.v1.schema.json
    /commands
      invoice.invoice.issue.requested.v1.md
      invoice.invoice.issue.requested.v1.schema.json
```

---

## 17. Versionamento

```text
Mudança compatível mantém versão.
Mudança incompatível cria nova versão.
```

### Compatível

* Novo campo opcional no payload.
* Novo header `awx.*` opcional.
* Novo valor em enum (com cuidado — só se consumers tratam unknown).

### Incompatível

* Remover campo.
* Renomear campo.
* Alterar tipo.
* Alterar semântica.

### Coexistência

* Não há oexistência de versões. Producer e consumers devem subir juntos.

```text
checkout.order.created.v1
checkout.order.created.v2
```

---

## 18. Monitoramento e Alertas

Mensageria crítica não pode depender de alguém olhar painel. Toda detecção de anomalia deve gerar alerta automaticamente, com severidade e roteamento pré-definidos. Stack: erros vão para o Sentry (§15);

### Alerta automático

Regra de monitoramento que cria alerta de incidente sem intervenção humana. Fluxo: condição é violada → Sentry gera issue.

### Métricas e regras possíveis (futuro)

> **Nota sobre queries da outbox:** mensagens entregues são **deletadas** da tabela `OutboxMessage` pelo MassTransit — não existe coluna `Delivered`. Meça volume e lag pelas linhas presentes na tabela.

| Métrica | Fonte | Limite | Severidade |
| ------- | ----- | ------ | ---------- |
| Idade da mensagem mais antiga na outbox | Postgres: `max(now() - "EnqueueTime") from "OutboxMessage"` | > 1h | P3 |
| Idade da mensagem mais antiga na outbox | idem | > 24h | P2 |
| Profundidade da outbox | `count(*) from "OutboxMessage"` | > 1000 | P1 |
| Profundidade da fila no RabbitMQ | management API | > 10.000 | P2 |
| Idade da mensagem mais antiga na fila | management API | > 30min | P2 |
| Taxa de mensagens em DLQ (`_error` + `*.dlq`) | `FaultConsumeObserver` + Sentry + management API | > 10 / 5min | P2 |
| Erros do consumer (handler exceptions) | Sentry events | > 10 / 5min | P3 |
| Falhas no `AwxHeadersValidationFilter` | Sentry | qualquer ocorrência | P3 |
| Broker indisponível | health check do MassTransit | qualquer ocorrência | P1 |


### Runbooks obrigatórios (futuro)

Cada serviço deve manter, no repositório, runbooks para os cenários abaixo. Sem runbook publicado, o serviço não passa em revisão de criticidade.

* **Outbox lag prolongado** — checar broker, exchange, credenciais, schema, espaço em disco.
* **Drenagem de DLQ (`_error` e `*.dlq`)** — triagem, classificação de falha, decisão de reprocessar ou enviar ao parking lot.
* **Drenagem de parking lot** — exige aprovação humana e registro de auditoria.
* **Indisponibilidade do broker** — verificação de cluster, failover, reconexão dos consumers.

### Dashboards padrão (futuro)

Painéis publicados no Sentry/Grafana, mantidos pela squad de plataforma:

* Visão de mensageria por serviço: publicações, consumos, DLQ (`_error` + `*.dlq`), lag de outbox.
* Visão por tenant: volume e latência por marca.
* Visão por mensagem: latência fim-a-fim por `awx.message-name`.
* Visão de erros: top issues dos últimos 7 dias por severidade.

### Classificação de erros (futuro)

A categorização entre erro **transitório** (vale retry) e erro **definitivo/permanente** (vai para `_error` e alerta) está em §13. As regras desta seção usam essa categorização para decidir severidade — falhas permanentes geram P2 ou P3 imediatamente; falhas transitórias só geram alerta quando passam dos limites de tempo/volume acima.

---

## 19. Resumo

```text
1.  Evento é fato (4 partes). Comando é intenção (5 partes, com "requested").
2.  Stack obrigatória: .NET 10 + MassTransit + RabbitMQ + PostgreSQL + Polly v8.
3.  Envelope é o nativo do MassTransit; metadados AWX vão em headers como string.
4.  DTO usa [MessageUrn] — exchange nomeada igual ao awx.message-name. MT gerencia topologia de mensagem.
5.  IaC cobre apenas: awx.dlx, awx.parking, *.dlq, argumentos de quorum queue. Não declara exchanges de mensagem.
6.  Mensagem crítica usa Outbox (MassTransit EF Outbox). QueryDelay padrão: 5s.
7.  Producer crítico faz retry até publicar via BusOutboxDeliveryService.
8.  Consumer é idempotente via InboxState do MassTransit (sem transação manual).
9.  ACK só depois do commit.
10. Dois caminhos de DLQ: _error (MassTransit) e *.dlq (RabbitMQ DLX). Monitorar ambos.
11. UseMessageRetry sempre com r.Ignore<PermanentFailureException>().
12. Ordem: SAC para caso geral; consistent_hash_exchange por tipo de mensagem para particionamento horizontal.
13. Toda mensagem possui correlationId e W3C trace; observabilidade vai para o Sentry.
14. FaultConsumeObserver captura falhas genericamente.
15. SentryConsumeFilter/PublishFilter/SendFilter usam PushScope — isolam escopo async por mensagem.
16. Todo contrato possui DTO + [MessageUrn] + JSON Schema + markdown.
17. Breaking change gera nova versão com dual-publish de 30 dias.
18. Proibido criar fila ad-hoc em produção.
```

---

## 20. Recomendação de implementação

Ordem de adoção em squad nova:

```text
1. Pacote interno Awx.Messaging (AwxMetadata, PublishAwx/SendAwx, AwxHeadersValidationFilter,
   FaultConsumeObserver, SentryConsumeFilter/PublishFilter/SendFilter, AwxResilientPublisher,
   configuração UUID v7, configurações padrão MassTransit)
2. Registro das entidades do MassTransit no DbContext (OutboxMessage, OutboxState, InboxState)
3. [MessageUrn] em todos os DTOs de contrato — nome coincide com awx.message-name
4. Topologia IaC (Terraform/definitions JSON) — apenas: awx.dlx, awx.parking, *.dlq, argumentos de quorum queue
   (exchanges de mensagem são gerenciadas pelo MassTransit — não entram no IaC) (futuro)
5. Templates de microsserviço com MassTransit configurado (Polly v8, retry com Ignore<PermanentFailureException>,
   ConfigureEndpoints para binding automático)
6. Pipeline Sentry + OpenTelemetry (filtros com PushScope, tags padrão, sampling)
7. FaultConsumeObserver registrado via AddConsumeObserver
8. Dashboard de observabilidade (queue depth, message age, DLQ rate, outbox lag) (futuro)
9. Runbook de drenagem de DLQ (_error + *.dlq) e parking lot (futuro)
```

---

## 21. Exemplo completo de configuração

Esta seção amarra as seções anteriores em um setup funcional. O padrão é concentrar toda a infraestrutura compartilhada (filtros, helpers, OTEL, Sentry, MassTransit) em **extension methods** no pacote `Awx.Messaging`, deixando o `Program.cs` do microsserviço enxuto.

### Estrutura sugerida de projetos

```text
src/
  Awx.Messaging/                                    -- pacote interno compartilhado
    AwxMetadata.cs
    AwxPublishExtensions.cs                         -- PublishAwx / SendAwx
    AwxResilientPublisher.cs                        -- direct publish com Polly v8
    AwxHeadersValidationFilter.cs
    Sentry/
      SentryConsumeFilter.cs                        -- com PushScope
      SentryPublishFilter.cs
      SentrySendFilter.cs
      FaultConsumeObserver.cs                       -- substitui IConsumer<Fault>
    Hosting/
      AwxMessagingBuilder.cs
      AwxMessagingServiceCollectionExtensions.cs
  Awx.Billing/                                      -- microsserviço
    Program.cs
    AppDbContext.cs
    Consumers/OrderCreatedConsumer.cs
    Handlers/IssueInvoiceHandler.cs
    Notifications/CustomerSignedUpNotifier.cs
```

### Extension method central (Awx.Messaging)

```csharp
public sealed class AwxMessagingBuilder
{
    public Action<IBusRegistrationConfigurator>? ConsumerRegistrations { get; set; }
    public Action<IBusRegistrationContext, IRabbitMqBusFactoryConfigurator>? EndpointConfig { get; set; }
}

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

        // OpenTelemetry + Sentry (§15)
        services.AddOpenTelemetry()
            .WithTracing(t => t
                .AddSource("MassTransit")
                .AddSource("MassTransit.Outbox")
                .AddAspNetCoreInstrumentation()
                .AddHttpClientInstrumentation()
                .AddNpgsql()
                .AddSentry());  // Sentry como exporter — não duplicar com outros exporters

        // MassTransit
        services.AddMassTransit(x =>
        {
            // Outbox + Inbox transacional (§9.1, §12)
            x.AddEntityFrameworkOutbox<TDbContext>(o =>
            {
                o.UsePostgres();
                o.UseBusOutbox();
                o.QueryDelay               = TimeSpan.FromSeconds(5);   // padrão de produção
                o.DuplicateDetectionWindow = TimeSpan.FromMinutes(30);
            });

            // Observer genérico de faults → Sentry (§15)
            x.AddConsumeObserver<FaultConsumeObserver>();

            // Consumers vêm do microsserviço
            // Os DTOs devem ter [MessageUrn("awx.message-name")] para que o MT
            // nomeie as exchanges corretamente (§6)
            builder.ConsumerRegistrations?.Invoke(x);

            x.UsingRabbitMq((ctx, cfg) =>
            {
                cfg.Host(config["RabbitMq:Host"]!, h =>
                {
                    h.Username(config["RabbitMq:Username"]!);
                    h.Password(config["RabbitMq:Password"]!);
                    h.PublisherConfirmation = true;
                });

                // UUID v7 é atribuído diretamente em PublishAwx/SendAwx (§2, §5)
                // — não requer configuração global aqui.

                // Filtros globais (§5, §15)
                cfg.UseConsumeFilter(typeof(AwxHeadersValidationFilter<>), ctx);
                cfg.UseConsumeFilter(typeof(SentryConsumeFilter<>),        ctx);
                cfg.UsePublishFilter(typeof(SentryPublishFilter<>),        ctx);
                cfg.UseSendFilter(typeof(SentrySendFilter<>),              ctx);

                // Endpoints específicos do microsserviço.
                // Para endpoints padrão (não ordenados), ConfigureEndpoints(ctx) é suficiente
                // e cria automaticamente os bindings às exchanges fanout por tipo de mensagem.
                if (builder.EndpointConfig is not null)
                    builder.EndpointConfig.Invoke(ctx, cfg);
                else
                    cfg.ConfigureEndpoints(ctx);
            });
        });

        // Helper de direct publish resiliente com Polly v8 (§10.2)
        services.AddSingleton<AwxResilientPublisher>();

        return services;
    }
}
```

### Program.cs do microsserviço (exemplo: awx.billing)

```csharp
using Sentry.OpenTelemetry; // necessário para o.UseOpenTelemetry()

var builder = WebApplication.CreateBuilder(args);

// Sentry web (§15)
builder.WebHost.UseSentry(o =>
{
    o.Dsn                = builder.Configuration["Sentry:Dsn"];
    o.Environment        = builder.Environment.EnvironmentName;
    o.Release            = typeof(Program).Assembly.GetName().Version?.ToString();
    o.TracesSampleRate   = 0.2;
    o.ProfilesSampleRate = 0.1;
    o.SendDefaultPii     = false;
    o.UseOpenTelemetry();   // conecta Sentry como propagador/sampler — não duplicar exporters
});

builder.Logging.AddSentry(o =>
{
    o.MinimumEventLevel      = LogLevel.Error;
    o.MinimumBreadcrumbLevel = LogLevel.Information;
});

// EF Core
builder.Services.AddDbContext<AppDbContext>(o =>
    o.UseNpgsql(builder.Configuration.GetConnectionString("Db")));

// Mensageria
builder.Services.AddAwxMessaging<AppDbContext>(builder.Configuration, m =>
{
    m.ConsumerRegistrations = x =>
    {
        x.AddConsumer<OrderCreatedConsumer>();
    };

    m.EndpointConfig = (ctx, cfg) =>
    {
        // Endpoint crítico — quorum queue, retry com Ignore<PermanentFailureException>, DLQ (§7, §13)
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

        // Para consumers não-ordenados, ConfigureEndpoints basta
        // (o MT cria bindings às exchanges fanout automaticamente)
    };
});

var app = builder.Build();
app.Run();
```

### AppDbContext (registro das entidades MassTransit)

```csharp
public sealed class AppDbContext(DbContextOptions<AppDbContext> opts) : DbContext(opts)
{
    protected override void OnModelCreating(ModelBuilder b)
    {
        b.AddInboxStateEntity();
        b.AddOutboxMessageEntity();
        b.AddOutboxStateEntity();

        base.OnModelCreating(b);
    }
}
```

### Contrato (Awx.Contracts.Checkout)

```csharp
// O [MessageUrn] garante que a exchange criada pelo MassTransit
// se chame "checkout.order.created.v1" — igual ao awx.message-name.
[MessageUrn("checkout.order.created.v1")]
public sealed record OrderCreated(
    Guid   OrderId,
    string CustomerId,
    decimal TotalAmount);
```

> Com `[MessageUrn]`, o MassTransit nomeia a exchange exatamente como definido no atributo. Não é necessário nenhum código de topologia adicional — o `ConfigureEndpoints(ctx)` cuida de tudo.

---