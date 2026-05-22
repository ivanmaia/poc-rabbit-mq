# AWX Messaging POC

Implementação de referência do [Guideline AWX v4](../guide-message-broker.md) usando **.NET 10 + MassTransit 8 + RabbitMQ + PostgreSQL**.

## O que este POC demonstra

| Conceito | Onde está implementado |
|---|---|
| Envelope AWX com headers obrigatórios (`awx.*`) | `Awx.Messaging/AwxPublishExtensions.cs` |
| Outbox Pattern (mensagem crítica) | `Awx.Checkout` — `CreateOrderHandler` → `IPublishEndpoint.PublishAwx` |
| Direct publish com Polly v8 (não-crítico) | `Awx.Billing` — `InvoiceCreatedNotifier` → `AwxResilientPublisher` |
| Idempotência via `InboxState` | MassTransit EF Outbox configurado em ambos os serviços |
| Validação de headers no consumer | `Awx.Messaging/AwxHeadersValidationFilter.cs` |
| `PermanentFailureException` bypass de retry | `Awx.Billing/Program.cs` — `r.Ignore<PermanentFailureException>()` |
| Retry exponencial + delayed redelivery | `Awx.Billing/Program.cs` — endpoint `billing.checkout.order.created.v1` |
| Quorum queue + publisher confirms | `Awx.Billing/Program.cs` — `e.SetQuorumQueue()` |
| Observabilidade Sentry + OpenTelemetry | Filtros `SentryConsumeFilter`, `SentryPublishFilter`, `SentrySendFilter` |
| `FaultConsumeObserver` genérico | `Awx.Messaging/Sentry/FaultConsumeObserver.cs` |
| `[MessageUrn]` nos DTOs | `Awx.Contracts.Checkout/OrderCreated.cs` |

## Pré-requisitos

- .NET 10 SDK
- Docker Desktop

## Subindo a infraestrutura

**Bash:**
```bash
cd poc
docker-compose up -d
```

**PowerShell:**
```powershell
Set-Location poc
docker-compose up -d
```

Aguardar RabbitMQ e PostgreSQL ficarem healthy:

```bash
docker-compose ps
```

Management UI do RabbitMQ disponível em http://localhost:15672 (guest/guest).

## Executando os serviços

Em dois terminais separados, a partir da pasta `poc/`:

**Terminal 1 — Awx.Checkout (porta 5001):**

```bash
dotnet run --project src/Awx.Checkout --urls http://localhost:5001
```

```powershell
dotnet run --project src\Awx.Checkout --urls http://localhost:5001
```

**Terminal 2 — Awx.Billing (porta 5002):**

```bash
dotnet run --project src/Awx.Billing --urls http://localhost:5002
```

```powershell
dotnet run --project src\Awx.Billing --urls http://localhost:5002
```

## Testando o fluxo

### 1. Criar um pedido (Checkout)

**Bash:**
```bash
curl -X POST http://localhost:5001/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId":"cliente-123","totalAmount":299.90,"tenantId":"reserva-br"}'
```

**PowerShell:**
```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:5001/orders `
  -ContentType "application/json" `
  -Body '{"customerId":"cliente-123","totalAmount":299.90,"tenantId":"reserva-br"}'
```

O `Awx.Checkout`:
1. Salva o `Order` no PostgreSQL (`awx_checkout`)
2. Grava `checkout.order.created.v1` na tabela `OutboxMessage` (atomicamente)
3. O `BusOutboxDeliveryService` publica no RabbitMQ (com publisher confirms)

O `Awx.Billing`:
1. Recebe a mensagem via fila `billing.checkout.order.created.v1`
2. Verifica idempotência pelo `InboxState`
3. Cria o `Invoice` no PostgreSQL (`awx_billing`)
4. Publica `billing.invoice.created.v1` (direto via `AwxResilientPublisher` — não-crítico)

### 2. Consultar pedidos

**Bash:**
```bash
curl http://localhost:5001/orders
```

**PowerShell:**
```powershell
Invoke-RestMethod http://localhost:5001/orders
```

### 3. Consultar faturas geradas

**Bash:**
```bash
curl http://localhost:5002/invoices
```

**PowerShell:**
```powershell
Invoke-RestMethod http://localhost:5002/invoices
```

### 4. Verificar idempotência

Reenvie a mesma mensagem duas vezes — o `InboxState` absorve a duplicata sem reprocessar o handler.

### 5. Parar a infraestrutura

**Bash / PowerShell:**
```bash
docker-compose down
```

Para remover também os volumes (apaga dados do PostgreSQL e RabbitMQ):

```bash
docker-compose down -v
```

## Estrutura de projetos

```
src/
  Awx.Messaging/              — pacote interno com todos os primitivos AWX
    AwxMetadata.cs            — record com campos dos headers AWX
    AwxPublishExtensions.cs   — PublishAwx / SendAwx (UUID v7 + headers)
    AwxResilientPublisher.cs  — direct publish com Polly v8
    AwxHeadersValidationFilter.cs — validação de headers no consumer
    PermanentFailureException.cs  — falha definitiva (bypass de retry)
    Sentry/                   — filtros de observabilidade
    Hosting/                  — AddAwxMessaging extension method

  Awx.Contracts.Checkout/     — DTOs com [MessageUrn] do contexto checkout
  Awx.Contracts.Billing/      — DTOs com [MessageUrn] do contexto billing

  Awx.Checkout/               — microsserviço produtor (Outbox Pattern)
  Awx.Billing/                — microsserviço consumidor (Inbox + retry)
```

## Configuração de ambiente

Para Sentry, defina a DSN em `appsettings.json` ou como variável de ambiente:

**Bash:**
```bash
export Sentry__Dsn="https://seu-dsn@sentry.io/123"
```

**PowerShell:**
```powershell
$env:Sentry__Dsn = "https://seu-dsn@sentry.io/123"
```

Sem DSN configurado, o Sentry SDK é no-op — não gera erro.
