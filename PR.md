## Checklist para PR

```markdown
## Checklist de Mensageria
- [ ] É evento ou comando?
- [ ] Evento: nome segue padrão de 4 partes? Comando: 5 partes com "requested"?
- [ ] DTO do contrato tem `[MessageUrn("awx.message-name")]`?
- [ ] Nome no `[MessageUrn]` coincide com `awx.message-name` e com o arquivo de documentação?
- [ ] Existe JSON Schema atualizado?
- [ ] Existe markdown em /docs/messages?
- [ ] Publicação usa `PublishAwx`/`SendAwx` com `AwxMetadata` preenchido?
- [ ] Header `awx.tenant-id` está populado?
- [ ] Header `awx.message-name` segue o padrão correto de partes?
- [ ] Header `awx.schema-version` está populado como string?
- [ ] Header `awx.producer` identifica o microsserviço correto?
- [ ] Se ordenado, `awx.entity-id` e `awx.entity-version` estão populados?
- [ ] Se ordenado com SAC: IaC aplica `x-single-active-consumer = true` na fila?
- [ ] Se ordenado com consistent-hash: IaC cria exchange `{message-name}.hash` e binding fanout → hash?
- [ ] `AwxHeadersValidationFilter` está registrado globalmente?
- [ ] `UseMessageRetry` inclui `r.Ignore<PermanentFailureException>()`?
- [ ] `UseDelayedRedelivery` — plugin `delayed_message_exchange` está habilitado no broker?
- [ ] Filtros do Sentry (Consume/Publish/Send) estão registrados com `PushScope`?
- [ ] Headers numéricos lidos como string com parse explícito (não `Get<int?>()`)?
- [ ] `FaultConsumeObserver` está registrado (via `AddConsumeObserver`)?
- [ ] Se crítica, usa Outbox (MassTransit EF Outbox)?
- [ ] Consumer é idempotente (apoiado em InboxState do MassTransit, sem transação manual)?
- [ ] ACK ocorre após commit?
- [ ] IaC cobre: `awx.dlx`, `awx.parking`, filas `*.dlq`, argumentos de quorum queue?
- [ ] IaC **não declara** exchanges de mensagem (responsabilidade do MassTransit)?
- [ ] Fila `_error` do MassTransit está coberta no runbook de drenagem?
- [ ] Houve breaking change?
- [ ] Se sim, criou nova versão e configurou dual-publish?
```

---