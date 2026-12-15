# platform-nagare

Binário do Nagare, o hub de streaming da plataforma. Nesta primeira versão ele só entrega webhooks: consome os eventos do Kura, cria uma entrega por assinatura do tenant e chama o endpoint do cliente com assinatura Standard Webhooks, novas tentativas, DLQ e reenvio manual. As decisões estão no [ADR-0020](../../docs/adr/0020-nagare-webhooks.md).

| Deployment | `RUN_MODE` | O que roda |
|---|---|---|
| `platform-nagare-api` | `api` | `/v1/event-types`, `/v1/subscriptions` e as entregas |
| `platform-nagare-delivery-worker` | `worker`, `NAGARE_WORKERS=ingest,dispatch,cleanup` | consumo dos tópicos do Kura, despacho por tenant e limpeza |
| `platform-nagare-provisioner-worker` | `worker`, `NAGARE_WORKERS=provisioner` | cria o schema `<base>_nagare` de um tenant novo (ADR-0012) |

`RUN_MODE=all` roda API e workers no mesmo processo (dev e BYOC pequeno).

`make build`, `make test`, `make test-integration`, `make lint`, `make migrate-lint`, `make run`.

## Contrato (`api/`)

O contrato mora aqui (ADR-0009): `api/openapi/nagare-webhooks.v1.yaml` e `api/errors.yaml` (códigos `NAGARE-*`). O módulo Go gerado é `github.com/kumi-labs/platform-nagare/api/gen/go` (`errcodes` e `webhooks/v1/rest`).

| Comando | O que faz |
|---|---|
| `make api-lint` | `vacuum` e o catálogo de erros (também roda no `make lint`) |
| `make api-generate` | numera os erros novos, gera `api/gen/go` e roda `go mod tidy` nele |
| `make api-breaking` | compara OpenAPI e erros com a última tag `v*` |

## API

| Rota | Escopo |
|---|---|
| `GET /v1/event-types` | `webhooks:subscriptions:read` |
| `POST /v1/subscriptions`, `PATCH` e `DELETE .../{subscription_id}` | `webhooks:subscriptions:write` |
| `GET /v1/subscriptions` e `GET .../{subscription_id}` | `webhooks:subscriptions:read` |
| `POST .../{subscription_id}/secret/rotate` | `webhooks:subscriptions:write` |
| `GET .../{subscription_id}/deliveries` e `GET .../deliveries/{delivery_id}` | `webhooks:deliveries:read` |
| `POST .../deliveries/{delivery_id}/retry` e `POST .../{subscription_id}/replays` | `webhooks:deliveries:write` |

- O segredo `whsec_...` só aparece na criação e na rotação. No banco ele fica cifrado pela porta `SecretCipher`; o adaptador é o Vault Transit, com chave derivada por tenant.
- A URL do cliente passa pela política de egress na criação, na edição e de novo no `Dialer` de cada envio (`internal/webhooks/adapters/egress`).

## Configuração

| Variável | Padrão | Para |
|---|---|---|
| `NAGARE_WORKERS` | `ingest,dispatch,cleanup` | workers deste processo (`provisioner` também) |
| `NAGARE_SECRET_CIPHER` | `vault` | quem cifra os segredos das assinaturas: `vault` (Transit) ou `local` (chave mestra em arquivo, para instalação sem Vault) |
| `NAGARE_VAULT_ADDRESS`, `NAGARE_VAULT_TOKEN` | | Vault Transit |
| `NAGARE_VAULT_TRANSIT_MOUNT`, `NAGARE_VAULT_TRANSIT_KEY` | `transit`, `nagare-webhook-secrets` | chave com `derived=true` |
| `NAGARE_SECRET_CACHE_TTL` | `5m` | quanto um segredo decifrado fica em memória |
| `NAGARE_SECRET_KEY_FILE` | | com `local`: arquivo com o base64 de 32 bytes aleatórios (`openssl rand -base64 32`). Sem ele, ou com outro tamanho, o processo não sobe. A chave nunca vai para o log |
| `NAGARE_SECRET_KEY_VERSION` | `1` | com `local`: versão gravada no cifrado (`local:v<n>:`). Só a versão carregada decifra: trocar o valor deixa ilegíveis os segredos já gravados, até a rotação do KUM-81 |
| `NAGARE_EGRESS_DENY_CIDRS` | | faixas a mais para bloquear (pods e services do cluster) |
| `NAGARE_EGRESS_ALLOW_CIDRS` | | faixas liberadas, só para teste local |
| `NAGARE_DISPATCH_CONCURRENCY` | `32` | envios ao mesmo tempo no processo |
| `NAGARE_MAX_IN_FLIGHT` | `4` | envios ao mesmo tempo por assinatura |
| `NAGARE_RETRY_SCHEDULE` | `30s,2m,10m,30m,1h,2h,4h` | intervalos entre tentativas; o último se repete |
| `NAGARE_CIRCUIT_THRESHOLD` | `5` | falhas seguidas até a assinatura entrar em espera |
| `NAGARE_DELIVERY_MAX_AGE` | `72h` | prazo até a entrega virar `dead` |
| `NAGARE_RETENTION` | `720h` | idade em que eventos e entregas são apagados |
| `NAGARE_PROVISIONER_DATABASE_URL` | | role que cria schemas, só no provisioner |

## Testes

`make test-integration` sobe Postgres, Redpanda e Vault com testcontainers e um endpoint de cliente falso com TLS. Os testes conferem que cada evento chega uma vez durante e depois de uma queda do endpoint, que a assinatura verifica, que o circuito limita as tentativas, que retry e replay trazem de volta as entregas mortas e que um worker morto no meio do envio reenvia com o mesmo `webhook-id`.
