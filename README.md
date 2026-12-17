# platform-nagare

Binário do Nagare, o hub de streaming da plataforma. Nesta primeira versão ele só entrega webhooks: consome os eventos do Kura, cria uma entrega por assinatura do tenant e chama o endpoint do cliente com assinatura Standard Webhooks, novas tentativas, DLQ e reenvio manual. As decisões estão no [ADR-0020](../../docs/adr/0020-nagare-webhooks.md).

| Deployment | `RUN_MODE` | O que roda |
|---|---|---|
| `platform-nagare-api` | `api` | `/nagare/v1/event-types`, `/nagare/v1/subscriptions` e as entregas |
| `platform-nagare-delivery-worker` | `worker`, `NAGARE_WORKERS=ingest,dispatch,cleanup` | consumo dos tópicos do Kura, despacho por tenant e limpeza |
| `platform-nagare-provisioner-worker` | `worker`, `NAGARE_WORKERS=provisioner` | cria o schema `<base>_nagare` de um tenant novo (ADR-0012) |

`RUN_MODE=all` roda API e workers no mesmo processo (dev e BYOC pequeno).

`make build`, `make test`, `make test-integration`, `make lint`, `make migrate-lint`, `make run`.

## Contrato (`api/`)

O contrato mora aqui (ADR-0009): `api/openapi/nagare-webhooks.v1.yaml` e `api/errors.yaml` (códigos `NAGARE-*`). O módulo Go gerado é `github.com/kumi-blocks/nagare/api/gen/go` (`errcodes` e `webhooks/v1/rest`).

| Comando | O que faz |
|---|---|
| `make api-lint` | `vacuum` e o catálogo de erros (também roda no `make lint`) |
| `make api-generate` | numera os erros novos, gera `api/gen/go` e roda `go mod tidy` nele |
| `make api-breaking` | compara OpenAPI e erros com a última tag `v*` |

## API

| Rota | Escopo |
|---|---|
| `GET /nagare/v1/event-types` | `nagare:subscriptions:read` |
| `POST /nagare/v1/subscriptions`, `PATCH` e `DELETE .../{subscription_id}` | `nagare:subscriptions:write` |
| `GET /nagare/v1/subscriptions` e `GET .../{subscription_id}` | `nagare:subscriptions:read` |
| `POST .../{subscription_id}/secret/rotate` | `nagare:subscriptions:write` |
| `GET .../{subscription_id}/deliveries` e `GET .../deliveries/{delivery_id}` | `nagare:deliveries:read` |
| `POST .../deliveries/{delivery_id}/retry` e `POST .../{subscription_id}/replays` | `nagare:deliveries:write` |

- O segredo `whsec_...` só aparece na criação e na rotação. No banco ele fica cifrado pela porta `SecretCipher`, implementada sobre a porta de chaves do `kumi-keys` (ADR-0032): envelope `kk1.<provedor>.…` com uma DEK por segredo e o tenant no contexto. O provedor (`vault`, `local` ou `aws`) vem das variáveis `KEYS_*`.
- A URL do cliente passa pela política de egress na criação, na edição e de novo no `Dialer` de cada envio (`internal/webhooks/adapters/egress`).

## Configuração

| Variável | Padrão | Para |
|---|---|---|
| `NAGARE_WORKERS` | `ingest,dispatch,cleanup` | workers deste processo (`provisioner` também) |
| `KEYS_PROVIDER` | | obrigatória: `vault`, `local` ou `aws` (README do `kumi-keys`) |
| `KEYS_CIPHER_KEY` | `nagare-webhook-secrets` | chave que embrulha as DEKs. No Vault, a chave Transit precisa de `derived=true` |
| `KEYS_DEK_CACHE_TTL` | `5m` | quanto uma DEK aberta fica em memória; `0` desliga |
| `KEYS_VAULT_*`, `KEYS_LOCAL_DIR`, `KEYS_AWS_*` | | acesso ao provedor escolhido |
| `KEYS_DECRYPT_FALLBACK_PROVIDER`, `KEYS_FALLBACK_*` | | provedor antigo, só para decifrar durante uma troca de provedor |
| `NAGARE_REWRAP_INTERVAL` | `10m` | intervalo do loop `webhook-rewrap` (worker `cleanup`), que recifra no provedor e na versão de chave atuais os segredos antigos |
| `NAGARE_VAULT_ADDRESS`, `NAGARE_VAULT_TOKEN`, `NAGARE_VAULT_TRANSIT_*` | | só leitura dos segredos `vault:v<n>:` gravados antes da porta, até o rewrap movê-los |
| `NAGARE_SECRET_KEY_FILE`, `NAGARE_SECRET_KEY_VERSION` | | só leitura dos segredos `local:v<n>:` gravados antes da porta, até o rewrap movê-los |
| `NAGARE_EGRESS_DENY_CIDRS` | | faixas a mais para bloquear (pods e services do cluster) |
| `NAGARE_EGRESS_ALLOW_CIDRS` | | faixas liberadas, só para teste local |
| `NAGARE_DISPATCH_CONCURRENCY` | `32` | envios ao mesmo tempo no processo |
| `NAGARE_MAX_IN_FLIGHT` | `4` | envios ao mesmo tempo por assinatura |
| `NAGARE_RETRY_SCHEDULE` | `30s,2m,10m,30m,1h,2h,4h` | intervalos entre tentativas; o último se repete |
| `NAGARE_CIRCUIT_THRESHOLD` | `5` | falhas seguidas até a assinatura entrar em espera |
| `NAGARE_DELIVERY_MAX_AGE` | `72h` | prazo até a entrega virar `dead` |
| `NAGARE_RETENTION` | `720h` | idade em que eventos e entregas são apagados |
| `NAGARE_PROVISIONER_DATABASE_URL` | | role que cria schemas, só no provisioner |

## Registro de tenants do Kanri (KUM-119, ADR 13)

Com `TENANCY_FEED=kafka` (tópico `kanri.tenant.v1`) ou `TENANCY_FEED=file` (`tenants.json` do BYOC), a API admite o tenant de cada requisição pelo registro da `kumi-tenancy`: desconhecido, `provisioning`, `suspended` ou `closed` → 401 `KUMI-0013`; sem o produto `nagare` → 403 `KUMI-0003`; `usage_blocked` → 403 `KUMI-0016`. O `/readyz` espera a carga (`tenant-registry`). O resolver de `TENANCY_SOURCE` continua dando o schema, e a ingestão de eventos não passa pelo registro. Com `TENANCY_FEED` vazio o registro fica desligado (transição). Variáveis no README da `kumi-tenancy`.

## Testes

`make test-integration` sobe Postgres, Redpanda e Vault com testcontainers e um endpoint de cliente falso com TLS. Os testes conferem que cada evento chega uma vez durante e depois de uma queda do endpoint, que a assinatura verifica, que o circuito limita as tentativas, que retry e replay trazem de volta as entregas mortas e que um worker morto no meio do envio reenvia com o mesmo `webhook-id`. Também conferem que o rewrap move um segredo `vault:v1:` para o envelope `kk1.vault.` sem quebrar a assinatura das entregas.

O `go.mod` aponta o `kumi-keys` para `../../libs/kumi-keys/go` com `replace`, até o repositório da lib ser publicado com tag.
