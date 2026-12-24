# Nagare

Binário do Nagare (流れ, fluxo), o hub de streaming da plataforma Kumi. O Nagare é uma extensão, não um produto: vem com qualquer produto contratado, e o cliente a liga e desliga no Kanri (ADR 41). Ele leva ao cliente os eventos dos produtos que o tenant contratou e das extensões deles: consome os tópicos do Kura e do Kiroku, cria uma entrega por assinatura do tenant e chama o endpoint do cliente com assinatura Standard Webhooks, novas tentativas, DLQ e reenvio manual. O cliente também lê os eventos por cursor em `/nagare/v1/events`.

| Deployment | `RUN_MODE` | O que roda |
|---|---|---|
| `platform-nagare-api` | `api` | `/nagare/v1/event-types`, `/nagare/v1/subscriptions` e as entregas |
| `platform-nagare-delivery-worker` | `worker`, `NAGARE_WORKERS=ingest,dispatch,cleanup,relay` | consumo dos tópicos do Kura e do Kiroku, despacho por tenant, limpeza e o relay do outbox do próprio Nagare. Com o Nagare desligado, só uma passada por hora |

`RUN_MODE=all` roda API e workers no mesmo processo (dev e BYOC pequeno).

Comandos em [Rodar](#rodar) e [Testar](#testar).

## Objetivo

- Entregar cada evento do cliente pelo menos uma vez, assinado, com novas tentativas, circuito por assinatura e reentrega manual.
- Deixar o cliente recuperar o que perdeu: leitura por cursor, `recover`, `replays` e `redeliver` (ADR 18).
- Entregar só eventos dos produtos que o tenant contratou e das extensões deles.
- Não dar trabalho para um tenant que desligou o Nagare: nenhuma transação por evento, nenhum loop rápido.
- Não produz eventos de negócio nem guarda a trilha de auditoria: os eventos vêm dos produtos, e a trilha é do Kiroku.

## Contrato

O contrato sai do código (ADR 10 e ADR 12): as operações são registradas com huma em `internal/webhooks/httpapi`, e os erros vêm do catálogo `kumi-core/errs` mais os `NAGARE-*` de `internal/errcodes`, declarados por rota com o `kumi-openapi/apierr`. `httpapi.ExportSpec()` gera o documento; dele saem a política de escopo do `kumi-auth`, o Swagger UI e o snapshot `api/openapi/nagare.v1.yaml`.

| Comando | O que faz |
|---|---|
| `make openapi` | regrava o snapshot e a matriz de acesso a partir do código (commite o diff) |
| `go run ./cmd/platform-nagare openapi` | imprime o documento que o binário serve |
| `make api-lint` | `vacuum` sobre o snapshot (também roda no `make lint`) |
| `make api-breaking` | `oasdiff` contra a última tag `v*` |

O teste `TestCommittedSpecIsWhatTheCodeServes` falha se o snapshot não for o que o código serve. Nos testes de integração, um `apierr.Recorder` envolve o router e reprova a rota que responder um código que não declara.

O Swagger UI fica em `/nagare/v1/docs` (`API_DOCS_MODE`: `protected` exige token, `public`, `off`).

## API

| Rota | Escopo |
|---|---|
| `GET /nagare/v1/event-types` | `nagare:subscriptions:read` |
| `POST /nagare/v1/subscriptions`, `PATCH` e `DELETE .../{subscription_id}` | `nagare:subscriptions:write` |
| `GET /nagare/v1/subscriptions` e `GET .../{subscription_id}` | `nagare:subscriptions:read` |
| `POST .../{subscription_id}/secret/rotate` | `nagare:subscriptions:write` |
| `GET .../{subscription_id}/deliveries` e `GET .../deliveries/{delivery_id}` | `nagare:deliveries:read` |
| `POST .../deliveries/{delivery_id}/retry`, `POST .../{subscription_id}/replays`, `POST .../{subscription_id}/recover` e `POST /nagare/v1/events/{event_id}/redeliver` | `nagare:deliveries:write` |
| `GET /nagare/v1/events` e `GET .../events/{event_id}` | `nagare:events:read` |

Quem pode chamar cada rota está no escopo dela (ADR 42): uma pessoa ou um app do tenant do token, e só sobre ele. A `kumi-auth` recusa os outros com 403 `KUMI-0004` e um token sem `kumi_caller` com 401 `KUMI-0002`. A matriz completa está em `api/openapi/nagare.v1.access.csv`.

O bloco `x-kumi-scopes` na raiz do contrato (ADR 32) declara cada escopo com descrição e rótulo da página do console (`en` e `pt`), quem pode chamar (`callers`) e sobre qual tenant (`tenant`, ADR 42); nenhum escopo do Nagare tem marca. Ele é a fonte do catálogo do Kagi e sai de `internal/webhooks/httpapi/scopes.go`; O processo não sobe com escopo usado sem declaração, escopo declarado sem rota ou declaração que fere as regras do ADR 42; `TestEveryRouteRefusesWhoItsScopeDoesNotTake` manda a toda rota um token de cada tipo de chamador, e `TestOnlyKumiAuthTellsCallersApart` reprova código que decide sozinho quem chama.

A ordem em cada rota é a do ADR 02: token, escopo (do spec), tenant e rate limit (`429 KUMI-0012`, chave `tid:nagare`).

### Licença

O processo não sobe sem licença válida (`kumi-license`), em todo modo de execução. Serve qualquer licença com ao menos um produto: extensões não entram na licença (ADR 39). Licença vencida sobe; aí só a criação de assinatura é recusada (`403 KUMI-0017`) e o `migrate up` também recusa. Leituras, alteração, exclusão, rotação de segredo, retry, replay e as entregas seguem (ADR 12). O arquivo é relido a cada `LICENSE_CHECK_EVERY` e a métrica é `kumi.license.days_remaining`.

A licença e a fonte dos tenants precisam combinar, e o serviço confere ao subir (o `migrate up` não):

| `TENANCY_FEED` | Licença exigida |
|---|---|
| `file` | com `registry_sha256`, igual ao SHA-256 dos bytes do `tenants.json`. Um espaço a mais já não bate |
| `kafka` | sem `registry_sha256` |

Num reload com um par que não bate, o serviço relê a licença, compara de novo e, se ainda não bate, segue com o último arquivo bom e tenta na leitura seguinte. A métrica é `kumi.license.registry_mismatch`.

As chaves confiáveis vêm do binário. Só um binário compilado com `-tags kumi_dev` (`make build-dev`, `make run`) confia também nas chaves de `LICENSE_DEV_TRUSTED_KEYS_FILE`. A licença de desenvolvimento é emitida pelo `make dev-license`, ver [Rodar](#rodar).

- O segredo `whsec_...` só aparece na criação e na rotação. No banco ele fica cifrado pela porta `SecretCipher`, implementada sobre a porta de chaves do `kumi-keys`: envelope `kk1.<provedor>.…` com uma DEK por segredo e o tenant no contexto. O provedor (`vault`, `local` ou `aws`) vem das variáveis `KEYS_*`.
- A URL do cliente passa pela política de egress na criação, na edição e de novo no `Dialer` de cada envio (`internal/webhooks/adapters/egress`).

## Rodar

O perfil `local` (`config/local.env`) roda na sua máquina contra a infra do ambiente de dev, sem container local.

```bash
export KUMI_DEV_HOST=<host do ambiente de dev>
export NAGARE_VAULT_TOKEN=<token do Vault de dev>
```

```bash
make run
```

`make run` compila com `-tags kumi_dev`, cria (se faltar) e migra o banco `nagare_<usuário>` e sobe API e workers (`:8140`, admin em `:8141`). `KUMI_DEV_USER` (padrão: o usuário do sistema) isola o banco e os consumer groups. `make migrate` e `make migrate-status` usam o mesmo perfil.

### Licença de desenvolvimento

`make run` e `make migrate` chamam `make dev-license`, que usa a CLI `tools/kumi-license` (os repositórios `tools` e `libs` clonados ao lado deste, ou `LICENSE_CLI_DIR`):

1. gera, na primeira vez, uma chave descartável em `KUMI_LICENSE_DIR` (padrão `~/.kumi/dev-license/nagare`, fora do repositório);
2. emite `license.jwt` com o hash do `config/tenants.json` e grava `trusted_keys.json`;
3. emite de novo sempre que o `config/tenants.json` muda.

Cada repositório tem a sua pasta: a licença do Kura leva o hash do `tenants.json` do Kura. Nunca commite uma chave ou uma licença.

O `config/tenants.json` só vale com os bytes que o `registry.EncodeFile` escreve. Depois de editar à mão, rode `make tenants`; `TestTheCommittedDevTenantsHaveKuraAndBothExtensionsOn` reprova outro formato.

## Configuração

| Variável | Padrão | Para |
|---|---|---|
| `NAGARE_WORKERS` | `ingest,dispatch,cleanup,relay` | workers deste processo |
| `KAFKA_BROKERS` | | obrigatória na API (tópicos do Kagi) e nos workers `ingest` e `relay`, separada por vírgula |
| `AUTH_*` | | verificação do token (`kumi-auth/guard`) |
| `AUTH_REVOCATION_BROKERS`, `AUTH_REVOCATION_TOPIC`, `AUTH_REVOCATION_LOOKBACK` | `KAFKA_BROKERS`, `kagi.access.v1`, `20m` | tópico de revogação do Kagi e janela relida na partida. O tópico precisa existir: o `/readyz` só responde 200 depois de lê-lo |
| `DATABASE_SCHEMA` | `nagare` | base do schema do produto: as tabelas ficam em `<base>_nagare`, uma vez para todos os tenants (ADR 21). O `migrate` e o processo leem a mesma variável |
| `DATABASE_APP_ROLE` | | para o `migrate`: role de `DATABASE_URL`, que recebe os `GRANT`. Superuser, `BYPASSRLS` ou herdeiro do dono das tabelas é recusado |
| `NAGARE_JOBS_DATABASE_URL` | | workers `dispatch`, `cleanup` e `relay`: role próprio dos jobs que passam por todos os tenants, obrigatório para eles e diferente do `DATABASE_URL`. Também sem `BYPASSRLS`: cada transação abre no tenant da vez (ADR 07) |
| `DATABASE_JOBS_ROLE` | | para o `migrate`: role de `NAGARE_JOBS_DATABASE_URL`, que recebe os mesmos `GRANT` e passa pela mesma recusa |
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
| `API_DOCS_MODE` | `protected` | Swagger UI em `/nagare/v1/docs`: `protected`, `public` ou `off` |
| `LICENSE_FILE` | `/etc/kumi/license/license.jwt` | licença montada do Secret |
| `LICENSE_CHECK_EVERY` | `1h` | intervalo da releitura da licença |
| `RATELIMIT_BACKEND` | `memory` | `memory` (por réplica) ou `valkey` (exato, SaaS) |
| `RATELIMIT_DEFAULT_RPS`, `RATELIMIT_DEFAULT_BURST` | sem limite | taxa do tenant cujo contrato não define `rate`; a do contrato vale quando existe |
| `RATELIMIT_VALKEY_*` | | endereço e credenciais do Valkey |
| `AUDIT_ACCESS_READS` | `off` | quais leituras com sucesso vão para a trilha: `kiroku` (política do tenant lida de `AUDIT_SETTINGS_TOPIC` em `KAFKA_BROKERS`), `off`, `sensitive` ou `all`. Negações (403, 429) vão sempre. De um tenant sem o Kiroku ligado, nada vai, nem negação |
| `AUDIT_SETTINGS_TOPIC`, `AUDIT_DEFAULT_READS` | `kiroku.settings.v1`, `sensitive` | tópico das configurações do Kiroku e a política do tenant sem registro, com `AUDIT_ACCESS_READS=kiroku` |

## Trilha de auditoria (ADR 23)

- **Fatos:** cada mudança de assinatura grava, na mesma transação, um `nagare.audit.recorded.v1` no `outbox` do Nagare: assinatura criada, alterada, apagada, segredo rotacionado, `recover` (com `since` e `until`), `replays`, `retry` de entrega, `redeliver` de evento e a desativação pelo despacho. O ator vai em `ce_actorid`/`ce_actortype`: o usuário ou app do token, ou `system`/`nagare` na desativação. Os `details` levam filtros, status, contagens e só o host do endpoint: nunca o segredo nem a URL inteira.
- **Relay:** o worker `relay` publica o outbox de cada tenant, com o role de jobs e um produtor idempotente, no tópico `nagare.audit.v1`. O Nagare não cria tópicos: o deploy cria `nagare.audit.v1` com 3 partições, `cleanup.policy=delete` e retenção de 7 dias (`auditfact.BuildTopicConfig("nagare")`), como faz com os tópicos do Kura. Com o broker fora do ar, a mensagem espera no outbox sem gastar tentativa. Sem o tópico, ela gasta as 20 tentativas e fica em quarentena até um `kumi-events outbox requeue`.
- **Acessos:** o middleware do `kumi-auth` entrega cada requisição com token verificado ao `Recorder` do `accessaudit` (produto `nagare`). `GET /nagare/v1/events` e `GET /nagare/v1/events/{event_id}` são `x-kumi-audit: sensitive`, porque devolvem os dados dos eventos do cliente.
- **Kiroku no catálogo:** `kiroku.entry.recorded.v1` (`kiroku.entry.v1`) e `kiroku.checkpoint.signed.v1` (`kiroku.checkpoint.v1`) são assinados como qualquer evento, por webhook ou pull.

## Tenants e dados (ADR 13, ADR 21)

Os tenants vêm só do registro do Kanri na `kumi-tenancy`: `TENANCY_FEED=kafka` (tópico `kanri.tenant.v1`) ou `TENANCY_FEED=file` (`tenants.json`, dev e BYOC). `TENANCY_FEED` é obrigatório; vazio, o processo não sobe. O registro é montado uma vez por processo, roda com a API ou, num processo só de workers, com os workers, e o `/readyz` espera a carga (`tenant-registry`).

- **API:** o registro admite o tenant de cada requisição: desconhecido, `provisioning`, `suspended` ou `closed` → 401 `KUMI-0013`; com o Nagare desligado → 403 `KUMI-0018`, em toda rota. Um registro no formato antigo, sem o bloco `extensions`, ainda é lido por `products`: sem `nagare` → 403 `KUMI-0003`; `usage_blocked` → 403 `KUMI-0016`.
- **Produto contratado (ADR 08 seção 8, ADR 25):** o registro também diz quais produtos o tenant contratou e quais extensões vêm com eles. `GET /nagare/v1/event-types` lista só os tipos dos dois (e os `nagare.*`); um filtro que casa só com tipos de produto não contratado responde 403 `KUMI-0003`; a ingestão descarta o evento de produto não contratado e devolve ao retry o de tenant que o registro ainda não conhece. Quando o tenant deixa de contratar um produto, a assinatura fica como está e só deixa de receber os eventos dele.
- **Ingestão:** o tenant é o `tid` do envelope, sem o gate da API: um evento escrito antes de uma suspensão é processado. O consumidor só começa depois da primeira carga do registro.
- **Banco fora do ar:** a ingestão segura o evento e tenta de novo, de 200ms a 10s, até o banco voltar (`kumi.events.waiting`). Nada vai para a DLQ por isso. Um erro desconhecido vai depois de 5 tentativas (`kumi.events.failures`, `kumi.events.dead_letters`). O `/readyz` falha pela checagem do Postgres e o `/healthz` continua bom.
- **Despacho, limpeza e relay:** um loop por tenant do registro com o Nagare ligado, em qualquer estado, até o tenant sair do registro. Rodam com o role de `NAGARE_JOBS_DATABASE_URL`. Os tenants `byoc` e `platform` não têm loop.

### Ligado e desligado (ADR 41)

A mudança vale 2 minutos depois do pedido, no `effective_at` que o Kanri publica como janela no registro.

| Peça | Com o Nagare desligado |
|---|---|
| Ingestão | recusa pelos cabeçalhos, antes de abrir span ou transação, e só avança o offset (`kumi.events.refused`). Um evento é aceito se o Nagare estava ligado no `ce_time` **e** está ligado agora. Na dúvida (tenant desconhecido, registro velho ou no formato antigo), aceita |
| Webhooks | param no instante da mudança; o envio em curso termina e é registrado |
| Loops | os rápidos param. Uma passada ao desligar (ou ao subir) e outra a cada hora cuidam do outbox, da retenção, da troca de chave e das entregas pendentes, que terminam como `dead` com o motivo em `last_error`. Com o registro velho, as pendentes esperam |
| API | 403 `KUMI-0018` |

Assinaturas e segredos ficam. Ao religar, elas voltam a receber os eventos novos; os do período desligado não são recuperados, e as entregas `dead` só saem por `retry`, `replays` ou `recover`.

Todos os tenants ficam nas mesmas tabelas de `<DATABASE_SCHEMA>_nagare`. Quem separa é o RLS: toda tabela com `tenant_id` tem `FORCE ROW LEVEL SECURITY` e a política `tenant_id = NULLIF(current_setting('kumi.tenant_id', true), '')::uuid`, então uma transação sem tenant não vê nem grava nada. Um tenant novo não exige nada no Nagare. Em `KUMI_ENV=local`, `make run` lê o `config/tenants.json` do repositório (`KUMI_CONFIG_DIR`); no ambiente de dev, o arquivo montado em `/etc/kumi/tenancy/tenants.json`.

## Testar

| Comando | O que roda |
|---|---|
| `make test` | testes de unidade com `-race` e cobertura, sem Docker |
| `make test-integration` | `tests/integration` com Testcontainers. Precisa do Docker |
| `make lint` | `gofmt`, `go vet`, `golangci-lint`, Squawk nas migrações (`migrate-lint`) e o lint do contrato (`api-lint`) |

Os alvos com Docker leem `DOCKER_HOST` do contexto atual do `docker`. No GitHub, o `ci.yml` roda `make build lint test` em todo PR e merge na `develop`, e o `integration.yml` roda `make test-integration` só por `workflow_dispatch`.

Antes de todo push na `develop` que mude mais que Markdown, rode `make pre-push` com o Docker de pé, já com o `git pull --rebase` feito. Se a `develop` andar durante a rodada, faça o rebase e repita só quando os commits novos mexerem no código que a sua mudança usa ou altera. Ele roda o mesmo que o CI e mais as suítes que precisam de Docker (`make test-integration`). Essas o CI não roda, para poupar os minutos do Actions: o `integration.yml` só sobe à mão (`workflow_dispatch`). O `pre-push` também falha quando o código alcança uma vulnerabilidade publicada (`make vuln`, com o govulncheck) ou quando um commit novo traz um segredo (`make secrets`, com o gitleaks).

O `make contract-gate`, que o `pre-push` roda, compara o contrato com o da `develop` remota e recusa a quebra sem motivo. O motivo vai no fim da mensagem do commit que quebra: `Api-Breaking: <motivo>`.

`make test-integration` sobe Postgres, Redpanda e Vault com testcontainers e um endpoint de cliente falso com TLS. Os testes conferem que cada evento chega uma vez durante e depois de uma queda do endpoint, que a assinatura verifica, que o circuito limita as tentativas, que retry e replay trazem de volta as entregas mortas e que um worker morto no meio do envio reenvia com o mesmo `webhook-id`. Também conferem que o rewrap move um segredo `vault:v1:` para o envelope `kk1.vault.` sem quebrar a assinatura das entregas.

`internal/platform/bootstrap` roda o consumidor de verdade num broker em memória (`kfake`) e conta as transações: 51 eventos recusados abrem zero, e um atraso, um replay e uma volta aceitam só o que é devido. `tests/integration/extension_test.go` repete com Postgres e Redpanda.

Também conferem o contrato de erros de todas as rotas, a licença vencida (só a criação é recusada) e o rate limit por tenant.

Os tenants dos testes são de um registro (`tenanttest.NewFixture`) e dividem um schema, como em produção. Os testes de isolamento conferem que outro tenant não vê assinatura, entrega nem evento pela API; que um `SELECT` sem `WHERE`, com o role da API e com o de jobs, só devolve o próprio tenant em toda tabela com `tenant_id`; que sem tenant (inclusive numa conexão que já teve um) nada aparece e o insert é recusado; que toda tabela força o RLS com a política de `NULLIF`; e que o `migrate` recusa um role de aplicação ou de jobs com `BYPASSRLS`, superuser ou herdeiro do dono. O BYOC roda com `TENANCY_FEED=file` e um tenant.

O `go.mod` pede as libs pela versão publicada. Rode com `GOWORK=off`, como o CI.

## ADRs

- [02: validação única, quem valida o quê no controle de acesso](https://github.com/kumi-blocks/architecture/blob/develop/adr/02-validacao-unica.md)
- [07: isolamento dos dados por tenant](https://github.com/kumi-blocks/architecture/blob/develop/adr/07-dados-isolamento-por-tenant.md)
- [08: eventos internos e streaming de eventos para o cliente](https://github.com/kumi-blocks/architecture/blob/develop/adr/08-eventos-e-streaming.md)
- [10: documentação de API](https://github.com/kumi-blocks/architecture/blob/develop/adr/10-documentacao-de-api.md)
- [12: Nagare, piloto da API gerada do código, com rate limit e licença](https://github.com/kumi-blocks/architecture/blob/develop/adr/12-nagare-piloto-api-gerada-rate-limit-licenca.md)
- [13: Kanri e o registro de tenants nos produtos](https://github.com/kumi-blocks/architecture/blob/develop/adr/13-kanri-e-registro-de-tenants.md)
- [15: como a `kumi-events` implementa o ADR 08](https://github.com/kumi-blocks/architecture/blob/develop/adr/15-kumi-events-implementacao-do-08.md)
- [18: Nagare, leitura por cursor, recuperação, reentrega e desligamento automático](https://github.com/kumi-blocks/architecture/blob/develop/adr/18-nagare-leitura-por-cursor-recuperacao-e-reentrega.md)
- [21: fim do Hashira, tenants pelo Kanri e RLS nos produtos](https://github.com/kumi-blocks/architecture/blob/develop/adr/21-fim-do-hashira-tenants-pelo-kanri-e-rls-nos-produtos.md)
- [23: Kiroku, a trilha de auditoria do cliente](https://github.com/kumi-blocks/architecture/blob/develop/adr/23-kiroku-trilha-de-auditoria-do-cliente.md)
- [25: correções do Kiroku, revogação, ator de app e produto contratado](https://github.com/kumi-blocks/architecture/blob/develop/adr/25-correcoes-do-kiroku-revogacao-ator-de-app-produto-contratado.md)
- [32: escopos, profiles e áreas do console](https://github.com/kumi-blocks/architecture/blob/develop/adr/32-escopos-perfis-e-areas-do-console.md)
- [39: licença emitida e guardada pelo Kanri](https://github.com/kumi-blocks/architecture/blob/develop/adr/39-licenca-emitida-e-guardada-pelo-kanri.md)
- [41: Nagare e Kiroku são extensões](https://github.com/kumi-blocks/architecture/blob/develop/adr/41-nagare-e-kiroku-sao-extensoes.md)
