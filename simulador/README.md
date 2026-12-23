# Simulador dos gateways

Roda em `localhost:9090`. Guarda tudo em memória: reiniciar apaga.

## Atlas

JSON, valores em centavos. Cabeçalho `Authorization: Bearer atlas_test_key`.

| Chamada | Uso |
| --- | --- |
| `POST /atlas/charges` | Cobra. |
| `GET /atlas/charges?attempt_id=...` | Procura cobranças pelo `attempt_id`. Devolve `{"data": []}` se não achar. |
| `POST /atlas/charges/{id}/refunds` | Estorna `{"amount": 500}`. |

```json
{ "amount": 1050, "currency": "USD", "card_token": "tok_ok", "metadata": { "attempt_id": "att_1" } }
```

Os dois `POST` aceitam `Idempotency-Key`: a mesma chave com o mesmo corpo devolve a primeira resposta, e com outro corpo devolve `409`.

| Status | Significado |
| --- | --- |
| `200` | Aprovado. |
| `202` | Pendente. O resultado chega por webhook, segundos depois. |
| `402` | Recusado. O motivo está em `error.code`: `insufficient_funds`, `stolen_card` ou `do_not_honor`. |
| `503` | Fora do ar. O pedido não foi processado. |
| Outros `4xx` | Pedido inválido. O motivo está em `error.code`. |

## Boreal

Formulário (`application/x-www-form-urlencoded`), valores em decimal (`10.50`), com o campo `security_key=boreal_test_key`. **Não tem idempotência:** dois pedidos iguais são duas cobranças.

| Chamada | Campos |
| --- | --- |
| `POST /boreal/transact` | `type=sale`, `amount`, `currency`, `card_token`, `orderid` |
| `POST /boreal/transact` | `type=refund`, `transactionid`, `amount` |
| `POST /boreal/query` | `orderid`. Devolve `count` e os dados da última cobrança com esse `orderid`. |

A resposta também é um formulário e o HTTP é sempre `200`:

| `response` | Significado |
| --- | --- |
| `1` | Aprovado. |
| `2` | Recusado. `response_code`: `202` saldo insuficiente, `252` cartão roubado, `201` do not honor. |
| `3` | Erro. O pedido não foi processado. O motivo está em `responsetext`. |

## Webhooks

O simulador chama `ATLAS_WEBHOOK_URL` e `BOREAL_WEBHOOK_URL`, por padrão `http://host.docker.internal:8080/webhooks/atlas` e `/boreal`. Se o seu serviço rodar dentro do compose, troque as duas variáveis.

```json
{
  "id": "evt_000003",
  "type": "refund.succeeded",
  "created_at": "2026-01-10T12:00:00Z",
  "charge_id": "at_000001",
  "attempt_id": "att_1",
  "amount": 1050,
  "currency": "USD",
  "refund_id": "at_re_000002",
  "refund_amount": 500
}
```

Tipos: `charge.succeeded`, `charge.failed` (com `code`) e `refund.succeeded` (com `refund_id` e `refund_amount`). Todos os valores são em centavos, nos dois gateways.

Cada evento é entregue duas vezes, com o mesmo `id`. Sem resposta `2xx`, há mais três tentativas, e depois o evento se perde.

| Gateway | Assinatura |
| --- | --- |
| Atlas | `Atlas-Signature: t=<unix>,v1=<hex>`, HMAC-SHA256 de `<t>.<corpo>` com o segredo `atlas_whsec` |
| Boreal | `X-Boreal-Signature: <hex>`, HMAC-SHA256 do corpo com o segredo `boreal_whsec` |

## Cartões de teste

| Token | Comportamento |
| --- | --- |
| `tok_ok` | Aprova nos dois. |
| `tok_sem_saldo` | Saldo insuficiente nos dois. |
| `tok_sem_saldo_2x` | Saldo insuficiente nas duas primeiras cobranças, somando os dois gateways. Depois aprova. |
| `tok_roubado` | Cartão roubado nos dois. |
| `tok_recusa_atlas` | "Do not honor" no Atlas, aprova no Boreal. |
| `tok_recusa_geral` | "Do not honor" nos dois. |
| `tok_atlas_fora` | Atlas responde `503`, Boreal aprova. |
| `tok_timeout_cobrou` | Atlas **cobra** e não responde a tempo. |
| `tok_timeout_sem_cobranca` | Atlas trava **sem cobrar** na primeira chamada de cada `Idempotency-Key`. Na segunda, aprova. |
| `tok_timeout_boreal` | "Do not honor" no Atlas. Boreal **cobra**, não responde a tempo e não manda webhook. |
| `tok_so_webhook` | Atlas responde `202` e aprova 5 segundos depois, por webhook. |
| `tok_webhook_antes` | Atlas aprova, e o webhook chega antes da resposta HTTP. |

Em caso de travamento, a resposta demora 30 segundos.

## Conferência

| Chamada | Uso |
| --- | --- |
| `GET /_admin/charges` | Lista tudo o que foi enviado ao banco. É a verdade: compare com o seu estado. |
| `POST /_admin/refunds` | Estorno feito no painel do gateway: `{"chargeId": "at_000001", "amount": 500}`. Só o webhook avisa. |
| `POST /_admin/reset` | Apaga tudo. |

As rotas `/_admin` são para teste. O seu serviço não pode usá-las.
