# Relatório técnico e de QA do orquestrador de pagamentos

## Resultado da validação

O serviço Go recebeu pagamentos, estornos e assinaturas em um ambiente Docker com DynamoDB e SQS no LocalStack e com o simulador Atlas/Boreal. A suíte com `-race`, o `go vet`, os seis cenários HTTP independentes e as regressões dos quatro achados anteriores passaram.

A revisão reproduziu um falso sucesso na rota interna de renovações sob conflitos repetidos. A rota agora devolve `503` com a contagem parcial quando uma assinatura esgota o limite de retentativas. A repetição com a mesma data retoma o trabalho pendente. [Reprodução e correção](#renovação-manual-sob-conflito)

## 1. Como a aplicação funciona

| Etapa | O que acontece | Por que existe |
| --- | --- | --- |
| API aceita o pedido | Grava a chave de idempotência e o pagamento pendente na mesma transação. Responde `202` com o ID. | O cliente pode repetir a chamada após perder a resposta sem criar outro pagamento. |
| Publicador encontra o trabalho | Consulta o índice de itens vencidos no DynamoDB e envia o ID do trabalho à SQS. | Uma queda entre salvar o pagamento e publicar a mensagem deixa trabalho recuperável no banco. |
| Worker assume a tentativa | Usa a versão do documento para gravar a intenção de cobrar antes de chamar o gateway. | Dois workers podem receber o mesmo trabalho, mas só um assume a mesma tentativa. |
| Gateway responde ou fica inconclusivo | O worker grava um resultado definitivo ou agenda a reconciliação. | A confirmação da mensagem na SQS ocorre depois que o próximo passo está persistido. |
| Cliente acompanha o resultado | Consulta `GET /v1/payments/{id}` para obter o estado mais recente e o histórico. | O resultado pode chegar depois do `202`, inclusive por webhook. |

O [domínio](internal/orquestrador/domain) concentra as transições, o saldo de estorno e as regras de vencimento. A [aplicação](internal/orquestrador/service.go) coordena transações e processamento assíncrono. Os [adaptadores](internal/orquestrador/adapter) implementam API, DynamoDB, SQS e os protocolos dos gateways. As [interfaces](internal/orquestrador/port/port.go) separam essas dependências das regras. O domínio tem testes que rodam sem rede.

### Exemplo de criação e consulta

Na pasta `candidato`, suba o ambiente com `docker compose up -d --build --wait`.

```bash
curl -i http://localhost:8080/v1/payments \
  -H 'Idempotency-Key: qa-exemplo-1' \
  -H 'Content-Type: application/json' \
  -d '{"amount":1050,"currency":"USD","cardToken":"tok_ok","customerRef":"cliente-demo"}'
```

O corpo da resposta inicial com HTTP `202` tem o seguinte formato.

```json
{"id":"pay_EXEMPLO","status":"PROCESSING"}
```

A chave repetida com o mesmo pedido devolve o mesmo ID. Se a mesma chave for usada com outro valor, a API retorna `409`. Na rodada de QA, **16 chamadas HTTP concorrentes** com a mesma chave retornaram um único ID e o simulador registrou uma cobrança. Para consultar a resposta real, substitua `pay_EXEMPLO` pelo ID retornado.

```bash
curl -fsS http://localhost:8080/v1/payments/pay_EXEMPLO
```

## 2. Problemas encontrados e correções

### Atlas · Um timeout seguido de 503 liberava uma reserva indevidamente

**Problema reproduzido.** Em uma venda de **1.050 centavos**, o Atlas estornou **500**, mas a resposta expirou. A retentativa recebeu `503`. O worker tratava esse retorno como falha definitiva do estorno original, liberava a reserva e aceitava outro pedido de **700**, embora restassem apenas **550**.

**Correção.** O estado inconclusivo fica persistido no DynamoDB. O pedido segue em `PROCESSING`, com a reserva ativa. As retentativas do Atlas reaproveitam a chave de idempotência e o corpo da chamada original. Como o `503` descreve a chamada posterior, o resultado da tentativa anterior continua em aberto. Após oito tentativas inconclusivas, o pedido segue para conciliação com a reserva intacta.

**QA.** O teste repetiu o timeout seguido de `503` e confirmou que o pedido de 700 é recusado. Uma aprovação posterior contabilizou os 500 uma única vez. [Testes de reconciliação](internal/orquestrador/reconciliation_test.go)

### Boreal · Uma queda antes do envio deixava consultas recorrentes sem prazo

**Problema reproduzido.** O worker gravava a intenção de cobrar e caía antes de chamar o Boreal. Na retomada, as consultas pelo mesmo `orderid` voltavam vazias e o pagamento seguia em `UNKNOWN` com novas consultas agendadas. Um resultado vazio deixa incerto se houve cobrança.

**Correção.** O worker consulta a tentativa original e respeita o prazo `BOREAL_RECONCILIATION_TIMEOUT`, de **10 minutos por padrão**. Mesmo com prazo menor que o timeout HTTP, realiza ao menos uma consulta. Se a confirmação continuar ausente, encerra as consultas automáticas, grava uma única pendência e emite `pagamento_requer_conciliacao`. O pagamento continua em `UNKNOWN` até chegar evidência conclusiva.

**Exemplo.** Com `tok_timeout_boreal`, o simulador registra a venda e deixa a resposta atrasar. A consulta `POST /boreal/query` com o `orderid` original encontra a cobrança, o pagamento vai para `CAPTURED` e o QA confirma uma única cobrança no simulador. Se as consultas permanecerem vazias, o pagamento fica em conciliação com a tentativa original. [Contrato do Boreal](simulador/README.md) · [Testes de reconciliação](internal/orquestrador/reconciliation_test.go)

### Estorno · Um webhook confirmado deixava a mesma quantia também reservada

**Problema reproduzido.** Em outra venda de **1.050 centavos**, um webhook tardio confirmou um estorno de **500** que já estava em conciliação. O total estornado passou corretamente a 500. Como o pedido interno ainda estava em `PROCESSING`, o cálculo mantinha também uma reserva de 500 e só oferecia 50 em vez de 550.

**Correção.** O comando interno `reconcile-refund` associa uma referência já confirmada pelo gateway ao pedido de estorno. O operador informa seu identificador e a referência da evidência que comprova o vínculo. Uma transação marca o pedido como `SUCCEEDED`, libera a reserva e grava a auditoria. A referência do provedor pode ser vinculada uma única vez. Se a resposta HTTP de uma retentativa já identificar o estorno, o worker usa a mesma regra de contabilização e vínculo. Um webhook de painel com o mesmo valor mantém a reserva do pedido interno até haver evidência de que são a mesma operação.

### Exemplo de conciliação com evidência

```bash
docker compose exec -T orquestrador /orquestrador reconcile-refund \
  --refund-id ref_EXEMPLO \
  --provider-reference at_re_000123 \
  --operator operador.qa \
  --evidence chamado-321
```

**QA.** A ferramenta recusou uma solicitação sem evidência. Depois da conciliação, o total estornado permaneceu em **500 centavos** e a API aceitou o pedido pelos **550 centavos restantes**. Repetir o comando preservou a auditoria original. Duas operações concorrentes usando a mesma referência produziram um único vínculo. [Comando e pré-requisitos](README.md#conciliar-um-estorno-confirmado) · [Regressão do vínculo](internal/orquestrador/refund_confirmation_test.go)

### Assinatura · A cobrança parava de consultar o Boreal, mas o ciclo continuava ocupando a fila

**Problema reproduzido.** Com a cobrança em conciliação, a assinatura reagendava trabalho a cada quatro segundos. Em seis iterações observadas no LocalStack, foram publicadas seis mensagens na SQS e gravadas seis novas versões da assinatura. O ciclo continuava associado ao mesmo pagamento.

**Correção.** A entrada em conciliação retira a assinatura da agenda da SQS e preserva o ID do pagamento do ciclo. Uma confirmação conclusiva grava o resultado e reativa a assinatura na mesma transação do DynamoDB. Isso evita perder a retomada se o worker cair. As reentregas que já estavam na fila encontram a assinatura suspensa e preservam o estado.

**QA.** Durante a espera, o LocalStack registrou **zero novas mensagens na SQS e zero gravações da assinatura**, inclusive com seis reentregas simuladas. Após o webhook, o ciclo manteve um único pagamento, em `CAPTURED`. Num ciclo de 30 dias vencido em **15 de janeiro**, o próximo vencimento ficou em **14 de fevereiro**, mesmo com confirmação tardia. [Testes de assinatura](internal/orquestrador/subscription_review_test.go)

### Mensagem de espera · O gatilho era um timeout do gateway

**Problema.** A mensagem podia aparecer logo após um timeout, mesmo com apenas alguns segundos de espera. Um pagamento ainda na fila ou com resposta pendente do gateway podia esperar mais tempo sem apresentar o aviso.

**Correção.** O orquestrador persiste o início da espera. A consulta inclui `message` quando o pagamento continua em `PROCESSING` ou `UNKNOWN` e atinge `PAYMENT_WAIT_MESSAGE_AFTER`, de **10 segundos por padrão**. Ao chegar ao resultado final, a consulta deixa de incluir a mensagem. O cliente recebe o aviso na próxima consulta ao mesmo ID.

### Exemplo de consulta após o prazo de espera

O gateway ainda responde como pendente, e a API já pode orientar o cliente a aguardar.

```json
{
  "id": "pay_EXEMPLO",
  "status": "PROCESSING",
  "message": "Seu pagamento ainda está em andamento. Por favor, aguarde a confirmação e acompanhe o status por aqui."
}
```

Use `PAYMENT_WAIT_MESSAGE_AFTER` para configurar outro prazo, como 15 segundos.

```bash
PAYMENT_WAIT_MESSAGE_AFTER=15s docker compose up -d orquestrador
```

**QA.** Com o gateway pendente e sem timeout, a API mostrou o aviso após **10,03 s** na configuração padrão e **3,03 s** com prazo de 3 segundos. Em ambos os casos, a mensagem desapareceu em `CAPTURED`. Um teste com relógio controlado também cobriu um pagamento ainda na fila e um timeout anterior ao prazo. [Testes do aviso](internal/orquestrador/service_test.go)

### Worker legado · Estornos rejeitados apareciam como concluídos

**Problema reproduzido.** Depois de um estorno parcial, o worker podia usar a referência daquele estorno no lugar da referência da venda. O Boreal devolvia HTTP `200` com `response=3`, e o worker registrava a operação como sucesso.

**Correção.** A seleção da referência considera apenas a venda capturada. O worker só grava o estorno com HTTP `200`, `response=1` e uma referência válida de estorno. A credencial também foi retirada do log do formulário.

**QA.** Os testes do segundo estorno parcial e da resposta `3` falharam com o comportamento original reconstituído e passaram com as correções. A [análise do legado](legado/ANALISE.md) registra outros riscos, como descarte de mensagens e truncamento de centavos, fora dessas duas correções. [Testes do legado](legado/estorno_test.go)

## 3. Evidências da rodada de QA

| Verificação | Resultado |
| --- | --- |
| `go vet` e suíte com `-race` | Passaram nos pacotes de domínio, aplicação, adaptador HTTP, legado e simulador conforme suas suítes. |
| Concorrência no DynamoDB e entrega pela SQS | Oito criações simultâneas devolveram um pagamento. Dois consumidores disputaram a mesma mensagem sem duplicar a cobrança. Os testes também cobriram disputa de saldo, vínculo único de estorno e renovação. |
| Seis cenários HTTP independentes | Passaram validação de entrada, idempotência sob concorrência, cascata, isolamento de um timeout, estornos concorrentes com estorno de painel e assinatura com cartão roubado. |
| Timer do aviso com espera real | A aplicação isolada usou DynamoDB e SQS do LocalStack e um gateway de teste mantido em estado pendente. Os prazos de 10 e 3 segundos foram confirmados. |
| Comando interno e assinatura em conciliação | O comando liberou a reserva uma vez. O cenário de assinatura confirmou zero reprogramações durante a espera e retomada pelo webhook. |
| Rota interna sob contenda persistente | O teste reproduz a falha original e verifica que a rota responde `503` com a contagem parcial. A repetição da chamada conclui o lote com um único pagamento por assinatura. |

### Renovação manual sob conflito

**Problema reproduzido.** O QA criou uma assinatura elegível no DynamoDB do LocalStack e injetou oito conflitos de versão seguidos nas tentativas de atualização. A chamada a `POST /internal/run-renewals` devolvia HTTP `202`, embora o horário solicitado ainda estivesse pendente de gravação.

**Correção.** Quando uma assinatura esgota as retentativas, a rota continua processando as demais e responde HTTP `503` com o número de assinaturas cujo trabalho elegível foi gravado nesta execução. O chamador pode repetir o pedido com a mesma data. Os ciclos já vinculados continuam com o mesmo pagamento.

**Regressão.** Com duas assinaturas elegíveis, o teste injetou oito conflitos em uma delas. A primeira chamada retornou `503` com uma assinatura agendada. Com a falha removida, a segunda retornou `202` com a assinatura restante. A terceira retornou `202` com zero e o banco manteve um único pagamento por assinatura. [Teste da renovação manual](internal/orquestrador/renewal_conflict_test.go)

## 4. Como repetir os testes

Na pasta `candidato`, execute os testes com o ambiente do Compose ativo:

```bash
go vet ./...
TEST_LOCALSTACK_URL=http://localhost:4566 \
TEST_API_URL=http://localhost:8080 \
TEST_SIMULATOR_URL=http://localhost:9090 \
go test -race -count=1 ./...
```

Para seguir um pagamento específico nos logs estruturados, substitua o ID de exemplo:

```bash
docker compose logs --no-log-prefix orquestrador | rg 'pay_EXEMPLO'
```

Os logs correlacionam pagamento, tentativa, gateway e estorno. Os testes de integração pressupõem que o DynamoDB permaneça disponível durante a recuperação da aplicação. A modelagem, os limites e as decisões operacionais estão em [DECISOES.md](DECISOES.md).
