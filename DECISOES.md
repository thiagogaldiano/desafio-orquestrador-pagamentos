# Decisões do orquestrador

## DynamoDB

A tabela usa a chave de partição `id`. `p#` guarda o pagamento, suas tentativas e os estornos locais. `i#` associa uma chave de idempotência à impressão digital do pedido e ao ID retornado. `r#` aponta um estorno para seu pagamento. `refund-reference#` vincula uma referência do provedor a um único pedido de estorno e guarda a auditoria da confirmação. `s#` guarda a assinatura e sua sequência de pagamentos. `event#` registra webhooks aplicados.

Os índices esparsos `due-index` e `renewal-index` atendem, respectivamente, à publicação de trabalho vencido e à seleção de assinaturas para a rota com relógio explícito. Os índices são eventualmente consistentes. A leitura pontual do documento usa consistência forte. As versões dos documentos e os registros que só podem ser criados uma vez são protegidos por condições em transações. A reserva de saldo, a criação de ciclo e a deduplicação de webhook usam essas transações. O serviço não usa `Scan`.

O pagamento de um ciclo referencia a assinatura. Quando a cobrança entra em conciliação, a mesma transação retira a assinatura da agenda de trabalho. O resultado conclusivo reinsere a assinatura na agenda e mantém o ID do pagamento para que o worker conclua o ciclo existente.

## Três decisões

1. **Publicação com recuperação pelo índice de trabalho.** A gravação da API já deixa o trabalho elegível. O publicador reapresenta trabalhos ainda ativos. Isso aceita duplicatas na SQS e exige que o consumidor trate reentrega. Uma falha depois da publicação e antes do adiamento pode repetir a mensagem.
2. **Intenção persistida antes do gateway.** A tomada do trabalho é condicional e a reconciliação só repete a operação se o adaptador oferecer idempotência. A cobrança Boreal permanece em `UNKNOWN` se as consultas forem inconclusivas. Após `BOREAL_RECONCILIATION_TIMEOUT`, com padrão de 10 minutos, o worker encerra as consultas e grava uma pendência que pode ser fechada por confirmação posterior. No estorno Atlas, uma rejeição da retentativa mantém a reserva de uma operação já ambígua. A confirmação no gateway encerra a reserva e, após oito chamadas inconclusivas, a operação fica para conciliação.
3. **Tentativas e estornos no documento do pagamento.** A versão única simplifica a disputa de saldo e a ordem das transições. Há contenção em pagamentos com muitos eventos e um limite de 400 KiB por item. A próxima evolução separaria tentativas e estornos em itens individuais com transações sobre o saldo.

## Operação

Mediria idade do trabalho mais antigo, tempo de reconciliação, atraso da fila, conflitos do DynamoDB, latência e erro por gateway e divergência de estorno. Para atraso, verificaria publicação e capacidade dos workers. Para muitos pagamentos `UNKNOWN`, verificaria consultas e webhooks antes de liberar novas operações. Para divergência de estorno, suspenderia o reenvio daquele caso e confrontaria os registros com o provedor.

Com cem vezes mais tráfego, os índices com uma única partição lógica e o polling da outbox devem concentrar a carga. Dividiria a agenda em partições por faixa e bucket, separaria workers por tipo de trabalho e ajustaria a concorrência por gateway. A entrega local usa métricas propostas e eventos estruturados, sem um coletor de métricas. Também ficaram para evolução retenção dos eventos, interface operacional para as cobranças em conciliação e persistência entre reinícios do próprio LocalStack. O teste de durabilidade pressupõe que o DynamoDB continue disponível durante o reinício da aplicação.
