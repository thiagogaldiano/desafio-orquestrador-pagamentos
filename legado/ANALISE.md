# Investigação dos estornos aceitos

## Causa dos falsos sucessos

O primeiro estorno funciona sobre a referência da venda. Ao salvá-lo, o worker acrescenta um registro `REFUND` com status `CAPTURED`. Na próxima solicitação, o código antigo escolhia o registro `CAPTURED` de maior ordinal. Assim, enviava a referência desse estorno em vez da referência da venda.

O Boreal procura uma venda pelo campo `transactionid`. Quando recebe a referência de um estorno, responde HTTP 200 com `response=3`, `Transaction not found` e uma referência vazia. O worker anterior tratava apenas `response=2` como falha. Ele incrementava `Refunded` e gravava uma tentativa como capturada, apesar de nenhum dinheiro ter voltado. A combinação explica a concentração de clientes com um estorno parcial anterior. O relato do suporte indica os sintomas. O código explica a sequência, mas a confirmação individual depende dos registros do gateway.

As correções selecionam somente uma venda capturada e exigem HTTP 200, `response=1` e uma referência não vazia para confirmar o estorno. Cada correção tem um teste de regressão em `estorno_test.go`.

## Outros defeitos em ordem de gravidade

1. **Entrega descartada antes da conclusão.** O worker marca o comando como processado antes de consultar o pagamento ou o gateway. Ele apaga a mensagem mesmo quando o handler falha. Erros transitórios podem eliminar o único pedido pendente. Uma reentrega também pode ser descartada pelo marcador gravado cedo demais.
2. **Retentativa de estorno com resultado desconhecido.** A requisição pode ter sido processada antes de uma falha de transporte. O Boreal não aceita chave idempotente. O loop pode submeter outro estorno enquanto houver saldo.
3. **Saldo protegido só pela leitura local.** O cálculo usa o valor lido e grava o documento inteiro. A implementação da interface apresentada não demonstra uma reserva condicional. Com mais de um worker ou outra origem de estorno, há risco de concorrência e de perder atualizações.
4. **Credencial em log e chamada sem prazo.** O formulário inteiro era registrado. A entrega remove esse conteúdo do log. O cliente HTTP padrão, o processamento serial e a pausa fixa de um minuto continuam capazes de atrasar a fila e a parada.
5. **Truncamento de valores.** O comando usa `float64`. A conversão direta para inteiro transforma `19.99 * 100` em 1998 centavos. Valores positivos também deveriam ser validados antes de reservar saldo.

## Como recuperar os clientes

Buscar no período do incidente os pagamentos com tentativas de estorno confirmadas sem referência, com estorno parcial anterior ou cujo `Refunded` diverge do extrato. Cruzar as IDs dos pedidos de estorno e as referências das vendas com a evidência do Boreal. Os campos do pacote não guardam a ID do comando junto da tentativa, então a reconstrução também pode exigir o histórico da API ou logs operacionais. Verificar os pedidos perdidos na fila e procurar diferenças de um centavo à parte.

Para cada venda, consolidar os estornos comprovados e calcular o saldo efetivamente disponível. Corrigir o histórico local com um identificador de reparação único e guardar a evidência usada. Se for preciso devolver dinheiro, reservar apenas a diferença confirmada e executar uma operação por vez, com nova conciliação em caso de resposta ambígua. Um total agregado pode ocultar estornos de mesmo valor. Casos sem atribuição segura ficam em análise manual. O contrato público do simulador Boreal não expõe o total mencionado no relato. Em produção, a comprovação exige extrato, painel ou suporte do provedor.
