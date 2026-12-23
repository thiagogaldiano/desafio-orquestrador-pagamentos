# Incidente: estornos aceitos que não aconteceram

O worker em `estorno.go` lê pedidos de estorno de uma fila SQS e chama o gateway Boreal (contrato em `../simulador/README.md`). Quem o escreveu saiu da empresa. Roda uma instância em produção, e os testes passam.

O que chegou do suporte:

> Na semana passada, 20 clientes pediram estorno. A API respondeu 202 para todos. O dinheiro não voltou para nenhum deles, mas o nosso sistema mostra os 20 pagamentos como estornados. Quase todos já tinham recebido um estorno parcial antes, e esse primeiro funcionou.

> Outra coisa, não sei se tem relação: um cliente pediu de volta 19,99 e recebeu 19,98.

O que chegou da infraestrutura:

> Ontem o gateway ficou instável por uma hora. A fila de estornos passou horas atrasada depois disso, e no deploy da noite alguns pedidos sumiram: não estão na fila nem foram estornados.

Os campos do banco são os das structs do arquivo. O gateway permite consultar uma transação e o total já estornado dela.
