# rpa-fila-orquestrador

Fila de trabalho durável para robôs de RPA: SQLite, entrega com posse (lease), retry com
backoff e jitter, DLQ, isolamento de mensagem venenosa, prioridade com anti-inanição e
relatório de SLA. Biblioteca padrão do Python, sem nenhuma dependência externa.

## O problema

Quase todo robô de RPA nasce com um `for`. A lista tem 1.000 notas fiscais para baixar do
portal, o robô entra no laço, e na nota 300 o portal devolve um HTTP 500 que ninguém tratou.
A exceção sobe, o processo morre — e as 700 notas seguintes simplesmente não rodam. Pior:
ninguém sabe onde ele parou. No dia seguinte a solução é sempre a mesma, rodar tudo de novo
desde a nota 1, torcendo para o portal se comportar dessa vez.

O `for` não é o problema. O problema é que o estado do trabalho está na memória de um
processo que pode morrer. Enquanto o "onde eu parei" for uma variável de laço, qualquer
queda apaga a resposta. E quando a resposta some, o time inteiro perde a capacidade de
responder a três perguntas básicas: o que já rodou, o que falhou, e o que está atrasado.

Este projeto é a peça que falta entre a lista e o `for`: uma fila de trabalho. O item sai
da lista e vira uma linha no banco, com estado, tentativas, prazo de posse e SLA. O robô
deixa de ser um laço e vira um consumidor. Se a máquina reiniciar no meio, a fila continua
de onde parou, porque ela nunca esteve na memória.

## Como funciona

Cada item é uma linha na tabela `itens` com um dos cinco estados: `pendente`,
`em_execucao`, `concluido`, `falho` (a DLQ) e `morto` (o veneno isolado). Toda mudança de
estado é validada contra a máquina de estados e gravada na tabela `transicoes`, com quando,
quem e por quê — o histórico é auditável item a item.

O worker chama `reivindicar(nome)`. A seleção do próximo item e o carimbo da posse
acontecem dentro da MESMA transação exclusiva (`BEGIN IMMEDIATE`), e é só isso que garante
que dois workers nunca peguem o mesmo item. O item volta com um `lease_ate`: ele é do
worker até aquele instante e de mais ninguém.

Se o worker termina, chama `concluir`. Se o item falha por erro de negócio, chama `falhar`,
e a fila decide: ainda tem tentativa, volta para `pendente` com `disponivel_em` adiado pelo
backoff; estourou o limite, vai para a DLQ com o último erro e o histórico de tentativas.
Se o worker some — máquina reiniciada, processo morto, cabo arrancado — ele não chama nada.
Quem devolve o item é o lease vencido. Ninguém precisa avisar a fila de que morreu.

```python
from fila import Fila
from fila.worker import PoolDeWorkers

f = Fila("trabalho.db", lease_segundos=60, max_tentativas=3)
for nota in notas:
    f.enfileirar(f"nf-{nota}", {"numero": nota}, prioridade="normal", sla_segundos=1800)

PoolDeWorkers(f, baixar_nota, n=4).iniciar()
```

## Como rodar

```
python demo.py
python -m unittest discover -s tests -v
```

O demo enfileira 500 notas fictícias, sobe 4 workers em threads, mata worker no meio do
trabalho de propósito, e mostra retry com backoff, lease vencido devolvendo o item, DLQ,
veneno isolado, anti-inanição e o relatório de SLA. Nada sai da pasta `saidas/` e nada
toca a rede.

## Decisões de projeto

- **Lease em vez de heartbeat.** Um worker que morre não consegue avisar nada. O prazo de
  posse resolve o caso sem nenhum canal de comunicação: se o lease venceu, o dono sumiu.
  `renovar_lease` cobre o item legitimamente lento.
- **Jitter no backoff não é enfeite.** Sem ele, os 60 retries de uma queda de portal são
  reagendados para exatamente o mesmo instante e batem no portal de novo, todos juntos.
- **Anti-inanição por pontos de espera.** Prioridade pura faz a fila baixa nunca rodar. Aqui
  cada bloco de espera vale pontos de prioridade, com teto: o item baixo sobe até furar a
  fila normal, e ainda assim um urgente novo passa na frente do que está esperando pouco.
- **Veneno é diferente de falha.** Falha é o item que dá exceção — isso tem retry. Veneno é
  o item que derruba o processo inteiro; ele volta pelo lease, derruba de novo, e viraria um
  loop infinito. Depois de N leases perdidos ele é isolado em `morto`, e a fila anda.
- **SQLite e não Redis.** O ponto do projeto é a semântica da fila, não a escala. Um arquivo
  em WAL aguenta com folga o volume de um robô de RPA e sobrevive ao reboot sem servidor.

## Limitações honestas

- Um arquivo SQLite não é uma fila distribuída entre máquinas; para isso, troque o backend.
- Os workers são threads do mesmo processo: bom para trabalho de I/O (que é o caso do RPA),
  não para trabalho de CPU.
- A recuperação de leases é oportunista, roda no `reivindicar`. Sem consumidor ativo, nada
  é recuperado — em produção isso vira uma tarefa periódica.
- O demo comprime o SLA para segundos, para caber num terminal.

## Por que isso importa numa vaga de RPA

Vaga de RPA cobra "tratamento de exceções" e "reprocessamento", e o que se vê na prática é
`try/except` com log. Esta é a resposta completa: idempotência por chave, retry com política
explícita, fila morta com evidência, e a garantia de exclusividade provada por teste
concorrente de verdade (500 itens, 8 threads, zero item entregue duas vezes). É a diferença
entre "rodou de novo tudo" e "continuou de onde parou".

## Testes

41 testes com `unittest`, sem mock de tempo escondido: um relógio injetável deixa lease,
backoff e SLA determinísticos, e os testes de concorrência usam threads reais.

## Licença

MIT — Matheus Raul.
