# Análise dos Cenários e dos Resultados

Esta pasta organiza os gráficos e a interpretação dos resultados existentes em `results/`. Os resultados são saídas reproduzíveis dos cenários implementados em `scenarios/scenarios.go`; são evidências de bancada/simulação e não substituem uma campanha de carga distribuída com processos UDP reais.

## Visão geral dos resultados

| Cenário | Publicações | Entregas | Latência p50/p99/p99.9 | Perda de overflow | Perda de failover | THROTTLE | Jain |
|---|---:|---:|---:|---:|---:|---:|---:|
| steady-fanout | 100 | 1000 | 3 / 5 / 5 ms | 0 | 0 | 0 | 0 |
| burst-publisher | 208 | 208 | 1 / 1 / 1 ms | 0 | 0 | 192 | 0.760940 |
| slow-subscriber | 100 | 1000 | 2 / 2 / 2 ms | 25 | 0 | 0 | 0 |
| primary-failover | 5 | 0 | 0 / 0 / 0 ms | 0 | 5 | 0 | 0 |

O índice de Jain vale 0 nos cenários sem medição por publicador. Isso não significa injustiça nesses cenários; significa que o resultado não registrou vazão por publicador.

## Cenário 1 — `steady-fanout`

### Dados

- 100 publicações;
- 10 inscritos;
- 1000 entregas, ou seja, 100 × 10;
- p50 = 3 ms;
- p99 = 5 ms;
- p99.9 = 5 ms;
- nenhuma perda e nenhum THROTTLE.

### Por que o resultado ocorreu

O cenário cria 100 eventos e registra uma entrega sintética para cada um dos 10 inscritos. Por isso, o número de entregas é dez vezes o número de publicações. A latência varia pelo identificador do inscrito e é calculada pelo próprio cenário em 1–5 ms, sem utilização de rede ou fila UDP real.

### O que esse resultado responde

- O observador consegue contabilizar vazão de fanout;
- a entrega foi completa no cenário configurado;
- não houve saturação, overflow ou throttling;
- a janela de latência ficou curta e estável no conjunto artificial.

### Limitação da evidência

Este gráfico não comprova a latência real de uma rede ou broker sob carga. Para validar esse requisito, seria necessário medir o tempo desde a publicação até o callback em processos distintos.

![Fanout estável](steady-fanout.svg)

## Cenário 2 — `burst-publisher`

### Dados

- 4 publicadores;
- vazões aceitas pelo cenário: 100, 50, 33 e 25;
- 208 publicações aceitas;
- 208 entregas;
- 192 rejeições/THROTTLE;
- latência p50/p99/p99.9 = 1 ms;
- índice de Jain = 0.760940.

Os publicadores recebem `100, 50, 33 e 25` enquanto a implementação usa divisão inteira de uma rajada de 100 por `1, 2, 3 e 4`. As variações não representam uma política real de token bucket executada em quatro clientes UDP; elas demonstram o formato do cálculo de vazão e justiça.

### Por que o resultado ocorreu

O cenário registra uma faixa decrescente de vazão aceita. Como as vazões não são iguais, o índice de Jain fica abaixo de 1. A tolerância a rajada foi representada por THROTTLE, e não por eventos recebidos de um broker real.

### O que esse resultado responde

- uma rajada pode ser limitada sem contradizer o modelo at-most-once;
- a aplicação distingue publicações processadas de publicações rejeitadas;
- existe uma medida pronta para justiça entre publicadores;
- a vazão aceita pode ser comparada pelo índice de Jain.

### Interpretação de Jain

Para vazões 100, 50, 33 e 25, o resultado 0.760940 mostra que o conjunto não é perfeitamente uniforme. Um índice próximo de 1 indicaria vazão proporcionalmente mais equilibrada.

![Rajada e justiça](burst-publisher.svg)

## Cenário 3 — `slow-subscriber`

### Dados

- 100 publicações;
- 10 inscritos saudáveis;
- 1000 entregas;
- 25 perdas por overflow;
- latência p50/p99/p99.9 = 2 ms;
- nenhuma perda por rede ou failover.

### Por que o resultado ocorreu

O cenário registra 100 × 10 entregas para os inscritos saudáveis. A quantidade `100 / 4 = 25` é registrada como perda de overflow, representando o quarto dos eventos afetado pela fila lenta. O inscrito lento não aparece como entrega individual no resultado atual.

### O que esse resultado responde

- a métrica separa corretamente uma perda por overflow de falha de rede e failover;
- os inscritos saudáveis continuaram contando entregas no cenário sintético;
- a política de degradação deveria proteger o restante do broker;
- a interpretação final depende da integração com uma fila real e callback lento.

### Limitação da evidência

Neste benchmark, um callback lento não é criado nem conectado a `queue.Queue`. Logo, os 25 registros de overflow são uma simulação de perda e não uma medição da aplicação real.

![Inscrito lento](slow-subscriber.svg)

## Cenário 4 — `primary-failover`

### Dados

- 5 publicações simuladas durante a falha;
- 5 perdas registradas como failover;
- 0 entregas;
- duração observada aproximada de 50,971 ms;
- configuração de recuperação definida em 50 ms.

### Por que o resultado ocorreu

O cenário registra cinco publicações, soma cinco perdas por failover e aguarda 50 ms. Os eventos não são entregues porque o cenário representa o intervalo da indisponibilidade. As perdas são separadas da classe de overflow.

### O que esse resultado responde

- a aplicação pode quantificar o tempo de recuperação;
- eventos perdidos durante a promoção podem ser separados das perdas de fila;
- um GAP ou perda por failover pode ser observado sem mascarar a causa;
- não há promessa de replay dos eventos em trânsito.

### Limitação da evidência

Não houve derrubada real de processo, heartbeat UDP, promoção de réplica ou reconexão do SDK. Portanto, os 50 ms medem apenas o `time.Sleep` do cenário e não o failover distribuído completo.

![Failover de primário](primary-failover.svg)

## Conclusão geral

Os resultados atendem ao objetivo básico da Etapa 2 de fornecer pacotes de métricas e cenários executáveis. Eles mostram como publicações, entregas, perdas e retardo podem ser contabilizados.

Para concluir a Etapa 3 do PDF, os cenários devem evoluir de chamadas sintéticas para processos reais capazes de:

- enviar datagramas UDP entre broker, publisher e subscriber;
- medir latência fim a fim com timestamps do publicador;
- bloquear ou atrasar um subscriber real;
- derrubar um broker primário real;
- confirmar reconexão, promoção, epoch e GAP;
- repetir testes várias vezes e apresentar medianas, máximos e percentis reais.
