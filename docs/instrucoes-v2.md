# Instruções de apresentação — Middleware Pub/Sub v2

## Cenário C — Interação ao Vivo

Este documento organiza a apresentação nas seis perguntas solicitadas. Ele combina a arquitetura visual, o funcionamento técnico, os resultados observados e as limitações ainda existentes.

---

## 1. Arquitetura da solução

A solução está separada em três camadas principais:

- **Aplicação:** usa a biblioteca pública e não conhece UDP, wire, filas ou partições;
- **SDK cliente:** mantém a sessão, envia operações, recebe respostas e executa callbacks;
- **Broker:** valida sessões, registra tópicos e inscrições, aplica admissão, atribui sequência e faz fanout.

### Estrutura arquitetural

```mermaid
flowchart LR
    APP[Aplicação] --> SDK[SDK cliente]
    SDK -->|HELLO / PUBLISH / SUBSCRIBE| B1[Broker primário]
    B1 --> T[Tópicos e inscrições]
    B1 --> S[Sessões]
    B1 --> A[Admissão]
    B1 --> Q[Filas por inscrito]
    B1 --> D[Degradação]
    B1 --> R[Snapshots e heartbeat]
    R -. estado de controle .-> B2[Broker réplica]
    Q -->|DELIVER / GAP| SDK
    SDK --> APP
```

### Pacotes relacionados

- `api/`: contrato público, tipos e códigos de erro;
- `client/`: SDK, sessão, callbacks e deduplicação;
- `internal/wire/`: cabeçalho e corpos binários;
- `internal/transport/`: socket UDP;
- `internal/broker/`: orquestração;
- `internal/topic/`: tópicos e inscrições;
- `internal/session/`: sessões;
- `internal/queue/`: filas por inscrito;
- `internal/admission/`: token bucket e DRR;
- `internal/degrade/`: pressão e lento persistente;
- `internal/topology/`: partições e redirect;
- `internal/replication/`: heartbeat e snapshots;
- `metrics/` e `scenarios/`: métricas e cenários;
- `cmd/broker`, `cmd/demo` e `cmd/bench`: executáveis.

### Por que esta arquitetura foi escolhida

A separação evita que a aplicação conheça detalhes internos. Cada módulo possui responsabilidade única e pode ser testado independentemente.

Um broker monolítico teria sido mais simples de implementar no início, mas dificultaria:

- isolamento por fila;
- substituição de políticas de admissão;
- teste separado de tópicos e sessões;
- evolução para partições;
- replicação assíncrona;
- manutenção do ciclo de vida do cliente.

### Trade-offs

- mais arquivos e interfaces internas;
- maior complexidade inicial;
- melhor isolamento e evolução;
- menor acoplamento entre rede, estado e aplicação.

---

## 2. Fluxo de comunicação entre clientes e broker

### Visão geral

```mermaid
sequenceDiagram
    participant App as Aplicação
    participant SDK as SDK cliente
    participant Broker as Broker
    participant Queue as Fila do inscrito

    App->>SDK: Connect / Publish / Subscribe
    SDK->>Broker: HELLO ou PUBLISH ou SUBSCRIBE por UDP
    Broker-->>SDK: WELCOME / PUB_RESULT / CONTROL_ACK / ERROR
    Broker->>Broker: Validar, admitir e atribuir sequência
    Broker->>Queue: Enfileirar cópia por inscrito
    Queue-->>SDK: DELIVER ou GAP
    SDK-->>App: Callback assíncrono
```

### Plano de controle

As operações de controle são:

- `HELLO`;
- `WELCOME`;
- `CREATE_TOPIC`;
- `DELETE_TOPIC`;
- `SUBSCRIBE`;
- `UNSUBSCRIBE`;
- `RESUME`;
- `CONTROL_ACK`;
- `ERROR`.

Cada operação possui `RequestID`. O cliente pode tentar novamente em caso de timeout.

O broker mantém cache de resposta por endereço, `RequestID` e tipo da mensagem. Portanto, um retry idêntico recebe novamente o mesmo resultado sem criar uma nova inscrição ou tópico.

### Conexão

1. A aplicação chama `client.Connect`.
2. O SDK abre um socket UDP local.
3. O SDK resolve o endereço do broker.
4. Envia `HELLO` com `ClientID`, `Role` e `RequestID`.
5. O broker cria ou recupera a sessão.
6. O broker responde `WELCOME` com `SessionID`, epoch e endereço primário conhecido.

### Operações de tópico e inscrição

1. `CreateTopic` solicita criação ou confirmação do tópico.
2. `Subscribe` envia tópico e `SubscriptionID`.
3. O broker verifica sessão e tópico.
4. O registry registra o vínculo.
5. `CONTROL_ACK` confirma a operação.
6. `DeleteTopic` remove o registro e envia `TOPIC_CLOSED` aos inscritos.
7. `Unsubscribe` remove o vínculo sem fechar toda a sessão.

### Publicação

1. A aplicação chama `Publish(topic, payload)`.
2. O SDK cria `PublishBody`.
3. O SDK envia um único datagrama `PUBLISH`.
4. O broker valida sessão, epoch e tópico.
5. O broker aplica o token bucket e o DRR.
6. Uma publicação aceita recebe sequência monotônica por tópico.
7. O broker copia o evento para filas dos inscritos.
8. O broker responde `PUB_RESULT` ao publicador.

`PUB_RESULT` confirma apenas o processamento pelo broker. Não confirma entrega aos inscritos.

### Entrega

A fila entrega dois tipos de evento:

- `DELIVER`: mensagem disponível com sequência;
- `GAP`: intervalo de sequência perdido.

Ao receber `DELIVER`, o SDK:

- descarta sequência menor ou igual à última vista;
- detecta salto entre sequências;
- emite GAP para o intervalo não recebido;
- atualiza a última sequência;
- coloca o callback da aplicação no worker assíncrono.

### Plano de controle versus plano de dados

| Plano | Mensagens | Retransmissão | Semântica |
|---|---|---|---|
| Controle | HELLO, tópico, subscribe, resume | Retry limitado | Idempotente por RequestID |
| Dados | PUBLISH, DELIVER | Sem retransmissão automática | At-most-once |

Essa separação é uma escolha importante: operações de controle podem esperar confirmação sem tocar o caminho de dados. Publicações e entregas mantêm baixa latência e podem ser perdidas.

### Falha de comunicação

Se o broker falha:

1. a sessão continua conhecida pelo SDK apenas até o estado disponível;
2. o cliente tenta rota conhecida ou replica;
3. envia `RESUME`;
4. envia os últimos cursors por tópico;
5. recebe GAP para intervalos ausentes;
6. continua recebendo eventos novos.

A reconexão automática completa ainda não está integrada ao SDK.

---

## 3. Lógica dos mecanismos implementados

## 3.1 UDP

UDP foi escolhido no plano de dados porque o objetivo é latência baixa e evento atual.

TCP retransmitiria uma mensagem perdida e poderia atrasar eventos posteriores. Em interação ao vivo, atrasar o lance atual por causa de um lance antigo perdido pode ser pior do que informar GAP.

### Implementação

- `internal/transport/udp.go`;
- `internal/wire/header.go`;
- `internal/wire/bodies.go`.

### Limite

Cada datagrama é limitado a 1200 bytes para evitar fragmentação e payload excessivo.

### Trade-off

- menor overhead;
- menor latência;
- sem entrega garantida;
- sem ordem garantida pelo transporte;
- perda observável pela sequência.

## 3.2 At-most-once

A semântica adotada é at-most-once:

- uma mensagem pode ser entregue uma vez;
- uma mensagem pode ser perdida;
- o broker não mantém histórico;
- PUBLISH não é retransmitido;
- DELIVER não é retransmitido.

### Implementação

- `client/client.go`:
  - envio único de PUBLISH;
  - deduplicação por sequência;
- `internal/broker/broker.go`:
  - atribuição de sequência;
  - fanout sem ACK por mensagem.

### Trade-off

A mensagem não fica esperando confirmação, mas pode desaparecer durante rede ou failover.

## 3.3 Sequência por tópico

Cada publicação aceita recebe um número monotônico dentro do tópico no primário.

Exemplo:

```text
lance-1: sequência 10
lance-2: sequência 11
lance-3: sequência 12
```

Se o cliente recebeu 10 e depois recebe 12:

```text
GAP de 11
```

Se receber 11 depois de já ter recebido 12:

- a mensagem é atrasada;
- a sequência é descartada;
- não é entregue novamente.

Implementação: `internal/broker/broker.go` e `client/client.go`.

## 3.4 Filas por inscrito

Cada `SubscriptionID` possui uma fila limitada independentemente das outras filas.

Os limites são:

- quantidade máxima de mensagens;
- quantidade máxima de bytes.

Implementação: `internal/queue/queue.go`.

Um subscriber lento não participa da memória ou execução de outros subscribers. Sua fila pode crescer até o limite e depois aplicar drop-oldest.

## 3.5 Drop-oldest

Quando a fila excede o limite:

1. remove a mensagem mais antiga;
2. reduz contadores de mensagens e bytes;
3. registra a sequência removida;
4. adiciona ou coalesce o GAP;
5. preserva o evento novo.

Exemplo:

```text
Fila: 8, 9, 10
Nova mensagem: 11
Resultado: 9, 10, 11
GAP: 8
```

### Por que drop-oldest

Para placar, lance ou reação ao vivo:

- o evento mais novo é mais valioso;
- o evento antigo pode não representar mais o estado atual;
- atraso da fila inteira deve ser evitado;
- memória deve ser limitada.

Alternativas:

- **drop-newest:** rejeitaria o evento atual;
- **fila ilimitada:** pode esgotar memória;
- **persistência:** atenderia replay, mas viola a semântica efêmera da v1.

## 3.6 Token bucket

O token bucket controla uma taxa média por publicador e permite uma quantidade limitada de rajada.

Se o publicador não possui token:

- não ocorre fanout;
- o broker responde `THROTTLE`;
- a mensagem não é contabilizada como publicada aceita.

Implementação: `internal/admission/admission.go`.

### Trade-off

- protege o broker;
- evita publicador monopolizando capacidade;
- exige calibração;
- uma rajada legítima pode ser rejeitada.

## 3.7 DRR

DRR significa Deficit Round Robin.

O escalonador mantém crédito por publicador e alterna seu turno de processamento. Um publicador com rajada não deve ocupar o ingresso indefinidamente.

Implementação: `internal/admission/admission.go`.

Alternativa FIFO:

- seria mais simples;
- poderia favorecer o publicador que chegou primeiro;
- não distribuiria justiça pelo mesmo conjunto de publicadores.

## 3.8 Degradação

O monitor observa três estados:

1. **Normal:** fila abaixo dos limites de pressão;
2. **Pressão:** fila acima dos limites de alerta;
3. **Lento persistente:** pressão continua além do tempo configurado.

Implementação: `internal/degrade/degrade.go`.

Em lento persistente:

- a inscrição é removida logicamente;
- o broker protege memória e latência;
- outros subscribers não dependem dessa fila.

A desconexão é o último recurso porque quebra a experiência daquele cliente.

## 3.9 Replicação assíncrona

A réplica recebe somente estado mínimo:

- tópicos;
- inscrições;
- sessões necessárias;
- epoch.

Não recebe:

- todas as mensagens em trânsito;
- conteúdo completo das filas;
- histórico de publicação.

Implementação:

- `internal/replication/replication.go`;
- `Broker.ControlSnapshot()`;
- `Broker.ApplyControlSnapshot()`.

### Trade-off

- primário mantém baixa latência;
- estado de controle pode continuar;
- eventos em trânsito podem ser perdidos;
- replay histórico não é prometido.

## 3.10 Heartbeat e promoção

O heartbeat marca liveness do broker ou da réplica.

Se o timeout é atingido:

1. a réplica suspeita da falha;
2. `Promote` garante uma única promoção;
3. `PromotePartition` incrementa epoch;
4. a réplica passa a ser primária.

Implementação: `internal/replication/replication.go` e `Broker.PromotePartition`.

Limitação atual: os componentes existem, mas não há composição completa de dois processos brokers enviando heartbeat/snapshot pela rede no `cmd/broker`.

## 3.11 Resume e GAP

Quando o cliente reconecta:

1. envia `SessionID`;
2. envia o último cursor por tópico;
3. o broker atualiza o endereço da sessão;
4. compara cursor e sequência atual;
5. informa intervalo ausente por GAP;
6. devolve CONTROL_ACK.

Exemplo:

```text
cliente recebeu até 40
broker possui até 47
GAP de 41 a 47
```

GAP pode surgir por:

- overflow da fila;
- desconexão;
- failover;
- perda de rede;
- ausência de dados no novo primário.

Como não existe anel físico de retomada, o broker não reenvia os eventos ausentes.

---

## 4. Como foram realizados os testes

## 4.1 Origem das definições

Os testes foram definidos a partir de:

- `Projeto-PubSub-ProgDistribuida.pdf`;
- `etapa1_distribuida.md`;
- `docs/Guia_Desenvolvimento_Middleware_PubSub_Go.docx`;
- `docs/Estrutura_Projeto_e_Plano_Implementacao_PubSub_Go.docx`.

As decisões principais vieram do Cenário C:

- baixa latência;
- volume irregular;
- muitos consumidores;
- poucos publicadores em rajada;
- tolerância a perda;
- isolamento de subscriber lento;
- evidência de perda.

## 4.2 Método de implementação dos testes

Os testes foram separados por responsabilidade:

- `api/types_test.go` valida contrato público;
- `internal/wire/*test.go` valida codec e rejeição;
- `internal/queue/*test.go` valida limites e GAP;
- `internal/broker/*test.go` valida fanout e controles;
- `client/*test.go` valida integração loopback;
- `internal/admission/*test.go` valida bucket e DRR;
- `internal/degrade/*test.go` valida estados;
- `internal/topology/*test.go` valida partições;
- `internal/replication/*test.go` valida heartbeat e snapshot;
- `metrics/*test.go` valida percentis e exportação;
- `scenarios/*test.go` valida registry e cenários.

A IA foi usada para dividir o projeto em fases, gerar módulos menores e criar testes correspondentes. A estrutura foi revisada manualmente contra os documentos de arquitetura e os resultados foram registrados no repositório.

## 4.3 Métricas avaliadas

O `metrics.Collector` registra:

- publicações;
- bytes publicados;
- entregas;
- bytes entregues;
- latência p50;
- latência p99;
- latência p99.9;
- perdas por overflow;
- perdas por failover;
- perdas por rede;
- THROTTLE;
- índice de Jain;
- duração do cenário.

### Interpretação das métricas

- **p50:** mediana da latência;
- **p99:** latência da cauda longa;
- **p99.9:** latência dos casos mais extremos;
- **vazão:** mensagens ou bytes processados por unidade de tempo;
- **overflow:** perda causada por fila cheia;
- **failover:** perda causada pela falha de primário;
- **network:** perda observada pela rede;
- **THROTTLE:** publicação rejeitada pela admissão;
- **Jain:** uniformidade da vazão entre publicadores.

O índice de Jain é:

$$
J = \frac{(\sum x_i)^2}{n\sum x_i^2}
$$

Quando todas as vazões são iguais, Jain é 1. Quando uma única fonte concentra todo o tráfego, o índice se aproxima de 1/n.

## 4.4 Cargas usadas

| Cenário | Carga | Objetivo |
|---|---|---|
| steady-fanout | 100 publicações × 10 inscritos | Fanout estável |
| burst-publisher | 4 publicadores sintéticos, rajada 100 | Rajada e justiça |
| slow-subscriber | 100 publicações × 10 inscritos saudáveis | Isolamento e overflow |
| primary-failover | 5 publicações, intervalo 50 ms | Perda por failover |

Os cenários são executados por:

```sh
go run ./cmd/bench -scenario steady-fanout
go run ./cmd/bench -scenario burst-publisher
go run ./cmd/bench -scenario slow-subscriber
go run ./cmd/bench -scenario primary-failover
```

A saída é gravada em `results/` como JSON e CSV.

### Limite metodológico

Os cenários atuais são determinísticos e, em parte, sintéticos:

- latências não são capturas de rede;
- burst não cria quatro publishers UDP reais;
- slow subscriber não cria callback real bloqueante;
- failover usa Sleep em vez de derrubar processo brokers;
- não há repetição distribuída suficiente para intervalos estatísticos.

---

## 5. Resultados dos testes

## 5.1 steady-fanout

### Dados

- publicações: 100;
- inscritos: 10;
- entregas: 1000;
- p50: 3 ms;
- p99: 5 ms;
- p99.9: 5 ms;
- overflow: 0;
- failover: 0;
- THROTTLE: 0.

![steady-fanout](../results/analise-cenarios/steady-fanout.png)

### Como o cenário foi executado

Para cada uma das 100 publicações, o cenário registrou uma entrega para cada um dos 10 inscritos. Latência foi atribuída por `subscriber%5+1`, produzindo valores de 1 a 5 ms.

### Por que p50/p99/p99.9 foram diferentes

- p50 encontrou o valor mediano: 3 ms;
- p99 encontrou a entrega na posição da cauda superior: 5 ms;
- p99.9 também ficou em 5 ms;
- a diferença não vem de rede real, mas da distribuição sintética 1–5 ms.

### Conclusão

O modelo representa fanout proporcional: 100 publicações geram 1000 entregas para dez inscritos.

A conclusão válida é sobre contagem e percentis sintéticos. Não prova latência real do broker ou da rede.

### Contexto real

Em um leilão com 10 aplicativos recebendo uma oferta, 100 lances resultariam em 1000 entregas. p99 crescente em uma execução real indicaria que parte dos clientes está ficando atrasada.

## 5.2 burst-publisher

### Dados

- vazões aceitas: 100, 50, 33 e 25;
- publicações aceitas: 208;
- entregas: 208;
- THROTTLE: 192;
- Jain: 0.760940;
- latências: 1/1/1 ms.

![burst-publisher](../results/analise-cenarios/burst-publisher.png)

### Como P1–P4 foram definidos

O cenário dividiu a rajada-base de 100 por 1, 2, 3 e 4:

- P1: 100;
- P2: 50;
- P3: 33;
- P4: 25.

### Por que houve 192 THROTTLE

```text
P1 rejeita 0
P2 rejeita 50
P3 rejeita 67
P4 rejeita 75
Total: 192
```

As rejeições são calculadas pela diferença entre a rajada-base e a vazão aceita sintética.

### Por que Jain foi 0.760940

Com vazões desiguais, o índice não chega a 1:

- 1 indica vazão perfeitamente uniforme;
- 0.760940 indica distribuição desigual;
- P1 recebe aproximadamente quatro vezes o P4.

### Conclusão

O cenário demonstra cálculo de vazão, rejeição e justiça. Não demonstra token bucket executando em quatro publishers UDP reais.

### Contexto real

Em um leilão, P1 pode exceder o limite. P1 receberá THROTTLE e deverá reduzir a taxa. P2–P4 deverão continuar processando sem serem afetados pela rajada de P1.

## 5.3 slow-subscriber

### Dados

- publicações: 100;
- entregas saudáveis: 1000;
- overflow: 25;
- latências: 2/2/2 ms;
- perdas de rede: 0;
- failover: 0.

![slow-subscriber](../results/analise-cenarios/slow-subscriber.png)

### Como ocorreram os 25 overflow

O cenário calcula:

```text
Messages / 4 = 100 / 4 = 25
```

Os 25 não resultam de uma fila real física cheia. Foram registrados diretamente pela métrica como overflow sintético.

### Por que p50/p99/p99.9 são 2 ms

Toda entrega saudável recebeu 2 ms sintéticos. Portanto:

- mediana: 2 ms;
- p99: 2 ms;
- p99.9: 2 ms.

Isso não mede callback lento ou rede real.

### Conclusão

O cenário demonstra a contabilidade separada entre entregas saudáveis e overflow.

Não demonstra:

- callback bloqueante real;
- fila física cheia;
- emissão real de GAP;
- desconexão por lento persistente.

### Contexto real

Um usuário em rede lenta pode demorar a processar callbacks. Sua fila atinge o limite; eventos antigos são descartados e GAP é emitido. Os usuários saudáveis continuam recebendo o fluxo atual.

## 5.4 primary-failover

### Dados

- publicações: 5;
- entregas: 0;
- perdas por failover: 5;
- duração aproximada: 50,971 ms;
- Sleep configurado: 50 ms.

![primary-failover](../results/analise-cenarios/primary-failover.png)

### Como o cenário foi executado

O cenário registrou cinco publicações, cinco perdas por failover e nenhuma entrega. Em seguida aguardou 50 ms.

### Por que 5/5/0

O intervalo representa indisponibilidade do primário. Todas as mensagens registradas nesse intervalo são consideradas perdidas.

### Por que o tempo não representa failover real

A duração mede o `time.Sleep(50 ms)` mais overhead. Não mede:

- detecção por heartbeat;
- promoção da réplica;
- incremento de epoch;
- atualização da topologia;
- reconexão;
- primeiro DELIVER após recuperação.

### Conclusão

A métrica separa perda por failover e registra uma indisponibilidade aproximada. Não prova disponibilidade ou tempo real de recuperação.

### Contexto real

O cliente reconectaria à réplica, enviaria Resume e receberia GAP para lances não disponíveis. Sem anel físico, lances antigos não seriam reenviados.

## 5.5 Gargalos e limitações gerais

### Gargalos possíveis

- fila lenta pode pressionar memória;
- rajada pode produzir THROTTLE;
- replica assíncrona pode perder eventos em trânsito;
- payload próximo de 1200 bytes pode ser rejeitado;
- callback lento não pode bloquear o receive loop;
- rede pode descartar datagramas.

### Limitações dos resultados atuais

- métricas de latência são sintéticas em parte dos cenários;
- burst não cria publishers UDP reais;
- slow subscriber não cria callback lento real;
- failover usa Sleep;
- não existe repetição estatística suficiente;
- não há medição real de memória por fila;
- não há comparação em hosts separados.

### Requisitos atendidos

Parcialmente concluídos:

- tópicos;
- sessões;
- inscrições;
- publicação;
- fanout;
- fila limitada;
- drop-oldest;
- GAP;
- THROTTLE;
- topologia estática;
- snapshots internos;
- métricas;
- cenários.

Ainda dependem de integração real:

- failover entre processos;
- reconexão automática;
- heartbeat UDP periódico;
- sincronização real de snapshot;
- Resume integrado ao ciclo de reconexão;
- benchmark UDP distribuído.

---

## 6. Demonstração rápida de funcionamento

### Inicialização

Terminal 1:

```sh
go run ./cmd/broker -address 127.0.0.1:9000
```

Terminal 2:

```sh
go run ./cmd/demo -broker 127.0.0.1:9000 -client demo-client
```

### Demonstração

1. O demo abre o socket local.
2. Envia HELLO.
3. Recebe WELCOME.
4. Cria o tópico demo.
5. Cria uma inscrição.
6. Publica "hello".
7. Recebe PUB_RESULT.
8. Recebe DELIVER.
9. Executa callback assincronicamente.
10. Fecha o cliente com Close.

### O que demonstra

- sessão;
- criação de tópico;
- subscribe;
- publicação;
- resultado da publicação;
- entrega e sequência;
- callback separado;
- shutdown do cliente.

### O que não demonstra

- cluster com primário e réplica;
- heartbeat UDP real;
- promoção;
- reconexão automática;
- subscriber lento real;
- saturação de rede.

---

## 7. Conclusão da apresentação

O projeto implementa um núcleo funcional de middleware Pub/Sub:

- SDK utilizável;
- broker UDP;
- tópicos e inscrições;
- fanout;
- filas limitadas;
- admissão;
- degradação;
- perda observável;
- topologia estática;
- continuidade básica via snapshot;
- métricas e cenários.

As decisões foram coerentes com o Cenário C:

- UDP prioriza latência;
- at-most-once evita persistência e retransmissão;
- drop-oldest privilegia dados recentes;
- filas separadas isolam lentidão;
- GAP torna perdas observáveis;
- replicação assíncrona mantém baixa latência.

A Etapa 2 possui implementação substancial. A Etapa 3 ainda precisa de resultados distribuídos reais para fechar a avaliação completa.

Referências:

- `README.md`;
- `etapa1_distribuida.md`;
- `Projeto-PubSub-ProgDistribuida.pdf`;
- `docs/contexto_backlog_ordem_execucao.md`;
- `results/analise-cenarios/`;
- `Middleware-PubSub-Apresentacao.pdf`.
