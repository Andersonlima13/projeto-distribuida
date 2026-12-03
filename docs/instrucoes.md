# Roteiro visual — Apresentação

## 1. Arquitetura

```mermaid
flowchart LR
    APP[Aplicação] --> SDK[SDK]
    SDK -->|UDP| B[Broker primário]
    B --> Q[Filas por inscrito]
    B --> ADM[Admissão]
    B --> T[Tópicos / sessões]
    B -. snapshots .-> R[Réplica]
    Q -->|DELIVER / GAP| SDK
    SDK --> APP
```

**Frase:**
> SDK oculta UDP e cluster; broker concentra controle e fanout.

---

## 2. Fluxo cliente → broker

```mermaid
sequenceDiagram
    participant App
    participant SDK
    participant Broker

    App->>SDK: Connect
    SDK->>Broker: HELLO
    Broker-->>SDK: WELCOME

    App->>SDK: Create / Subscribe
    SDK->>Broker: CREATE / SUBSCRIBE
    Broker-->>SDK: CONTROL_ACK

    App->>SDK: Publish
    SDK->>Broker: PUBLISH
    Broker->>Broker: Admitir + sequenciar
    Broker-->>SDK: PUB_RESULT

    Broker-->>SDK: DELIVER / GAP
    SDK-->>App: Callback
```

**Frases:**
> Controle usa confirmação; dados usam at-most-once.

> Cada inscrito recebe uma fila própria.

---

## 3. Proteção e tolerância

```mermaid
flowchart LR
    P[Publicação] --> TB[Token bucket]
    TB --> DRR[DRR]
    DRR --> SEQ[Sequência]
    SEQ --> F[Fila por inscrito]
    F -->|cheia| OLD[Drop-oldest]
    OLD --> GAP[GAP]
    F -->|atrasa muito| DEG[Degradado]
```

```mermaid
flowchart LR
    HB[Heartbeat] -->|timeout| PROMO[Réplica promove]
    PROMO --> EPOCH[++ epoch]
    EPOCH --> RESUME[Cliente envia RESUME]
    RESUME --> GAP[Intervalo ausente vira GAP]
```

**Frases:**
> Token bucket limita publicador.

> DRR distribui ingresso.

> Fila lenta não bloqueia fila saudável.

> Drop-oldest prefere evento recente.

> Falha → réplica → epoch → resume → GAP.

---

## 4. Testes

```mermaid
flowchart LR
    CFG[Definições do projeto] --> CODE[Cenários Go]
    CODE --> RUN[Execução bench]
    RUN --> MET[Métricas]
    MET --> JSON[JSON]
    MET --> CSV[CSV]
```

**Frases:**
> Cenários implementados: `steady-fanout`, `burst-publisher`, `slow-subscriber`, `primary-failover`.

> Métricas: latência, vazão, perdas, THROTTLE, Jain.

> Unidade atual: bancada/simulação.

---

## 5. Resultados

### 5.1 steady-fanout

![steady-fanout](../results/analise-cenarios/steady-fanout.png)

**Frases:**
> 100 publicações × 10 inscritos.

> 1000 entregas.

> p50 3 ms — p99 5 ms — p99.9 5 ms.

> Sem perdas sintéticas.

### 5.2 burst-publisher

![burst-publisher](../results/analise-cenarios/burst-publisher.png)

**Frases:**
> P1 100 — P2 50 — P3 33 — P4 25.

> 208 aceitas — 192 THROTTLE.

> Jain 0.760940.

### 5.3 slow-subscriber

![slow-subscriber](../results/analise-cenarios/slow-subscriber.png)

**Frases:**
> 100 publicações.

> 1000 entregas saudáveis.

> 25 overflow.

> Latência sintética 2 ms.

### 5.4 primary-failover

![primary-failover](../results/analise-cenarios/primary-failover.png)

**Frases:**
> 5 publicações — 5 perdas — 0 entregas.

> Recuperação simulada próxima de 50 ms.

> Não mede heartbeat real.

---

## 6. Conclusão

```mermaid
flowchart LR
    UDP[UDP] --> FAST[Baixa latência]
    FAST --> LOSS[Possível perda]
    LOSS --> GAP[GAP observável]
    QUEUE[Fila limitada] --> ISOL[Isolamento]
    ADM[Admissão] --> FAIR[Justiça]
    SNAP[Snapshot] --> CONT[Continuidade]
```

**Frases:**
> UDP para frescor.

> Fila limitada para isolamento.

> At-most-once para baixa latência.

> GAP torna perda visível.

> Limite atual: failover real ainda não integrado.

> Próximo passo: carga UDP distribuída real.

---

## 7. Demonstração

```mermaid
sequenceDiagram
    participant Terminal1 as Broker
    participant Terminal2 as Demo

    Terminal1->>Terminal1: go run broker
    Terminal2->>Terminal1: HELLO
    Terminal1-->>Terminal2: WELCOME
    Terminal2->>Terminal1: CREATE + SUBSCRIBE
    Terminal2->>Terminal1: PUBLISH hello
    Terminal1-->>Terminal2: PUB_RESULT
    Terminal1-->>Terminal2: DELIVER
```

**Comandos:**

```sh
go run ./cmd/broker -address 127.0.0.1:9000
go run ./cmd/demo -broker 127.0.0.1:9000 -client demo-client
```
