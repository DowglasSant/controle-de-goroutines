# Controle de Goroutines — Cenários de Mercado Financeiro

Projeto educativo com **7 padrões** de controle de goroutines, todos aplicados
a um cenário realista de bolsa de valores.

## Estrutura

```
controle-de-goroutines/
├── main.go
└── patterns/
    ├── waitgroup/    # Padrão 1 — sync.WaitGroup
    ├── semaphore/    # Padrão 2 — Semáforo com canal bufferizado
    ├── workerpool/   # Padrão 3 — Worker Pool
    ├── marketctx/    # Padrão 4 — context.Context (cancelamento/timeout)
    ├── marketgroup/  # Padrão 5 — errgroup (fail-fast)
    ├── ratelimiter/  # Padrão 6 — Rate Limiter com time.Ticker
    └── pipeline/     # Padrão 7 — Pipeline com canais
```

## Como executar

```bash
go mod tidy
go run main.go
```

---

## Os 7 Padrões

### 1. `sync.WaitGroup` — Aguardar conclusão

**Arquivo:** [patterns/waitgroup/waitgroup.go](patterns/waitgroup/waitgroup.go)

**Cenário:** Processamento em lote de ordens ao fim do pregão. Todas as ordens
são processadas concorrentemente e o relatório só é gerado quando **todas** terminam.

**Mecanismo:**
```
wg.Add(1)          → antes de cada goroutine
defer wg.Done()    → dentro de cada goroutine, ao terminar
wg.Wait()          → bloqueia até o contador zerar
```

**Quando usar:** disparar N tarefas paralelas e aguardar todas antes de continuar.

---

### 2. Semáforo com Canal Bufferizado — Limitar concorrência

**Arquivo:** [patterns/semaphore/semaphore.go](patterns/semaphore/semaphore.go)

**Cenário:** Buscar cotações de 20 ativos num provedor externo que limita a
5 conexões simultâneas.

**Mecanismo:**
```
semaforo := make(chan struct{}, 5)  // buffer = máximo simultâneo

semaforo <- struct{}{}   // ADQUIRE: bloqueia se cheio
defer func() { <-semaforo }()      // LIBERA: ao sair da goroutine
```

**Quando usar:** limitar concorrência de acesso a APIs, bancos ou qualquer
recurso com cota de conexões.

---

### 3. Worker Pool — Pool fixo de goroutines

**Arquivo:** [patterns/workerpool/workerpool.go](patterns/workerpool/workerpool.go)

**Cenário:** Motor de execução de ordens com N executores fixos processando
uma fila contínua de ordens.

**Mecanismo:**
```
filaOrdens := make(chan Ordem)  // canal de tarefas

// N workers criados UMA vez, reaproveitados para todas as tarefas
for i := 0; i < N; i++ {
    go worker(filaOrdens, resultados, &wg)
}

close(filaOrdens)  // sinaliza fim — workers encerram via range
```

**Quando usar:** processamento de filas com alto volume onde criar uma goroutine
por tarefa seria custoso.

---

### 4. `context.Context` — Cancelamento e timeout

**Arquivo:** [patterns/marketctx/marketctx.go](patterns/marketctx/marketctx.go)

**Cenário:** Monitores de preços em tempo real que precisam ser desligados
graciosamente quando o pregão encerra.

**Mecanismo:**
```
ctx, cancel := context.WithTimeout(ctx, 1*time.Second)
defer cancel()

// dentro de cada goroutine:
select {
case <-ctx.Done():
    return  // encerra limpo
case <-ticker.C:
    // trabalho normal
}
```

**Quando usar:** qualquer operação que precisa de shutdown gracioso, timeout
ou propagação de cancelamento em árvores de goroutines.

---

### 5. `errgroup` — Goroutines paralelas com fail-fast

**Arquivo:** [patterns/marketgroup/marketgroup.go](patterns/marketgroup/marketgroup.go)

**Cenário:** Agregar preços de B3, NYSE, NASDAQ e LSE em paralelo. Se qualquer
bolsa falhar, a operação inteira é cancelada.

**Mecanismo:**
```
g, ctx := errgroup.WithContext(context.Background())

g.Go(func() error {
    // se retornar erro, cancela ctx e os demais
    return consultarBolsa(ctx, bolsa)
})

err := g.Wait()  // retorna o primeiro erro (ou nil)
```

**Diferença do WaitGroup:** propaga erros e cancela as demais goroutines automaticamente.

**Quando usar:** operações paralelas onde um erro de qualquer parte invalida o resultado.

---

### 6. Rate Limiter — Controlar frequência

**Arquivo:** [patterns/ratelimiter/ratelimiter.go](patterns/ratelimiter/ratelimiter.go)

**Cenário:** Bot de HFT que deve respeitar o limite da corretora de 5 ordens/segundo
para não ter a conta suspensa.

**Mecanismo:**
```
// 1 token a cada (1s / limite) = taxa desejada
limiter := time.NewTicker(time.Second / 5)

for _, ordem := range ordens {
    <-limiter.C  // aguarda o próximo slot — rate limiting aqui
    go enviarOrdem(ordem)
}
```

**Quando usar:** submissão de ordens, chamadas a APIs com quota, envio de
notificações em massa.

---

### 7. Pipeline — Estágios encadeados por canais

**Arquivo:** [patterns/pipeline/pipeline.go](patterns/pipeline/pipeline.go)

**Cenário:** Fluxo completo de uma ordem: Receber → Validar → Cotar → Executar → Confirmar.
Cada estágio é uma goroutine que processa independentemente.

**Mecanismo:**
```
// Cada função recebe e retorna um canal — estágios são compostos:
confirmadas := confirmar(executar(cotar(validar(receber(n)))))

for ordem := range confirmadas {
    // consome o resultado final
}
// fechar o canal da fonte propaga o fechamento por todo o pipeline
```

**Quando usar:** ETL, processamento de eventos em stream, transformações
sequenciais com paralelismo natural entre estágios.

---

## Comparativo rápido

| Padrão          | Controla          | Caso de uso típico                        |
|-----------------|-------------------|-------------------------------------------|
| WaitGroup       | Sincronização     | Aguardar N tarefas paralelas              |
| Semáforo        | Concorrência máx  | Limitar conexões a recurso externo        |
| Worker Pool     | Nº de goroutines  | Processar fila com alto volume            |
| Context         | Ciclo de vida     | Shutdown gracioso, timeout                |
| errgroup        | Erros paralelos   | Fail-fast em operações interdependentes   |
| Rate Limiter    | Frequência        | Respeitar quotas de API                   |
| Pipeline        | Fluxo de dados    | ETL, stream processing                    |
