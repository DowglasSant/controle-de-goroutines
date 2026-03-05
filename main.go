// controle-de-goroutines
//
// Projeto educativo: 7 padrões de controle de goroutines aplicados a
// um cenário realista de mercado financeiro (bolsa de valores).
//
// Padrões demonstrados:
//  1. sync.WaitGroup        — aguardar conclusão de N goroutines
//  2. Semáforo (canal buff) — limitar concorrência máxima
//  3. Worker Pool           — pool fixo de goroutines reaproveitadas
//  4. context.Context       — cancelamento / timeout de goroutines
//  5. errgroup              — goroutines paralelas com fail-fast
//  6. Rate Limiter          — controlar frequência de execução
//  7. Pipeline              — goroutines encadeadas por canais
//
// Para executar: go run main.go
package main

import (
	"fmt"

	"controle-de-goroutines/patterns/marketctx"
	"controle-de-goroutines/patterns/marketgroup"
	"controle-de-goroutines/patterns/pipeline"
	"controle-de-goroutines/patterns/ratelimiter"
	"controle-de-goroutines/patterns/semaphore"
	"controle-de-goroutines/patterns/waitgroup"
	"controle-de-goroutines/patterns/workerpool"
)

func main() {
	fmt.Println("==========================================================")
	fmt.Println("  Controle de Goroutines — Cenarios de Mercado Financeiro")
	fmt.Println("==========================================================")

	// 1. WaitGroup: processar lote de ordens e aguardar todas finalizarem
	waitgroup.Run()

	// 2. Semáforo: buscar cotações respeitando limite de conexões da API
	semaphore.Run()

	// 3. Worker Pool: motor de execução com N executores fixos
	workerpool.Run()

	// 4. Context: monitorar preços e desligar tudo ao fechar o pregão
	marketctx.Run()

	// 5. errgroup: agregar preços de múltiplas bolsas com fail-fast
	marketgroup.Run()

	// 6. Rate Limiter: bot de trading respeitando limite de ordens/segundo
	ratelimiter.Run()

	// 7. Pipeline: fluxo completo Receber→Validar→Cotar→Executar→Confirmar
	pipeline.Run()

	fmt.Println("\n==========================================================")
	fmt.Println("  Todos os padroes demonstrados com sucesso.")
	fmt.Println("==========================================================")
}
