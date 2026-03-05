// Padrão 4: context.Context com Cancelamento / Timeout
//
// Cenário: Monitor de preços em tempo real durante o pregão.
// Cada ativo tem uma goroutine que fica publicando cotações periodicamente.
// Quando o pregão encerra (ou o timeout é atingido), o contexto é cancelado
// e TODAS as goroutines de monitoramento encerram graciosamente.
//
// Mecanismo:
//   - context.WithTimeout ou context.WithCancel geram um ctx e uma função cancel()
//   - As goroutines fazem select entre <-ctx.Done() e seu trabalho normal
//   - Ao cancelar, ctx.Done() é fechado e todas as goroutines detectam e saem
//
// Quando usar: qualquer operação de longa duração que precisa ser interrompida
// externamente — shutdown gracioso, timeout de operações, propagação de cancelamento.
package marketctx

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

func Run() {
	fmt.Println("\n=== [4] context.Context: Encerramento do Pregao ===")
	fmt.Println("Monitorando 4 ativos. Pregao dura 1 segundo...")

	// O pregão dura 1s — após isso, ctx.Done() é fechado automaticamente
	ctx, cancelar := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancelar() // boa prática: sempre chamar cancel para liberar recursos

	ativos := []string{"PETR4", "VALE3", "ITUB4", "BBDC4"}

	var wg sync.WaitGroup
	for _, ativo := range ativos {
		wg.Add(1)
		go monitorarAtivo(ctx, ativo, &wg)
	}

	wg.Wait()
	fmt.Println("Pregao encerrado. Todos os monitores desligados graciosamente.")
}

func monitorarAtivo(ctx context.Context, ativo string, wg *sync.WaitGroup) {
	defer wg.Done()

	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	preco := 10 + rand.Float64()*90

	for {
		select {
		case <-ctx.Done():
			// O pregão encerrou — saímos de forma limpa
			fmt.Printf("  [%s] monitor encerrado: %v\n", ativo, ctx.Err())
			return

		case <-ticker.C:
			// Publicar nova cotação a cada tick
			variacao := (rand.Float64() - 0.5) * 0.5
			preco += variacao
			fmt.Printf("  [%s] R$%.2f\n", ativo, preco)
		}
	}
}
