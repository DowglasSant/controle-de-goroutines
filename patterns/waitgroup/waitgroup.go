// Padrão 1: sync.WaitGroup
//
// Cenário: Fim do pregão — processar um lote de ordens pendentes concorrentemente.
// Cada ordem segue sua validação e registro de forma independente.
// O sistema aguarda TODAS as goroutines finalizarem antes de emitir o relatório final.
//
// Quando usar: quando você precisa disparar N goroutines e esperar que
// todas terminem antes de continuar.
package waitgroup

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

type Ordem struct {
	ID    int
	Ativo string
	Tipo  string // "COMPRA" ou "VENDA"
	Qtd   int
	Preco float64
}

func Run() {
	fmt.Println("\n=== [1] sync.WaitGroup: Processamento em Lote de Ordens ===")
	fmt.Println("Cenário: fim do pregão, 10 ordens pendentes precisam ser processadas.")

	ordens := gerarOrdens(10)

	var wg sync.WaitGroup
	resultados := make([]string, len(ordens))

	for i, ordem := range ordens {
		wg.Add(1) // incrementa contador antes de cada goroutine
		go func(idx int, o Ordem) {
			defer wg.Done() // decrementa ao finalizar
			resultados[idx] = processarOrdem(o)
		}(i, ordem)
	}

	// Bloqueia aqui até que todas as goroutines chamem Done()
	wg.Wait()

	fmt.Println("\nRelatorio de processamento:")
	for _, r := range resultados {
		fmt.Println(" ", r)
	}
	fmt.Println("Todas as ordens do lote foram processadas e o relatorio foi emitido.")
}

func processarOrdem(o Ordem) string {
	// Simula tempo de validação + registro (50~150ms)
	time.Sleep(time.Duration(rand.Intn(100)+50) * time.Millisecond)
	return fmt.Sprintf("Ordem #%03d | %-6s | %-6s | %4d unid. @ R$%6.2f [OK]",
		o.ID, o.Ativo, o.Tipo, o.Qtd, o.Preco)
}

func gerarOrdens(n int) []Ordem {
	ativos := []string{"PETR4", "VALE3", "ITUB4", "BBDC4", "ABEV3"}
	tipos := []string{"COMPRA", "VENDA"}
	ordens := make([]Ordem, n)
	for i := range ordens {
		ordens[i] = Ordem{
			ID:    i + 1,
			Ativo: ativos[rand.Intn(len(ativos))],
			Tipo:  tipos[rand.Intn(len(tipos))],
			Qtd:   (rand.Intn(10) + 1) * 100,
			Preco: 10 + rand.Float64()*90,
		}
	}
	return ordens
}
