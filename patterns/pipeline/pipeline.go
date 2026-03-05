// Padrão 7: Pipeline com Canais
//
// Cenário: Fluxo completo de processamento de ordens na bolsa.
// Uma ordem passa por estágios sequenciais, cada um executado por goroutines dedicadas:
//
//   Receber → Validar → Enriquecer (cotação) → Executar → Confirmar
//
// Mecanismo:
//   - Cada estágio é uma função que recebe um canal de entrada e retorna um canal de saída
//   - Goroutines internas leem do canal anterior, processam e escrevem no próximo
//   - Quando a fonte esgota e fecha o canal, o fechamento se propaga por todo o pipeline
//   - Canais desacoplam os estágios — cada um opera no seu próprio ritmo
//
// Vantagens:
//   - Composição limpa: estágios são independentes e reutilizáveis
//   - Backpressure natural: um estágio lento desacelera os anteriores
//   - Paralelismo embutido: todos os estágios rodam simultaneamente
//
// Quando usar: ETL, streams de eventos, processamento de dados em fluxo contínuo.
package pipeline

import (
	"fmt"
	"math/rand"
	"time"
)

type Ordem struct {
	ID     int
	Ativo  string
	Qtd    int
	Preco  float64
	Status string
}

func Run() {
	fmt.Println("\n=== [7] Pipeline: Fluxo Completo de Processamento de Ordens ===")
	fmt.Println("Estagio: Receber -> Validar -> Cotar -> Executar -> Confirmar")
	fmt.Println()

	// Encadeia os estágios — cada um retorna um canal que alimenta o próximo
	confirmadas := confirmar(
		executar(
			cotar(
				validar(
					receber(8),
				),
			),
		),
	)

	// O main apenas consome o canal final; todos os estágios rodam em paralelo
	for o := range confirmadas {
		fmt.Printf("  [CONFIRMADA] Ordem #%02d | %-6s | %4d x R$%6.2f | Status: %s\n",
			o.ID, o.Ativo, o.Qtd, o.Preco, o.Status)
	}

	fmt.Println("\nTodos os estagios do pipeline concluidos.")
}

// receber gera n ordens e as injeta no pipeline.
func receber(n int) <-chan Ordem {
	out := make(chan Ordem)
	ativos := []string{"PETR4", "VALE3", "ITUB4", "BBDC4", "ABEV3", "WEGE3", "RENT3", "MGLU3"}
	go func() {
		defer close(out)
		for i := 1; i <= n; i++ {
			out <- Ordem{
				ID:    i,
				Ativo: ativos[i-1],
				Qtd:   (rand.Intn(10) + 1) * 100,
			}
			fmt.Printf("  [RECEBIDA ] Ordem #%02d\n", i)
		}
	}()
	return out
}

// validar verifica os campos da ordem (ex: quantidade mínima).
func validar(in <-chan Ordem) <-chan Ordem {
	out := make(chan Ordem)
	go func() {
		defer close(out)
		for o := range in {
			time.Sleep(40 * time.Millisecond)
			o.Status = "validada"
			fmt.Printf("  [VALIDADA ] Ordem #%02d\n", o.ID)
			out <- o
		}
	}()
	return out
}

// cotar busca o preço atual do ativo no mercado.
func cotar(in <-chan Ordem) <-chan Ordem {
	out := make(chan Ordem)
	go func() {
		defer close(out)
		for o := range in {
			time.Sleep(80 * time.Millisecond) // simula consulta ao livro de ofertas
			o.Preco = 10 + rand.Float64()*90
			o.Status = "cotada"
			fmt.Printf("  [COTADA   ] Ordem #%02d  R$%.2f\n", o.ID, o.Preco)
			out <- o
		}
	}()
	return out
}

// executar envia a ordem ao motor de matching da bolsa.
func executar(in <-chan Ordem) <-chan Ordem {
	out := make(chan Ordem)
	go func() {
		defer close(out)
		for o := range in {
			time.Sleep(100 * time.Millisecond) // simula round-trip para a bolsa
			o.Status = "executada"
			fmt.Printf("  [EXECUTADA] Ordem #%02d\n", o.ID)
			out <- o
		}
	}()
	return out
}

// confirmar gera a nota de corretagem e notifica o cliente.
func confirmar(in <-chan Ordem) <-chan Ordem {
	out := make(chan Ordem)
	go func() {
		defer close(out)
		for o := range in {
			time.Sleep(30 * time.Millisecond)
			o.Status = "confirmada"
			out <- o
		}
	}()
	return out
}
