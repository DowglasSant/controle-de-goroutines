// Padrão 2: Semáforo com Canal Bufferizado
//
// Cenário: Buscar cotações em tempo real de 20 ativos em um provedor externo.
// O provedor impõe limite de 5 conexões simultâneas (rate limit da API).
// Um canal bufferizado age como semáforo: só passam N goroutines por vez.
//
// Mecanismo:
//   - Canal buffer de tamanho N = máximo de goroutines simultâneas
//   - Enviar ao canal (semaforo <- struct{}{}) = adquirir o semáforo (bloqueia se cheio)
//   - Receber do canal (<-semaforo)            = liberar o semáforo
//
// Quando usar: quando você precisa limitar a concorrência de acesso a um
// recurso externo (API, banco, arquivo), mas ainda quer paralelismo.
package semaphore

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

type Cotacao struct {
	Ativo string
	Preco float64
}

func Run() {
	fmt.Println("\n=== [2] Semáforo (canal bufferizado): Busca de Cotações com Limite de Conexões ===")

	ativos := []string{
		"PETR4", "VALE3", "ITUB4", "BBDC4", "ABEV3",
		"MGLU3", "WEGE3", "RENT3", "LREN3", "SUZB3",
		"GGBR4", "CSNA3", "USIM5", "CSAN3", "BRFS3",
		"EMBR3", "VIVT3", "KLBN11", "RADL3", "FLRY3",
	}

	const maxConexoes = 5
	// O buffer define quantas goroutines podem estar "dentro" ao mesmo tempo
	semaforo := make(chan struct{}, maxConexoes)

	var wg sync.WaitGroup
	var mu sync.Mutex
	cotacoes := make([]Cotacao, 0, len(ativos))

	fmt.Printf("Buscando %d ativos com no maximo %d conexoes simultaneas...\n",
		len(ativos), maxConexoes)

	inicio := time.Now()

	for _, ativo := range ativos {
		wg.Add(1)
		go func(a string) {
			defer wg.Done()

			semaforo <- struct{}{} // ADQUIRE: bloqueia se já há 5 goroutines dentro
			defer func() {
				<-semaforo // LIBERA: abre espaço para a próxima goroutine
			}()

			preco := buscarCotacaoExterna(a)

			mu.Lock()
			cotacoes = append(cotacoes, Cotacao{Ativo: a, Preco: preco})
			mu.Unlock()
		}(ativo)
	}

	wg.Wait()

	fmt.Printf("Cotacoes obtidas em %.2fs:\n", time.Since(inicio).Seconds())
	for _, c := range cotacoes {
		fmt.Printf("  %-6s  R$%6.2f\n", c.Ativo, c.Preco)
	}
}

// buscarCotacaoExterna simula uma chamada HTTP a um provedor de dados (100~300ms).
func buscarCotacaoExterna(ativo string) float64 {
	time.Sleep(time.Duration(rand.Intn(200)+100) * time.Millisecond)
	return 10 + rand.Float64()*90
}
