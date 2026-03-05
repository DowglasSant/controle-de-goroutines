// Padrão 6: Rate Limiter com time.Ticker
//
// Cenário: Bot de trading algorítmico (HFT) que precisa respeitar o limite
// da corretora: máximo de 5 ordens por segundo. Exceder esse limite causa
// suspensão automática da conta.
//
// Mecanismo:
//   - time.NewTicker(intervalo) emite um "token" a cada intervalo regular
//   - A goroutine só avança após receber do canal do ticker (<-limiter.C)
//   - Isso garante que no máximo 1 ordem seja enviada por intervalo
//   - Com intervalo = 1s/N, obtemos no máximo N ordens/segundo
//
// Variações:
//   - golang.org/x/time/rate oferece Token Bucket com burst, mais sofisticado
//   - O ticker é a solução mais simples para rate fixo sem burst
//
// Quando usar: chamadas a APIs externas com quota, envio de mensagens,
// controle de throughput de eventos.
package ratelimiter

import (
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

type Ordem struct {
	ID    int
	Ativo string
	Valor float64
}

func Run() {
	fmt.Println("\n=== [6] Rate Limiter: Bot de Trading com Limite de Frequencia ===")

	const totalOrdens = 20
	const limitePorSegundo = 5

	ordens := gerarOrdens(totalOrdens)

	// Um token liberado a cada (1s / limite) = 200ms → 5 tokens/segundo
	intervalo := time.Second / limitePorSegundo
	limiter := time.NewTicker(intervalo)
	defer limiter.Stop()

	var enviadas atomic.Int32
	var wg sync.WaitGroup
	inicio := time.Now()

	fmt.Printf("Enviando %d ordens ao ritmo de %d/segundo (1 a cada %v):\n",
		totalOrdens, limitePorSegundo, intervalo)

	for _, ordem := range ordens {
		<-limiter.C // AGUARDA o próximo slot — rate limiting acontece aqui

		wg.Add(1)
		go func(o Ordem) {
			defer wg.Done()
			enviarOrdem(o)
			n := enviadas.Add(1)
			fmt.Printf("  Ordem #%03d enviada (total: %2d) [%.2fs]\n",
				o.ID, n, time.Since(inicio).Seconds())
		}(ordem)
	}

	wg.Wait()
	elapsed := time.Since(inicio).Seconds()
	fmt.Printf("%d ordens enviadas em %.2fs (media: %.1f ordens/s)\n",
		totalOrdens, elapsed, float64(totalOrdens)/elapsed)
}

// enviarOrdem simula a submissão da ordem à corretora (10~60ms de latência de rede).
func enviarOrdem(o Ordem) {
	time.Sleep(time.Duration(rand.Intn(50)+10) * time.Millisecond)
}

func gerarOrdens(n int) []Ordem {
	ativos := []string{"PETR4", "VALE3", "ITUB4"}
	ordens := make([]Ordem, n)
	for i := range ordens {
		ordens[i] = Ordem{
			ID:    i + 1,
			Ativo: ativos[rand.Intn(len(ativos))],
			Valor: 10 + rand.Float64()*90,
		}
	}
	return ordens
}
