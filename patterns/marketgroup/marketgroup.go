// Padrão 5: errgroup (golang.org/x/sync/errgroup)
//
// Cenário: Agregador de preços multi-bolsa — o sistema consulta B3, NYSE, NASDAQ e LSE
// em paralelo para calcular o preço médio global de um ativo.
// Se QUALQUER bolsa falhar, toda a operação é cancelada imediatamente (fail-fast).
//
// Mecanismo:
//   - errgroup.WithContext retorna um grupo g e um ctx derivado
//   - g.Go(func) dispara goroutines gerenciadas pelo grupo
//   - Se qualquer goroutine retornar erro, o ctx é cancelado (as demais devem observar)
//   - g.Wait() retorna o primeiro erro ocorrido (ou nil)
//
// Controle de concorrência embutido no errgroup:
//   - g.SetLimit(n)  — limita goroutines ativas; g.Go() bloqueia se o limite for atingido
//   - g.TryGo(func) — versão não-bloqueante: retorna false se o limite já foi atingido
//
// Diferença do WaitGroup:
//   - WaitGroup só sincroniza; não propaga erros nem cancela
//   - errgroup sincroniza E propaga o primeiro erro E oferece contexto cancelável
//   - errgroup + SetLimit combina tudo: sincronização, erros e controle de concorrência
//
// Quando usar: operações paralelas em que um erro de qualquer parte invalida o resultado.
package marketgroup

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"time"

	"golang.org/x/sync/errgroup"
)

type Cotacao struct {
	Bolsa string
	Preco float64
}

func Run() {
	fmt.Println("\n=== [5] errgroup: Agregacao de Precos com Fail-Fast ===")

	// Cenário A: todas as bolsas respondem com sucesso
	fmt.Println("Cenario A — todas as bolsas disponiveis:")
	cotacoes, err := agregarPrecos(context.Background(), false)
	if err != nil {
		fmt.Println("  Erro:", err)
	} else {
		total := 0.0
		for _, c := range cotacoes {
			fmt.Printf("  %-8s R$%.2f\n", c.Bolsa, c.Preco)
			total += c.Preco
		}
		fmt.Printf("  Preco medio global: R$%.2f\n", total/float64(len(cotacoes)))
	}

	// Cenário B: NYSE retorna erro — operação inteira é cancelada
	fmt.Println("\nCenario B — NYSE retorna timeout:")
	cotacoes, err = agregarPrecos(context.Background(), true)
	if err != nil {
		fmt.Println("  Operacao cancelada:", err)
		fmt.Println("  (nenhum preco parcial utilizado — consistência garantida)")
	} else {
		for _, c := range cotacoes {
			fmt.Printf("  %-8s R$%.2f\n", c.Bolsa, c.Preco)
		}
	}

	// Cenário C: SetLimit — consultar 10 bolsas mas no máximo 2 goroutines simultâneas
	fmt.Println("\nCenario C — SetLimit(2): 10 bolsas, max 2 goroutines ativas:")
	agregarComLimite(context.Background())
}

func agregarPrecos(ctx context.Context, simularFalha bool) ([]Cotacao, error) {
	bolsas := []string{"B3", "NYSE", "NASDAQ", "LSE"}
	cotacoes := make([]Cotacao, len(bolsas))

	// g gerencia as goroutines; gCtx é cancelado se qualquer uma falhar
	g, gCtx := errgroup.WithContext(ctx)

	for i, bolsa := range bolsas {
		i, bolsa := i, bolsa // captura de variável de loop — obrigatório antes do Go 1.22
		g.Go(func() error {
			cotacao, err := consultarBolsa(gCtx, bolsa, simularFalha && bolsa == "NYSE")
			if err != nil {
				return fmt.Errorf("bolsa %s: %w", bolsa, err)
			}
			cotacoes[i] = cotacao
			return nil
		})
	}

	// Aguarda todas as goroutines e retorna o primeiro erro (se houver)
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return cotacoes, nil
}

func agregarComLimite(ctx context.Context) {
	bolsas := []string{
		"B3", "NYSE", "NASDAQ", "LSE", "TSX",
		"ASX", "SSE", "BSE", "JSE", "Euronext",
	}

	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(2) // no máximo 2 goroutines rodando ao mesmo tempo

	cotacoes := make([]Cotacao, len(bolsas))

	for i, bolsa := range bolsas {
		i, bolsa := i, bolsa
		// g.Go bloqueia aqui se já houver 2 goroutines ativas,
		// só avança quando uma das anteriores terminar
		g.Go(func() error {
			fmt.Printf("  -> consultando %-8s (slot ocupado)\n", bolsa)
			cotacao, err := consultarBolsa(gCtx, bolsa, false)
			if err != nil {
				return fmt.Errorf("bolsa %s: %w", bolsa, err)
			}
			fmt.Printf("  <- %-8s R$%.2f (slot liberado)\n", bolsa, cotacao.Preco)
			cotacoes[i] = cotacao
			return nil
		})
	}

	if err := g.Wait(); err != nil {
		fmt.Println("  Erro:", err)
		return
	}

	total := 0.0
	for _, c := range cotacoes {
		total += c.Preco
	}
	fmt.Printf("  Preco medio de %d bolsas: R$%.2f\n", len(bolsas), total/float64(len(bolsas)))
}

func consultarBolsa(ctx context.Context, bolsa string, falhar bool) (Cotacao, error) {
	delay := time.Duration(rand.Intn(200)+100) * time.Millisecond

	select {
	case <-ctx.Done():
		// O contexto foi cancelado por outra goroutine que falhou
		return Cotacao{}, fmt.Errorf("cancelado enquanto aguardava %s", bolsa)
	case <-time.After(delay):
		if falhar {
			return Cotacao{}, errors.New("timeout na conexao com a bolsa")
		}
		return Cotacao{Bolsa: bolsa, Preco: 10 + rand.Float64()*90}, nil
	}
}
