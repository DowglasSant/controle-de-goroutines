// Padrão 3: Worker Pool (Pool de Goroutines)
//
// Cenário: Motor de execução de ordens da corretora.
// Ordens chegam continuamente via fila e são distribuídas entre N executores fixos.
// O número de goroutines ativas é EXATAMENTE N — não cresce com o volume de ordens.
//
// Mecanismo:
//   - N goroutines (workers) são criadas uma única vez na inicialização
//   - Todas leem do mesmo canal de entrada (filaOrdens)
//   - Quando não há mais ordens, o canal é fechado e os workers encerram
//
// Vantagem sobre "uma goroutine por tarefa":
//   - Controla uso de memória e CPU com volume alto de tarefas
//   - Reutiliza goroutines em vez de criar e destruir a cada tarefa
//
// Quando usar: processamento de filas, jobs assíncronos, pipelines com throughput alto.
package workerpool

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

type Ordem struct {
	ID    int
	Ativo string
	Tipo  string
	Valor float64
}

type Resultado struct {
	OrdemID int
	Worker  int
	Msg     string
}

func Run() {
	fmt.Println("\n=== [3] Worker Pool: Motor de Execucao de Ordens ===")

	const numWorkers = 3
	const numOrdens = 15

	filaOrdens := make(chan Ordem, numOrdens)      // fila de entrada (bufferizada)
	resultados := make(chan Resultado, numOrdens)  // fila de saída

	// Inicia os N workers — eles ficam bloqueados aguardando ordens
	var wg sync.WaitGroup
	for id := 1; id <= numWorkers; id++ {
		wg.Add(1)
		go worker(id, filaOrdens, resultados, &wg)
	}

	// Produtor: envia ordens para a fila e fecha quando termina
	go func() {
		for i := 1; i <= numOrdens; i++ {
			filaOrdens <- novaOrdem(i)
		}
		close(filaOrdens) // sinaliza: não há mais trabalho
	}()

	// Quando todos os workers terminarem, fecha o canal de resultados
	go func() {
		wg.Wait()
		close(resultados)
	}()

	// Consome resultados conforme chegam
	fmt.Printf("%d workers processando %d ordens:\n", numWorkers, numOrdens)
	for r := range resultados {
		fmt.Printf("  [Worker %d] Ordem #%03d: %s\n", r.Worker, r.OrdemID, r.Msg)
	}

	fmt.Println("Fila de ordens esgotada. Todos os workers encerraram.")
}

// worker lê ordens do canal enquanto houver, processa e envia o resultado.
// Ao fechar o canal, o range encerra e o worker chama Done().
func worker(id int, ordens <-chan Ordem, resultados chan<- Resultado, wg *sync.WaitGroup) {
	defer wg.Done()
	for o := range ordens {
		// Simula tempo de execução na bolsa (50~200ms)
		time.Sleep(time.Duration(rand.Intn(150)+50) * time.Millisecond)
		resultados <- Resultado{
			OrdemID: o.ID,
			Worker:  id,
			Msg:     fmt.Sprintf("%s %s R$%.2f", o.Tipo, o.Ativo, o.Valor),
		}
	}
}

func novaOrdem(id int) Ordem {
	ativos := []string{"PETR4", "VALE3", "ITUB4", "BBDC4", "ABEV3"}
	tipos := []string{"COMPRA", "VENDA"}
	return Ordem{
		ID:    id,
		Ativo: ativos[rand.Intn(len(ativos))],
		Tipo:  tipos[rand.Intn(len(tipos))],
		Valor: 10 + rand.Float64()*90,
	}
}
