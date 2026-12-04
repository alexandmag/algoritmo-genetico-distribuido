# AG em ilhas distribuído para o Caixeiro Viajante

Trabalho prático de Computação Distribuída (PUC Minas, 2026.2), 2ª entrega.

Algoritmo genético no **modelo de ilhas** para o Problema do Caixeiro Viajante: cada nó do cluster evolui
uma população própria (uma ilha) e, ao fim de cada época, envia seus melhores indivíduos para o próximo nó
vivo de um anel. Um líder, eleito pelo **algoritmo do valentão (Bully)**, distribui o job, acompanha o
progresso das ilhas e decide o fim. Toda a comunicação é feita por **gRPC**, e toda mensagem carrega o
**relógio lógico de Lamport** de quem a enviou.

Na 2ª entrega, o sistema passou a tolerar falhas de nós e de mensagens, a replicar o estado do líder nos
outros nós e ganhou uma análise de desempenho em comparação com uma única máquina.

| Requisito | Onde está |
| --- | --- |
| RPC (gRPC) | [proto/cluster.proto](proto/cluster.proto), [src/rpc.js](src/rpc.js) |
| Eleição de líder (Bully) | [src/election.js](src/election.js), detector de falhas em [src/failure-detector.js](src/failure-detector.js) |
| Relógios lógicos (Lamport) | [src/lamport.js](src/lamport.js), aplicado em `call()` e `handle()` de [src/node.js](src/node.js) |
| Tratamento de falhas | reintegração e retentativas em [src/coordinator.js](src/coordinator.js) e [src/node.js](src/node.js); relatório final repetido em [src/island.js](src/island.js); injeção de falhas em [src/faults.js](src/faults.js) |
| Controle de réplicas (primário-backup) | primário em [src/coordinator.js](src/coordinator.js) (`replicate`, `restore`), backup em [src/replica.js](src/replica.js) |
| Análise de desempenho | [scripts/bench.js](scripts/bench.js), resultados e gráfico em [docs/desempenho/](docs/desempenho/) |

## Instalação

Precisa do Node.js 20 ou mais novo (testado com o 24).

```bash
npm install
```

## Rodando tudo em uma máquina

```bash
npm run cluster
```

Sobe os 3 nós do [cluster.json](cluster.json), cada um no seu processo, e abre um console de comandos:

| Comando | O que faz |
| --- | --- |
| `submit [opções]` | envia um job (mesmas opções do `npm run submit`) |
| `status` | papel, líder, época, melhor rota e versão da réplica de cada nó |
| `kill <id>` | encerra o processo do nó à força (simula uma queda) |
| `start <id>` | sobe o nó de novo (ele é reintegrado ao job em andamento) |
| `logs [--all]` | eventos de todos os nós em ordem de Lamport |
| `quit` | encerra tudo |

Roteiro de demonstração: `submit --epochs 1000` (cerca de 1 min), `status` (os seguidores têm réplicas do estado do líder),
`kill 3` (o líder cai no meio do job), `status` (o nó 2 foi eleito e continuou a partir da réplica),
`start 3` (o nó 3 volta, retoma a liderança e ganha uma ilha nova), `status` e `logs`.

Para ver o sistema funcionando com perda de mensagens, suba o cluster com a injeção de falhas:

```bash
npm run cluster -- --drop 0.2 --drop-reply 0.1 --delay 0-30
```

`--drop` é a chance de uma mensagem se perder na ida, `--drop-reply` a de a resposta se perder na volta e
`--delay` o atraso em ms (os heartbeats não são afetados). O `status` passa a mostrar quantas mensagens cada
nó perdeu.

### Demonstração automática

```bash
npm run demo
```

Faz sozinho o roteiro acima (sobe 3 nós, envia um job, derruba o líder, religa o nó) e mostra o estado do
cluster a cada passo e o trace global no fim. Aceita `--epochs`, `--cities` e as opções de falhas.

## Rodando em várias máquinas (rede local)

1. Em todas as máquinas, use o **mesmo** `cluster.json`, com o IP real de cada nó no lugar de `127.0.0.1`.
2. Em cada máquina, suba o nó correspondente:

   ```bash
   npm run node -- --id 1
   ```

3. De qualquer máquina, envie um job e acompanhe:

   ```bash
   npm run submit -- --cities 150 --epochs 300 --wait
   ```

No Windows, na primeira execução o firewall pergunta se o Node.js pode receber conexões: libere em
"Redes privadas". As portas usadas são as do `cluster.json` (50051 a 50053).

## Análise de desempenho

```bash
npm run bench -- --nodes 1,2,4,8 --repeats 3 --cities 200 --population 1200 --epochs 100 --out docs/desempenho
npm run chart
```

O `bench` roda o AG em uma máquina (uma ilha, sem cluster) e no cluster com N nós locais, dividindo a
população total entre as ilhas (mesmo número de rotas avaliadas), e grava CSV e JSON com tempo, speedup,
eficiência e qualidade da rota. O `chart` gera `docs/desempenho/desempenho.svg` a partir do último JSON.
Com `--mode weak`, cada ilha recebe a população inteira; as opções `--drop`, `--drop-reply` e `--delay`
medem o custo da perda de mensagens.

Resultado na máquina de testes (Ryzen 7 5700X3D, 8 núcleos, 3 instâncias de 200 cidades):

| Configuração | População por ilha | Tempo médio | Speedup | Eficiência | Rota (vs. uma máquina) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Uma máquina | 1200 | 23,9 s | 1,00 | - | - |
| 1 nó | 1200 | 24,2 s | 0,99 | 99% | 0,0% |
| 2 nós | 600 | 12,3 s | 1,95 | 97% | −1,4% |
| 4 nós | 300 | 6,6 s | 3,62 | 91% | −1,9% |
| 8 nós | 150 | 4,2 s | 5,66 | 71% | −1,3% |

## Scripts

| Comando | O que faz |
| --- | --- |
| `npm run node -- --id N` | sobe o nó N (`--config`, `--logs`, `--results` e as opções de falhas são opcionais) |
| `npm run cluster` | sobe todos os nós localmente, com o console de comandos acima |
| `npm run submit -- [opções]` | envia um job: `--cities`, `--seed`, `--population`, `--generations` (por época), `--epochs`, `--migrants`, `--mutation`, `--tournament`, `--elitism`, `--node host:porta`, `--wait` |
| `npm run status` | estado de cada nó |
| `npm run logs -- [--all] [--out arquivo]` | trace global ordenado por (Lamport, id do nó) |
| `npm run demo` | demonstração automática com queda e volta do líder |
| `npm run bench` / `npm run chart` | análise de desempenho e gráfico |
| `npm test` | testes unitários e de integração (processos reais: queda do líder, volta de nós, réplicas, perda de mensagens) |

Os tempos do protocolo (intervalo de heartbeat, prazos etc.) podem ser trocados com uma chave `"timing"` no
`cluster.json`, e a injeção de falhas com uma chave `"faults"` (`dropRate`, `dropReplyRate`, `delayMs`); os
padrões estão em `DEFAULT_TIMING`, em [src/node.js](src/node.js).

## Saídas

- `logs/node-<id>.jsonl`: eventos de cada nó com a marca de Lamport e a hora física.
- `results/<job>.json`: melhor rota, duração, parâmetros e progresso de cada ilha.
- `results/<job>.svg`: desenho da melhor rota.

## Estrutura

```
proto/cluster.proto      mensagens e serviço gRPC
src/main.js              ponto de entrada de um nó
src/node.js              nó do cluster: handlers gRPC, Lamport nas mensagens, papéis, retentativas
src/election.js          eleição de líder (Bully)
src/failure-detector.js  heartbeats e detecção de falhas
src/coordinator.js       papel do líder: job, reintegração de nós, primário das réplicas
src/replica.js           réplica do estado do líder guardada pelos outros nós (backup)
src/faults.js            injeção de falhas (perda e atraso de mensagens)
src/island.js            papel de cada ilha: épocas, migração em anel, progresso
src/lamport.js           relógio lógico
src/logger.js            log de eventos com marca de Lamport
src/svg.js               desenho da melhor rota em SVG
src/ga/                  algoritmo genético (roda numa worker thread)
scripts/                 cluster local, submissão, status, logs, demonstração, benchmark
test/                    testes
docs/                    relatório, figuras, resultados do benchmark e material de apoio
```
