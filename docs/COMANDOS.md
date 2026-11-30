# Executáveis

O projeto fornece `broker`, `client` e `load`. Os três usam a biblioteca Go do repositório; não reimplementam o protocolo. Execute os exemplos na raiz do projeto. A versão do Go deve atender ao `go.mod`.

```bash
go build -o bin/ ./cmd/...
./bin/broker --help
./bin/client --help
./bin/load --help
```

## Broker

Abra três terminais:

```bash
./bin/broker --id 1
./bin/broker --id 2
./bin/broker --id 3
```

O ID basta para selecionar portas e peers. Não há eleição de configuração nem descoberta de membros: a topologia contém exatamente os IDs 1, 2 e 3 em loopback.

| ID | TCP de controle | RPC entre brokers | Persistência padrão |
|---|---|---|---|
| 1 | 127.0.0.1:8001 | 127.0.0.1:9001 | data/broker-1 |
| 2 | 127.0.0.1:8002 | 127.0.0.1:9002 | data/broker-2 |
| 3 | 127.0.0.1:8003 | 127.0.0.1:9003 | data/broker-3 |

As portas UDP são alocadas pelo servidor e anunciadas nos metadados. Não são deduzidas do ID.

| Flag | Padrão | Significado |
|---|---|---|
| `--id` | obrigatório | 1, 2 ou 3; outros valores falham |
| `--data-dir` | `data/broker-ID` | estado persistente deste broker |
| `--sync-interval` | `5s` | intervalo de reconciliação RPC |
| `--failover-after` | `0` | tolerância; zero usa `3 * sync-interval` |
| `--timeout` | `2s` | timeout de chamada RPC |

`Ctrl+C` e `SIGTERM` encerram os serviços; `SIGKILL` simula interrupção abrupta. Reinicie com o mesmo ID **e diretório** para recuperar o catálogo. Um diretório novo representa estado inicial diferente. Não compartilhe um diretório entre brokers. O evento JSON `starting` anuncia a configuração e não constitui confirmação de prontidão de todos os serviços. Erros fatais vão para stderr e resultam em saída 1.

A persistência inclui tombstones e o diretório de tópicos conhecidos, retidos sem coleta automática como [decisão do escopo](../DECISOES.md#retenção-de-tombstones-e-do-diretório-conhecido). Não há flag de TTL ou compactação. Não edite esses registros para liberar espaço; um diretório novo serve para um experimento independente, enquanto recuperação usa os diretórios preservados. O volume do catálogo depende do histórico de criação/exclusão de tópicos, e não do número de publicações.

Para experimentos mais rápidos, aplique os mesmos tempos aos três processos:

```bash
./bin/broker --id 1 --sync-interval 500ms --failover-after 1500ms --timeout 500ms
```

Esses parâmetros mudam o experimento. Registre-os no relatório; tempos menores também aumentam o tráfego de controle e a sensibilidade a pausas.

## Cliente

```bash
./bin/client --name alice
```

A sessão permanece aberta enquanto lê comandos da entrada padrão. As mensagens recebidas aparecem assincronamente. Use nomes de cliente diferentes para processos independentes; repetir o nome representa a identidade do mesmo proprietário na recuperação.

| Flag | Padrão | Significado |
|---|---|---|
| `--name` | `client-PID` | nome não vazio, até 255 bytes |
| `--seeds` | `127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003` | endereços TCP iniciais separados por vírgula |
| `--timeout` | `2s` | timeout das requisições de controle |
| `--receive` | `true` | imprimir mensagens UDP recebidas |
| `--command` | vazio | executar uma única instrução e sair |

| Instrução | Efeito |
|---|---|
| `create NOME` | cria tópico e imprime seu LogicalID; nomes podem ter espaços |
| `sub TOPICO` | inscreve usando nome ou LogicalID |
| `unsub TOPICO` | remove a inscrição desejada |
| `pub TOPICO TEXTO` | envia texto, preservando os espaços internos do payload |
| `del TOPICO` | exclui tópico do próprio proprietário |
| `routes` | imprime rotas compostas conhecidas |
| `cursors` | imprime cursor de cada origem conhecida |
| `ready TOPICO` | indica se a inscrição está vinculada ao destino atual |
| `recover` | força reconciliação de catálogos/sessões/inscrições |
| `wait 500ms` | mantém a sessão e a recepção ativas durante a espera |
| `help` | mostra instruções |
| `quit` / `exit` | encerra o cliente |

Nas instruções que recebem tópico como argumento separado, use LogicalID se o nome tiver espaços ou for ambíguo. Não há interpretação de aspas, variáveis ou escapes de shell dentro do console. Linhas vazias e iniciadas por `#` são ignoradas. `pub` rejeita payload acima de 2048 bytes; esse limite é em bytes, não caracteres.

A saída é JSON Lines: um objeto por linha com `event`, `time` UTC e, quando aplicável, `data` e `error`. Uma notificação `message` pode aparecer entre respostas de comandos. Não associe respostas pela posição da linha. O evento de comando mantém o nome da instrução, por exemplo `create`; seu `data` contém o LogicalID. `routes` expõe os campos da estrutura Go `TopicRoute` e `cursors` os da estrutura `MetadataCursor`.

```bash
./bin/client --name alice --command routes
printf 'create pedidos\nsub pedidos\npub pedidos ola mundo\nwait 500ms\ncursors\nquit\n' | ./bin/client --name alice
```

Erros de instrução aparecem em JSON e a sessão interativa continua. Com `--command`, erro na instrução também resulta em saída 1. `EOF`, `quit` e sinais encerram a sessão. Para validar scripts de múltiplas instruções, confira a presença de `error` na saída; o código de saída sozinho não valida cada instrução. Uma inscrição criada por um processo que já encerrou deixa de receber: para testes entre clientes, mantenha o subscriber aberto.

`Connect` pode completar com parte do cluster disponível; o catálogo continua convergindo. Antes de comparar distribuição entre os três brokers, confira `cursors` e use `recover` quando necessário. `pub` bem-sucedido indica envio local UDP, sem confirmação de entrega. Publicações durante falhas podem desaparecer.

## Carga

Com os três brokers ativos:

```bash
./bin/load --out results/manual-01 --duration 30s --warmup 3s \
  --rate 500 --publishers 2 --subscribers 2 --topics 3 --payload-bytes 256
```

`--out` deve apontar para um diretório que ainda não existe. A execução cria tópicos exclusivos, conecta todos os clientes, aguarda os três catálogos e estabelece as inscrições antes do aquecimento. Cada subscriber se inscreve em todos os tópicos. Os tópicos não são excluídos ao final; permanecem disponíveis para inspeção. Cada publisher tem uma conexão UDP própria e publica diretamente no broker da rota.

| Flag | Padrão | Significado |
|---|---|---|
| `--out` | obrigatório | novo diretório de resultados |
| `--seeds` | os três TCP locais | bootstrap |
| `--duration` | `30s` | janela de publicação medida |
| `--warmup` | `3s` | carga anterior, fora das estatísticas |
| `--drain` | `2s` | espera por entregas tardias após parar publicações |
| `--rate` | `100` | alvo agregado de mensagens/s, entre 1 e 1.000.000 |
| `--publishers` | `1` | quantidade de publishers |
| `--subscribers` | `1` | quantidade de subscribers, todos em todos os tópicos |
| `--topics` | `3` | tópicos criados para esta execução |
| `--payload-bytes` | `256` | payload total entre 32 e 2048 bytes, incluindo cabeçalho de medição |
| `--queue` | `0` | backlog permitido por publisher; zero descarta se o worker estiver ocupado |
| `--max-lag` | `100ms` | descarta trabalho atrasado; zero desabilita esse limite |
| `--sample-interval` | `1s` | largura das janelas de `timeseries.csv` |
| `--timeout` | `2s` | requisição de controle dos clientes |
| `--setup-timeout` | `30s` | prazo da preparação, excluindo aquecimento |

A taxa é distribuída entre publishers e tópicos em round robin. Não há repetição de publicações com erro. A taxa alcançada pode ser inferior ao alvo: acompanhe os descartes do gerador. `SIGINT`/`SIGTERM` encerram a execução, salvam os dados parciais com status interrompido e resultam em saída 1. Falhas de preparação também deixam diagnóstico no diretório quando ele já foi criado.

Os formatos, fórmulas, cenários automatizados e geração de gráficos estão em [AVALIACAO_DESEMPENHO.md](AVALIACAO_DESEMPENHO.md). Para experimentos repetíveis, prefira o runner, que cria estado de brokers separado para cada execução.
