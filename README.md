# dash

Middleware pub/sub em Go com três brokers locais, catálogo persistente, sincronização incremental de metadata e recuperação automática das conexões dos clientes. As publicações usam UDP best effort; a recuperação do catálogo não persiste nem reproduz mensagens.

## Executar

Use uma versão do Go compatível com [go.mod](go.mod) e compile os executáveis:

```bash
go build -o bin/ ./cmd/...
```

Abra três terminais, um comando em cada:

```bash
./bin/broker --id 1
./bin/broker --id 2
./bin/broker --id 3
```

O ID configura os outros dois peers, TCP `8001/8002/8003`, RPC `9001/9002/9003` e persistência em `data/broker-ID`. As portas UDP são alocadas na execução e anunciadas no catálogo. Reinicie com o mesmo ID e diretório para recuperar os dados.

Em outro terminal:

```bash
./bin/client --name alice
```

No console:

```text
create pedidos
sub pedidos
pub pedidos ola mundo
wait 500ms
routes
cursors
quit
```

Respostas e mensagens recebidas aparecem em JSON Lines. Mantenha subscribers vivos para receber e acompanhar a recuperação das inscrições. Nomes de cliente identificam o proprietário; LogicalID identifica o tópico entre brokers e reinícios.

## Arquitetura e garantias

- Cada cliente mantém sessões e catálogos por origem, compõe suas rotas e publica diretamente no broker selecionado. Brokers trocam metadata por RPC; não fazem relay de publicações.
- `UPD_META` atualiza os catálogos do cliente. `GET_META` atende sincronização inicial, retomada, recuperação explícita e prontidão de criações. Publicar com rota conhecida usa o cache; `PING` detecta sessões sem resposta.
- Cursores `(Origin, Generation, Revision)` indicam posições independentes. Journals limitados permitem deltas; bases incompatíveis ou expiradas exigem snapshot. Um reinício cria novas gerações.
- O checkpoint JSON guarda identidades, propriedade, hospedagens, diretório conhecido e tombstones. Confirmação é de gravação local; replicação é eventual. Sessões, inscrições de rede e payloads não são persistidos.
- Tombstones e o diretório conhecido são retidos sem coleta automática. O custo de crescimento de memória/disco e das operações de catálogo é aceito no escopo atual; não se apagam exclusões por idade.
- Um broker reiniciado recupera o disco antes de atender, mas ainda precisa convergir com os peers. Uma cópia atrasada pode anunciar estado antigo antes de aprender uma exclusão; o tombstone prevalece após convergência.

O diagrama, os componentes e os motivos dessas escolhas estão em [DECISOES.md](docs/DECISOES.md#visão-da-arquitetura). Contratos de rede estão em [PROTOCOLOS.md](docs/PROTOCOLOS.md).

## Failover e retorno ao original

Um sobrevivente pode assumir tópicos sem quórum. O destino prefere o broker original; na sua ausência, rendezvous hashing escolhe um sobrevivente. O cliente aprende a hospedagem anunciada e refaz sessões e inscrições desejadas. Quando o original volta, ele é novamente preferido; o substituto espera observar a hospedagem no destino antes de liberar a sua.

A disponibilidade é observada localmente: partições podem produzir donos simultâneos. Publicações durante falhas podem retornar erro ou se perder, mesmo quando o envio UDP local retorna sucesso. Não há confirmação de entrega, replay, consenso forte ou garantia de dono global exclusivo. Veja [a decisão de failover](docs/DECISOES.md#failover-e-retorno-ao-broker-original).

## Avaliar com carga controlada

Com as seis portas TCP/RPC livres, execute os cenários sequencialmente:

```bash
python3 scripts/run_scenario.py --config scenarios/baseline.json --out results/baseline-01
python3 scripts/run_scenario.py --config scenarios/failover.json --out results/failover-01
```

O runner Linux inicia seus próprios brokers, aplica falhas/reinícios e salva carga, entregas, erros, CPU/RSS e eventos em CSV/JSON. Ele reutiliza os discos dentro de um cenário e cria estado separado entre experimentos. A taxa, os clientes, os tópicos, o payload e as janelas são configuráveis. O diretório de saída não pode existir.

Para gerar PNG, SVG e um rascunho de relatório:

```bash
python3 -m venv /tmp/dash-plots
/tmp/dash-plots/bin/python -m pip install -r scripts/requirements.txt
/tmp/dash-plots/bin/python scripts/plot_results.py \
  results/baseline-01 results/failover-01 --out results/report-01
```

As métricas distinguem descartes do gerador, erros de publicação e entregas ausentes após o drain. Gerador e brokers compartilham a máquina; conclusões de desempenho exigem configuração registrada e repetições. O guia de avaliação explica as fórmulas e limitações.

## Documentação e validação

Para validar disponibilidade, latência e entrega best effort com critérios explícitos e três repetições por condição:

```bash
python3 scripts/validate_requirements.py --out results/validacao-01 --repeats 3
```

A matriz inclui carga nominal, maior fanout, falha de um broker, operação com um sobrevivente e reinício completo. Critérios, testes de perda controlada e geração do relatório em PDF estão em [Casos de teste](docs/CASOS_DE_TESTE.md#validação-orientada-aos-objetivos-do-projeto) e [Avaliação de desempenho](docs/AVALIACAO_DESEMPENHO.md#matriz-de-evidências-para-o-relatório-técnico).

- [Decisões e arquitetura](docs/DECISOES.md): responsabilidades, fluxos, persistência, retenção e limites aceitos.
- [Protocolos](docs/PROTOCOLOS.md): mensagens, codecs, cursores, deltas, snapshots e RPC.
- [Biblioteca](docs/BIBLIOTECA.md): API, contextos, criação e recuperação.
- [Comandos e flags](docs/COMANDOS.md): broker, cliente e gerador de carga.
- [Casos de teste](docs/CASOS_DE_TESTE.md): fanout, exclusão, falhas e recuperação persistente.
- [Avaliação de desempenho](docs/AVALIACAO_DESEMPENHO.md): cenários, estatísticas, gráficos e relatório.

```bash
go test ./...
go test -race ./...
go vet ./...
```

As verificações são executadas por esses comandos; o repositório não contém workflow de CI. Binários, discos e resultados de experimentos ficam fora do versionamento. O escopo continua fixo em três brokers locais com dados preservados.
