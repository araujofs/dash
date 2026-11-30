# Estado atual e próximos passos

Este documento resume o trabalho disponível e o que permanece em aberto. As decisões vigentes e seus motivos estão em [DECISOES.md](DECISOES.md). Referências operacionais ficam nos guias de [comandos](docs/COMANDOS.md), [biblioteca](docs/BIBLIOTECA.md) e [protocolos](PROTOCOLOS.md).

## Funcionalidades disponíveis

| Área | Comportamento atual |
| --- | --- |
| Implantação | três brokers locais com IDs/peers fixos, iniciados por `cmd/broker` |
| Persistência | checkpoint por broker, confirmação após gravação local e restauração de identidades, propriedade, hospedagens e exclusões |
| Replicação | fatos duráveis por origem, deltas RPC e snapshots de recuperação |
| Catálogo do cliente | catálogos e cursores independentes, composição determinística e atualizações diretas por `UPD_META` |
| Caminho da publicação | rota em cache e envio UDP direto; sem consulta de metadata antes de cada envio saudável |
| Recuperação | PING para saúde, reconexão de sessões, restauração de inscrições, failover e retorno ao original |
| Criação de tópicos | balanceamento por contagem conhecida e barreira de prontidão pela revisão devolvida no `ADD` |
| Executáveis | broker persistente, console de cliente e gerador de carga |
| Experimentos | cenários com falhas/reinícios, carga configurável, CSV/JSON, CPU/RSS, gráficos e rascunho de relatório |

Os testes incluem persistência, falha de gravação, processo interrompido sem `Close`, framing, identidade lógica, cursores, paginação, lotes intercalados/repetidos, catálogo por origem, publicação pelo cache e recuperação com três brokers. O console também tem teste integrado de criação, inscrição, publicação, entrega e exclusão.

## Trabalho em aberto

### CI

O repositório não tem workflow para executar as verificações automaticamente em PRs. As verificações locais disponíveis são:

```bash
go test ./...
go test -race ./...
go vet ./...
go build -o bin/ ./cmd/...
```

Ao adicionar CI, esses comandos são a base para validar biblioteca e executáveis. A coleta de desempenho deve ter ambiente e metodologia próprios; seus números não devem ser tratados como limite de capacidade a partir de uma execução em ambiente compartilhado de CI.

### Avaliação e relatório

A infraestrutura de medição está disponível. O trabalho restante é escolher perguntas e parâmetros, executar repetições, analisar taxas/erros/ausências e interpretar os resultados no relatório. Comece pelos [casos funcionais](docs/CASOS_DE_TESTE.md) e siga a [metodologia de desempenho](docs/AVALIACAO_DESEMPENHO.md).

Os cenários `baseline.json` e `failover.json` servem de ponto de partida. Compare uma variável por vez e preserve configuração, dados brutos e versão do código. As figuras e o rascunho gerados não substituem a análise entre repetições.

## Retenção aceita no escopo

Tombstones e o diretório de tópicos conhecidos permanecem duráveis e retidos, sem expiração ou coleta automática. Essa é uma [decisão vigente](DECISOES.md#retenção-de-tombstones-e-do-diretório-conhecido), não uma funcionalidade obrigatória em aberto.

O crescimento acompanha o histórico de tópicos criados/excluídos e pode aumentar memória, disco, snapshots e custo de gravação. Implementar coleta exigiria impedir que referências antigas voltassem a ser aceitas, inclusive por discos e mensagens atrasados. O projeto aceita esse custo para concentrar o escopo em recuperação e avaliação dos três brokers locais.

Expirar o journal de eventos não permite apagar tombstones. Não remova registros de exclusão nem o diretório conhecido manualmente para reduzir o catálogo.

## Limites mantidos

- Reinício preserva o mesmo ID e diretório; perda dos discos não é coberta pela recuperação.
- Confirmação é local e replicação é eventual; carregar o disco não prova convergência dos membros.
- Clientes vivos recuperam inscrições desejadas; uma aplicação cliente reiniciada deve reconstruí-las.
- Publicações são UDP best effort, sem persistência, confirmação de entrega ou retransmissão automática.
- A política sem quórum admite donos simultâneos durante partições.
- Máquinas distintas, outras topologias, NAT, membros dinâmicos e coleta automática de tombstones não fazem parte do escopo atual.
