# Decisões arquiteturais e do projeto

Este documento descreve a arquitetura vigente, os motivos das escolhas e os custos e limites aceitos. Os formatos de mensagens estão em [PROTOCOLOS.md](PROTOCOLOS.md); uso da API, comandos e experimentos estão nos [guias](#documentação-de-uso). O documento não é um histórico de mudanças nem um plano de funcionalidades futuras.

## Escopo e implantação

O projeto é um middleware pub/sub com **três processos de broker locais**, IDs estáveis 1, 2 e 3 e peers configurados estaticamente. O foco é recuperar o catálogo após falhas dos processos, sincronizar metadata incrementalmente e avaliar o comportamento com carga controlada.

A topologia fixa permite exercitar sobreviventes, retorno ao original e reinício completo sem introduzir redes externas ou um protocolo de alteração de membros. TCP e UDP dos clientes usam loopback; o RPC tem listener separado. A biblioteca permite instâncias isoladas para testes, mas isso não muda a topologia dos executáveis.

Os três brokers compartilham a máquina e o armazenamento físico. Recuperação pressupõe os diretórios de dados preservados; não há promessa de tolerância à perda da máquina ou dos discos. Publicações permanecem UDP best effort, sem persistência, confirmação de entrega ou replay.

## Visão da arquitetura

```mermaid
flowchart LR
    C["Cliente: API, catálogos por origem e inscrições desejadas"]
    B1["Broker 1: TCP 8001, RPC 9001, UDP dinâmico"]
    B2["Broker 2: TCP 8002, RPC 9002, UDP dinâmico"]
    B3["Broker 3: TCP 8003, RPC 9003, UDP dinâmico"]
    D1[("data/broker-1/catalog.json")]
    D2[("data/broker-2/catalog.json")]
    D3[("data/broker-3/catalog.json")]
    C <-->|"TCP controle/metadata; UDP publicações/entregas"| B1
    C <-->|"TCP controle/metadata; UDP publicações/entregas"| B2
    C <-->|"TCP controle/metadata; UDP publicações/entregas"| B3
    B1 <-->|"RPC/Gob: metadata"| B2
    B1 <-->|"RPC/Gob: metadata"| B3
    B2 <-->|"RPC/Gob: metadata"| B3
    B1 --- D1
    B2 --- D2
    B3 --- D3
```

As arestas do cliente representam conexões possíveis com os três membros. Cada publicação vai somente ao broker da rota selecionada; as entregas partem desse broker para os inscritos. Não há encaminhamento de publicações entre brokers. RPC replica fatos de catálogo e permite recuperação das hospedagens, não dos payloads publicados.

### Componentes e responsabilidades

| Componente | Responsabilidade | Implementação principal |
| --- | --- | --- |
| API e ciclo de vida do cliente | conectar, criar/excluir tópicos, manter inscrições desejadas, publicar, receber e recuperar sessões | `client/client.go` |
| Catálogos do cliente | guardar tabela/cursor por origem, compor rotas, aplicar exclusões e acompanhar disponibilidade direta | `client/catalog.go` |
| Controle do cliente | enquadrar mensagens TCP, serializar requisições e separar respostas de notificações assíncronas | `client/control.go` |
| Controle do broker | identificar sessões, registrar destino UDP, atender comandos e transmitir metadata local | `server/tcp.go` |
| Dados do broker | receber publicações, validar sessão/tópico e enfileirar entregas por destinatário | `server/udp.go`, `server/client.go`, `server/buffer/` |
| Estado de metadata | manter hospedagens locais, diretório conhecido, tombstones e journal de fatos | `server/metadata.go` |
| Persistência | carregar/validar catálogo e instalar checkpoints duráveis com bloqueio exclusivo | `server/persistence.go` |
| Replicação entre brokers | sincronizar réplicas por origem usando deltas ou snapshots | `server/rpc.go` |
| Reconciliação de hospedagens | escolher destinos de recuperação, criar hospedagens e liberar substitutos | `server/failover.go` |
| Journal para clientes | observar o catálogo local e produzir snapshots/deltas de rotas | `server/route_history.go` |
| Contratos compartilhados | tipos, codecs e preferência determinística de destino | `message/`, `consts/` |
| Executáveis e experimentos | iniciar processos e exercitar a mesma biblioteca com carga e falhas controladas | `cmd/`, `internal/`, `scripts/`, `scenarios/` |

Consultar uma réplica remota não instala seus tópicos nos índices locais. Uma hospedagem local é criada pelo caminho de criação, restaurada do próprio checkpoint ou reconstruída quando a reconciliação seleciona este broker como destino. Essa separação evita confundir conhecimento de um tópico com responsabilidade por atendê-lo.

### Estado durável e estado de execução

| Estado | Local e duração | Motivo |
| --- | --- | --- |
| LogicalID, nome, proprietário, broker original, hospedagens, diretório conhecido e tombstones | checkpoint próprio de cada broker | recuperar identidades e exclusões após reinício |
| Journals, gerações e réplicas RPC por origem | memória; reconstruídos no reinício | limitar o histórico sem exigir replay de log em disco |
| Sessões TCP, IDs de clientes e destinos UDP registrados | execução/conexão corrente | conexões antigas não são válidas após reinício |
| Catálogos, cursores, exclusões aprendidas e inscrições desejadas do cliente | memória do objeto cliente | compor rotas e refazer inscrições enquanto a aplicação permanece viva |
| Buffers e publicações | memória, sem durabilidade ou replicação de payloads | manter o transporte best effort escolhido |

Endereços e disponibilidade são anunciados na execução atual, não restaurados como rotas válidas do disco. `NewPersistentServer` recupera a base local; isso não significa que os três membros já convergiram. Não há barreira de admissão que obrigue um broker reiniciado a obter uma base comum antes de atender.

### Fluxos principais

1. **Conexão:** o cliente abre UDP e sessões TCP a partir dos seeds; em cada sessão executa identificação, registro UDP e sincronização inicial. Endpoints conhecidos permitem descobrir os outros membros. O cliente pode conectar com parte do cluster disponível.
2. **Criação:** o cliente escolhe o broker pela contagem conhecida de tópicos e envia `ADD`. O broker persiste a criação e responde com LogicalID e cursor. O cliente aplica o catálogo do criador até alcançar a revisão exigida antes de retornar sucesso.
3. **Publicação e entrega:** o cliente resolve a rota no cache e envia `SEND` diretamente ao destino. O broker valida ClientID, ID local e LogicalID, enfileira as entregas e envia `FORWARDING` aos inscritos.
4. **Mudança de catálogo:** cada origem envia `UPD_META` aos clientes conectados. O cliente valida o lote, atualiza somente aquela base, recompõe rotas e acorda a manutenção de inscrições. Em paralelo, os brokers propagam fatos por RPC.
5. **Falha e retorno:** sobreviventes selecionam novas hospedagens; clientes aprendem os anúncios e refazem sessões/inscrições. Ao voltar, o original recupera o disco, converge por RPC e volta a ser preferido. Publicações perdidas nesse intervalo não são reproduzidas.

## Persistência do catálogo

Cada broker persistente usa um checkpoint JSON versionado `catalog.json` em diretório exclusivo. A biblioteca padrão permite inspecionar e recuperar o estado sem banco externo ou replay de journal em disco. O custo aceito é regravar o catálogo completo a cada mutação durável, adequado ao escopo local e ao volume de metadata esperado.

A instalação escreve um temporário no mesmo diretório, sincroniza o arquivo, faz rename e sincroniza o diretório. O bloqueio `catalog.lock` impede duas instâncias de usarem a mesma base. Versão, identidade e relações dos registros são validadas no carregamento; um arquivo inválido causa erro, sem substituição silenciosa.

Criações, exclusões e mudanças de hospedagem são gravadas antes de alterar o estado visível e confirmar sucesso. Fatos aprendidos por RPC também são persistidos antes de avançar o cursor aplicado; confirmar bytes de um fragmento não confirma a aplicação durável do lote. Uma confirmação local não implica persistência nos outros dois brokers: a replicação é eventual.

Falhas de gravação bloqueiam novas mutações duráveis até reabrir o catálogo. Um erro após rename pode deixar o resultado incerto; o carregamento determina o checkpoint instalado. `NewPersistentServer` oferece recuperação em disco; `NewServer` é a opção explícita em memória.

## Retenção de tombstones e do diretório conhecido

**Decisão vigente:** tombstones são persistidos e retidos sem expiração automática ou coleta. O diretório de tópicos conhecidos também é conservado. Essa retenção faz parte da solução atual; implementar coleta segura não é requisito do escopo vigente.

O tombstone registra a exclusão de uma identidade lógica e prevalece sobre anúncios de hospedagem. Ele protege contra cópias antigas em disco e contra informações atrasadas aprendidas de outros membros. A exclusão não se confunde com liberar uma hospedagem durante transferência.

O reconciliador usa o diretório conhecido para recuperar tópicos sem hospedagem. Apagar apenas o tombstone deixaria esse diretório como fonte de recriação do tópico excluído. Expirar o journal também não remove a necessidade de lembrar a exclusão: eventos recentes e estado durável têm funções distintas.

**Motivo da escolha:** com três brokers locais e foco em recuperação e avaliação, aceitamos o crescimento da metadata em vez de introduzir coordenação de compactação, confirmações duráveis dos três membros e regras de admissão para estados antigos. Os cursores atuais identificam históricos por origem; não constituem uma versão global persistente nem autorizam descartar exclusões. Não adotamos checkpoint comum de compactação, bloqueio de retorno por versão ou TTL de tombstones.

**Custos aceitos:** memória e disco crescem com o histórico de tópicos conhecidos e excluídos. Snapshots, carregamento e regravações do catálogo podem ficar mais caros. O crescimento desses registros depende da criação/exclusão de tópicos, não da quantidade de publicações. O cliente também conserva as exclusões aprendidas enquanto o objeto existir. Não há garantia de consumo de metadata limitado para um histórico arbitrariamente grande.

A avaliação deve distinguir esse custo do custo do tráfego UDP. A retenção não oferece consistência instantânea: um broker atrasado pode anunciar estado antigo antes de receber a exclusão, mas o tombstone prevalece após a convergência. Reduzir registros manualmente não faz parte do procedimento de recuperação.

## Comunicação entre brokers

Os peers têm IDs/endereço RPC explícitos e recíprocos. `net/rpc` usa Gob em listener TCP dedicado, separado do controle de clientes. Alterações notificam os sincronizadores; a reconciliação periódica recupera mudanças não entregues. O padrão da API e do executável `broker` é `SyncInterval=5s` e `Timeout=2s`.

Réplicas permanecem separadas por origem. Históricos RPC retêm até 4096 eventos ou 4 MiB codificados, configuráveis. Um peer com cursor compatível recebe deltas; sem base, com histórico expirado ou quando os deltas estimados custam pelo menos o snapshot, recebe snapshot paginado. Blocos têm até 16 KiB sem o envelope RPC, com fragmentação de eventos maiores.

O snapshot fixa uma revisão, é montado separadamente e instalado integralmente; deltas posteriores completam a atualização. Expiração da base exige novo snapshot. Há no máximo uma sessão de snapshot por peer, com expiração padrão de 60 s sem progresso e retenção da última página para repetição. Operações de rede não mantêm o mutex do servidor bloqueado.

## Cursores e sincronização de metadata

RPC e controle dos clientes compartilham `MetadataCursor`, com `(Origin, Generation, Revision)`, mas usam journals distintos. A origem delimita o broker; a geração distingue uma execução do histórico; a revisão marca a última mudança aplicada integralmente. Offset indica bytes de transferência. Hash verifica conteúdo, sem representar ordem global ou consenso.

O checkpoint persiste o catálogo; os journals limitados ficam em memória. Reiniciar cria novas gerações de RPC e rotas e exige snapshot de recuperação. Origem/geração incompatível, revisão futura ou histórico indisponível também exigem snapshot. Sem mudanças, a consulta retorna lote vazio no mesmo cursor; transferências iniciadas usam bytes imutáveis.

O journal dos clientes registra mudanças observadas no catálogo local e retém por padrão 4096 alterações ou 4 MiB, configuráveis em `Server.RouteSync`. `GET_META` e `UPD_META` transportam `RouteBatch`/`RoutePage` Protobuf, com até 256 bytes de payload por página e montagem limitada a 64 MiB. O codec não exige runtime externo. RPC mantém Gob; separar os transportes evita confundir seus históricos e limites.

`MetadataCursors()` retorna posições independentes por broker. `MetadataCursor()` é uma compatibilidade de API e retorna a menor origem conhecida; não representa uma posição global. O contrato detalhado está em [Funcionamento do cursor de metadata](PROTOCOLOS.md#funcionamento-do-cursor-de-metadata).

## Catálogos e manutenção no cliente

Cada cliente acompanha diretamente as origens alcançáveis. Cada broker anuncia somente hospedagens locais e tombstones duráveis conhecidos; endpoints remotos servem à descoberta. Assim, conhecer uma criação no broker 2 não depende da propagação por RPC para outro broker.

O cliente guarda catálogo e cursor por origem. Um lote completo e validado substitui apenas aquela base; lacunas invalidam somente o cursor afetado. Notificações de conexões substituídas são ignoradas. Catálogos antigos podem permanecer armazenados, mas suas hospedagens só são candidatas após sincronização na conexão atual e enquanto ela estiver utilizável.

Na composição das rotas, exclusões conhecidas prevalecem. O original é preferido entre as hospedagens anunciadas utilizáveis; sem ele, aplica-se a preferência determinística de destino. A disponibilidade vem das conexões do próprio cliente e pode diferir da visão RPC dos brokers. Mesmos anúncios e disponibilidade produzem a mesma escolha, sem depender da ordem de chegada.

`RemovedRoutes` libera hospedagens de uma origem; `RouteTable.deleted` exclui LogicalIDs. O cliente conserva a união das exclusões durante a vida do objeto, inclusive após snapshots de outras origens. O leitor TCP distingue notificações `UPD_META` de respostas a requisições: elas podem chegar intercaladas com `GET_META`. Requisições e escritas são serializadas por sessão para preservar o enquadramento.

Publicações com rota conhecida usam cache e sessão do destino, sem consultar metadata antes de cada datagrama. Ausência de rota pode provocar recuperação explícita; nome ambíguo retorna erro. Uma rota pode ficar obsoleta após a consulta, e UDP permanece sem confirmação.

Pushes que avançam o cursor acordam a manutenção para recuperar inscrições. `RetryInterval` (250 ms) tenta descoberta/reconexão e sincroniza origens sem base válida; não consulta periodicamente catálogos saudáveis. `HealthInterval` (2 s) usa `PING`, com `Timeout` (2 s), para detectar sessões sem resposta. `Recover(ctx)` força sincronização; inicialização, retomada e prontidão de criação também podem usar `GET_META`.

O contexto de `Connect` dura toda a sessão. Após reconectar, o cliente refaz identificação, registro UDP e inscrições desejadas. Desconectar remove inscrições de rede, mas preserva tópicos e seu proprietário. Reiniciar a aplicação cliente exige reconstruir suas próprias intenções de inscrição.

## Identidades, criação e distribuição de tópicos

Brokers têm IDs `uint16` não nulos e estáveis. Sessões de cliente recebem IDs locais `uint64`; tópicos recebem IDs locais `uint16`. Zero é reservado. `IDSequence` controla alocação/liberação, e índices por nome, ID e LogicalID são atualizados sob o mesmo mutex.

O LogicalID aleatório identifica o tópico entre brokers e transferências; `HomeBrokerID` identifica o original e `OwnerName` preserva a propriedade. IDs numéricos podem coincidir entre brokers ou mudar após recuperação. Nomes de apresentação podem colidir; tópicos recuperados usam alias local `nome@LogicalID` quando necessário. Referências duráveis e nomes ambíguos exigem LogicalID. Nomes de clientes têm até 255 bytes.

Novas criações preferem o broker disponível com menos tópicos na visão conhecida, com menor ID como desempate. Isso distribui criações inclusive para brokers vazios sem centralizar no bootstrap. É uma contagem eventual, não mede carga nem reserva capacidade entre criadores concorrentes.

Antes de enviar `ADD`, falha de conexão permite tentar outro candidato. Depois do envio, não há repetição automática: perder a resposta não prova que a criação deixou de ocorrer. `ADD` confirmado devolve `TopicCreated` com ID local, LogicalID e cursor da criação. `CreateTopic` só retorna sucesso após aplicar essa revisão ou posterior da mesma geração e conhecer a rota. Isso estabelece prontidão local independentemente da ordem entre confirmação e push.

Se a criação foi confirmada e a espera pela rota falhar, o método devolve LogicalID e erro; a aplicação preserva o ID e retoma a sincronização. A espera respeita contexto e `Client.Timeout`. Outros clientes aprendem a criação assincronamente. Exclusão requer operação explícita do proprietário e produz tombstone durável.

## Failover e retorno ao broker original

Um sobrevivente pode assumir tópicos sem autorização da maioria. A escolha prioriza disponibilidade: durante partições, visões distintas podem manter donos simultâneos. Não há consenso forte, exclusividade global de dono ou garantia de preservar todas as publicações.

O destino prefere `HomeBrokerID` quando disponível. Sem o original, rendezvous hashing seleciona a maior pontuação SHA-256 de `LogicalID/ID-do-broker`, com menor ID como desempate. A função é compartilhada por clientes e brokers. O reconciliador considera membros disponíveis para assumir; o cliente considera hospedagens efetivamente anunciadas, evitando enviar a um destino que ainda não hospedou o tópico.

`FailoverAfter` usa por padrão `3 * SyncInterval` (15 s), para tolerar falhas breves; `FailoverInterval` usa `min(SyncInterval, 1s)`. Timeouts e detecção influenciam o prazo observado, sem garantia rígida de recuperação.

A transferência preserva LogicalID, nome, original e proprietário; o destino aloca ID local. O substituto conserva a hospedagem até observar o destino preferido anunciando o mesmo LogicalID. Ao retornar, o original volta a ser preferido. Liberar o substituto não exclui o tópico. O diretório conhecido e as exclusões são replicados para permitir reconstrução e convergência com cópias antigas.

## Transporte, enquadramento e limites

TCP controla sessões, tópicos, inscrições e metadata. `IDENTIFY` associa nome ao ID de sessão; `REGISTER_UDP` informa a porta de entrega, combinada ao IP observado no TCP. O endereço UDP é destino de entrega, não identidade do remetente. `SEND` usa ClientID; `FORWARDING` acrescenta o nome cadastrado pelo servidor.

Frames TCP têm prefixo Big Endian de 4 bytes com o tamanho do corpo e header de 3 bytes. Leituras usam `io.ReadFull`, validam comprimentos e rejeitam controle acima do limite. UDP separa mensagens por datagrama. Campos numéricos dos headers próprios são Big Endian; Protobuf e Gob usam suas codificações.

| Mensagem | Payload máximo | Tamanho máximo completo |
| --- | --- | --- |
| Controle TCP | 256 bytes | 263 bytes |
| UDP `SEND` | 2048 bytes | 2315 bytes |
| UDP `FORWARDING` | 2048 bytes | 2571 bytes |

Headers não reduzem o limite de payload. `SEND` e `FORWARDING` levam ID local e LogicalID; o broker valida a correspondência antes de encaminhar. O encoder UDP trunca payload excedente; a aplicação deve validar antes de chamar a biblioteca. Os comandos `client` e `load` rejeitam excesso. Detalhes dos campos e retornos estão em [PROTOCOLOS.md](PROTOCOLOS.md).

## Concorrência, buffers e encerramento

Cada canal UDP tem uma goroutine de leitura. Cada cliente no broker tem buffer limitado e no máximo uma goroutine de envio; leitores enfileiram sem esperar a transmissão individual. O buffer descarta a mensagem mais antiga quando cheio. Um canal Go de capacidade 1 sinaliza trabalho e pode agrupar notificações porque os dados permanecem na fila.

Mutexes protegem mapas, índices e filas. Contextos, prazos de I/O e `WaitGroup` coordenam cancelamento e espera efetiva das rotinas. `Server.Run` reúne TCP, UDP e RPC; falha de serviço ou cancelamento encerra o conjunto. `Close` libera recursos e bloqueio de disco. Os serviços também podem ser usados separadamente pela biblioteca.

## Executáveis e avaliação com carga controlada

`cmd/broker --id 1|2|3` seleciona portas TCP 8001–8003, RPC 9001–9003, peers e diretório padrão `data/broker-ID`. UDP tem portas dinâmicas anunciadas. O broker usa persistência por padrão; tempos e diretório são configuráveis. Sinais permitem encerramento organizado, e SIGKILL exercita falha abrupta com o mesmo disco no retorno.

`cmd/client` mantém sessão, lê instruções de stdin e emite JSON Lines com recepção assíncrona. `--command` executa uma operação e encerra. Uma inscrição requer processo vivo para continuar recebendo. Os comandos reutilizam `dash/client` e `dash/server` para exercitar os mesmos contratos da biblioteca.

`cmd/load` controla taxa agregada, publishers, subscribers, tópicos, payload, aquecimento, medição, drain, backlog e atraso tolerado. A programação usa tempo, não aguarda entrega para liberar a próxima publicação, e não repete erros. Todos os subscribers se inscrevem em todos os tópicos.

Métricas separam descartes do gerador, erros de `Publish` e entregas ausentes. Sucesso da API UDP significa envio local; entregas esperadas usam esse total multiplicado pelos subscribers. Latência considera entregas únicas observadas, sem transformar perdas em latência zero.

O runner inicia três processos com discos próprios por execução, aplica stop/kill/start e mede CPU/RSS por PID via `/proc` no Linux. Não encerra processos alheios ou sobrescreve resultados. CSV bruto, configuração/resumo JSON e eventos permitem refazer a análise sem repetir a carga. Matplotlib é dependência opcional apenas das figuras.

Gerador e brokers compartilham a máquina. Rastreamento por mensagem usa memória e grava arquivos; esse custo integra o experimento. Não há medição interna de filas/drops ou isolamento da capacidade do broker. Relatórios precisam informar configuração, ambiente, erros, perdas e repetições, distinguindo validação funcional de conclusões de desempenho.

## Limites do escopo

Não fazem parte do projeto atual: execução distribuída em máquinas diferentes, outras topologias, membros dinâmicos, NAT, persistência/retransmissão de publicações, relay entre brokers, migração de sockets, consenso forte e coleta automática de tombstones. O RPC permitir endereço anunciado não amplia o escopo dos serviços de clientes, que permanecem locais.

## Documentação de uso

- [Comandos e flags](docs/COMANDOS.md).
- [Biblioteca e ciclo de vida](docs/BIBLIOTECA.md).
- [Casos de teste com os executáveis](docs/CASOS_DE_TESTE.md).
- [Metodologia, métricas, gráficos e relatório](docs/AVALIACAO_DESEMPENHO.md).
- [Situação do trabalho e próximos passos](PROXIMOS_PASSOS_SERVIDOR.md).
