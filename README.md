# dash
Middleware pub/sub simples.

## Executar e avaliar

```bash
go build -o bin/ ./cmd/...
```

Inicie `./bin/broker --id 1`, `--id 2` e `--id 3` em terminais separados. O ID configura portas e peers locais; cada broker usa seu diretório persistente `data/broker-ID`. Abra `./bin/client --name alice` e execute `create pedidos`, `sub pedidos` e `pub pedidos ola`. Mensagens recebidas aparecem em JSON na mesma sessão.

- [Comandos e flags](docs/COMANDOS.md): broker, console de cliente e gerador de carga.
- [Uso da biblioteca](docs/BIBLIOTECA.md): API, contextos, identidades e recuperação.
- [Casos de teste](docs/CASOS_DE_TESTE.md): criação, fanout, exclusão, queda e recuperação persistente.
- [Avaliação de desempenho](docs/AVALIACAO_DESEMPENHO.md): cenários controlados, CSV/JSON, CPU/RSS, gráficos e relatório.

Com as portas livres, `python3 scripts/run_scenario.py --config scenarios/failover.json --out results/failover-01` inicia seu próprio cluster, aplica queda/retorno e salva os dados. Os resultados distinguem descartes do gerador, erros de publicação e entregas ausentes após o período de espera. O transporte UDP continua sem confirmação ou replay.

## RPC entre brokers

O servidor oferece ping e sincronização de metadata com `net/rpc`, em uma porta separada do controle dos clientes. Alterações usam deltas; brokers novos ou muito atrasados recebem um snapshot paginado e depois os deltas posteriores. O catálogo remoto é separado dos tópicos hospedados. O reconciliador cria hospedagens locais apenas quando o broker é selecionado para recuperar um tópico.

O projeto usa três brokers locais com peers fixos. Exemplo para o broker 1, com os brokers 2 e 3 em `127.0.0.1:9002` e `127.0.0.1:9003`:

```go
func runBroker(ctx context.Context) error {
    broker, err := server.NewPersistentServer(1, 8001, "./data/broker-1")
    if err != nil {
        return err
    }
    return broker.Run(ctx, server.RPCConfig{
        ListenAddr: "127.0.0.1:9001",
        Peers: []server.PeerConfig{
            {ID: 2, RPCAddr: "127.0.0.1:9002"},
            {ID: 3, RPCAddr: "127.0.0.1:9003"},
        },
    })
}
```

Os brokers 2 e 3 usam IDs, portas e diretórios próprios e configuram reciprocamente os outros dois peers. Use TCP `8001/8002/8003`, RPC `9001/9002/9003` e dados em `./data/broker-1`, `./data/broker-2` e `./data/broker-3`. A lista é estática e recíproca. `Run` inicia os serviços TCP, UDP e RPC com encerramento conjunto. As funções `ListenTCP`, `ListenUDP` e `ListenRPC` também podem ser usadas separadamente.

- `ListenAddr` aceita porta `0`; `RPCAddress()` retorna o endereço efetivo após iniciar a escuta.
- Para escutar em `0.0.0.0` ou `::`, configure `AdvertiseAddr` com um endereço acessível. Se sua porta for `0`, será substituída pela porta efetivamente aberta.
- `ClusterMetadata()` retorna cópias dos metadados locais/remotos e seus estados de disponibilidade e sincronização.
- `SyncInterval`, `Timeout`, `HistoryEvents`, `HistoryBytes` e `SnapshotTTL` configuram os padrões de 5 s, 2 s, 4096 eventos, 4 MiB e 60 s. `FailoverAfter` é por padrão `3 * SyncInterval`, e `FailoverInterval` é `min(SyncInterval, 1 s)`.
- Cada bloco codificado de deltas ou snapshot tem até 16 KiB. Eventos maiores são fragmentados. O RPC não está sujeito ao payload TCP de 256 bytes dos clientes.
- O cancelamento do contexto encerra listener, conexões RPC e goroutines. O histórico permanece no objeto `Server`; criar outro objeto inicia uma nova geração.

O modelo é eventual. `NewPersistentServer` carrega e grava metadata em disco; `NewServer` continua disponível para execução somente em memória. Sessões, inscrições e publicações não são persistidas nem replicadas como conexões. Veja os componentes, métodos e fluxos de recuperação em [PROTOCOLOS.md](PROTOCOLOS.md#rpc-entre-brokers) e as pendências em [DECISOES.md](DECISOES.md#pendências-remanescentes).

O roteamento é responsabilidade do cliente: ele consulta os metadados e publica diretamente no broker responsável pelo tópico. Brokers não encaminham publicações entre si. O failover seleciona o substituto deterministicamente e o cliente restabelece suas sessões e inscrições; quando o original volta, os tópicos retornam a ele. A política prioriza disponibilidade sem quórum e aceita donos simultâneos durante partições, conforme [DECISOES.md](DECISOES.md#failover-e-retorno-ao-broker-original).

## Cliente com recuperação automática

```go
c := client.New("alice", []string{"127.0.0.1:8001", "127.0.0.1:8002", "127.0.0.1:8003"})
if err := c.Connect(ctx); err != nil {
    return err
}
defer c.Close()

logicalID, err := c.CreateTopic(ctx, "orders")
if err != nil {
    return err
}
if err := c.Subscribe(ctx, logicalID); err != nil {
    return err
}
if err := c.Publish(ctx, logicalID, "message"); err != nil {
    return err
}
msg, err := c.Receive(ctx)
```

Use um contexto que permaneça válido enquanto o cliente estiver em execução. `RetryInterval` (padrão 250 ms) e `Timeout` (2 s) podem ser configurados antes de `Connect`. Para um único endereço de bootstrap, também é possível usar `client.NewClient(name, client.Broker{TCPAddr: addr})` e chamar `Connect(ctx)`.

- Publicações com rota conhecida usam o cache e seguem diretamente por UDP, sem `GET_META` a cada envio. Os pushes atualizam o catálogo e disparam a restauração de inscrições.
- `RetryInterval` verifica descoberta/reconexão sem consultar catálogos saudáveis. `HealthInterval` (padrão 2 s) envia `PING` para detectar conexões sem resposta. `Recover(ctx)` continua disponível para forçar a sincronização; criação e recuperação de rota ausente também podem consultar metadata.
- O cliente aprende os endereços por descoberta a partir dos seeds e mantém uma sessão/ID por broker alcançável, acompanhando os três catálogos locais por cursores independentes.
- Fornecer os três endereços como seeds permite conectar diretamente mesmo antes da descoberta por RPC. Com apenas um seed, os endereços TCP dos demais precisam estar conhecidos na metadata daquele broker.
- `CreateTopic` aguarda a revisão do catálogo do criador que contém a rota antes de retornar sucesso. Se a criação for confirmada mas essa espera falhar, retorna o ID criado junto do erro; preserve o ID e retome a sincronização, sem repetir `ADD`.
- `CreateTopic` escolhe o broker disponível com menos tópicos na visão conhecida, com desempate pelo menor ID. Se não conseguir conectar, tenta o próximo candidato; depois de enviar `ADD`, não repete o comando em outro broker. O balanceamento é aproximado porque a metadata se propaga de forma eventual.
- O ID lógico permanece igual após transferência; ID local e endereços podem mudar. `Resolve(logicalID)` retorna a rota atual e `Routes()` retorna cópias das rotas conhecidas. Nomes ambíguos exigem uso do ID lógico.
- `Subscribe` mantém a intenção de inscrição durante falhas. O monitor chama `Recover` automaticamente; `SubscriptionReady(logicalID)` indica se a inscrição da rota atual já foi restabelecida.
- `GET_META` e `UPD_META` entregam snapshots ou deltas Protobuf paginados em até 256 bytes de payload. O cliente retoma pelo cursor `(Origin, Generation, Revision)`; `c.MetadataCursors()` retorna as posições aplicadas por broker. Cada origem fornece apenas seu catálogo local; o cliente mantém as três bases e compõe as rotas por identidade lógica, disponibilidade e preferência determinística. Origem/geração diferente ou histórico expirado exigem snapshot. Configure a retenção antes da execução por `broker.RouteSync = server.RouteSyncConfig{HistoryEvents: 4096, HistoryBytes: 4 * 1024 * 1024}`.
- Na ausência do original, vence a maior pontuação SHA-256 de `LogicalID/ID-do-broker` entre os disponíveis. Quando o original volta, ele é novamente preferido; a liberação no substituto espera observar a hospedagem no destino preferido.
- O diretório conhecido e os tombstones (exclusões lógicas) são mantidos nos sobreviventes. Isso evita perder a identidade do tópico ou ressuscitar uma exclusão ao recuperar uma cópia antiga.
- Conexões TCP são recriadas; sockets não são migrados. O cliente refaz reconhecimento, registro UDP e inscrições e publica diretamente no destino atual.
- Não há replay automático de publicações durante falhas. UDP continua best effort, e a escolha sem quórum não garante um único dono em partições.

Com `NewPersistentServer`, reiniciar os três brokers com os diretórios preservados recupera o catálogo e as exclusões. A carga local acontece no construtor; a convergência dos membros ocorre depois por RPC e pode ser acompanhada em `ClusterMetadata()`. Use o mesmo ID e diretório em cada reinício e feche o servidor com `Close` ao terminar; o diretório tem bloqueio exclusivo de processo. Um catálogo inválido causa erro na inicialização e não é sobrescrito silenciosamente.

O checkpoint `catalog.json` é instalado com arquivo temporário, sincronização e rename. Criações/exclusões são confirmadas após gravação local; a replicação para os demais continua eventual. Uma falha de gravação exige reabrir o servidor para recuperar o último checkpoint. Os journals reiniciam com novas gerações; os clientes recebem um snapshot de recuperação e voltam aos deltas. Os diretórios devem ser preservados para recuperar o cluster; removê-los inicia uma base vazia e não é parte do procedimento de reinício.

O contrato de metadata usa catálogos por origem, tombstones explícitos e cursores Protobuf. A resposta de sucesso de `ADD` é `[0][TopicCreated Protobuf]`, incluindo o cursor exigido para a prontidão da rota. Atualize cliente e servidor juntos. As razões das escolhas e os limites estão em [DECISOES.md](DECISOES.md).

## Alterações desde o commit `999578f`

Referência: `feat: implementa encaminhamento UDP com buffers por cliente`.
As alterações abaixo foram feitas depois desse commit e descrevem o estado atual da implementação.

### Limites de payload

Os limites de TCP e UDP agora se aplicam somente ao payload. Prefixos e headers ficam fora dessa conta.

| Mensagem | Payload máximo | Prefixo e headers | Tamanho máximo completo |
| --- | --- | --- | --- |
| Controle TCP | 256 bytes | 4 bytes de prefixo + 3 bytes de headers | 263 bytes |
| UDP `SEND` | 2048 bytes | 12 bytes + ID lógico do tópico | 2315 bytes |
| UDP `FORWARDING` | 2048 bytes | 13 bytes + nome do remetente + ID lógico do tópico | 2571 bytes |

Os tamanhos estão centralizados em `consts/consts.go`. `MAX_DATA_MESSAGE_SIZE` representa o maior datagrama possível, incluindo os headers de `FORWARDING`, e dimensiona o buffer de recepção UDP.

### Mensagens de controle TCP

- O encoder rejeita payloads acima de 256 bytes, sem truncamento.
- O decoder rejeita mensagens completas acima de 263 bytes, prefixos que declarem corpos acima de 259 bytes e divergências entre o tamanho declarado e o recebido.
- O prefixo de 4 bytes continua informando o tamanho do corpo: headers de 3 bytes mais payload, sem incluir o próprio prefixo.
- Os tamanhos do prefixo e dos headers passaram a usar constantes próprias, separadas dos headers UDP.

`ControlMessage.Encode()` passou de `[]byte` para `([]byte, error)`. As chamadas precisam tratar o erro:

```go
request := message.NewControlMessage(message.IDENTIFY, 0, []byte("alice"))
packet, err := request.Encode()
if err != nil {
    return err
}
// Send packet over the TCP connection.
```

`ReadControlMessage` já lê prefixo e corpo com `io.ReadFull` e valida o tamanho antes de alocar o corpo. O decoder do frame completo permanece disponível por compatibilidade. O atendimento TCP, `IDENTIFY` e os demais handlers descritos em [PROTOCOLOS.md](PROTOCOLOS.md) estão implementados.

### Formatos distintos para `SEND` e `FORWARDING`

As operações continuam usando `DataMessage`, mas `Operation` determina quais campos são codificados e decodificados.

```text
SEND:
[operação: 1][tópico: 2][ClientID: 8][tamanho do ID lógico: 1][ID lógico: L][payload: até 2048]

FORWARDING:
[operação: 1][tópico: 2][ClientID: 8][tamanho do nome: 1][tamanho do ID lógico: 1][nome: N][ID lógico: L][payload: até 2048]
```

- Em `SEND`, o cliente envia o ID local e o `LogicalID` do tópico. O broker verifica os dois e descarta publicações com rota divergente.
- Em `FORWARDING`, o broker preenche `Name` com o nome cadastrado do remetente e `LogicalID` com a identidade do tópico. Use `msg.LogicalID` para identificar o tópico retornado por `Receive`, inclusive após a mudança de broker. Atualize cliente e broker juntos para usar esse formato.
- O nome cadastrado continua limitado a 255 bytes, compatível com o campo de tamanho de 1 byte do encaminhamento.
- O encoder e o decoder UDP preservam os 2048 bytes de um payload válido, além do nome e do ID lógico em `FORWARDING`.
- O decoder rejeita cabeçalhos incompletos e exige um ID lógico UTF-8 com 1 a 255 bytes em `SEND` e `FORWARDING`.

O construtor deixou de receber o nome. A assinatura atual é:

```go
func NewMessage(operation Operation, topic uint16, clientID uint64, payload string) *DataMessage
```

Exemplo de publicação:

```go
msg := message.NewMessage(message.SEND, topicID, clientID, "message")
msg.LogicalID = logicalID
packet := msg.Encode()
```

### Documentação e validação

[PROTOCOLOS.md](PROTOCOLOS.md) e [DECISOES.md](DECISOES.md) foram alinhados aos limites e formatos atuais. A pendência de substituir o tamanho literal dos headers de controle por constantes foi removida de [MELHORIAS.md](MELHORIAS.md).

Os testes foram ampliados para cobrir:

- Payloads TCP de até 256 bytes, rejeição de 257 bytes e validação do prefixo.
- Codificação e decodificação dos formatos específicos de `SEND` e `FORWARDING`, incluindo a ordem dos bytes dos headers.
- Omissão do nome em `SEND`, nomes UTF-8 e rejeição de headers incompletos em `FORWARDING`.
- Payloads UDP de 2048 bytes e truncamento do excesso, sem descontar os headers.
- Limite de 255 bytes para nomes cadastrados.
- Rejeição de publicações com ID local reutilizado e preservação de todo o payload de 2048 bytes em uma publicação válida.

A implementação foi validada com `go test -race ./...` após essas alterações.
