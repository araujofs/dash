# Uso da biblioteca Go

Os pacotes públicos são `dash/client`, `dash/server` e `dash/message`. Os executáveis ficam em `cmd/`; configuração fixa e instrumentos de carga em `internal/` são detalhes internos. Este documento descreve o contrato de uso. O formato das mensagens está em [PROTOCOLOS.md](../PROTOCOLOS.md) e as escolhas de consistência em [DECISOES.md](../DECISOES.md).

## Ciclo de vida do cliente

```go
package exemplo

import (
    "context"
    "fmt"
    "time"
    "dash/client"
)

func Executar(ctx context.Context) error {
    c := client.New("alice", []string{
        "127.0.0.1:8001", "127.0.0.1:8002", "127.0.0.1:8003",
    })
    c.Timeout = 2 * time.Second // configure antes de Connect
    if err := c.Connect(ctx); err != nil {
        return err
    }
    defer c.Close()

    id, err := c.CreateTopic(ctx, "pedidos")
    if err != nil {
        // id pode estar preenchido: o tópico foi criado, mas a rota não ficou pronta.
        // Guarde esse ID e reconcilie; repetir ADD pode duplicar a criação.
        return fmt.Errorf("criar tópico (ID %q): %w", id, err)
    }
    if err := c.Subscribe(ctx, id); err != nil { return err }
    if err := c.Publish(ctx, id, "pedido-123"); err != nil { return err }
    receiveCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
    defer cancel()
    msg, err := c.Receive(receiveCtx)
    if err != nil { return err }
    fmt.Println(msg.LogicalID, msg.Payload)
    return nil
}
```

O contexto de `Connect` deve durar toda a sessão: cancelá-lo também encerra a recuperação automática e os sockets. Use contextos filhos curtos nas operações individuais. O cancelamento de `Receive` interrompe aquela espera, sem encerrar o cliente. `Close` libera os recursos; crie outro cliente para um novo ciclo de vida na aplicação.

Configure `Timeout` (padrão 2 s), `RetryInterval` (250 ms) e `HealthInterval` (2 s) antes de conectar. Evite alterar esses campos durante o uso concorrente. A manutenção detecta conexões com `PING`, recebe mudanças por `UPD_META` e busca metadata quando precisa reparar ou sincronizar um catálogo. Um publish com rota válida aproveita o cache.

## Operações do cliente

| Método | Resultado e contrato |
|---|---|
| `New(name string, seeds []string) *Client` | configura um cliente sem abrir sockets |
| `Connect(ctx context.Context) error` | abre UDP, sessões TCP e recuperação em segundo plano; pode iniciar com parte do cluster disponível |
| `Close() error` | encerra sessões e manutenção; não exclui os tópicos |
| `CreateTopic(ctx, name) (string, error)` | retorna LogicalID e aguarda a rota da criação; distribui novas criações pelo número conhecido de tópicos |
| `DeleteTopic(ctx, topic) error` | exclusão explícita, restrita ao proprietário |
| `Subscribe(ctx, topic) error` | guarda a intenção de inscrição e vincula ao destino conhecido |
| `Unsubscribe(ctx, topic) error` | remove a intenção de inscrição |
| `SubscriptionReady(topic) bool` | estado local da vinculação atual; pode mudar com falhas |
| `Publish(ctx, topic, payload) error` | resolve a rota e escreve um datagrama UDP; não confirma entrega |
| `Receive(ctx) (*message.DataMessage, error)` | aguarda uma publicação encaminhada; leituras simultâneas são serializadas |
| `Resolve(topic) (message.TopicRoute, error)` | consulta rota por LogicalID ou nome não ambíguo |
| `Routes() []message.TopicRoute` | cópia das rotas compostas conhecidas |
| `MetadataCursors() map[uint16]message.MetadataCursor` | posição conhecida por origem |
| `Recover(ctx) error` | reconcilia explicitamente catálogos e inscrições |

`ctx` nas assinaturas abreviadas significa `context.Context`; `name`, `topic` e `payload` são `string`. Prefira LogicalID para referências duráveis: nomes podem colidir e IDs numéricos locais mudam de broker. O nome do cliente identifica o proprietário de tópicos persistidos; o ID de sessão é local a cada broker e reconexão. Não manipule `UDPConn` diretamente se pretende usar a manutenção da biblioteca.

`CreateTopic` pode devolver erro com ID não vazio: o `ADD` foi confirmado, mas a sincronização da rota falhou. Também pode haver criação executada com resposta perdida, sem ID disponível. Não há operação de criação idempotente que permita repetir automaticamente nesses casos. Preserve o erro e consulte o estado antes de decidir criar novamente.

No protocolo atual, o encoder limita o payload a 2048 bytes. A aplicação deve validar antes de enviar para evitar truncamento silencioso na chamada direta da biblioteca; os comandos `client` e `load` já validam. Publicações usam UDP best effort: sucesso de `Publish` não implica sucesso do broker ou entrega a todos os inscritos. Recuperação de conexões não reproduz publicações perdidas.

## Catálogo e recuperação

Cada sessão recebe o catálogo da sua origem. O cliente compõe as rotas usando os catálogos que conhece e suas conexões diretas. O cursor `(origem, geração, revisão)` identifica a posição em **um** histórico. Revisões de origens ou gerações diferentes não se comparam como uma sequência global. Lacunas e mudança de geração levam à sincronização ou a um novo snapshot.

`GET_META` e `UPD_META` podem chegar intercalados: o leitor de controle separa respostas e notificações. A aplicação não deve ler o socket TCP por conta própria. Na perda de broker, o cliente aprende o substituto, registra seu UDP novamente e refaz inscrições desejadas. Durante essa convergência, `Resolve`, `Publish` e `Subscribe` podem falhar; datagramas já enviados podem desaparecer. Uma rota conhecida não constitui garantia de disponibilidade no instante seguinte.

## Servidor embutido

```go
func ExecutarBroker(ctx context.Context) error {
    b, err := server.NewPersistentServer(1, 8001, "data/broker-1")
    if err != nil { return err }
    defer b.Close()
    err = b.Run(ctx, server.RPCConfig{
        ListenAddr: "127.0.0.1:9001",
        Peers: []server.PeerConfig{
            {ID: 2, RPCAddr: "127.0.0.1:9002"},
            {ID: 3, RPCAddr: "127.0.0.1:9003"},
        },
    })
    if errors.Is(err, context.Canceled) && ctx.Err() != nil { return nil }
    return err
}
```

Esse trecho usa os imports `context`, `errors` e `dash/server`. Os outros dois brokers usam seus IDs, portas, diretórios e peers recíprocos. `Run` reúne os serviços TCP, UDP, RPC e reconciliação; retorna ao cancelar o contexto ou quando um serviço falha. O cancelamento normal pode retornar `context.Canceled`; o chamador decide como apresentá-lo.

`NewPersistentServer(id uint16, tcpPort int, dataDir string)` recupera estado em disco e propaga falhas de armazenamento. `NewServer(id uint16, tcpPort int)` serve para cenários em memória. Ambos retornam `(*Server, error)` e precisam de `Close()`. `ClusterMetadata()` e `RPCAddress()` permitem inspecionar o estado e o endpoint RPC.

Persistem catálogo, identidades e exclusões lógicas. Sessões, inscrições de rede e publicações não são duráveis. Reinicie os mesmos três diretórios para testar recuperação persistente. O failover prioriza disponibilidade sem quórum e aceita donos simultâneos em partições; consulte as decisões antes de interpretar consistência em um experimento.

Tombstones e o diretório de tópicos conhecidos permanecem retidos em disco e memória, sem TTL ou coleta automática. Esse custo é aceito para os três brokers locais e pode aumentar tamanho de snapshot, carregamento e custo das gravações conforme tópicos são criados/excluídos. Não remova esses registros manualmente: o reconciliador usa os tópicos conhecidos para recuperação, e sem a exclusão poderia recriá-los. A regra vigente está em [Retenção de tombstones e do diretório conhecido](../DECISOES.md#retenção-de-tombstones-e-do-diretório-conhecido).

O carregamento local não impõe uma barreira de admissão por versão do cluster. Um broker pode anunciar uma cópia atrasada antes de aprender a exclusão; o tombstone prevalece após convergência. O cursor atual identifica o histórico por origem e não serve como autorização de coleta.

A referência dos símbolos pode ser consultada localmente:

```bash
go doc dash/client
go doc dash/client.Client
go doc dash/server.Server
```
