# Recuperação persistente e deltas de metadata

Base: `main`, após o PR #6. Modelo de catálogos por broker atualizado em 30/11/2026.

## Foco definido

O projeto usa **três brokers locais com IDs estáveis e peers fixos**. A entrega implementa recuperação do catálogo após queda completa dos processos e atualizações incrementais para os clientes, com cursor padronizado.

Os motivos das escolhas, seus custos e limites estão em [DECISOES.md](DECISOES.md#motivos-e-contratos-da-entrega-de-recuperação). O formato das mensagens está em [PROTOCOLOS.md](PROTOCOLOS.md#metadata-dos-clientes-e-roteamento).

## Estado da entrega

| Etapa do plano | Resultado implementado |
| --- | --- |
| Definir os contratos | Cursor `(Origin, Generation, Revision)`, checkpoint versionado e confirmação após gravação local |
| Persistir e restaurar metadata | `NewPersistentServer`, diretório exclusivo por broker e restauração dos tópicos, propriedade e exclusões |
| Integrar recuperação ao cluster | Fatos aprendidos por RPC são duráveis antes de avançar o cursor; failover e retorno ao original continuam ativos |
| Enviar deltas aos clientes | Journal limitado da visão de rotas, consulta e push incrementais, snapshot quando a base não pode ser retomada |
| Validar a integração | Teste com três brokers locais, clientes vivos, queda completa, retorno fora de ordem e cópia antiga em disco |

## Como usar a persistência

Criar cada broker com seu próprio diretório, mantendo o mesmo ID nos reinícios:

```go
broker, err := server.NewPersistentServer(1, 8001, "./data/broker-1")
if err != nil {
    return err
}
defer broker.Close()

return broker.Run(ctx, server.RPCConfig{
    ListenAddr: "127.0.0.1:9001",
    Peers: []server.PeerConfig{
        {ID: 2, RPCAddr: "127.0.0.1:9002"},
        {ID: 3, RPCAddr: "127.0.0.1:9003"},
    },
})
```

| Broker | TCP | RPC | Dados |
| --- | --- | --- | --- |
| 1 | `127.0.0.1:8001` | `127.0.0.1:9001` | `./data/broker-1` |
| 2 | `127.0.0.1:8002` | `127.0.0.1:9002` | `./data/broker-2` |
| 3 | `127.0.0.1:8003` | `127.0.0.1:9003` | `./data/broker-3` |

Configurar cada broker com os outros dois peers. UDP continua local, com portas escolhidas na execução e divulgadas nas rotas. `NewServer` permanece disponível para testes e execução explicitamente sem persistência.

O catálogo é gravado em `catalog.json`, com arquivo temporário, sincronização e rename. O bloqueio `catalog.lock` impede duas instâncias de usarem o mesmo diretório. O carregamento inválido falha sem substituir silenciosamente o arquivo existente.

O construtor retorna após recuperar o estado local. A sincronização dos peers e a reconciliação das hospedagens ocorrem depois, acompanhadas por `ClusterMetadata()`. Reiniciar o cluster significa preservar seus diretórios; a perda desses dados não é coberta por esta entrega.

## Como o cliente sabe sua posição

`client.MetadataCursors()` informa as posições aplicadas de cada broker. O cliente acompanha os três catálogos locais e deriva suas rotas por preferência determinística. Por exemplo, `(2, geração A, 40)` indica a revisão 40 do journal de rotas daquele broker. A revisão de outro broker ou geração não pode ser comparada diretamente.

| Situação | Comportamento |
| --- | --- |
| Primeira conexão | Receber snapshot e cursor-base |
| Histórico compatível e retido | Receber as alterações posteriores ao cursor até a revisão atual |
| Sem mudanças | Receber lote sem alterações e manter o cursor |
| Histórico expirado, geração diferente ou revisão futura | Recuperar por snapshot |
| Retorno de um broker | Retomar seu próprio cursor ou recuperar somente seu catálogo por snapshot |
| Lote incompleto | Preservar a tabela anterior e retomar após reconexão |
| Lacuna no histórico recebido | Invalidar o cursor e obter snapshot na reconexão |

O servidor inclui alterações e remoções de rotas e de endpoints de brokers. O cliente só substitui sua tabela e avança o cursor depois de receber e validar o lote inteiro. Cada conexão fornece seu próprio catálogo. Uma atualização altera somente aquela base, seguida de recomposição das rotas. Tombstones excluem a identidade lógica; uma remoção de hospedagem afeta somente a origem.

O journal mantém, por padrão, 4096 alterações observadas ou 4 MiB. É possível configurar `broker.RouteSync` antes de iniciar os serviços. Os journals não são persistidos: um reinício gera uma nova sequência, recuperada pelo cliente com snapshot antes de voltar aos deltas.

Cliente e servidor precisam ser atualizados juntos: o contrato anterior de pedido por hash e confirmação `[0]` foi substituído por cursor Protobuf.

## Validação implementada

- Recuperação de identidades, proprietários e tombstones a partir do checkpoint.
- Bloqueio de diretório compartilhado e rejeição de catálogo corrompido ou de outro broker.
- Falha de gravação sem confirmar nem expor a alteração como concluída.
- Interrupção de um processo sem `Close`, seguida de restauração do catálogo confirmado.
- Gravação de fatos recebidos antes de avançar a revisão da réplica RPC.
- Compatibilidade dos bytes do cursor Protobuf, paginação de até 256 bytes e integridade dos lotes.
- Aplicação de deltas equivalente à tabela completa, com remoções, lotes repetidos, lacunas e histórico expirado.
- Queda completa dos três brokers, retorno fora de ordem, propagação de exclusão a uma cópia antiga e novas entregas aos clientes reconectados.

Executar a suíte com `go test ./...` e verificar concorrência com `go test -race ./...`.

## Limites e trabalho posterior

A confirmação é de gravação local; a replicação entre os três membros continua eventual. Uma cópia atrasada pode anunciar estado antigo antes da convergência. Um erro de armazenamento exige reabrir o servidor para recuperar o último checkpoint, inclusive quando o resultado de um rename é incerto.

Tombstones continuam duráveis e retidos. A coleta segura desses registros fica para outra etapa, considerando cópias antigas em disco. Expirar o journal de eventos não permite apagar a memória das exclusões.

As publicações UDP continuam sem persistência, confirmação ou retransmissão. Os clientes precisam permanecer vivos, ou refazer suas próprias inscrições após reiniciar. Execução em outras máquinas, NAT e membros dinâmicos continuam fora desta etapa. Um executável de conveniência pode ser criado posteriormente; a execução atual usa a API Go e os testes de integração.

## Checklist do plano

- [x] Definir armazenamento e confirmação durável.
- [x] Padronizar cursor e geração após reinício.
- [x] Persistir e restaurar catálogo e exclusões.
- [x] Integrar recuperação com RPC, failover e retorno ao original.
- [x] Implementar histórico de rotas e deltas no servidor.
- [x] Atualizar schema, codec e cliente.
- [x] Implementar validação da recuperação com três brokers locais.

## Evolução de 30/11/2026

- [x] Catálogos e cursores independentes por broker, com descoberta e sincronização dos três membros locais.
- [x] Composição determinística no cliente, sem preferência pela última notificação recebida.
- [x] Tombstones explícitos separados das remoções de hospedagem.
- [x] `ADD` informa a revisão que contém a criação; `CreateTopic` aguarda sua aplicação no cliente.
- [x] Teste de criação, inscrição, publicação e aprendizado por outro cliente com o RPC entre brokers interrompido.

Esta evolução substitui a origem única de metadata. Os motivos e o contrato de erro após criação estão em `DECISOES.md`.
