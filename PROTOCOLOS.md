# Definições de protocolos

As operações usam numeração compartilhada entre mensagens de controle e de dados. A implantação do projeto contém três brokers locais com peers fixos; [DECISOES.md](DECISOES.md#visão-da-arquitetura) descreve os componentes e os fluxos.

Headers próprios e prefixos de tamanho usam Big Endian. Campos Protobuf e Gob seguem a codificação de seus respectivos formatos.

## Controle

### Operações

- SUB (0): inscrever-se em tópico
- UNSUB (1): desinscrever-se de tópico
- ADD (2): criar tópico
- DEL (3): deletar tópico
- UPD_META (4): enviar alterações do catálogo local; o cliente confirma a posição aplicada por cursor
- GET_META (5): consultar o catálogo da origem por cursor, para sincronização ou recuperação
- PING (6): verificar se o broker responde na conexão de controle
- IDENTIFY (9): reconhecer/cadastrar um cliente pelo nome e retornar seu ID
- REGISTER_UDP (10): registrar a porta UDP de entrega pela sessão TCP identificada

### Reconhecimento do cliente (IDENTIFY)

- O cliente envia uma mensagem de controle com operação `IDENTIFY (9)`, tópico `0` e payload contendo apenas seu nome em UTF-8, de 1 a 255 bytes. O servidor conhece e armazena esse nome após o reconhecimento; o cliente não precisa enviá-lo nas publicações UDP.
- O nome deve ser único entre os clientes cadastrados nesse servidor. Nome vazio, acima do limite ou já cadastrado resulta em falha.
- O servidor cadastra o cliente e atribui um ID `uint64` diferente de zero, usando sua sequência de clientes.
- A resposta também usa operação `IDENTIFY` e tópico `0`, mantendo o prefixo de tamanho das mensagens de controle.
- Payload de sucesso: `[status: 1 byte = 0][ID do cliente: 8 bytes, Big Endian]`.
- Payload de falha: `[status: 1 byte = 1][descrição do erro: UTF-8]`, sem ID.
- O ID identifica o cadastro enquanto o cliente permanecer conectado e pode ser reutilizado após sua remoção. Seu escopo é o servidor que o atribuiu.

### Decisões

- As mensagens (headers + payload) são prefixadas por 4 bytes. O prefixo informa o tamanho do corpo (headers + payload), sem contar os próprios 4 bytes.
- O payload de cada mensagem TCP tem no máximo 256 bytes. Os 4 bytes de prefixo e os 3 bytes de headers ficam fora desse limite, permitindo até 263 bytes no total. O tamanho declarado no prefixo deve ficar entre 3 e 259 bytes.
- Mensagens acima do limite devem ser rejeitadas, sem truncar o payload.
- Os headers das mensagens são os seguintes (em ordem):
  - Operação - 1 byte
  - Tópico - 2 bytes (deve ser 0 em caso de a operação não precisar)
- Catálogos dos clientes usam Protobuf paginado para manter o limite de payload por mensagem. Cada origem anuncia hospedagens locais, exclusões conhecidas e endpoints de descoberta.
- As seguintes operações retornam status inicial 0 para sucesso e 1 para falha:
  - SUB
  - UNSUB
  - ADD
  - DEL
  - PING
- `UPD_META` usa lotes Protobuf e confirmação por cursor, conforme a seção de metadata; não usa status `[0]`/`[1]`.
- `SUB` e `UNSUB` identificam o cliente pela sessão estabelecida em `IDENTIFY`. A requisição leva o ID local do tópico no header e o `LogicalID` no payload.
- `GET_META` e `UPD_META` usam `RouteBatch` e `RoutePage`: cursor, snapshot/delta, hospedagens locais com identidade e endereços, remoções, tombstones e endpoints de descoberta. A composição da visão do cluster é feita pelo cliente, conforme [Metadata dos clientes e roteamento](#metadata-dos-clientes-e-roteamento).
- O limite de 256 bytes de payload TCP vale tanto para requisições quanto para respostas.
- O receptor lê o comprimento declarado com `io.ReadFull` e valida os limites e a correspondência do frame; não assume que uma leitura TCP entrega uma mensagem completa.

## Dados

### Operações

- SEND (7): publicação de mensagem do publisher
- FORWARDING (8): encaminhamento de mensagem para consumers

### Decisões

- O payload UDP pode ter até 2048 bytes em `SEND` e `FORWARDING`. O buffer de recepção comporta até 2571 bytes, incluindo o maior cabeçalho possível.
- Os headers comuns a `SEND` e `FORWARDING` são os seguintes (em ordem):
  - Operação - 1 byte
  - Tópico - 2 bytes
  - ID do cliente remetente - 8 bytes (`uint64`, Big Endian)
- Campos adicionais de `FORWARDING`, na ordem:
  - Tamanho do nome do usuário - 1 byte, de 0 a 255, contando bytes UTF-8
  - Tamanho do ID lógico do tópico - 1 byte, de 1 a 255, contando bytes UTF-8
  - Nome do usuário - quantidade de bytes indicada pelo campo anterior
  - ID lógico do tópico (`LogicalID`) - quantidade de bytes indicada pelo tamanho do ID lógico
- Nomes cadastrados têm no máximo 255 bytes, conforme a capacidade do campo de tamanho em `FORWARDING`, e cabem no payload de `IDENTIFY`.
- Layout de `SEND` — `[operação: 1][tópico: 2][ID do cliente: 8][tamanho do ID lógico: 1][ID lógico: L][payload: restante]`. A mensagem completa pode ter até `12 + L + 2048` bytes.
- Layout de `FORWARDING` — `[operação: 1][tópico: 2][ID do cliente: 8][tamanho do nome: 1][tamanho do ID lógico: 1][nome: N][ID lógico: L][payload: restante]`. A mensagem completa pode ter até `13 + N + L + 2048` bytes.
- O limite de 2048 bytes do payload é independente dos tamanhos do nome e do ID lógico. O codec exige um ID lógico UTF-8 completo de 1 a 255 bytes nos dois formatos.
- Em `SEND`, o cliente deve preencher seu ID obtido por `IDENTIFY`. O servidor identifica o remetente exclusivamente por esse ID; IDs zero, desconhecidos ou removidos são descartados.
- O cliente consulta os metadados para localizar o broker responsável pelo tópico e envia `SEND` com o ID local e o `LogicalID` da rota. O broker confere os dois IDs antes de enfileirar a publicação e descarta os datagramas com rota divergente. A entrega usa UDP sem confirmação.
- O endereço UDP de origem não é usado para identificar o remetente. `Client.UdpAddr` continua sendo o destino usado para enviar mensagens aos inscritos.
- Em `FORWARDING`, o servidor preenche `Name` com o nome cadastrado do remetente e `LogicalID` com a identidade do tópico encaminhado. `Receive()` devolve essa identidade à aplicação. Cliente e broker devem usar o mesmo formato de datagrama.
- O cliente obtém seu ID pela operação de controle `IDENTIFY` e o envia no cabeçalho de cada mensagem UDP.

## RPC entre brokers

### Componentes e identidade

O RPC utiliza `net/rpc` com Gob em um listener TCP próprio. Não usa o prefixo nem o limite de 256 bytes das mensagens de controle dos clientes. O adaptador dos clientes usa Protobuf conforme `message/routes.proto`, paginado em payloads de até 256 bytes.

| Componente | Responsabilidade |
| --- | --- |
| `MetadataStore` | Catálogo autoritativo local, revisão e histórico limitado de eventos |
| `MetadataReplica` | Catálogo de uma origem remota, cursor aplicado e remontagem de deltas |
| `BrokerRPC` | Métodos RPC de ping, transferência de alterações e snapshots |
| Sincronizador por peer | Reconciliação, notificações imediatas, confirmação de eventos e recuperação |

Cada nova instância de `MetadataStore` recebe uma geração aleatória. Cada alteração incrementa uma revisão `uint64`. O cursor é `MetadataCursor{Origin, Generation, Revision}` e identifica a última revisão completamente aplicada da origem. RPC e rotas compartilham esse tipo, mas cada journal tem sua própria geração e sequência de revisões. A geração permanece a mesma ao reiniciar apenas `ListenRPC` no mesmo objeto `Server`; um novo servidor recebe outra geração.

Metadados incluem ID do broker, endereços RPC/TCP/UDP, tópicos hospedados, diretório de tópicos conhecidos e registros de exclusão lógica. Cada tópico inclui ID local, nome, `LogicalID`, `HomeBrokerID` e `OwnerName`. Os IDs locais continuam separados por broker; a identidade lógica permanece estável durante transferências. Sockets, inscrições e publicações não são replicados: o cliente restabelece as sessões e inscrições necessárias.

Os peers precisam estar configurados reciprocamente por ID e endereço RPC. Requisições de IDs não configurados são rejeitadas; o sincronizador verifica se o ID e a geração das respostas correspondem à origem esperada.

### Métodos do serviço `Broker`

Todos os métodos seguem a assinatura padrão de `net/rpc`: argumento exportado, resposta por ponteiro e retorno `error`.

| Método | Entrada | Resposta |
| --- | --- | --- |
| `Ping` | `PeerRequest`: ID do chamador | `BrokerIdentity`: ID, cursor local e cursor já recebido daquele chamador |
| `GetChanges` | `ChangesRequest`: ID, cursor, revisão final do lote e posição de fragmento | `MetadataChunk`: geração, revisões anterior/final, posição, dados, término, existência de mais eventos e necessidade de snapshot |
| `ApplyChanges` | `ApplyChangesRequest`: ID e fragmento/lote | `MetadataAck`: cursor confirmado, posição de remontagem ou necessidade de recuperação |
| `BeginSnapshot` | `PeerRequest`: ID do chamador | `SnapshotInfo`: identificador de transferência, cursor-base e tamanho codificado |
| `ReadSnapshot` | `SnapshotRequest`: ID, identificador de transferência e posição | `SnapshotChunk`: dados, posição, término ou expiração |

Os erros de aplicação de `net/rpc` chegam ao chamador como erros de texto. Condições normais de recuperação, como necessidade de snapshot e expiração, são campos das respostas, e não erros de rede.

### Atualizações incrementais

Os eventos são `BrokerUpdated`, `TopicUpdated`, `TopicRemoved`, `TopicReleased`, `TopicKnown` e `TopicDeleted`. `TopicReleased` remove somente a hospedagem; `TopicDeleted` propaga uma exclusão lógica permanente. `TopicKnown` registra uma identidade já aprendida para permitir recuperação após reinício do original. `AddTopic` e `RemoveTopic` atualizam os índices locais e registram o evento sob o mesmo mutex do servidor. Operações rejeitadas não geram eventos. O histórico é inicializado com os dados já presentes quando o componente de metadata é criado, permitindo criar tópicos antes de iniciar RPC.

Após uma alteração, cada sincronizador recebe uma notificação não bloqueante. Cada peer possui uma rotina; a cada rodada, ela verifica a identidade, recupera as alterações remotas e envia as alterações locais ainda não confirmadas. Se o destinatário precisar de snapshot, `ApplyChanges` o sinaliza para que seu sincronizador busque a base no remetente. Não há chamada de rede mantendo o mutex do servidor.

Cada lote contém uma lista Gob de `MetadataEvent`. Os campos `After` e `Through` fixam seu intervalo de revisões. `Offset` identifica a posição no conteúdo codificado durante a fragmentação. O cursor público avança somente após a remontagem e aplicação integral do lote.

`MetadataChunk` e `SnapshotChunk`, codificados em Gob, têm no máximo 16 KiB cada. Os envelopes adicionais de chamada e de identificação RPC não entram nesse orçamento. Um evento maior que o limite atravessa várias chamadas, preservando seus dados.

Eventos já confirmados não são reaplicados; fragmentos repetidos não duplicam os bytes remontados. Uma lacuna exige recuperação a partir do cursor confirmado. Eventos de hospedagem remota não são inseridos como tópicos hospedados localmente. O diretório conhecido e os tombstones são incorporados uma única vez por identidade lógica e geram eventos próprios, permitindo que outro sobrevivente ensine esses dados ao broker original após reinício. A deduplicação desses fatos evita ciclos de geração contínua de eventos.

### Escolha entre deltas e snapshot

O histórico mantém, por padrão, até 4096 eventos ou 4 MiB de registros codificados. O catálogo atual é preservado mesmo quando eventos antigos são descartados. A estimativa do tamanho do estado é atualizada por registro, sem gerar um snapshot completo a cada mudança.

`GetChanges` solicita snapshot quando não há cursor compatível, a revisão necessária já foi descartada ou os bytes estimados de eventos pendentes são iguais ou maiores que os do estado atual. A fragmentação já iniciada mantém seu intervalo fixo; se os eventos correspondentes expirarem, também exige recuperação.

### Snapshot e recuperação

1. `BeginSnapshot` copia um catálogo consistente e o cursor da revisão `R`, liberando o mutex antes de codificá-lo.
2. `ReadSnapshot` entrega páginas de até 16 KiB. O receptor acumula essas páginas em uma área temporária.
3. Após validar tamanho, origem e geração, o receptor instala a base inteira de forma atômica. Isso remove tópicos antigos ausentes no snapshot.
4. O receptor consulta os deltas posteriores a `R`. Alterações ocorridas durante a transferência não são perdidas enquanto esse intervalo estiver no histórico.
5. Se o histórico necessário expirar, a sessão é invalidada e começa uma transferência atualizada. São feitas até três novas tentativas imediatas por rodada; depois a próxima notificação ou reconciliação periódica tenta novamente.

Existe no máximo uma sessão por peer. Ela expira após 60 segundos sem leitura e é removida por limpeza periódica. A última página permanece disponível até expirar, permitindo repetir uma leitura cuja resposta tenha sido perdida.

Gerações substituídas são lembradas pelo receptor para rejeitar respostas atrasadas. Um snapshot antigo da mesma geração também não substitui um catálogo que já tenha uma revisão maior. A substituição afeta somente a origem correspondente.

### Disponibilidade e configuração

Padrões: reconciliação a cada 5 segundos, timeout por chamada de 2 segundos, histórico de 4096 eventos/4 MiB e expiração de snapshot de 60 segundos. Esses limites podem ser configurados em `RPCConfig`. O limite de bloco é `MetadataBatchBytes` (16 KiB).

Falhas preservam o último catálogo e o cursor, marcando o peer indisponível e não sincronizado. Rodadas bem-sucedidas restauram sua disponibilidade. O cancelamento de `ListenRPC` fecha o listener e as conexões aceitas, cancela as chamadas de saída e aguarda as rotinas terminarem.

`RPCAddress()` consulta o endereço anunciado em execução e retorna vazio após encerramento. `ClusterMetadata()` retorna cópias do estado local e dos peers, ordenadas por ID, com disponibilidade, sincronização e instante do último sucesso. `Available` refere-se à observação local do serviço RPC; não constitui consenso de disponibilidade do cluster.

### Metadata dos clientes e roteamento

O schema `message/routes.proto` define `TopicRoute`, `BrokerEndpoint`, `RouteTable`, `MetadataCursor`, `RouteBatch`, `TopicCreated` e `RoutePage`. O codec em Go não depende de runtime externo. Os números Protobuf seguem sua própria codificação; Big Endian aplica-se aos headers próprios e ao prefixo TCP.

| Tipo | Conteúdo |
| --- | --- |
| `MetadataCursor` | `origin` (broker), `generation` (journal) e `revision` (última posição aplicada) |
| `RouteTable` | Hash do catálogo local, hospedagens dessa origem, endpoints de descoberta e tombstones em `deleted` |
| `RouteBatch` | Cursor final, `after` (base), `snapshot`, tabela completa ou alterações, IDs lógicos de rotas removidas e IDs de brokers removidos |
| `RoutePage` | Identificador do lote em `version`, offset em bytes, fragmento e `done` |

`GET_META` recebe um cursor Protobuf ou payload vazio para obter uma base completa. Um cursor válido da mesma origem/geração recebe as alterações retidas em `(after, cursor.revision]`, reunidas até a revisão atual. Um cliente atualizado recebe um lote sem alterações com a mesma revisão. Sem base compatível, com revisão futura ou histórico expirado, recebe `snapshot=true`, `after=0` e a tabela completa. O campo `RoutePage.unchanged` fica reservado por compatibilidade de schema e não é emitido pelo fluxo atual.

Cada broker mantém um journal do seu catálogo local (`LocalCatalog`), independente do journal de fatos RPC. Ele anuncia apenas suas hospedagens e os tombstones duráveis conhecidos; endpoints de peers são dicas de descoberta. A primeira visão tem revisão 1; mudanças observadas incrementam a revisão uma vez, independentemente da quantidade de clientes. A retenção padrão é de 4096 alterações ou 4 MiB, configurável em `Server.RouteSync` antes de iniciar os serviços. Um reinício cria nova geração. Revisões não são comparáveis entre origens, gerações ou tipos de journal.

Uma resposta contém uma ou mais mensagens com `RoutePage` de até 256 bytes de payload, incluindo o envelope. `RoutePage.version` é o hash SHA-256 truncado em 16 bytes e representado em hexadecimal dos bytes do lote completo; `RouteTable.version` continua sendo o hash de conteúdo da tabela final, truncado em 8 bytes e representado em hexadecimal. O offset mede bytes e não substitui a revisão. O lote é fixado antes da transferência; alterações posteriores são recuperadas no próximo delta ou snapshot se o histórico expirar.

Depois do primeiro `GET_META`, a sessão verifica mudanças a cada 100 ms e envia `UPD_META` pelo mesmo formato. O cliente confirma com `UPD_META` cujo payload é o cursor aplicado, sem nova resposta do servidor. O envio acompanha a sequência TCP; uma consulta com o cursor efetivamente aplicado repara o atraso. Consultas e pushes são serializados por sessão para preservar a ordem dos lotes. A biblioteca cliente não faz consultas periódicas de catálogo em conexões saudáveis: usa os pushes para atualizar seu estado e `PING` para testar disponibilidade. `GET_META` continua servindo à inicialização, retomada, recuperação explícita e prontidão de criações. Publicações com rota conhecida usam o cache.

O cliente acompanha todas as origens alcançáveis, cada uma com sua tabela e seu cursor. Descobertas a partir de um seed levam à abertura das outras sessões. Cada lote é validado antes de atualizar somente o catálogo da sua origem. Conexões substituídas são ignoradas; uma lacuna invalida somente o cursor afetado e a reconexão recupera sua base por snapshot. Uma transferência interrompida preserva o último catálogo aplicado. A montagem de um lote permanece limitada a 64 MiB.

A tabela de rotas é composta no cliente por `LogicalID`: exclusões conhecidas prevalecem; só são consideradas hospedagens de origens sincronizadas na conexão atual; o original tem preferência; entre as demais hospedagens utilizáveis, aplica-se rendezvous hashing. O cliente usa a disponibilidade das conexões TCP, que pode diferir da visão RPC dos brokers. Anúncios tardios não vencem pela ordem de chegada.

`RemovedRoutes` remove apenas hospedagens daquele catálogo. `RouteTable.deleted` carrega exclusões lógicas explícitas; em deltas contém as novas exclusões, e em snapshots todas as exclusões conhecidas da origem. O cliente retém a união dos tombstones conhecidos, inclusive quando outra origem reinicia. Hashes são verificados por catálogo individual, não na tabela derivada.

O sucesso de `ADD` é `[0][TopicCreated Protobuf]`, com `topic_id`, `logical_id` e `cursor` do journal local que contém a criação. O cliente pede deltas diretamente ao criador e só conclui `CreateTopic` quando aplicou esse cursor ou uma revisão posterior da mesma geração e conhece a rota. A resposta `ADD` não avança por si só o cursor aplicado. Se a espera expirar, o método retorna o ID criado e um erro de prontidão; não há repetição automática de `ADD`.

Clientes e brokers devem usar o mesmo contrato de catálogos por origem, cursores e confirmação `TopicCreated` de `ADD`.

### Funcionamento do cursor de metadata

O cursor é a posição até a qual um histórico foi aplicado integralmente. Seu formato em Go é:

```go
message.MetadataCursor{
    Origin:     2,
    Generation: "geracao-A",
    Revision:   40,
}
```

Esse exemplo significa: o cliente possui o catálogo local do broker 2 correspondente à revisão 40 do histórico `geracao-A`. Os textos de geração usados aqui são ilustrativos; a implementação gera um identificador aleatório para cada novo histórico.

| Campo | O que identifica | Quando muda |
| --- | --- | --- |
| `Origin` | ID estável do broker que produz o histórico | É fixo para cada catálogo; cada conexão acompanha sua origem |
| `Generation` | Instância do histórico daquela origem | Quando um novo servidor reconstrói seu histórico, inclusive após carregar o catálogo do disco |
| `Revision` | Posição crescente dentro da mesma origem e geração | Quando o produtor registra uma mudança; no cliente, só avança após aplicar o lote completo |

No histórico de rotas, o servidor inicia na revisão 1 e avança quando observa uma mudança no catálogo local. Uma revisão pode reunir várias alterações de tópicos e brokers; ela não conta mensagens publicadas, clientes conectados, páginas ou chamadas `GET_META`. Consultar a mesma tabela não cria outra revisão. A rotina registra a visão observada nas consultas e verificações periódicas; estados intermediários entre duas observações podem ser consolidados.

#### Exemplo: snapshot inicial e avanço por deltas

1. O cliente ainda não possui uma base e envia `GET_META` com payload vazio.
2. O broker 2 envia um snapshot com `after=0` e cursor `(2, A, 40)`. O snapshot contém a tabela daquela revisão.
3. O cliente monta todas as páginas, valida o lote e instala a tabela. Só então seu cursor passa a `(2, A, 40)`.
4. O catálogo do broker avança até `(2, A, 43)`. O cliente consulta usando o cursor 40, ou recebe uma notificação incremental na sessão.
5. O lote informa `after=40`, cursor final `(2, A, 43)` e as alterações necessárias para transformar a tabela da revisão 40 na da revisão 43.
6. O cliente aplica o lote completo e passa para `(2, A, 43)`. Em um push, confirma com `UPD_META` contendo esse cursor.

O intervalo `(40, 43]` exclui a base 40 e inclui as mudanças até 43. O servidor pode consolidar vários registros retidos em um lote; o cliente pode avançar diretamente de 40 para 43 sem instalar separadamente as revisões 41 e 42.

Se nada mudou desde 43, `GET_META` retorna um lote sem alterações, com `after=43` e cursor final `(2, A, 43)`. O cliente mantém sua tabela e posição. O servidor não envia pushes periódicos sem mudanças.

#### Como decidir entre delta e snapshot

| Cursor recebido pelo broker 2, cujo histórico atual é `(2, A, 43)` | Resultado |
| --- | --- |
| Ausente | Snapshot da revisão atual |
| `(2, A, 40)`, com os registros necessários retidos | Delta de 40 até 43 |
| `(2, A, 43)` | Lote sem alterações |
| `(2, A, 40)`, mas o histórico necessário expirou | Snapshot da revisão atual |
| `(2, A, 99)` | Snapshot, pois a revisão informada está à frente do produtor |
| `(2, B, 40)` | Snapshot, pois a geração é outra |
| `(1, A, 40)` | Snapshot, pois a origem é outra |

Um cursor válido exige origem diferente de zero, geração preenchida e revisão maior que zero. O payload vazio representa ausência de base. Um payload preenchido com cursor malformado encerra a sessão; ele não é tratado como uma revisão antiga válida.

#### Reconexão, troca de broker e reinício

**Reconexão à mesma origem:** o cliente conserva em memória a última tabela aplicada e seu cursor. Se o broker ainda possui a mesma geração e os registros necessários, a consulta retoma por deltas. Uma transferência interrompida não avança a posição aplicada.

**Múltiplas origens e falha:** os brokers 1, 2 e 3 têm catálogos e cursores independentes no mesmo cliente. A queda do broker 2 não altera os cursores dos outros dois: apenas suas hospedagens deixam de ser selecionadas. O broker substituto anuncia a nova hospedagem em seu próprio fluxo. Quando o broker 2 retorna, o cliente recupera somente sua base. `(1, A, 43)` e `(2, A, 43)` não indicam a mesma tabela nem ordenam qual anúncio é mais recente.

**Reinício do broker:** o ID de origem é preservado, mas o catálogo recuperado gera um novo histórico. Por exemplo, `(2, A, 43)` passa a ter como sucessor uma base `(2, B, 1)`, obtida por snapshot. A revisão 1 da geração B pertence a outra sequência. Os journals não são persistidos; conservar apenas o contador 43 não permitiria reproduzir os deltas antigos.

**Reinício do cliente:** tabela e cursor não são persistidos pela biblioteca. Um novo `Client` começa sem base e recebe snapshot.

#### Revisão, offset e hash têm funções diferentes

Suponha que o lote de 40 até 43 precise de várias páginas. `RoutePage.offset` informa a posição em bytes de cada fragmento desse lote. Receber uma página intermediária não significa ter aplicado uma nova revisão. O cursor permanece em 40 até a montagem e aplicação completas.

`RoutePage.version` identifica os bytes do lote para evitar misturar páginas de transferências diferentes. `RouteTable.version` verifica o conteúdo da tabela final. Nenhum desses hashes permite localizar uma posição no histórico; essa função pertence ao cursor.

Um lote repetido com revisão final já aplicada na mesma origem e geração é ignorado. Se o cliente já está em 42 e recebe um delta de 40 até 43 do mesmo histórico, aplica as alterações sobre a tabela atual e confere o hash da tabela na revisão 43. O delta reúne os valores finais e as remoções por chave, portanto repetir alterações já aplicadas preserva o resultado.

Se o cliente está em 40 e recebe um delta novo com `after=42`, falta a base esperada. Ele preserva a última tabela, invalida o cursor e reconecta para pedir um snapshot. Um snapshot válido instala uma nova base completa sem precisar dos deltas ausentes.

#### Relação com o cursor RPC

RPC e clientes compartilham `MetadataCursor` e a regra de avançar somente após aplicação integral, mas cada tipo de journal possui sua própria geração e sequência. O RPC acompanha os fatos de uma origem; o histórico dos clientes acompanha as hospedagens e exclusões anunciadas por uma única origem. Um cursor RPC não deve ser usado em `GET_META` como se apontasse para o journal de rotas.

O cursor ordena metadata dentro de um histórico. Ele não confirma entrega de publicações UDP nem representa consenso ou uma revisão global do cluster. `Client.MetadataCursors()` retorna as posições por broker; cada cursor é mantido junto de seu catálogo. `MetadataCursor()` permanece como compatibilidade de código e retorna o menor ID conhecido, sem representar o conjunto.

### Demais operações de controle implementadas

Todas as operações exigem uma sessão identificada, exceto `IDENTIFY`. Erros de operações usuais retornam `[status=1][mensagem de erro]`, respeitando 256 bytes de payload.

| Operação | Requisição | Resposta de sucesso |
| --- | --- | --- |
| `IDENTIFY` | Tópico 0; nome UTF-8 no payload | `[0][ClientID uint64 Big Endian]` |
| `REGISTER_UDP` | Tópico 0; porta UDP em 2 bytes Big Endian | `[0]` |
| `ADD` | Tópico 0; nome do tópico no payload | `[0][TopicCreated Protobuf]`, incluindo o cursor exigido |
| `DEL` | ID local no header; `LogicalID` UTF-8 no payload | `[0]` |
| `SUB` / `UNSUB` | ID local no header; `LogicalID` UTF-8 no payload | `[0]` |
| `PING` | Payload vazio | `[0]` |

`REGISTER_UDP` combina a porta enviada com o IP observado na conexão TCP. Ele não determina a identidade de `SEND`, que continua sendo o ID do header. Redes com tradução de porta UDP não fazem parte do escopo atual.

`SUB` e `UNSUB` conferem o `LogicalID` do tópico sob o mesmo bloqueio usado para alterar a inscrição. O broker rejeita uma rota desatualizada quando os IDs correspondem a tópicos diferentes. Para uma rota válida, as operações TCP são idempotentes e podem ser repetidas após reconexão. Os métodos Go de inscrição por nome continuam retornando erro para inscrições duplicadas ou remoções inexistentes. Desconectar um cliente retira suas inscrições e encerra seu worker, preservando os tópicos para reconexão.

`DEL` exige o `LogicalID` e verifica se ele corresponde ao tópico que ocupa o ID local. A conferência da identidade, a verificação do proprietário e a exclusão ocorrem sob o mesmo bloqueio do broker. Se a rota estiver desatualizada ou o payload estiver vazio, o broker devolve um erro.

### Failover e retorno automático

1. Os brokers conservam as identidades lógicas que aprenderam e os registros de exclusão. A queda de um broker não apaga esse diretório.
2. Um peer sem sucesso recente é considerado indisponível após `FailoverAfter`, cujo padrão é `3 * SyncInterval`. O reconciliador roda a cada `FailoverInterval`, padrão `min(SyncInterval, 1 s)`.
3. Para cada tópico não excluído, o destino é seu `HomeBrokerID` quando disponível. Caso contrário, vence a maior pontuação SHA-256 de `LogicalID/ID-do-broker` entre os disponíveis; menor ID desempata pontuações iguais.
4. O vencedor cria a hospedagem local, aloca um ID livre e preserva nome, identidade lógica, broker original e proprietário. A associação aparece no metadata hospedado e na tabela de rotas.
5. O cliente aprende a nova rota, abre a sessão do destino, executa `IDENTIFY` e `REGISTER_UDP` e refaz as inscrições desejadas. Usa um ID de cliente diferente por sessão/broker.
6. Quando o original retorna, passa a ser novamente o destino preferido. Ele reconstrói os tópicos a partir do diretório dos sobreviventes. O substituto libera sua hospedagem após observar a hospedagem no destino preferido; liberar não gera exclusão lógica.
7. Os clientes acompanham a rota de volta e restabelecem as inscrições. Publicações continuam indo diretamente ao dono anunciado, sem relay entre brokers.

A escolha usa a visão local de disponibilidade e **não exige quórum**. A prioridade é disponibilidade, conforme decisão do usuário: partições com visões diferentes podem produzir donos simultâneos. Após a conectividade retornar, a preferência determinística reconcilia a rota. Isso não resolve conflitos de mensagens ou garante entrega sem perdas.

Se duas identidades de origem possuírem o mesmo nome, elas permanecem distintas. A hospedagem recuperada usa `nome@LogicalID` como alias no índice local caso necessário. O nome apresentado no metadata não muda. Clientes devem usar `LogicalID` para evitar ambiguidade.

Tombstones se propagam para que uma cópia antiga não ressuscite um tópico excluído após a convergência. Com `NewPersistentServer`, eles e o diretório conhecido são duráveis e permanecem retidos. O checkpoint versionado inclui as hospedagens locais e é restaurado antes do atendimento; endereços e disponibilidade são recalculados. Arquivos temporários não substituem o último checkpoint válido. Cópias atrasadas são reconciliadas por RPC. Com `NewServer`, o estado permanece somente em memória.

### Persistência e retenção de exclusões

O checkpoint `catalog.json` conserva hospedagens, diretório conhecido e tombstones; os journals limitados ficam em memória e recebem novas gerações no reinício. O descarte de eventos do journal não descarta fatos do catálogo.

Tombstones e tópicos conhecidos não expiram e não têm coleta automática. Isso preserva a memória das exclusões contra cópias antigas e contra a recuperação de tópicos ainda presentes no diretório conhecido. Memória, disco e custo de snapshot/gravação podem crescer com a criação/exclusão de tópicos; esse custo é aceito para o projeto local. A [decisão de retenção](DECISOES.md#retenção-de-tombstones-e-do-diretório-conhecido) não estabelece compactação como requisito pendente.

O cursor `(Origin, Generation, Revision)` permite sincronizar um histórico, mas não autoriza limpar exclusões. Não existe versão global persistente de compactação nem bloqueio de admissão que obrigue um broker atrasado a sincronizar antes de anunciar seu estado. Carregar o disco indica recuperação local; a exclusão prevalece após a convergência com os peers.

### API de execução e cliente

`Server.Run(ctx, RPCConfig)` inicia TCP de clientes, UDP e RPC; uma falha de serviço ou cancelamento encerra o conjunto. Também é possível executar `ListenTCP`, `ListenUDP` e `ListenRPC` separadamente. `Server.Close` fecha os listeners e solicita o encerramento RPC; os loops aguardam as rotinas que iniciaram antes de retornar.

`client.New(name, seedsTCP)` cria o cliente. `Connect(ctx)` inicia reconhecimento, consulta de rotas e monitor de recuperação. `Subscribe` guarda a identidade lógica desejada; a manutenção automática restaura inscrições após mudanças de rota ou reconexão, e `Recover` força sincronização e restauração; `SubscriptionReady` permite consultar se a inscrição atual já foi restabelecida. `Publish` envia diretamente ao endereço UDP da rota, usando o ID da sessão daquele broker. `Receive` lê `FORWARDING`, e `Close` encerra sessões e socket UDP.

As rotas novas são aplicadas antes de refazer as inscrições, portanto conhecer a rota não implica que a inscrição já esteja pronta; use `SubscriptionReady` quando essa distinção importar. Falhas e ausência de rota podem resultar em erro de publicação. Não há fila durável nem retransmissão automática de datagramas enviados durante a falha.

O failover recupera a disponibilidade de tópicos e reconecta clientes vivos. `NewPersistentServer(id, tcpPort, dataDir)` permite recuperar o catálogo após reinício completo dos três brokers locais com diretórios preservados. Gravações locais e fatos aprendidos de peers são persistidos antes de confirmar suas revisões aplicadas; sessões e publicações continuam fora do checkpoint. A carga local não implica convergência com os peers. Descoberta dinâmica, outras topologias e consenso forte ficam fora do escopo atual. Veja os motivos em [DECISOES.md](DECISOES.md).
