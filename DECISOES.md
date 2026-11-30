# Decisões

Este documento registra as decisões de arquitetura, seus motivos e os limites aceitos. Uma decisão não implica que a funcionalidade já esteja concluída: o estado da implementação e as pendências são indicados abaixo.

## Escopo da próxima entrega — 23/11/2026

- **Decisão do usuário:** manter o projeto fixado em três brokers locais, com IDs estáveis e peers configurados estaticamente.
- **Prioridades escolhidas:** persistir metadata para recuperar o catálogo após queda completa do cluster e enviar deltas aos clientes, com cursor padronizado que indique sua posição no histórico.
- Execução em máquinas diferentes, outras topologias, NAT e descoberta dinâmica ficam fora desta etapa.
- A recuperação implementada com `NewPersistentServer` pressupõe diretórios de dados preservados. Publicações UDP continuam sem persistência, confirmação ou retransmissão.
- Persistência e deltas para clientes estão implementados nesta entrega. O estado do plano e a validação estão em [PROXIMOS_PASSOS_SERVIDOR.md](PROXIMOS_PASSOS_SERVIDOR.md).

## Motivos e contratos da entrega de recuperação

### Três brokers locais e configuração estática

O escopo foi definido pelo usuário para concentrar o trabalho na recuperação do cluster e na sincronização dos clientes. Três processos locais permitem exercitar queda de um broker, dois sobreviventes, retorno do original e queda completa. Isso permite validar esses comportamentos sem acrescentar configuração de redes externas, NAT ou protocolo de entrada e saída de membros.

Os IDs permanecem estáveis para reconhecer o broker original de cada tópico após reinícios. A execução local compartilha máquina e armazenamento físico: os testes demonstram recuperação de processos com dados preservados, sem prometer tolerância à perda da máquina ou dos discos. A quantidade de três brokers é a configuração do projeto; a API continua permitindo instâncias isoladas nos testes.

### Persistir o catálogo antes de ampliar as garantias de entrega

A recuperação anterior dependia de um sobrevivente conservar o diretório em memória. A persistência elimina essa dependência para o reinício dos três processos. Guardamos `LogicalID`, nome, proprietário, broker original, hospedagens locais e tombstones, porque são os fatos necessários para reconstruir os tópicos e preservar suas exclusões.

Sockets e inscrições pertencem à execução anterior; gravá-los não recriaria conexões válidas. Os clientes vivos restabelecem suas sessões e inscrições. Endereços e disponibilidade são calculados na nova execução para evitar anunciar como atual uma rota antiga salva em disco. As publicações continuam UDP sem persistência: recuperar o catálogo é um objetivo separado de recuperar mensagens já enviadas.

### Checkpoint JSON por broker e confirmação após gravação

**Escolha da implementação:** um checkpoint versionado `catalog.json` por diretório, usando a biblioteca padrão. Para três brokers locais, essa solução permite inspecionar o estado e recuperar uma base completa sem implementar replay de journal em disco ou introduzir um banco. O custo aceito é regravar o catálogo a cada mudança durável; se o volume crescer, um journal ou banco poderá substituir esse mecanismo.

A gravação escreve um arquivo temporário no mesmo diretório, sincroniza o arquivo, faz rename e sincroniza o diretório. Isso evita instalar um checkpoint parcialmente escrito como catálogo válido. Diretórios têm bloqueio exclusivo de processo para impedir duas instâncias de sobrescrever a mesma base. Versão, identidade e relações básicas dos registros são verificadas no carregamento; estado inválido causa erro e permanece disponível para inspeção.

Criações, exclusões e mudanças de hospedagem são gravadas antes de alterar o estado visível e confirmar sucesso. Fatos recebidos por RPC também são gravados antes de avançar o cursor aplicado. Motivo: um peer não deve anunciar como recebido um fato que perderia no reinício. O offset confirmado de um fragmento representa apenas progresso de transferência; a revisão só avança após o lote completo e sua gravação.

Uma confirmação local não implica gravação nos outros dois brokers: a replicação continua eventual. Após falha de gravação, novas mutações duráveis são bloqueadas até reabrir o catálogo, pois um erro depois do rename pode deixar o resultado da operação incerto. Uma resposta de erro não prova que a operação esteja ausente no disco; a recuperação determina o último checkpoint instalado.

### Cursor com origem, geração e revisão

**Decisão de escopo:** o cliente precisa saber onde está no histórico, em vez de comparar apenas o hash de uma tabela. **Escolha da implementação:** RPC e clientes compartilham o tipo `MetadataCursor`, com `Origin`, `Generation` e `Revision`.

A origem impede comparar sequências de brokers diferentes. A geração impede reutilizar a mesma revisão numérica depois que o histórico foi reconstruído. A revisão identifica uma posição aplicada integralmente em um catálogo; o offset da página só identifica bytes dentro de uma transferência. O hash continua verificando conteúdo, mas não permite pedir as alterações posteriores a uma posição.

Os dois transportes mantêm históricos distintos. O RPC registra fatos de uma origem; o journal dos clientes registra mudanças observadas no catálogo local, incluindo suas hospedagens, exclusões conhecidas e endpoints de descoberta. Compartilhar a semântica do cursor evita regras diferentes de retomada, sem tratar o journal de um broker como um histórico global do cluster. Protobuf permanece no controle dos clientes e Gob permanece no RPC.

O funcionamento de cada campo, exemplos de avanço e as regras de reconexão estão em [Funcionamento do cursor de metadata](PROTOCOLOS.md#funcionamento-do-cursor-de-metadata).

### Nova geração após reinício e snapshot de recuperação

O checkpoint conserva o catálogo, enquanto os journals permanecem limitados em memória. Cada nova instância inicia novas gerações para RPC e rotas. Motivo: manter o contador antigo sem manter seus eventos permitiria ao cliente solicitar alterações que já não existem. Esta versão prefere um snapshot após reinício ao custo de persistir e recuperar os journals.

Durante a operação, o cliente recebe deltas posteriores ao cursor informado; o servidor reúne as alterações retidas até a revisão atual numa consulta. Sem mudanças, devolve um lote vazio no mesmo cursor. Origem diferente, geração diferente, revisão futura ou histórico expirado provocam um snapshot com sua revisão-base. Mudanças posteriores são recuperadas por deltas; se a base expirar, o próximo pedido recebe outro snapshot. A transferência já iniciada usa bytes imutáveis.

O journal de rotas retém, por padrão, até 4096 alterações observadas ou 4 MiB codificados, configuráveis em `Server.RouteSync` antes de iniciar os serviços. Limitar retenção evita crescimento ilimitado; o snapshot permite recuperar clientes atrasados sem exigir que todo o histórico seja preservado.

### Catálogos por broker e composição no cliente — 30/11/2026

**Decisão do usuário:** cada cliente acompanha os três brokers locais pelas conexões TCP, recebendo `UPD_META` de cada origem. Esta decisão substitui o modelo anterior de uma única origem ativa que fornecia uma visão combinada.

**Motivo:** criar um tópico no broker 2 não deve depender de o broker 1 aprender a criação por RPC para que o cliente possa usá-lo. O cliente já possui uma conexão direta com o criador; essa conexão passa a fornecer o catálogo autoritativo de hospedagens daquela origem.

Cada broker publica somente suas hospedagens locais e os tombstones duráveis conhecidos. Endpoints dos outros membros servem para descoberta, sem anunciar hospedagens remotas como fatos locais. O cliente descobre os peers a partir de qualquer seed acessível, abre sessões com os demais e sincroniza todas as origens alcançáveis. Consultas independentes são executadas concorrentemente; a ausência de um membro não exige a presença dos três para conectar.

O cliente mantém uma tabela e um cursor por origem. `MetadataCursors()` retorna as posições aplicadas por ID de broker. Uma nova geração substitui somente a base daquele broker; uma lacuna invalida somente seu cursor. Notificações de conexões substituídas são ignoradas. Uma tabela antiga continua armazenada, mas suas hospedagens deixam de ser candidatas quando a conexão falha ou a base ainda não foi validada na conexão atual.

A tabela pública de rotas é derivada desses catálogos: tombstones conhecidos prevalecem; entram apenas hospedagens anunciadas por origens com catálogo sincronizado na conexão atual; o broker original vence se estiver entre elas; na ausência dele, rendezvous hashing escolhe entre os anúncios utilizáveis. A função de preferência é compartilhada com os brokers. Os candidatos do cliente são hospedagens efetivamente anunciadas; os candidatos do reconciliador são brokers disponíveis para assumir hospedagem. Essa distinção evita enviar para um destino que ainda não anunciou o tópico.

O estado de disponibilidade do cliente vem de suas próprias conexões de controle. A visão RPC dos brokers pode ser diferente durante uma partição; não há consenso nem garantia de dono exclusivo. Para o mesmo conjunto de anúncios e disponibilidade, a escolha independe da ordem de chegada. Uma atualização local nunca substitui os dados de outra origem, e um anúncio atrasado não vence simplesmente por ter chegado depois.

Remover uma rota em um catálogo significa liberar aquela hospedagem. Excluir o tópico produz `RouteTable.deleted`, que é separado de `RemovedRoutes`. O cliente conserva a memória dessas exclusões enquanto o objeto existir, inclusive após snapshots de outras origens, para evitar ressurreição por anúncio atrasado. A persistência dos tombstones continua responsabilidade dos brokers.

Cada lote é montado e validado integralmente antes de substituir o catálogo da origem e recompor as rotas. Os limites de 256 bytes por payload e 64 MiB por montagem permanecem. Hashes verificam o catálogo individual, não a tabela composta. RPC e clientes continuam com journals distintos.

### Publicação pelo cache e manutenção por pushes — 30/11/2026

O caminho anterior de `Publish` chamava `Recover` e aguardava `GET_META` dos brokers antes de cada envio UDP. A rotina periódica também consultava todos os catálogos a cada `RetryInterval`, mesmo sem mudanças. Isso acrescentava tráfego e latência TCP ao caminho dos dados e permitia que um broker sem resposta atrasasse uma publicação destinada a outro broker saudável.

**Escolha da implementação:** publicações com rota conhecida usam o cache e a sessão já existente do destino. Não consultam metadata nem restauram todas as inscrições antes de cada datagrama. Se a rota estiver ausente, uma recuperação explícita tenta obter uma base atualizada; nomes ambíguos retornam erro diretamente. O contexto cancelado continua sendo respeitado. Uma rota pode mudar logo após ser consultada; o broker valida ID local e identidade lógica e o transporte UDP permanece best effort, sem replay automático.

Aplicar um lote que avança o cursor acorda a manutenção. Ela recompõe/restaura inscrições e consulta somente origens sem catálogo válido na conexão atual. O ticker de `RetryInterval` mantém tentativas de descoberta e reconexão, mas não consulta origens saudáveis. A API pública `Recover` conserva o significado de sincronização forçada de todos os membros alcançáveis. Inicialização, recuperação explícita e a barreira de prontidão de `CreateTopic` continuam podendo usar `GET_META`.

Retirar as consultas periódicas também retiraria uma forma de detectar conexões TCP que ficam abertas, mas sem resposta. Por isso, `HealthInterval` verifica as conexões saudáveis com `PING`, por padrão a cada 2 segundos, usando `Timeout` por requisição. Uma falha fecha a sessão, remove suas hospedagens dos candidatos e acorda a recuperação. Isso testa disponibilidade sem remontar ou consultar catálogos. Os testes verificam zero `GET_META` em publicações/manutenção saudáveis, recuperação de inscrições após push e detecção de silêncio por PING.

### Criação confirmada por revisão aplicada

A resposta de sucesso de `ADD` agora contém `TopicCreated` Protobuf: ID local, `LogicalID` e cursor do journal de catálogo que já contém a criação. O servidor persiste a criação antes de responder e amostra seu catálogo para obter essa revisão. O cliente consulta o criador pelo cursor que já possui e conclui `CreateTopic` somente quando aplicou a revisão exigida ou outra posterior da mesma geração e possui a rota correspondente. Consultas adicionais não reenviam `ADD`.

**Motivo:** enviar um push e uma confirmação pelo TCP não garante, por si só, que o código chamador já possa usar a rota ao receber a resposta. A revisão fornece uma barreira explícita entre criação e prontidão local, mesmo que o push chegue antes ou depois da confirmação.

Se a sincronização falhar ou expirar depois da criação confirmada, `CreateTopic` retorna o `LogicalID` junto de um erro indicando que o catálogo ainda não está pronto. A aplicação deve preservar esse ID e retomar a sincronização, sem tratar o resultado como autorização para criar novamente. O limite de espera usa `Client.Timeout` e respeita o contexto chamador. Os demais clientes aprendem a criação pelo fluxo direto do criador, ainda de forma assíncrona.

O formato de `ADD` e o significado dos catálogos mudaram. Clientes e brokers precisam ser atualizados juntos. `MetadataCursor()` é mantido apenas para compatibilidade de código e retorna o cursor do menor ID conhecido; ele não representa uma revisão global. Novas integrações devem usar `MetadataCursors()`.

### Preservar tombstones e convergir após a carga local

Tombstones são duráveis e permanecem retidos, porque um dos três brokers pode retornar com uma cópia antiga em disco. Expirar esses registros apenas por idade permitiria ressuscitar tópicos excluídos. A coleta segura fica para uma etapa posterior; o custo aceito é crescimento do diretório histórico de exclusões. Expirar eventos do journal não apaga tombstones.

O construtor persistente retorna somente após carregar e validar seu catálogo local. Isso indica prontidão local, não uma visão atualizada dos três membros. `ClusterMetadata` expõe disponibilidade e sincronização dos peers; a convergência é validada após a troca de metadata e a reconciliação das hospedagens. O cluster continua priorizando disponibilidade sem quórum: uma cópia atrasada pode anunciar estado antigo antes de receber a exclusão, mas o tombstone prevalece após a convergência.

## Princípios e responsabilidades

- O projeto é um middleware pub/sub: brokers mantêm tópicos e entregam publicações a seus inscritos; clientes consultam metadata para encontrar o broker responsável.
- O cliente publica diretamente no responsável pelo tópico. Não haverá retransmissão de publicações entre brokers. Isso evita um salto adicional e mantém o roteamento explícito no cliente.
- TCP é o transporte de controle porque oferece um fluxo confiável para cadastro, inscrições e respostas. UDP transporta publicações e entregas, preservando os limites de cada datagrama e sem exigir uma conexão por destinatário.
- UDP não oferece confirmação, ordenação ou retransmissão das publicações pela aplicação nesta versão. Escolher disponibilidade não significa garantir entrega sem perdas durante falhas.

## Identidades e índices

- Cada broker tem um ID `uint16` não nulo, informado na criação e único na configuração do cluster. A identidade é configurada para permanecer reconhecível entre execuções; a geração aleatória de metadata distingue cada nova instância.
- Clientes recebem IDs `uint64` e tópicos recebem IDs locais `uint16`. O zero é reservado e a alocação começa em 1.
- `IDSequence` concentra sequência, limite, IDs ocupados e liberação. O mesmo mecanismo atende clientes e tópicos, evitando duas implementações de alocação com regras diferentes.
- Nomes são as chaves de unicidade dos cadastros locais. Índices adicionais por ID apontam para os mesmos objetos para permitir consultas diretas no processamento UDP. Criação e remoção atualizam os índices sob o mesmo mutex. Tópicos recuperados mantêm o nome de apresentação; em caso de colisão, o índice por nome usa o alias estável `nome@LogicalID`. O cliente deve usar o ID lógico quando o nome for ambíguo.
- Um ID numérico local não é uma identidade global: IDs de clientes e tópicos podem coincidir entre brokers. Metadata separa os catálogos por origem.
- Nomes de clientes têm até 255 bytes, contando bytes UTF-8, para caber no tamanho de nome de 1 byte do `FORWARDING`.

## Tamanhos máximos

- TCP: payload de até 256 bytes; prefixo de 4 bytes e headers de 3 bytes ficam fora desse limite (até 263 bytes no total)
- O payload UDP tem até 2048 bytes. Com os cabeçalhos, um `SEND` pode chegar a 2315 bytes e um `FORWARDING` a 2571 bytes.

O limite é do conteúdo da aplicação, e não do pacote completo: acrescentar headers não deve diminuir a capacidade do payload. Constantes próprias separam os limites de TCP e UDP. Controle TCP acima do limite é rejeitado, sem truncar comandos; UDP limita o payload a 2048 bytes por truncamento.

## Enquadramento e formatos de mensagens

- TCP usa um prefixo Big Endian de 4 bytes contendo o tamanho do corpo, sem contar o próprio prefixo. Isso é necessário porque leituras TCP não correspondem necessariamente a mensagens completas.
- Os campos numéricos das mensagens próprias são Big Endian para manter uma representação comum entre participantes.
- UDP não precisa de prefixo de tamanho para separar mensagens: cada leitura recebe um datagrama. O buffer deve comportar o maior datagrama completo, incluindo seus headers.
- `SEND` e `FORWARDING` usam a struct `DataMessage`. Ambos incluem a operação, o ID do cliente, o ID local, o `LogicalID` do tópico e o payload. `FORWARDING` inclui também o nome do remetente. Na publicação, o broker confere a correspondência entre o ID local e o `LogicalID` antes de encaminhar.
- O nome não é transmitido no `SEND`. O servidor usa o `ClientID` para buscar o cadastro e preenche o nome apenas no `FORWARDING`. Isso reduz o custo das publicações e evita tomar o nome fornecido no datagrama como fonte de identidade.
- O endereço UDP identifica o destino de entrega aos inscritos, não a identidade do remetente. `IDENTIFY` associa nome e ID de cliente; o cadastro do destino UDP é uma etapa de controle separada.

## Concorrência e buffers

- Cada canal UDP possui uma goroutine de leitura para que a espera em um socket não bloqueie os demais.
- Cada cliente possui um buffer e no máximo uma goroutine de envio. Os leitores enfileiram mensagens; não esperam a transmissão de cada destinatário.
- O buffer tem capacidade limitada e descarta a mensagem mais antiga quando cheio. Isso impede crescimento ilimitado de memória, aceitando perda para um destinatário que não acompanha a publicação.
- Um canal Go de capacidade 1 apenas notifica que há trabalho no buffer. Notificações podem ser agrupadas porque as mensagens ficam na fila, e não no canal de notificação.
- Mutexes protegem mapas, índices e filas. Chamadas RPC não mantêm o mutex do servidor bloqueado durante operações de rede.
- `context.Context` coordena cancelamento; `WaitGroup` aguarda o encerramento efetivo das rotinas. O contexto não encerra goroutines à força. Leituras UDP usam prazos curtos para verificar periodicamente o cancelamento.

## Ping

O cliente mantém uma rotina de recuperação que consulta metadata periodicamente. As requisições de cada conexão são serializadas, enquanto uma rotina de leitura distingue respostas de notificações. `PING` também está disponível no controle TCP; o RPC usa seu próprio ping para disponibilidade dos peers.

## Como identificar um cliente UDP

`IDENTIFY` fornece um ID de cliente por broker. `REGISTER_UDP (10)` informa a porta UDP do cliente pela sessão TCP identificada; o servidor combina essa porta com o IP observado na conexão TCP. A identidade da publicação é sempre o `ClientID`, e não o endereço UDP de origem.

## Comunicação entre brokers

- Implementada com `net/rpc` e Gob em um listener TCP dedicado. Cada servidor registra seu próprio serviço `Broker`; a conexão de controle dos clientes não é compartilhada com RPC.
- Os peers são configurados explicitamente por ID e endereço RPC nos dois lados. Não há descoberta automática.
- O catálogo de cada origem usa sua geração e revisão. O catálogo remoto mantém os IDs locais separados por origem. Cada tópico também possui um `LogicalID` aleatório e estável durante transferências, além de `HomeBrokerID` e `OwnerName`. Consultar metadata não insere tópicos remotos nos índices locais; o reconciliador cria uma instância local somente quando este broker é o destino selecionado.
- Alterações locais geram eventos ordenados, com notificações imediatas. Uma reconciliação a cada 5 segundos recupera alterações não entregues; cada chamada tem timeout padrão de 2 segundos.
- O histórico conserva no máximo 4096 eventos ou 4 MiB de eventos codificados. O primeiro limite atingido provoca descarte dos eventos mais antigos. Esses parâmetros são configuráveis.
- Peers com cursor válido recebem deltas. Peers novos, de outra geração, fora do histórico ou com deltas estimados maiores que o estado atual recuperam um snapshot paginado.
- Cada bloco de deltas ou snapshot codificado tem no máximo 16 KiB, sem o envelope RPC. Eventos individuais maiores são fragmentados, sem truncar seus dados.
- O snapshot corresponde a uma revisão fixa, é montado separadamente e instalado de forma atômica. Depois são buscados os deltas posteriores à revisão-base. Se esse histórico expirar, a recuperação reinicia com um snapshot mais recente.
- Uma transferência de snapshot por peer; expiração após 60 segundos sem progresso. A última página é mantida até a expiração para permitir repetição de uma resposta perdida.
- `NewPersistentServer` grava o catálogo e os fatos aprendidos dos peers em disco. `NewServer` mantém o modo somente em memória para testes e usos explícitos. Conexões e inscrições são restabelecidas pelo cliente; os journals e as réplicas RPC são reconstruídos após reinício.
- O núcleo de metadata é separado do RPC. O adaptador TCP dos clientes já usa Protobuf e páginas de até 256 bytes; os deltas entre brokers usam Gob. Manter essa separação permite evoluir cada transporte sem duplicar a regra de responsabilidade dos tópicos.

## Roteamento de publicações

- O cliente é responsável por consultar os metadados e enviar `SEND` diretamente ao broker responsável pelo tópico.
- Brokers não encaminham publicações uns aos outros. O `FORWARDING` UDP é o envio do broker responsável aos seus inscritos, não um mecanismo de roteamento entre brokers.
- Quando a responsabilidade por um tópico mudar, o novo broker e seus endereços precisam aparecer nos metadados para que publishers e subscribers atualizem seu destino.

## Distribuição de novos tópicos

- A criação usa o balanceamento integrado da `feat/controlMessage`: o cliente considera os brokers disponíveis com endereço TCP, conta os tópicos hospedados por cada um na sua visão de rotas e prefere o menor total. O menor ID desempata. Motivo: distribuir novas criações inclusive para brokers vazios, evitando concentrá-las no bootstrap.
- O cache de endpoints é atualizado tanto por snapshots quanto por deltas. Ele permite escolher brokers que ainda não hospedam nenhum tópico. Os catálogos por origem e a disponibilidade direta das conexões alimentam a tabela composta usada nessa escolha.
- Se uma conexão falhar antes do `ADD`, o cliente tenta o próximo candidato. Depois de enviar o comando, não repete a criação em outro broker: perder a resposta não prova que o primeiro deixou de criar o tópico, e repetir poderia produzir duas identidades lógicas.
- O critério usa quantidade conhecida de tópicos, com propagação eventual. Não mede tráfego e não reserva capacidade entre clientes concorrentes; o custo aceito é um balanceamento aproximado das novas criações. O destino de failover e o retorno ao original continuam seguindo suas próprias regras.

## Failover e retorno ao broker original

### Disponibilidade em vez de quórum

- **Decisão do usuário:** um sobrevivente pode assumir tópicos sem autorização da maioria. Isso permite continuar atendendo mesmo com apenas um broker acessível.
- **Limite aceito:** durante uma partição, grupos com visões diferentes podem atender o mesmo tópico. A escolha determinística só produz o mesmo destino com a mesma visão de disponibilidade. Não há promessa de dono global exclusivo, consenso forte ou recuperação de todas as publicações.
- Um peer indisponível continua sendo considerado no período de tolerância `FailoverAfter`, padrão `3 * SyncInterval` (15 s na configuração padrão). Motivo: evitar transferências por falhas muito breves.
- O reconciliador executa a cada `FailoverInterval`, padrão `min(SyncInterval, 1 s)`. A detecção depende de chamadas e timeouts de rede; esses tempos não representam uma garantia rígida de recuperação.

### Regra de destino e identidade

- O tópico prefere sempre seu `HomeBrokerID` quando esse broker é considerado disponível. Esta é a decisão de **retorno automático ao original**, escolhida pelo usuário para restaurar a distribuição original após a recuperação.
- Sem o original, usamos rendezvous hashing: para cada broker disponível, calculamos SHA-256 de `LogicalID/ID-do-broker` e escolhemos a maior pontuação, com menor ID como desempate. Motivo: distribuir tópicos e garantir uma escolha independente da ordem dos mapas para uma mesma visão.
- A transferência preserva `LogicalID`, nome, broker original e nome do cliente proprietário. O novo dono aloca um ID local livre. O cliente recebe a nova associação e usa o ID local somente naquele destino.
- O substituto mantém o tópico durante a transição até observar o destino preferido anunciando a mesma identidade lógica. Depois libera sua hospedagem; isso não equivale a excluir o tópico.
- O diretório dos tópicos conhecidos é replicado entre sobreviventes. Assim, um original que reinicie sem memória consegue conhecer e reconstruir seus tópicos antigos.
- Exclusão lógica usa tombstones (registros de exclusão) replicados. Liberar uma hospedagem usa um evento diferente. Motivo: impedir que uma cópia em cache ressuscite um tópico que o proprietário realmente excluiu.

### Cliente, controle e metadata

- `ListenTCP` implementa sessões de controle com `IDENTIFY`, `REGISTER_UDP`, `ADD`, `DEL`, `SUB`, `UNSUB`, `PING` e `GET_META`. `UPD_META` comunica mudanças de rotas.
- Os headers de controle e o prefixo são lidos com `io.ReadFull`; escritas são serializadas para não misturar respostas e notificações. O decoder completo permanece disponível para compatibilidade.
- `GET_META` recebe um `MetadataCursor`; respostas e notificações `UPD_META` transportam `RouteBatch` fragmentado em `RoutePage`, conforme `message/routes.proto`. O codec Protobuf específico não exige runtime externo e possui testes dos bytes do formato.
- A versão da tabela é um hash do conteúdo ordenado. A posição no histórico é indicada pelo cursor. `GET_META` retorna deltas, lote sem alterações ou snapshot de recuperação; `UPD_META` só envia uma atualização quando o cursor da sessão precisa avançar. O push começa após o primeiro `GET_META` da sessão.
- A versão é um identificador de conteúdo, não uma revisão global ordenável nem prova de consenso. Uma visão pode ficar temporariamente desatualizada durante propagação ou partição.
- O cliente conserva os IDs lógicos desejados, aprende endereços de outros brokers e recupera suas conexões automaticamente. Cada destino tem uma sessão TCP e um ID de cliente próprios; nenhum ID de cliente é reutilizado como identidade global.
- Após reconectar: reconhecer o nome, obter o ID local, registrar a porta UDP e refazer as inscrições. Um cliente com tópicos em vários destinos mantém várias sessões.
- Publicações continuam indo diretamente ao dono anunciado, sem relay entre brokers. Durante indisponibilidade, a chamada retorna erro se não houver rota/conexão; datagramas já enviados não têm confirmação e podem se perder. Não há replay automático, para não introduzir duplicação implícita.
- Desconectar um cliente remove suas inscrições e sua rotina de envio, preservando os tópicos e o nome do proprietário para reconexão. Excluir um tópico exige uma operação explícita do proprietário.

### Estado implementado e validação

Implementados: persistência opcional por broker, restauração do catálogo e dos tombstones, deltas de rotas com cursor, aplicação completa no cliente, destino determinístico, tolerância a falhas breves, identidade lógica, diretório replicado, tombstones, recuperação da hospedagem, retorno automático, divulgação de rotas Protobuf, reconexão e restauração de inscrições no cliente. `Server.Run` inicia TCP, UDP e RPC e encerra o conjunto em caso de falha ou cancelamento; `Server.Close` fecha os listeners. O construtor também fecha os sockets UDP já abertos se a criação falhar.

Os testes cobrem escolha independente da ordem, visões divergentes aceitas sem quórum, colisão de nomes, liberação sem exclusão, framing TCP, formato Protobuf e fluxo real com três brokers: publicação, queda, entrega pelo substituto, retorno com ID local remapeado e exclusão sem ressurreição posterior.

## Pendências remanescentes

Persistência e deltas desta etapa estão implementados. A validação inclui gravação com falha, processo interrompido sem `Close`, cursor com lacuna, expiração de histórico, paginação, queda completa de três brokers e clientes vivos durante a recuperação.

### Trabalho posterior

- Definir compactação/coleta segura dos tombstones e do diretório conhecido, considerando cópias antigas em disco. O histórico de eventos tem limite, mas os registros de estado continuam necessários para evitar ressurreição após desconexões longas.

### Fora do escopo desta etapa

- Execução em máquinas diferentes e configuração de endereços externos. TCP/UDP dos clientes permanecem limitados a `127.0.0.1` no construtor; RPC já permite endereço anunciado.
- Descoberta dinâmica, alterações de membros em execução e outras topologias. Os três peers serão configurados estaticamente.
- NAT/redes em que a porta UDP externa difere da registrada pela conexão TCP.
- Persistência, confirmação ou retransmissão de publicações. O transporte UDP atual permanece best effort.
- Garantias adicionais para publicações e operações conflitantes durante partições. A arquitetura atual aceita donos simultâneos.

Não estão planejados relay de publicações entre brokers, migração de sockets TCP existentes nem consenso forte. Esses limites são escolhas de arquitetura, não funcionalidades que a implementação atual promete oferecer.

## Executáveis e avaliação com carga controlada

- `cmd/broker` seleciona configuração a partir de `--id 1|2|3`: portas TCP/RPC, outros dois peers e diretório persistente padrão. Motivo: tornar a execução dos três brokers locais reproduzível sem exigir parâmetros redundantes e manter o escopo de topologia já decidido. Os tempos e o diretório podem ser alterados explicitamente para experimentos.
- O broker usa persistência por padrão e encerra com contexto/sinais. Motivo: testar a recuperação do processo real usando os mesmos serviços e armazenamento da biblioteca. Reiniciar com o mesmo ID/diretório recupera o catálogo; SIGKILL exercita a interrupção sem encerramento organizado.
- `cmd/client` conserva uma sessão e oferece instruções pela entrada padrão, com saída JSON Lines e recepção assíncrona. Motivo: uma inscrição precisa de cliente vivo para receber e para verificar recuperação automática. `--command` atende operações pontuais; encerrar esse processo também encerra sua inscrição de rede.
- Os comandos reutilizam `dash/client` e `dash/server`. Motivo: evitar um segundo fluxo de protocolo que passasse nos testes de linha de comando enquanto a biblioteca tivesse comportamento diferente. A documentação da API explicita contextos, LogicalID, cursor e limites de entrega.
- `cmd/load` programa uma taxa agregada, com número de publishers/subscribers/tópicos, tamanho do payload, aquecimento, janela medida, drain, backlog limitado e tolerância de atraso configuráveis. Motivo: comparar cargas definidas pelo experimento, em vez de medir apenas um loop que envia o máximo que consegue e muda a pressão quando a latência sobe. Publicações com erro não são repetidas.
- Descartes do gerador, erros da API e entregas ausentes são contados separadamente. Motivo: não atribuir ao middleware uma mensagem que o gerador nem tentou enviar, nem chamar envio UDP local bem-sucedido de confirmação do broker. A expectativa de fanout é sucesso local multiplicado pelos subscribers inscritos em todos os tópicos; latência descreve somente entregas observadas.
- O runner inicia três processos reais com discos próprios por execução, programa stop/kill/start e coleta CPU/RSS por PID via `/proc` no Linux. Motivo: observar persistência e falhas no limite do processo, conservar os dados entre reinícios do mesmo cenário e impedir contaminação do catálogo entre experimentos diferentes. O runner não encerra processos externos nem reutiliza pastas de resultados.
- Dados brutos CSV, resumo/configuração JSON, eventos e informações do ambiente sustentam a análise. Matplotlib é dependência opcional apenas da etapa de figuras; o gerador Go e a orquestração Python não dependem dele. Motivo: permitir refazer gráficos/relatório sem repetir a carga e manter a instrumentação fora do protocolo público.
- A instrumentação exata por mensagem consome memória e grava arquivos; brokers e gerador compartilham a mesma máquina. Motivo de registrar esse limite: a primeira versão permite investigação e relatórios reproduzíveis, mas seus resultados não constituem capacidade isolada do broker. Contadores internos de filas, profiling e intervalos de confiança entre repetições ficam para análises posteriores, se necessários.

Referências de uso: [comandos](docs/COMANDOS.md), [biblioteca](docs/BIBLIOTECA.md), [casos de teste](docs/CASOS_DE_TESTE.md) e [metodologia de avaliação](docs/AVALIACAO_DESEMPENHO.md).
