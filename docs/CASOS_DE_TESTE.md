# Casos de teste com os comandos

Este roteiro valida o comportamento funcional e prepara os experimentos de desempenho. Use [COMANDOS.md](COMANDOS.md) como referência das flags e [BIBLIOTECA.md](BIBLIOTECA.md) para entender as garantias. Publicação UDP pode se perder: uma mensagem isolada ausente exige diagnóstico, e não implica automaticamente defeito no catálogo.

## Validação orientada aos objetivos do projeto

Para uma apresentação, use os ensaios abaixo como evidências de disponibilidade, latência e entrega best effort. A aprovação depende das assertivas e das métricas, não apenas de o processo terminar. O relatório técnico é gerado por `scripts/build_project_report.py` a partir dos dados reais da matriz.

| Ensaio | Pergunta e estímulo | Evidência exigida |
| --- | --- | --- |
| L1: `latency-nominal.json` | Qual a latência com 1.000 publicações/s e quatro subscribers? | p95 ≤ 10 ms, p99 ≤ 25 ms, cobertura ≥ 99% e descartes do gerador ≤ 0,1%. |
| L2: `latency-fanout.json` | A condição de 3.000 publicações/s e oito subscribers mantém os critérios? | Os mesmos limites; erros, perdas e descartes apresentados junto da latência. |
| A1: `availability-failover.json` | Os tópicos de B2 voltam a entregar enquanto ele está desligado? | Queda em 5 s e retorno em 14 s; todos os tópicos afetados e destinatários recuperam antes do retorno. |
| A2: `availability-single-survivor.json` | B3 atende após a queda de B1 e B2? | Quedas em 5 s, retornos em 14/15 s; recuperação dos tópicos dos dois originais antes de qualquer retorno. |
| R1: `recovery-full-restart.json` | O catálogo e o atendimento voltam com clientes vivos após parada total? | Queda dos três em 5 s, retornos em 11/12/13 s, mesmos LogicalIDs entregando a todos. |

Os limites são critérios experimentais locais, declarados antes da medição, e não um SLA universal. Recuperação exige duas janelas consecutivas de 1 s com pelo menos 80% do alvo em **cada tópico e cada subscriber**. Os tópicos não afetados precisam manter esse limite nas janelas inteiras entre queda e primeiro retorno. O tempo até a confirmação inclui alinhamento e duas janelas; não é o instante exato da primeira entrega nem o prazo de failover configurado.

Execute toda a matriz, com as seis portas livres e um diretório de saída novo:

```bash
python3 scripts/validate_requirements.py --out results/validacao-01 --repeats 3
```

O comando compila, executa a suíte com detector de corridas, `go vet` e os testes Python da análise, e roda os cinco cenários sequencialmente, em ordem variada, três vezes cada. `acceptance.json` detalha a aprovação por critério; `acceptance.csv` reúne os números; `tests.log` conserva as assertivas funcionais. `matrix.json` registra fontes, binários, parâmetros e critérios. Um critério reprovado é registrado sem apagar os dados; `complete` no runner só indica conclusão do roteiro.

Para executar apenas um ensaio, compile antes:

```bash
go build -o bin/ ./cmd/...
python3 scripts/run_scenario.py --config scenarios/availability-single-survivor.json --out results/sobrevivente-01
```

### Testes funcionais complementares

```bash
go test -race -count=1 -v ./server ./server/buffer \
  -run 'TestAvailabilitySingleSurvivor|TestBestEffort|TestPersistentThreeBrokerRecovery|TestClientFailoverAndAutomaticFailback'
python3 -m unittest discover -s scripts -p 'test_*.py' -v
```

- `TestAvailabilitySingleSurvivorServesAllOriginalTopics`: interrompe dois brokers, confere rotas no sobrevivente e entrega nos três tópicos originais com os mesmos clientes; também cria e usa um tópico sem maioria.
- `TestBestEffortControlledPacketLossDoesNotReplayAfterRecovery`: um relay UDP exclusivo do teste descarta dez de quarenta publicações; todos os envios locais têm sucesso e exatamente trinta chegam. Após sincronizar metadata, uma mensagem nova chega sem replay observado em 200 ms. Os 25% são **perda injetada**, não uma taxa natural medida do sistema.
- `TestBestEffortSlowSubscriberRetainsNewestMessagesAfterOverflow`: insere 67 mensagens sem consumo numa fila de capacidade 50; verifica descarte das 17 mais antigas e ordem das 50 restantes.
- `TestPersistentThreeBrokerRecoveryWithLiveClients`: verifica identidades, origens, novas gerações, inscrições e tombstones após reinício com discos preservados.
- `TestClientFailoverAndAutomaticFailback`: verifica entrega antes da queda, no substituto e após retorno ao original, inclusive remapeamento de ID local.

Os testes Python impedem que tráfego saudável ou entrega a apenas um destinatário seja confundido com recuperação de todos; também rejeitam divergência entre CSV e resumo. Timeouts dos testes funcionais limitam a espera, mas não são evidência de baixa latência. Essa propriedade é medida nos cenários L1/L2. "Baixa confiabilidade" significa entrega best effort sem ACK, retransmissão ou replay de payloads; não significa que perder mais mensagens seja melhor.

## Preparação

Compile os três comandos:

```bash
go build -o bin/ ./cmd/...
```

Em um terminal de controle, escolha um diretório novo e inicie os três brokers em background. Os PIDs serão usados somente para esses processos:

```bash
mkdir -p results/manual-01
./bin/broker --id 1 --data-dir results/manual-01/state/broker-1 --sync-interval 500ms --failover-after 1500ms --timeout 500ms > results/manual-01/broker-1.log 2>&1 &
B1=$!
./bin/broker --id 2 --data-dir results/manual-01/state/broker-2 --sync-interval 500ms --failover-after 1500ms --timeout 500ms > results/manual-01/broker-2.log 2>&1 &
B2=$!
./bin/broker --id 3 --data-dir results/manual-01/state/broker-3 --sync-interval 500ms --failover-after 1500ms --timeout 500ms > results/manual-01/broker-3.log 2>&1 &
B3=$!
```

Mantenha esse shell aberto. Em outro terminal:

```bash
./bin/client --name alice
```

Execute `recover` e `cursors`. Aguarde a presença das três origens antes dos casos que dependem da distribuição. Salve a saída do cliente se precisar comparar IDs e gerações. Tempos de espera abaixo são margens práticas de observação, não garantias de prazo de recuperação.

## 1. Criação, inscrição e entrega

No console de Alice:

```text
create pedidos
sub pedidos
ready pedidos
pub pedidos pedido-001
wait 500ms
routes
```

Esperado: `create` devolve LogicalID, `ready` indica `true`, e aparece `message` com o payload. Na rota, registre LogicalID, BrokerID e TopicID. A identidade durável é LogicalID. Repita algumas publicações se estiver investigando perda UDP.

## 2. Criação em brokers diferentes e atualização do outro cliente

Com estado inicialmente vazio, crie em sequência três tópicos, por exemplo `pedidos`, `pagamentos` e `entregas`. Conte `pedidos` do caso anterior se estiver seguindo o roteiro na mesma execução. O balanceamento considera a contagem conhecida; em uma execução sem concorrência, deve distribuir as primeiras três criações entre os três brokers. Confirme em `routes` qual ficou no broker 2; não dependa apenas do nome.

Abra Bob antes de uma das criações:

```bash
./bin/client --name bob
```

No console de Bob, use `routes` e `cursors` antes e depois de Alice criar o tópico. Esperado: a rota aparece pela atualização de catálogo, sem reiniciar Bob e sem exigir `recover` manual para o funcionamento normal. As revisões são por origem; não exija que todos os números sejam iguais. O bootstrap de Bob não precisa ser o dono do tópico.

## 3. Fanout e remoção de inscrição

Em Alice e Bob: `sub pedidos`. Em Alice: `pub pedidos fanout-001`. Ambos devem observar a publicação quando entregue. Depois, em Bob: `unsub pedidos`; publique outra mensagem em Alice. Bob deixa de receber novas publicações dessa inscrição, e Alice continua recebendo. Uma entrega já em trânsito pode aparecer após o unsubscribe.

`./bin/client --command 'sub pedidos'` encerra a sessão imediatamente; não serve como subscriber permanente. Use o console aberto.

## 4. Queda abrupta e substituição

Inscreva Alice e Bob no tópico que `routes` identificou como hospedado no broker 2. No terminal de controle:

```bash
kill -KILL "$B2"
wait "$B2"
```

O shell pode mostrar que o processo foi morto; isso é esperado. Continue publicando e consultando `routes`/`ready TOPICO` nos clientes. Esperado após convergência: o mesmo LogicalID é anunciado por um sobrevivente, a inscrição volta a ficar pronta e novas publicações chegam. TopicID local pode mudar. Erros e perdas durante a transição são aceitos pelo transporte atual. Use o cenário automático para quantificar a janela observada.

## 5. Retorno usando o mesmo disco

Reinicie o broker 2 no shell de controle:

```bash
./bin/broker --id 2 --data-dir results/manual-01/state/broker-2 --sync-interval 500ms --failover-after 1500ms --timeout 500ms >> results/manual-01/broker-2.log 2>&1 &
B2=$!
```

Esperado após convergência: o tópico volta ao original, mantendo LogicalID. Alice e Bob preservam a intenção de inscrição; novas mensagens voltam a chegar. Compare `cursors`: o histórico de uma nova instância possui nova geração, mesmo recuperando os tópicos persistidos. Não compare a revisão antiga e a nova como uma única sequência crescente.

## 6. Reinício completo com clientes vivos

Encerre os três brokers com `kill -TERM "$B1" "$B2" "$B3"` e aguarde com `wait`. Reinicie os três comandos de preparação **com os mesmos diretórios**, atualizando B1/B2/B3. Mantenha Alice e Bob abertos.

Esperado após convergência: os mesmos LogicalIDs reaparecem e os clientes restabelecem sessões/inscrições. Os nomes dos proprietários continuam associados aos tópicos. Não se espera reaparecimento de mensagens antigas: persistência de catálogo não armazena publicações. Repita com `SIGKILL` para testar interrupção abrupta.

## 7. Exclusão sem ressurreição

Antes de excluir, use `del TOPICO` em Bob para um tópico de Alice e confira o erro de autorização. Depois, no cliente proprietário, use `del TOPICO`. Confira a ausência da rota nos dois clientes. Reinicie um broker com seu diretório preservado e aguarde reconciliação. Esperado: o tópico excluído não reaparece após convergência.

A ausência na rota não exige remover toda referência do checkpoint: `known` pode continuar contendo a identidade e `removed` conserva o tombstone. Essa retenção é esperada e não é vazamento funcional nem falha da exclusão. O projeto não executa coleta automática desses registros.

## 8. GET_META e UPD_META intercalados

Deixe Bob conectado e repita `recover` enquanto Alice cria/exclui tópicos. Compare `routes` e `cursors` após a convergência. Esperado: o console continua respondendo, os catálogos convergem e notificações não são tratadas como respostas do comando errado.

O roteiro manual exercita concorrência, mas não força uma ordem específica dos pacotes TCP. Os testes automatizados em `client/` e `message/` verificam aplicação de lotes, cursor e leitura de controle de forma controlada. Execute a suíte com `go test -race ./...`.

## 9. Parâmetros inválidos e dados protegidos

```bash
./bin/broker --id 4
./bin/load --out results/invalido --payload-bytes 4096
```

Esperado: saída diferente de zero e explicação. Execute uma carga válida e repita com o mesmo `--out`: a segunda tentativa deve falhar sem sobrescrever os dados anteriores. Tentar iniciar outro broker usando o mesmo diretório ativo deve falhar; não encerre o processo original para contornar essa verificação.

## 10. Retenção de exclusões no catálogo

No console de Alice, crie e exclua tópicos de teste:

```text
create temporario-a
del temporario-a
create temporario-b
del temporario-b
```

Após convergência, inspecione contagens e tamanho dos checkpoints sem alterá-los:

```bash
python3 - <<'PYTHON'
import json
from pathlib import Path
for path in sorted(Path('results/manual-01/state').glob('broker-*/catalog.json')):
    state = json.loads(path.read_text())
    print(path.parent.name, 'known=', len(state['known']),
          'removed=', len(state['removed']), 'bytes=', path.stat().st_size)
PYTHON
```

Esperado: as rotas dos tópicos excluídos desaparecem, mas suas exclusões permanecem no catálogo e são recuperadas depois do reinício. As contagens podem aumentar mesmo sem aumento no total de tópicos ativos. Os journals têm retenção limitada; isso não impõe limite a `known`/`removed`. O custo é aceito no [escopo atual](DECISOES.md#retenção-de-tombstones-e-do-diretório-conhecido). Não apague registros para fazer o teste passar.

## Cenários automáticos de desempenho

Encerre os brokers manuais antes: o runner exige as seis portas fixas livres e não mata processos alheios. Ele inicia seus próprios brokers e encerra esses filhos no final.

```bash
python3 scripts/run_scenario.py --config scenarios/baseline.json --out results/baseline-01
python3 scripts/run_scenario.py --config scenarios/failover.json --out results/failover-01
```

A referência cria três tópicos, dois publishers e dois subscribers a 500 mensagens/s. O failover mata o broker 2 aos 10 s da medição e o reinicia aos 25 s com o mesmo diretório. `scenario-summary.json` deve indicar `complete`; isso confirma a execução do roteiro, não a ausência de perdas. Confira também `load/summary.json`, os eventos e as séries temporais. O guia de avaliação explica como transformar esses resultados em gráficos e relatório.

Ao terminar os testes manuais, no shell de controle, encerre os processos que ainda estiverem ativos com `kill -TERM` e `wait`. Mantenha os diretórios para repetir a recuperação ou inspecionar os dados.
