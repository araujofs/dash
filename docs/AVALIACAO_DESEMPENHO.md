# Avaliação de desempenho

A infraestrutura reúne carga controlada, falhas programadas, arquivos brutos, recursos por processo e geração de figuras. O objetivo é produzir experimentos reproduzíveis dos três brokers locais. O gerador mede o caminho completo pela API pública do cliente, incluindo roteamento, UDP e fanout; não é uma medição isolada do código interno do broker.

## Matriz de evidências para o relatório técnico

Além dos exemplos `baseline` e `failover`, o projeto oferece cinco condições de validação: `latency-nominal`, `latency-fanout`, `availability-failover`, `availability-single-survivor` e `recovery-full-restart`. Os parâmetros e critérios estão em [CASOS_DE_TESTE.md](CASOS_DE_TESTE.md#validação-orientada-aos-objetivos-do-projeto).

```bash
python3 scripts/validate_requirements.py --out results/validacao-01 --repeats 3
python3 scripts/analyze_requirements.py results/validacao-01
```

O manifesto é criado antes da carga e registra p95 ≤ 10 ms, p99 ≤ 25 ms, cobertura nominal ≥ 99%, descartes nominais ≤ 0,1% e recuperação por tópico/destinatário em duas janelas de 1 s a ≥ 80% do alvo. São critérios locais do experimento. O analisador recalcula identidades e contagens a partir dos CSVs, rejeita execuções incompletas e registra cada assertiva em `acceptance.json`. Critérios reprovados permanecem visíveis; concluir o roteiro não significa aprovação.

**Cobertura de entrega** é `unique_successful_deliveries / (offered * subscribers)`. Diferentemente de `loss_percent`, inclui o efeito de erros de publicação e oportunidades descartadas pelo gerador. Não é uma medição de uptime mensal. Durante falhas, as janelas são avaliadas separadamente para cada tópico e cada subscriber; o tempo informado vai do último kill efetivo até o fim da primeira sequência estável de duas janelas, incluindo alinhamento. Na parada total, a confirmação é contada após o último start. O agrupamento pelo broker original usa `ready.json` e não identifica diretamente qual processo transmitiu cada entrega.

Para gerar o relatório técnico com texto preto e gráficos coloridos derivados da matriz:

```bash
python3 -m venv /tmp/dash-report
/tmp/dash-report/bin/python -m pip install -r scripts/requirements-report.txt
/tmp/dash-report/bin/python scripts/build_project_report.py \
  --evidence results/validacao-01 \
  --output output/pdf/relatorio_dash_arquitetura_desempenho.pdf
```

O gerador requer a matriz completa e os testes funcionais aprovados, mas não oculta critérios experimentais reprovados. Conserva figuras PNG/SVG em `report-figures/` no diretório da matriz. Utiliza fontes DejaVu em `/usr/share/fonts/TTF`; em outro sistema, ajuste os caminhos no gerador. O PDF deve ser renderizado e inspecionado após mudanças de conteúdo ou fontes.

## Executar um experimento completo

Requisitos: Go compatível com `go.mod`, Python 3.9+ para o runner e Linux com `/proc` para CPU/RSS. O programa de carga Go pode ser usado diretamente sem Python. Para as figuras, use Python compatível com a versão instalada do Matplotlib.

```bash
go build -o bin/ ./cmd/...
python3 scripts/run_scenario.py --config scenarios/baseline.json --out results/baseline-01
python3 scripts/run_scenario.py --config scenarios/failover.json --out results/failover-01

python3 -m venv /tmp/dash-plots
/tmp/dash-plots/bin/python -m pip install -r scripts/requirements.txt
/tmp/dash-plots/bin/python scripts/plot_results.py \
  results/baseline-01 results/failover-01 --out results/report-01
```

Abra `results/report-01/report.md`. Há gráficos em PNG para leitura e SVG para incorporar ao relatório. Para reproduzir posteriormente o ambiente de figuras, salve também `python -m pip freeze` do ambiente virtual utilizado. Resultados e binários são ignorados pelo Git; preserve as pastas que sustentarem o relatório.

O runner recusa diretório de saída existente e verifica as portas 8001–8003 e 9001–9003 antes de iniciar. Encerre os brokers manuais antes. Ele só encerra os processos filhos que iniciou. Não execute dois cenários simultaneamente: as portas e os três IDs são fixos.

## Configurar a carga e as falhas

`scenarios/baseline.json` oferece a referência e `scenarios/failover.json` contém queda/retorno. Copie um deles, altere os parâmetros e use um novo `--out`. Campos omitidos usam os padrões do runner; a configuração efetiva fica em `scenario.json`. Chaves desconhecidas falham para evitar erros de digitação silenciosos.

```json
{
  "duration": "40s",
  "warmup": "3s",
  "drain": "3s",
  "rate": 500,
  "publishers": 2,
  "subscribers": 2,
  "topics": 3,
  "payload_bytes": 256,
  "queue": 0,
  "max_lag": "100ms",
  "sample_interval": "1s",
  "sync_interval": "500ms",
  "failover_after": "1500ms",
  "broker_timeout": "500ms",
  "events": [
    {"at_seconds": 10, "broker": 2, "action": "kill"},
    {"at_seconds": 25, "broker": 2, "action": "start"}
  ]
}
```

`rate` é o alvo agregado de mensagens por segundo, não a taxa por publisher. Publishers e tópicos recebem mensagens em round robin; todos os subscribers se inscrevem em todos os tópicos. Com 500 mensagens/s e dois subscribers, o alvo de fanout é 1000 entregas/s. O corpo tem `payload_bytes` bytes no total; 32 são reservados à identificação da execução, publisher, sequência e timestamp.

O runner aceita os parâmetros de carga listados em [COMANDOS.md](COMANDOS.md#carga), usando `_` no lugar de `-` nos nomes JSON. Os padrões da carga são os mesmos do comando `load`, incluindo `rate=100`; os exemplos JSON escolhem explicitamente 500. A configuração dos brokers usa `sync_interval=500ms`, `failover_after=1500ms` e `broker_timeout=500ms`; o executável `broker`, usado diretamente, conserva padrões mais lentos. `timeout=2s` e `setup_timeout=30s` configuram o cliente da carga.

Os eventos usam segundos desde o início da **medição**, excluindo preparação e aquecimento. `kill` envia SIGKILL; `stop` envia SIGTERM; `start` abre um novo processo com o mesmo ID/diretório. Eventos precisam estar dentro da janela medida. O runner espera até 5 s pelo encerramento e força a saída se necessário; operações demoradas podem atrasar eventos seguintes e amostras. `events.csv` registra o instante solicitado e o real do disparo. Ele não mede o instante em que a recuperação terminou. A prontidão inicial é sinalizada atomicamente por `load/ready.json`.

É possível programar a queda dos três brokers e seus retornos mantendo os clientes vivos. Inclua um `kill` para cada ID no mesmo segundo e um `start` posterior para cada um; serão executados em sequência próxima, não como uma operação atômica. O catálogo deve recuperar, mas não há entrega garantida das publicações feitas durante a indisponibilidade.

## Controle da carga

A programação é baseada no tempo, sem esperar cada entrega para liberar a próxima mensagem. Um worker por publisher executa as chamadas. `queue` limita o backlog de cada worker; zero usa entrega imediata ao worker e descarta se ele estiver ocupado. `max_lag` limita atraso acumulado: não enviamos uma rajada atrasada sem registrá-la. Use os mesmos valores ao comparar cenários.

Preparação: conectar clientes, sincronizar as três origens, criar tópicos exclusivos e inscrever todos os subscribers. Aquecimento: gerar a mesma carga com outra identificação; essas mensagens ficam fora da estatística. Medição: produzir na taxa configurada. Drain: parar de publicar e continuar recebendo por um período definido. O resultado final é salvo depois de encerrar a recepção.

Se o gerador não conseguir cumprir a programação até o prazo, as mensagens restantes contam como descartes do gerador. Um valor alto indica limitação na geração/API/CPU e impede afirmar que o middleware recebeu toda a carga pretendida. A soma `publish_success + publish_errors + generator_dropped` deve corresponder a `offered` em uma execução completa. Para durações fracionárias, a quantidade alvo é `floor(rate * duration_seconds)`.

## Arquivos produzidos

```text
results/EXECUCAO/
  scenario.json                 configuração efetiva do runner
  environment.json              sistema, CPU, memória, afinidade e caminhos dos binários
  scenario-summary.json         sucesso/falha da execução do roteiro
  broker-1.log ... broker-3.log  stdout/stderr, incluindo reinícios
  state/broker-1 ... broker-3    catálogo persistente de cada broker
  events.csv                    falhas e retornos programados/efetivos
  resources.csv                 CPU/RSS por processo, amostrados a cada ~500 ms
  load.log                      stdout/stderr do gerador
  load/
    config.json                 parâmetros, run_id, Go, plataforma e build info
    ready.json                  início planejado, IDs dos tópicos e rotas iniciais
    publications.csv            uma linha por chamada de publicação
    deliveries.csv              uma linha por entrega observada, inclusive duplicadas
    timeseries.csv              contadores por janela, incluindo drain
    summary.json                totais e distribuições
```

No uso direto de `load`, o diretório indicado por `--out` contém somente os arquivos de `load/`. O script de figuras aceita tanto esse diretório quanto a raiz de um cenário. Sem o runner não há CPU/RSS ou eventos automáticos. Preserve os logs de erros: códigos de erro nas publicações ajudam a diferenciar ausência de rota de falha no envio.

`config.json` contém durações em nanossegundos e informações de build fornecidas pelo Go, incluindo revisão/estado modificado quando disponíveis. Guarde o commit e o diff usados se avaliar código ainda não commitado. `environment.json` registra o ambiente do runner para contextualizar recursos; informações de frequência, outros processos, limites de container e modo de energia também devem ser anotadas pelo pesquisador quando relevantes.

## Definições das métricas

| Campo do resumo | Definição |
|---|---|
| `offered` | mensagens programadas na janela medida |
| `generator_dropped` | mensagens não tentadas por fila cheia, atraso ou falta de tempo do gerador |
| `attempted` | chamadas efetivamente iniciadas de `Publish` |
| `publish_success` | chamadas que retornaram nil: envio local UDP aceito |
| `publish_errors` | chamadas que retornaram erro; não há repetição automática |
| `expected_deliveries` | `publish_success * subscribers` |
| `unique_successful_deliveries` | primeiras entregas por par mensagem/subscriber, restritas a chamadas com sucesso |
| `missing_deliveries_after_drain` | esperadas menos únicas recebidas até o fim do drain |
| `loss_percent` | ausências / esperadas * 100; zero se não houver esperadas |
| `duplicates` | entregas repetidas do mesmo par mensagem/subscriber |
| `reordered` | primeira entrega com sequência inferior à maior vista para o mesmo publisher/subscriber/tópico |
| `invalid_deliveries` | mensagem da execução cujo publisher, sequência ou LogicalID não corresponde ao registro de envio |
| `publish_success_per_second` | publicações locais com sucesso / duração da medição |
| `delivery_per_second` | entregas únicas recebidas, incluindo drain / duração da medição |
| `end_to_end_latency` | tempo do início de Publish à recepção na aplicação, apenas primeiras entregas de chamadas bem-sucedidas |
| `publish_call_duration` | duração de todas as chamadas Publish, inclusive erros |
| `schedule_lag` | atraso entre horário programado e início efetivo das chamadas tentadas |

As três distribuições contêm quantidade de amostras, média, p50, p95, p99 e máximo em milissegundos. Percentis usam o método nearest rank: ordena e escolhe `ceil(p*N)`. Uma distribuição vazia tem contagem zero; seus valores zero não significam latência nula observada.

Publicador e receptor vivem no mesmo processo gerador; latência usa o relógio monotônico do Go. Não depende da sincronização de relógios de máquinas diferentes. O Unix timestamp no cabeçalho auxilia a identificação; não é a fonte do cálculo de latência. A latência inclui recuperação/controle realizados dentro de Publish. Ela exclui o atraso prévio de programação, mostrado em `schedule_lag`.

`publications.csv` registra sequência, publisher, tópico, tempos programado/inicial/final relativos à medição, sucesso e texto do erro. `deliveries.csv` registra tempo relativo, subscriber, publisher, sequência, LogicalID, latência e flags de duplicação/reordenação. Mensagens do aquecimento ou de outra execução são ignoradas. Os registros completos permitem recalcular estatísticas por tópico e janelas ao redor das falhas.

`timeseries.csv` contém **contagens** por janela de `sample_interval`, não taxas prontas. O script divide pela largura da janela ao desenhar mensagens/s. A última janela pode cobrir somente parte do drain e sua taxa visual é diluída pela janela completa. Os contadores de entrega da série e os CSVs brutos representam observações imediatas: uma entrega que ocorra mesmo com erro final da API pode aparecer ali. O resumo e a CDF filtram chamadas com sucesso; em condições usuais os valores coincidem.

CPU usa a variação de tempo de usuário+sistema do PID em `/proc`, dividida pelo tempo entre amostras. 100% equivale a um núcleo; um processo pode superar 100%. A primeira amostra de cada PID começa em zero por não haver diferença anterior. RSS mede páginas residentes, em bytes no CSV e MiB nos gráficos; não representa memória exclusivamente atribuível ao processo nem inclui todo o cache do sistema. Um broker parado aparece sem uso. O processo `load` também é medido para evidenciar custo do gerador; o script Python de orquestração não entra nesses números.

`complete` significa que o roteiro terminou. Ausências e erros não tornam o cenário automaticamente reprovado: os critérios pertencem ao experimento. `failed` ou `interrupted` indicam execução incompleta; taxas baseadas na duração configurada não devem ser usadas para conclusões. O script de figuras rejeita esses resultados. Falha inesperada da recepção ou da gravação também marca o resultado como falho.

## Planejar as comparações

Comece com uma mudança por vez, sempre com novo estado de brokers criado pelo runner:

| Experimento | Variável | Demais parâmetros |
|---|---|---|
| Referência | sem falhas | 2 publishers, 2 subscribers, 3 tópicos, 256 bytes |
| Escala de taxa | 100, 500, 1000, 5000 mensagens/s | mesmos clientes e payload |
| Fanout | 1, 2, 5, 10 subscribers | mesma taxa agregada |
| Payload | 64, 256, 1024, 2048 bytes | mesmos clientes e taxa |
| Concorrência | 1, 2, 4 publishers | mesma taxa agregada |
| Recuperação | sem falha versus kill/retorno | mesma configuração da referência |
| Reinício completo | kill dos três e retorno | mesmos discos, clientes vivos |

Um exemplo para gerar configurações de taxas e executá-las sequencialmente:

```bash
python3 - <<'PY'
import json
from pathlib import Path
import subprocess
base = json.loads(Path('scenarios/baseline.json').read_text())
for rate in (100, 500, 1000, 5000):
    for repeat in range(1, 4):
        name = f'rate-{rate}-rep-{repeat}'
        config = Path('/tmp') / f'dash-{name}.json'
        config.write_text(json.dumps(base | {'rate': rate}))
        subprocess.run(['python3', 'scripts/run_scenario.py', '--config', str(config),
                        '--out', f'results/{name}'], check=True)
PY
```

Passe as execuções desejadas ao script de figuras: `python scripts/plot_results.py results/rate-100-rep-* --out results/report-rate-100`. Cada repetição aparece separadamente no CSV e no gráfico de comparação. O script não calcula intervalos de confiança nem agrega repetições como se fossem mensagens independentes. Para o relatório, calcule média e dispersão **entre execuções** e registre quantas foram realizadas; três repetições iniciais ajudam a detectar variabilidade, mas podem ser insuficientes para inferência estatística.

## Figuras e relatório

O script produz:

- `comparison.csv`: uma linha por execução, com configuração resumida, taxas, ausências, descartes, erros e percentis.
- `comparison.png/.svg`: comparação de publicações/s, p95 e ausências.
- Pasta por execução com `timeseries.png/.svg`: taxa, p95 por janela, CPU e RSS, com eventos demarcados.
- `latency-cdf.png/.svg`: distribuição acumulada das entregas únicas, mostrando ausências no título.
- `report.md`: rascunho com tabela e figuras; acrescente interpretação e metodologia.

Uma estrutura de relatório adequada contém pergunta/hipótese; versão e ambiente; parâmetros e duração de preparação/aquecimento/medição/drain; quantidade de repetições; tabela das taxas e erros; gráficos temporais com eventos; comparação e dispersão entre repetições; discussão das limitações. Para recuperação, examine os dados por tópico e a sequência de entregas antes/depois da falha. Um buraco agregado não mede sozinho o tempo de failover: tráfego em tópicos de outros brokers pode continuar normalmente.

Sempre apresente `publish_errors`, `generator_dropped` e `loss_percent` juntos. A porcentagem de ausência usa somente envios locais com sucesso; ela não conta as publicações que já falharam na API. Um p95 menor durante a queda pode acontecer porque as mensagens lentas não chegaram; não é evidência de melhoria. `delivery_per_second` é fanout, portanto não compare diretamente com publicações/s como se fossem a mesma quantidade.

## Retenção de metadata nos experimentos

O projeto conserva tombstones e tópicos conhecidos sem expiração ou coleta automática, conforme [DECISOES.md](DECISOES.md#retenção-de-tombstones-e-do-diretório-conhecido). Cada mutação durável regrava o checkpoint JSON completo. Esse estado pode aumentar memória/disco, tempo de snapshot e custo de alterações de catálogo.

O runner cria estado novo entre execuções para evitar que históricos diferentes de tópicos confundam uma comparação de taxa, fanout ou payload. Dentro do mesmo cenário, um broker reiniciado usa o disco preservado, exercitando recuperação real. Usar `load` diretamente contra brokers já utilizados mantém seu histórico de tópicos; registre essa diferença ao comparar resultados.

Carga de publicações não equivale a carga de criação/exclusão. O gerador cria seus tópicos na preparação e não executa um ciclo de criação/exclusão durante a medição. Assim, esses cenários não medem crescimento acumulado de tombstones nem sustentam uma conclusão de consumo de metadata limitado. Para investigar esse custo, varie o histórico de tópicos em um experimento separado, registre contagens de conhecidos/excluídos e tamanho dos checkpoints e compare com CPU/RSS e duração das operações. Redução manual dos registros não faz parte do experimento.

## Limites da medição

Brokers, publishers, subscribers e arquivos compartilham a máquina. CPU, scheduler e disco do gerador competem com o middleware. O rastreamento exato mantém registros/amostras em memória proporcional às publicações e entregas, e grava CSV sob coordenação; para cargas grandes, isso pode limitar o próprio instrumento. Use janelas moderadas, observe CPU/RSS do `load` e descartes, e varie os parâmetros gradualmente. A CDF também carrega arquivos em memória para desenhar.

As estatísticas atuais não incluem contadores internos de filas/drops dos brokers, bytes na rede, número exato de mensagens de controle ou profiling de funções. CPU/RSS e entregas são observados de fora, sem introduzir novos endpoints de instrumentação no protocolo. Investigação dessas causas pode usar profiling e instrumentação posterior, mantendo separada a série com instrumentação adicional.

Não há promessa de entrega confiável, replay ou consenso. Os experimentos avaliam o comportamento atual best effort, incluindo convergência do catálogo e recuperação das inscrições. Execute cargas de validação antes de escolher uma matriz longa e não transforme um resultado isolado em limite máximo de capacidade.
