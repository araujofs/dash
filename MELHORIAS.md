# Critérios de evolução

As decisões vigentes estão em [DECISOES.md](DECISOES.md); o trabalho em aberto está em [PROXIMOS_PASSOS_SERVIDOR.md](PROXIMOS_PASSOS_SERVIDOR.md). Este documento reúne critérios para avaliar mudanças, sem transformar limites aceitos em requisitos pendentes.

## Controle TCP

`ReadControlMessage` lê prefixo e corpo com `io.ReadFull` e valida o tamanho antes de alocar. `DecodeControlMessage` recebe o frame completo e valida limite, prefixo e correspondência com os bytes recebidos; `ControlMessage.Encode` retorna erro para payload excedente. A validação também protege chamadas diretas da biblioteca e deve ser preservada.

Não há mudança de contrato necessária para executar os comandos ou recuperar o cluster. Alterar a API pública de decode exige avaliar seus consumidores e manter as garantias de framing descritas em [PROTOCOLOS.md](PROTOCOLOS.md#controle).

## Persistência e retenção

O checkpoint JSON completo e a retenção de tombstones/diretório conhecido são escolhas aceitas para o escopo local. Não há coleta automática planejada como requisito atual. Medições de memória, disco, tamanho de snapshot ou custo de mutação podem fundamentar uma revisão dessas escolhas.

Qualquer redução de registros precisa preservar a exclusão diante de tópicos conhecidos, snapshots atrasados e discos antigos. Apagar por idade, reduzir somente os tombstones ou usar o cursor atual como versão global não atende esse contrato.

## Medição e análise

O gerador, a orquestração e as figuras estão disponíveis. Se os dados não explicarem um gargalo, instrumentação interna ou profiling podem complementar o experimento. O custo adicional deve ser registrado e separado das execuções de referência. A [metodologia](docs/AVALIACAO_DESEMPENHO.md) define o que já é medido e o que fica fora dos números atuais.
