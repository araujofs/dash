#!/usr/bin/env python3
"""Build the project report with black text and colored data series.

Usage: python scripts/build_project_report.py --evidence results/EXECUTION
Requires scripts/requirements-report.txt. The source text and figures are kept
here so that implementation changes and fresh measurements can be reviewed.
"""
import argparse
from collections import Counter
import csv
import datetime as dt
from html import escape
import json
import os
from pathlib import Path
import re
import statistics

# Keep optional plotting caches inside the writable output area.
os.environ.setdefault("MPLCONFIGDIR", "/tmp/dash-report-matplotlib")
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER, TA_JUSTIFY
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import mm
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import (
    BaseDocTemplate, Flowable, Frame, Image, KeepTogether, PageBreak,
    PageTemplate, Paragraph, Spacer, Table, TableStyle,
)


LABELS = {
    "latency-nominal": "L1 - Carga nominal", "latency-fanout": "L2 - Maior fanout",
    "availability-failover": "A1 - Queda de B2",
    "availability-single-survivor": "A2 - Único sobrevivente",
    "recovery-full-restart": "R1 - Reinício completo",
}


def read_rows(path):
    with path.open(newline="") as stream:
        return list(csv.DictReader(stream))


def fmt(value, decimals=2):
    return f"{value:,.{decimals}f}".replace(",", "_").replace(".", ",").replace("_", ".")


class Architecture(Flowable):
    def __init__(self, width):
        super().__init__()
        self.width, self.height = width, 158

    def draw(self):
        c, w = self.canv, self.width
        c.setStrokeColor(colors.black)
        c.setFillColor(colors.black)
        c.setLineWidth(.6)
        def box(x, y, width, title, detail):
            c.rect(x, y, width, 37, fill=0)
            c.setFont("SansBold", 9)
            c.drawCentredString(x+width/2, y+23, title)
            c.setFont("Sans", 7.3)
            c.drawCentredString(x+width/2, y+10, detail)
        box(w*.23, 118, w*.54, "Clientes da aplicação", "TCP: controle e catálogo | UDP: publicações e entregas")
        for i in range(3):
            x = i*w/3+4
            box(x, 48, w/3-8, f"Broker {i+1}", f"TCP {8001+i} | RPC {9001+i} | UDP dinâmico")
            c.line(x+(w/3-8)/2, 85, w/2, 118)
            c.setFont("Mono", 6.8)
            c.drawCentredString(x+(w/3-8)/2, 28, f"state/broker-{i+1}/catalog.json")
            c.line(x+(w/3-8)/2, 48, x+(w/3-8)/2, 37)
        c.setDash(3, 2)
        c.line(w/3-4, 65, w/3+4, 65)
        c.line(2*w/3-4, 65, 2*w/3+4, 65)
        c.setDash()
        c.setFont("Sans", 7.3)
        c.drawCentredString(w/2, 7, "RPC replica metadata. O caminho de dados não faz relay entre brokers.")


def figures(evidence, acceptance, destination):
    destination.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 9,
        "text.color": "black", "axes.labelcolor": "black", "axes.edgecolor": "black",
        "xtick.color": "black", "ytick.color": "black", "savefig.facecolor": "white"})
    def save(fig, name):
        fig.savefig(destination / f"{name}.png", dpi=180)
        fig.savefig(destination / f"{name}.svg")
        plt.close(fig)
    fig, axes = plt.subplots(1, 2, figsize=(9.3, 3.0), layout="constrained")
    for label, condition, marker, color in [("L1", "latency-nominal", "o", "#0072B2"),
                                           ("L2", "latency-fanout", "s", "#D55E00")]:
        values = sorted((r for r in acceptance["runs"] if r["condition"] == condition), key=lambda r: r["repeat"])
        for ax, key, threshold in [(axes[0], "p95_ms", 10), (axes[1], "p99_ms", 25)]:
            ax.plot([r["repeat"] for r in values], [r[key] for r in values], color=color,
                    linestyle="-" if label == "L1" else "--", marker=marker, label=label)
            ax.set(xticks=[1, 2, 3], xlabel="Repetição", ylabel=key.replace("_ms", "")+" (ms)")
            ax.set_yscale("log")
            ax.axhline(threshold, color="0.4", linestyle=":", linewidth=.8)
            ax.grid(axis="y", color="0.85", linewidth=.4)
            ax.legend(frameon=False)
    save(fig, "latency")
    for condition in ("availability-failover", "availability-single-survivor", "recovery-full-restart"):
        run = next(r for r in acceptance["runs"] if r["condition"] == condition and r["repeat"] == 1)
        root = evidence / run["directory"]
        ready = json.loads((root / "load" / "ready.json").read_text())
        homes = {route["LogicalID"]: route["HomeBrokerID"] for route in ready["initial_routes"]}
        counts = Counter()
        successes = {r["sequence"] for r in read_rows(root / "load" / "publications.csv") if r["success"] == "true"}
        for row in read_rows(root / "load" / "deliveries.csv"):
            if row["duplicate"] == "false" and row["sequence"] in successes:
                slot = int(float(row["elapsed_seconds"])*2)
                counts[(slot, homes[row["logical_id"]])] += 1
        fig, axes = plt.subplots(3, 1, figsize=(9.3, 4.0), sharex=True, layout="constrained")
        for broker, ax in enumerate(axes, 1):
            x = [slot*.5 for slot in range(48)]
            rates = [counts[(slot, broker)]/.5 for slot in range(48)]
            ax.step(x, rates, where="post", color=("#0072B2", "#D55E00", "#009E73")[broker-1], linewidth=1.2)
            ax.set_ylabel(f"Origem B{broker}\nentregas/s", fontsize=8)
            ax.grid(axis="y", color="0.85", linewidth=.4)
            ax.set_ylim(0, max(1, max(rates))*1.15)
            for event in run["events"]:
                t = float(event["actual_seconds"])
                ax.axvline(t, color="#B23A33" if event["action"] == "kill" else "#32704C",
                           linestyle="--" if event["action"] == "kill" else ":", linewidth=.8)
        axes[0].set_title("Repetição 1: entregas agrupadas pelo broker original do tópico", fontsize=9)
        axes[-1].set_xlabel("Tempo de medição (s); tracejado: queda; pontilhado: início do retorno")
        axes[-1].set_xlim(0, 24)
        save(fig, condition)


def build(args):
    evidence = args.evidence.resolve()
    manifest = json.loads((evidence / "matrix.json").read_text())
    acceptance = json.loads((evidence / "acceptance.json").read_text())
    if not acceptance["complete"]:
        raise ValueError("A report requires the complete evidence matrix")
    if manifest["repetitions"] != 3:
        raise ValueError("This report layout requires three repetitions per condition")
    tests = (evidence / "tests.log").read_text()
    if "--- FAIL:" in tests or "WARNING: DATA RACE" in tests or not manifest.get("checks", {}).get("race_tests"):
        raise ValueError("The functional evidence contains failing tests")
    for name in ("TestAvailabilitySingleSurvivorServesAllOriginalTopics",
                 "TestBestEffortControlledPacketLossDoesNotReplayAfterRecovery",
                 "TestBestEffortSlowSubscriberRetainsNewestMessagesAfterOverflow",
                 "TestPersistentThreeBrokerRecoveryWithLiveClients"):
        if f"--- PASS: {name}" not in tests:
            raise ValueError(f"Missing functional evidence: {name}")
    assets = evidence / "report-figures"
    figures(evidence, acceptance, assets)
    fontdir = Path("/usr/share/fonts/TTF")
    for name, filename in [("Serif", "DejaVuSerif.ttf"), ("SerifBold", "DejaVuSerif-Bold.ttf"),
                           ("Sans", "DejaVuSans.ttf"), ("SansBold", "DejaVuSans-Bold.ttf"),
                           ("Mono", "DejaVuSansMono.ttf")]:
        pdfmetrics.registerFont(TTFont(name, str(fontdir / filename)))
    pdfmetrics.registerFontFamily("Serif", normal="Serif", bold="SerifBold")
    pdfmetrics.registerFontFamily("Sans", normal="Sans", bold="SansBold")
    width, height = A4
    margin = 20*mm
    usable = width-2*margin
    styles = {
        "body": ParagraphStyle("body", fontName="Serif", fontSize=9.6, leading=14.1,
                               alignment=TA_JUSTIFY, textColor=colors.black, spaceAfter=8),
        "h1": ParagraphStyle("h1", fontName="SansBold", fontSize=18, leading=23, spaceAfter=14,
                             textColor=colors.black),
        "h2": ParagraphStyle("h2", fontName="SansBold", fontSize=11, leading=15, spaceBefore=9,
                             spaceAfter=6, textColor=colors.black, keepWithNext=True),
        "small": ParagraphStyle("small", fontName="Sans", fontSize=7.4, leading=10.4,
                                textColor=colors.black, spaceAfter=7),
        "cell": ParagraphStyle("cell", fontName="Sans", fontSize=8, leading=11, textColor=colors.black),
        "cellhead": ParagraphStyle("cellhead", fontName="SansBold", fontSize=8, leading=11, textColor=colors.black),
        "mono": ParagraphStyle("mono", fontName="Mono", fontSize=7, leading=11,
                               textColor=colors.black, spaceAfter=6),
    }
    story = []
    def p(text, style="body"):
        story.append(Paragraph(text, styles[style]))
    def section(number, title):
        if story:
            story.append(PageBreak())
        p(f"{number:02d}  {title}", "h1")
    def h(text):
        p(text, "h2")
    def table(headers, data, widths):
        content = [[Paragraph(str(value), styles["cellhead"]) for value in headers]]
        content += [[Paragraph(str(value), styles["cell"]) for value in row] for row in data]
        tab = Table(content, colWidths=[usable*f for f in widths], repeatRows=1, hAlign="LEFT")
        tab.setStyle(TableStyle([
            ("VALIGN", (0, 0), (-1, -1), "TOP"),
            ("LINEABOVE", (0, 0), (-1, 0), .8, colors.black),
            ("LINEBELOW", (0, 0), (-1, 0), .6, colors.black),
            ("LINEBELOW", (0, -1), (-1, -1), .6, colors.black),
            ("LINEBELOW", (0, 1), (-1, -2), .25, colors.black),
            ("TOPPADDING", (0, 0), (-1, -1), 6), ("BOTTOMPADDING", (0, 0), (-1, -1), 6),
            ("LEFTPADDING", (0, 0), (-1, -1), 5), ("RIGHTPADDING", (0, 0), (-1, -1), 5),
        ]))
        story.extend([tab, Spacer(1, 9)])
    def figure(name, caption, ratio):
        story.append(Image(str(assets / f"{name}.png"), width=usable, height=usable*ratio))
        p(caption, "small")
    def runs(condition):
        return sorted([r for r in acceptance["runs"] if r["condition"] == condition], key=lambda r: r["repeat"])
    def numeric_rows(condition, keys):
        return [[r["repeat"]]+[fmt(r[key]) if isinstance(r[key], float) else r[key] for key in keys] for r in runs(condition)]
    def passed(condition):
        values = runs(condition)
        return f"{sum(r['accepted'] for r in values)}/{len(values)}"
    first = evidence / manifest["executions"][0]["directory"]
    env = json.loads((first / "environment.json").read_text())
    config = json.loads((first / "load" / "config.json").read_text())
    cpu = re.search(r"model name\s*:\s*(.*)", env["cpuinfo"])
    mem = re.search(r"MemTotal:\s*(\d+)", env["meminfo"])
    nominal, fanout = runs("latency-nominal"), runs("latency-fanout")
    accepted_count = sum(r["accepted"] for r in acceptance["runs"])
    measured_date = dt.datetime.fromisoformat(manifest["created_at"]).date().isoformat()

    section(1, "DASH: relatório técnico do projeto")
    p("Implementação e validação de um middleware de publicação e assinatura", "h2")
    p(f"Revisão de referência: {manifest['revision'][:12]}. Evidências coletadas em {measured_date}. "
      "Este relatório descreve os mecanismos de implementação e apresenta uma avaliação "
      "experimental dos objetivos de disponibilidade, latência e semântica de entrega.")
    h("Resumo")
    p("O DASH organiza três brokers locais que compartilham metadata e atendem clientes por uma "
      "biblioteca Go. TCP transporta controle e catálogo; UDP transporta publicações e entregas. "
      "A implementação prioriza a continuidade por sobreviventes e evita confirmações de entrega "
      "no caminho de dados. O catálogo é persistente; os payloads das mensagens não são.")
    p("A expressão <b>baixa confiabilidade</b> designa, neste documento, um contrato de entrega "
      "<b>best effort</b>: mensagens podem se perder, não há ACK de aplicação por publicação, "
      "retransmissão automática, replay durável ou garantia de ordem global. Perdas não são um "
      "objetivo a maximizar; o que se verifica é a coerência desse contrato com o comportamento observado.")
    table(["Objetivo", "Evidência usada", "Resultado"], [
        ["Latência reduzida", "p95/p99 ponta a ponta em duas cargas, três repetições por carga.",
         f"L1: {passed('latency-nominal')}; L2: {passed('latency-fanout')} nos critérios locais."],
        ["Disponibilidade diante de falhas", "Queda de B2 e queda de B1+B2; entrega por tópico e por destinatário antes do retorno dos originais.",
         f"A1: {passed('availability-failover')}; A2: {passed('availability-single-survivor')}."],
        ["Recuperação persistente", "Reinício dos três processos com discos preservados e clientes vivos.",
         f"R1: {passed('recovery-full-restart')}."],
        ["Entrega best effort", "Descarte controlado de 10/40 datagramas e saturação da fila de 50 posições.",
         "Testes funcionais aprovados; perdas e ausência de replay observadas."],
    ], [.24, .53, .23])
    p(f"A matriz contém 15 execuções completas; {accepted_count}/15 atenderam aos critérios experimentais "
      "de suas condições. Esses critérios tornam a avaliação verificável, mas não constituem uma "
      "garantia universal de capacidade, prazo de recuperação ou disponibilidade mensal.")
    p("Escopo: falhas de processos em um único host Linux, rede loopback e discos preservados. "
      "Não foram avaliadas falha física da máquina, perda de disco, rede entre hosts ou partições reais.", "small")

    section(2, "Arquitetura e responsabilidades")
    story.append(Architecture(usable))
    p("Figura 1. Separação entre controle, dados e persistência. As conexões dos clientes são diretas "
      "aos brokers conhecidos; a figura não representa um encaminhador central.", "small")
    table(["Componente", "Responsabilidade e implementação"], [
        ["client/", "Mantém sessões TCP, catálogos por origem, rotas compostas, socket UDP e inscrições desejadas. Resolve o destino e envia diretamente ao broker selecionado."],
        ["server/", "Mantém índices de clientes e tópicos, atende controle TCP, valida publicações UDP, distribui cópias e reconcilia hospedagens por RPC."],
        ["message/ e consts/", "Compartilham operações, codecs, limites de enquadramento, cursores e preferência determinística de destino."],
        ["internal/loadtest/", "Gera carga em taxa aberta pela API pública e registra publicações, entregas, erros, percentis e atraso do gerador."],
        ["cmd/ e scripts/", "Inicializam processos, aplicam falhas programadas e produzem dados brutos e análise reproduzível."],
    ], [.25, .75])
    h("Separação de conhecimento e hospedagem")
    p("Conhecer um tópico remoto não o instala automaticamente como tópico local. O broker "
      "armazena fatos conhecidos para reconstrução, mas só atende o tópico quando existe uma "
      "hospedagem local criada, recuperada do disco ou assumida pelo reconciliador. As publicações "
      "não são replicadas entre brokers.")
    h("Identidades com escopos diferentes")
    p("BrokerID é um uint16 estável e não nulo. TopicID é um uint16 local, reutilizável e sujeito a "
      "mudança após transferência. ClientID é um uint64 da sessão no broker. O <b>LogicalID</b> aleatório "
      "identifica o tópico durante falhas e reinícios; HomeBrokerID preserva o original e OwnerName "
      "preserva a propriedade. As rotas e os testes de recuperação usam LogicalID, não somente nome ou ID local.")
    p("Rastreabilidade: server/server.go, server/topic.go, client/client.go, message/topic_destination.go; "
      "docs/DECISOES.md e docs/BIBLIOTECA.md.", "small")

    section(3, "Fluxos de controle e de dados")
    h("Conexão, criação e inscrição")
    p("Ao conectar, o cliente abre seu socket UDP e sessões TCP a partir dos seeds. IDENTIFY associa "
      "o nome a um ID de sessão. REGISTER_UDP registra a porta de recepção, combinada ao IP observado "
      "no TCP. A sincronização inicial obtém endpoints e catálogos das origens alcançáveis.")
    p("CreateTopic seleciona o broker disponível com menos tópicos na visão do cliente; o menor ID "
      "desempata. O broker trata ADD, persiste o catálogo e responde com TopicID, LogicalID e cursor. "
      "A criação só retorna sucesso após o cliente aplicar a revisão correspondente e conhecer a rota. "
      "Se a confirmação foi recebida, mas a espera pela rota falhou, LogicalID é devolvido com erro; "
      "a aplicação deve preservá-lo, pois repetir ADD pode criar outro tópico.")
    p("SUB e UNSUB usam a sessão identificada, o ID local e LogicalID. O cliente conserva a intenção "
      "de inscrição e a refaz quando a rota ou a sessão muda. Essa intenção fica na memória do cliente, "
      "não no checkpoint do broker.")
    h("Publicação no caminho usual")
    p("Publish consulta a rota em cache e a sessão do destino; resolve o endereço UDP e chama "
      "WriteToUDP. Uma rota conhecida não exige buscar o catálogo antes de cada publicação. O broker "
      "aceita SEND somente se ClientID estiver cadastrado e TopicID corresponder ao LogicalID atual. "
      "Ele produz FORWARDING, preenche o nome pelo cadastro e enfileira uma cópia por inscrito.")
    table(["Formato", "Campos na ordem de transmissão"], [
        ["Controle TCP", "Tamanho do corpo (4 bytes), operação (1), tópico (2), payload de até 256 bytes. Total máximo: 263 bytes."],
        ["UDP SEND", "Operação (1), tópico (2), ClientID (8), tamanho do LogicalID (1), LogicalID (L), payload de até 2048 bytes."],
        ["UDP FORWARDING", "Operação (1), tópico (2), ClientID (8), tamanho do nome (1), tamanho do LogicalID (1), nome (N), LogicalID (L), payload."],
    ], [.24, .76])
    p("Campos numéricos dos headers próprios usam Big Endian. TCP usa io.ReadFull e valida o "
      "comprimento, pois uma leitura não corresponde necessariamente a uma mensagem. UDP preserva "
      "fronteiras de datagramas; seu codec limita o payload, e os comandos rejeitam excesso antes do envio. "
      "Sucesso de WriteToUDP confirma aceitação local, sem confirmar processamento ou entrega remota.")
    p("Rastreabilidade: client/client.go (Connect, CreateTopic, Publish, Subscribe), server/tcp.go, "
      "server/udp.go e message/data_message.go; docs/PROTOCOLOS.md.", "small")

    section(4, "Catálogo e sincronização incremental")
    h("Estado separado por origem")
    p("Cada broker anuncia aos clientes suas hospedagens locais, exclusões duráveis conhecidas e "
      "endpoints de descoberta. O cliente mantém uma base por origem e compõe suas rotas a partir de "
      "anúncios utilizáveis nas conexões atuais. Uma criação no B2 pode ser aprendida diretamente "
      "dele, sem aguardar propagação para B1 por RPC. Tombstones aprendidos prevalecem sobre hospedagens.")
    table(["Elemento", "Semântica"], [
        ["Origin", "Identifica o broker cujo histórico está sendo acompanhado."],
        ["Generation", "Distingue uma execução do histórico. Um novo servidor após reinício tem uma geração nova."],
        ["Revision", "Última alteração aplicada integralmente naquela origem e geração; não é uma versão global."],
        ["Offset", "Posição em bytes de uma transferência fragmentada; não substitui a revisão aplicada."],
    ], [.23, .77])
    h("Push, deltas e snapshots")
    p("UPD_META transporta mudanças do catálogo. GET_META atende bootstrap, recuperação explícita, "
      "origens sem base válida e prontidão de criações. Uma notificação pode chegar intercalada com "
      "a resposta de uma consulta; o leitor TCP distingue os dois fluxos. Lotes completos são validados "
      "antes da instalação e avançam apenas o cursor da origem correspondente.")
    p("Os journals em memória retêm, por padrão, até 4096 alterações ou 4 MiB. Quando a base expirou, "
      "a geração é incompatível ou o delta deixa de ser vantajoso, usa-se snapshot. O snapshot fixa uma "
      "revisão, é montado separadamente e instalado integralmente; deltas posteriores completam a atualização.")
    h("Dois transportes para metadata")
    p("Entre brokers, net/rpc usa Gob em listener TCP dedicado, com blocos de até 16 KiB antes do "
      "envelope RPC. Para clientes, RouteBatch e RoutePage usam Protobuf paginado em payloads de até "
      "256 bytes, com remontagem limitada a 64 MiB. Os históricos RPC e de rotas possuem gerações "
      "independentes, embora compartilhem o tipo de cursor. Reconciliação periódica recupera notificações perdidas.")
    h("Atualização sem polling integral no caminho de dados")
    p("Pushes que avançam o catálogo acordam a manutenção das inscrições. RetryInterval tenta "
      "descoberta e reconexão; HealthInterval envia PING para detectar sessões sem resposta. A biblioteca "
      "usa por padrão 250 ms, 2 s e Timeout de 2 s, respectivamente. Essas atividades explicam parte "
      "do tempo de recuperação observado, além dos tempos de detecção dos brokers.")
    p("Rastreabilidade: server/metadata.go, server/route_history.go, server/rpc.go, client/catalog.go "
      "e client/control.go. Testes de cursores, lotes e leitura intercalada complementam os ensaios de falha.", "small")

    section(5, "Persistência e integridade do catálogo")
    h("Checkpoint local versionado")
    p("Cada broker persistente mantém catalog.json em diretório próprio. A biblioteca padrão de Go "
      "serializa versão, identidade do broker, hospedagens, tópicos conhecidos e tombstones. O carregamento "
      "valida versão, identidade e relações entre os registros; dados inválidos causam erro, sem apagar "
      "silenciosamente o estado. catalog.lock usa flock para impedir duas instâncias sobre a mesma base.")
    table(["Persistido", "Somente em memória"], [
        ["LogicalID, nome e propriedade", "Payloads, filas e mensagens em trânsito"],
        ["Broker original e hospedagens", "Sockets TCP/UDP e IDs de sessão"],
        ["Diretório de tópicos conhecidos", "Inscrições de rede do broker"],
        ["Tombstones de exclusão", "Journals, gerações e snapshots de transferência"],
    ], [.5, .5])
    h("Instalação e confirmação")
    p("A gravação segue uma sequência explícita: serializar o estado; escrever temporário no mesmo "
      "diretório; executar Sync no arquivo; fechar; instalar por Rename; executar Sync no diretório. "
      "Criações, exclusões e alterações duráveis só são confirmadas após gravação local. Fatos "
      "aprendidos por RPC também são persistidos antes do avanço do cursor aplicado.")
    p("A confirmação local não equivale a replicação síncrona nos três membros. Uma falha após Rename "
      "pode deixar incerto o resultado visto pelo chamador. O armazenamento bloqueia novas mutações "
      "duráveis até reabrir a base; a recuperação determina qual checkpoint foi instalado.")
    h("Exclusão e retorno de cópias antigas")
    p("Excluir um tópico cria um tombstone por LogicalID. Se um broker voltar com disco anterior à "
      "exclusão, o tombstone aprendido dos sobreviventes impede a ressurreição após convergência. "
      "Liberar uma hospedagem no failback não exclui o tópico. O diretório conhecido e os tombstones "
      "são conservados sem coleta automática, pois remover apenas a exclusão permitiria reconstrução indevida.")
    h("Custos assumidos")
    p("Cada mutação durável regrava o JSON completo. Memória, disco, carregamento e snapshots podem "
      "crescer com o histórico de criações e exclusões. Publicar mais mensagens não aumenta esse "
      "histórico. Os cenários de carga deste relatório usam tópicos fixos e não medem esse crescimento. "
      "Reiniciar recupera o estado local antes do atendimento, mas não implica convergência imediata do cluster.")
    p("Rastreabilidade: server/persistence.go e server/persistence_test.go. O teste "
      "TestPersistentThreeBrokerRecoveryWithLiveClients verifica discos preservados, nova geração, "
      "clientes vivos e propagação de exclusões a um broker atrasado.", "small")

    section(6, "Disponibilidade e concorrência")
    h("Detecção, eleição de destino e retorno")
    p("O runtime acompanha a última sincronização bem-sucedida de cada peer. Após FailoverAfter, "
      "o reconciliador pode deixar de considerar o peer disponível. A escolha de hospedagem prefere "
      "HomeBrokerID; sem o original, rendezvous hashing calcula uma pontuação SHA-256 para "
      "LogicalID/ID-do-broker e escolhe a maior, com menor ID como desempate. Clientes e brokers "
      "compartilham a função, mas o cliente só seleciona hospedagens efetivamente anunciadas.")
    p("Um sobrevivente aloca um ID local, preserva identidade e propriedade, persiste a hospedagem e "
      "anuncia a rota. O cliente refaz identificação, registro UDP e inscrições desejadas no destino. "
      "No retorno do original, o substituto só libera sua hospedagem após observar o destino preferido "
      "anunciando o mesmo LogicalID. Isso evita liberar a cópia antes de existir anúncio do destino.")
    h("Disponibilidade sem maioria")
    p("A decisão não exige quórum. Um único membro pode assumir tópicos e atender novas criações. "
      "Essa escolha favorece continuidade diante de falhas de processos; em partições de rede, visões "
      "diferentes podem produzir donos simultâneos. Não há consenso forte ou exclusividade global de dono. "
      "Disponibilidade do serviço, confiabilidade da entrega e consistência da metadata são propriedades distintas.")
    h("Concorrência e isolamento de destinatários")
    p("Cada um dos três canais UDP do broker possui uma goroutine de leitura. Para cada destinatário "
      "há buffer limitado a 50 mensagens e no máximo uma goroutine de envio. Leitores enfileiram sem "
      "esperar a transmissão de cada inscrito. Quando a fila enche, a mensagem mais antiga é descartada. "
      "Um canal de sinalização de capacidade 1 acorda o consumidor; os dados permanecem na fila, "
      "portanto notificações podem ser agrupadas.")
    p("Mutexes protegem índices e filas; requisições e escritas de controle são serializadas por sessão. "
      "Contextos, deadlines e WaitGroup coordenam o encerramento. Server.Run reúne TCP, UDP e RPC; "
      "cancelamento ou falha de serviço encerra o conjunto. O caminho de publicação não grava o payload "
      "em disco nem espera ACK dos inscritos, reduzindo trabalho síncrono, mas aceitando perda.")
    table(["Parâmetro", "Nesta matriz", "Padrão do broker direto"], [
        ["SyncInterval", "500 ms", "5 s"], ["Timeout RPC", "500 ms", "2 s"],
        ["FailoverAfter", "1,5 s", "3 × SyncInterval (15 s)"],
    ], [.4, .27, .33])
    p("Esses parâmetros não são um prazo garantido de recuperação. Detecção do cliente, timeouts, "
      "persistência e reconciliação também influenciam a interrupção. Fontes: server/failover.go, "
      "server/client.go, server/udp.go e message/topic_destination.go.", "small")

    section(7, "Metodologia e critérios experimentais")
    table(["Item", "Condição registrada"], [
        ["Processador", escape(cpu.group(1).strip()) if cpu else "Ver environment.json"],
        ["Memória e CPUs", f"{fmt(int(mem.group(1))/2**20)} GiB visíveis; {env['cpu_count']} CPUs lógicas; afinidade com {len(env['cpu_affinity'])} CPUs."],
        ["Plataforma", escape(env["platform"])],
        ["Ferramentas", escape(config["build"]["GoVersion"])+"; Python "+escape(env["python"].split()[0])+"; rede 127.0.0.1."],
        ["Repetições", "Três por condição, ordem variada com seed 20261210; 15 execuções sequenciais."],
    ], [.25, .75])
    p("O gerador usa a API pública e taxa aberta, sem esperar a entrega para liberar a próxima mensagem. "
      "Todos os subscribers acompanham todos os tópicos. Cada execução cria discos separados, prepara "
      "rotas e inscrições, aquece por 2 s, mede por 20 ou 24 s e aguarda 2 s de drain. Payload total: "
      "256 bytes, dos quais 32 identificam execução, publisher, sequência e timestamp. Fila do gerador: "
      "64 por publisher; atraso máximo de programação: 100 ms.")
    table(["Objetivo", "Critério declarado antes da medição"], [
        ["L1/L2: latência", "p95 ≤ 10 ms e p99 ≤ 25 ms; cobertura de entregas ≥ 99% das oportunidades programadas; descartes do gerador ≤ 0,1%."],
        ["A1/A2: recuperação", "Antes de qualquer original retornar: cada tópico afetado e cada subscriber recebem ≥ 80% do alvo em duas janelas consecutivas de 1 s."],
        ["A1/A2: continuidade", "Nas janelas inteiras entre as quedas e o primeiro retorno, cada tópico não afetado e cada subscriber mantêm ≥ 80% do alvo nominal."],
        ["R1: reinício", "Após o último start, todos os LogicalIDs originais atingem o mesmo critério de duas janelas; clientes da carga permanecem vivos."],
        ["Best effort", "Teste controlado aceita 40 envios, descarta 10 no relay de teste e recebe exatamente 30; recuperação de metadata não reproduz as perdas na janela observada."],
    ], [.26, .74])
    p("Os limites de latência e cobertura são <b>critérios locais desta avaliação</b>, escolhidos para "
      "tornar as hipóteses verificáveis; não foram extraídos de um SLA anterior. Cobertura = entregas "
      "únicas de envios com sucesso / (mensagens programadas × subscribers). Ela inclui o efeito "
      "de erros e descartes na oportunidade de entrega, mas não equivale a uptime mensal.")
    p("Latência ponta a ponta usa relógio monotônico no mesmo processo: início de Publish até Receive. "
      "Percentis usam nearest rank e incluem só primeiras entregas de envios bem-sucedidos. Mensagens "
      "ausentes não entram com latência zero. O atraso de programação é medido separadamente.", "small")

    section(8, "Testes funcionais orientados a requisitos")
    p("A suíte é executada com go test -race -count=1 -v ./... e go vet ./.... Os testes abaixo usam "
      "assertivas sobre entrega, identidade e recuperação; logs de execução ficam em tests.log. "
      "Os prazos usados para encerrar testes são limites de segurança do teste, não benchmarks de latência.")
    table(["Teste e estímulo", "Critério e evidência"], [
        ["<b>Novo: único sobrevivente</b><br/>Interromper B1 e B2 com um tópico original em cada broker.",
         "Os mesmos clientes recebem nos três LogicalIDs através de B3. Também criam, inscrevem e recebem em um tópico novo sem maioria. Aprovado."],
        ["<b>Novo: perda UDP controlada</b><br/>Relay exclusivo do teste descarta uma publicação a cada quatro.",
         "40 Publish retornam sucesso; relay observa 40; receptor obtém exatamente as 30 não descartadas. Após Recover, uma mensagem nova chega; não aparece replay em 200 ms. Aprovado."],
        ["<b>Novo: destinatário parado</b><br/>Inserir 67 mensagens numa fila com capacidade 50, sem consumo.",
         "As 17 mais antigas desaparecem; as 50 mais recentes saem em ordem. O backlog permanece limitado. Aprovado."],
        ["<b>Recuperação persistente</b><br/>Falha parcial, exclusão com original offline e reinício dos três.",
         "Identidades e origens preservadas, inscrições retomadas, geração renovada e tombstone aprendido e salvo no broker atrasado. Aprovado."],
        ["<b>Failover e failback automáticos</b><br/>Parar e devolver o broker original com ID local ocupado.",
         "Entrega antes, durante a substituição e após o retorno; LogicalID preservado apesar de remapeamento de TopicID; exclusão não ressuscita. Aprovado."],
    ], [.4, .6])
    h("Por que o teste de perda é determinístico")
    p("Perda acidental em loopback não é uma demonstração reproduzível de semântica best effort. "
      "O relay existe apenas no teste e preserva o controle TCP; ele descarta dez datagramas SEND antes "
      "de chegarem ao broker. As identidades e payloads das trinta entregas restantes são conferidos "
      "individualmente. Os 25% de perda são uma condição injetada, não uma taxa de perda natural do DASH.")
    h("Verificação da própria análise")
    p("Três testes Python verificam que tráfego saudável não mascara um tópico indisponível, que a "
      "recuperação depende de todos os destinatários e de duas janelas estáveis, e que divergências "
      "entre CSV e resumo impedem conclusões. O teste interativo de buffer é excluído da execução "
      "automática; seu skip é intencional.")
    p("Fontes: server/requirements_test.go, server/buffer/best_effort_test.go, "
      "server/cluster_recovery_test.go, server/failover_test.go e scripts/test_analyze_requirements.py.", "small")

    section(9, "Resultados de latência e carga")
    p("L1 usa 1.000 publicações/s, quatro publishers, quatro subscribers e seis tópicos: "
      "4.000 entregas/s nominais. L2 usa 3.000 publicações/s, quatro publishers, oito subscribers "
      "e seis tópicos: 24.000 entregas/s nominais. L2 aumenta taxa e fanout simultaneamente para "
      "verificar uma condição mais exigente; não isola o efeito causal de cada variável.")
    figure("latency", "Figura 2. Cada ponto representa uma execução independente. Eixos verticais em "
           "escala logarítmica; linhas pontilhadas indicam p95 de 10 ms e p99 de 25 ms. Não se agregam amostras de repetições diferentes.", 3/9.3)
    data = []
    for label, selected in [("L1", nominal), ("L2", fanout)]:
        for r in selected:
            data.append([f"{label} / {r['repeat']}", fmt(r['p50_ms'], 3), fmt(r['p95_ms'], 3), fmt(r['p99_ms'], 3),
                         fmt(r['coverage_percent'], 3), f"{r['publish_errors']} / {r['generator_dropped']}"])
    table(["Condição / rep.", "p50 ms", "p95 ms", "p99 ms", "Cobertura %", "Erros / desc."], data,
          [.2, .14, .14, .14, .19, .19])
    h("Interpretação")
    p(f"O p95 ficou entre {fmt(min(r['p95_ms'] for r in nominal),3)} e {fmt(max(r['p95_ms'] for r in nominal),3)} ms em L1, "
      f"e entre {fmt(min(r['p95_ms'] for r in fanout),3)} e {fmt(max(r['p95_ms'] for r in fanout),3)} ms em L2. "
      f"A aceitação foi de {passed('latency-nominal')} e {passed('latency-fanout')}, respectivamente. "
      "Esses números descrevem entregas observadas no ambiente registrado e devem ser lidos junto "
      "com a cobertura, os erros da API e os descartes do gerador.")
    p("Não existe uma implementação TCP equivalente no experimento. Portanto, os resultados "
      "sustentam latência reduzida nesta configuração; não quantificam ganho causado por UDP nem "
      "demonstram superioridade sobre outros middlewares.")

    section(10, "A1: falha de um broker")
    p("Com 1.000 publicações/s, quatro publishers, quatro subscribers e seis tópicos, o runner envia "
      "SIGKILL ao B2 em 5 s e inicia o mesmo ID/diretório em 14 s. Dois tópicos têm B2 como original. "
      "O objetivo é observar sua recuperação enquanto B2 permanece desligado, sem confundir a "
      "continuidade dos tópicos de B1/B3 com a recuperação dos tópicos afetados.")
    figure("availability-failover", "Figura 3. Exemplo da repetição 1, sem seleção pela melhor execução. "
           "A origem é a identidade original do tópico, não uma medição direta do broker que entregou cada pacote.", 4/9.3)
    table(["Rep.", "Recuperação confirmada*", "Mín. não afetados", "Erros API", "Ausentes**"], [
        [r["repeat"], "Não observada" if r.get("recovery_confirmed_seconds_after_failure") is None else fmt(r["recovery_confirmed_seconds_after_failure"])+" s",
         fmt(r["unaffected_minimum_window_coverage_percent"])+"%", r["publish_errors"], r["missing"]]
        for r in runs("availability-failover")], [.1, .3, .24, .16, .2])
    p("*Tempo desde o último kill efetivo até o fim da primeira sequência de duas janelas de 1 s "
      "que satisfaz o critério em cada tópico afetado e subscriber. Inclui alinhamento de janela e "
      "confirmação, portanto não é o instante exato da primeira entrega. **Ausentes após drain, "
      "considerando somente envios locais com sucesso.", "small")
    h("Conclusão do ensaio")
    p(f"A1 atendeu aos critérios em {passed('availability-failover')} execuções. A recuperação só é "
      "aceita se confirmada antes do primeiro start do original. A continuidade dos demais tópicos "
      "é verificada por destinatário em todas as janelas inteiras entre falha e retorno. O ensaio "
      "avalia disponibilidade diante de falha abrupta de processo; não representa entrega ininterrupta.")
    p("Após o retorno, o analisador exige duas janelas estáveis para todos os LogicalIDs originais. "
      "O retorno da hospedagem ao original e o remapeamento de TopicID são conferidos de forma "
      "direta no teste funcional de failback.")

    section(11, "A2: operação com um sobrevivente")
    p("B1 e B2 recebem SIGKILL em 5 s, em comandos sequenciais próximos. B3 permanece vivo. "
      "B1 retorna em 14 s e B2 em 15 s. A carga é a mesma de A1. Quatro dos seis tópicos perdem "
      "seu original; os outros dois já pertencem a B3. O objetivo é testar continuidade sem quórum, "
      "inclusive nos tópicos originalmente hospedados nos processos interrompidos.")
    figure("availability-single-survivor", "Figura 4. Repetição 1. Entregas dos grupos B1 e B2 antes de "
           "qualquer retorno são evidência de atendimento por sobrevivência; o teste funcional confirma explicitamente as rotas em B3.", 4/9.3)
    table(["Rep.", "Recuperação confirmada", "Mín. tópicos B3", "Erros API", "Desc. gerador"], [
        [r["repeat"], "Não observada" if r.get("recovery_confirmed_seconds_after_failure") is None else fmt(r["recovery_confirmed_seconds_after_failure"])+" s",
         fmt(r["unaffected_minimum_window_coverage_percent"])+"%", r["publish_errors"], r["generator_dropped"]]
        for r in runs("availability-single-survivor")], [.1, .3, .24, .16, .2])
    h("Conclusão do ensaio")
    p(f"A2 atendeu aos critérios em {passed('availability-single-survivor')} execuções. "
      "O teste funcional complementar usa os mesmos objetos cliente antes e depois das duas falhas, "
      "confere entrega nos três tópicos originais através de B3 e cria um tópico novo nessa condição. "
      "A demonstração é mais forte que verificar apenas se um processo continua aberto.")
    p("Atender sem maioria envolve uma contrapartida de consistência. Os resultados não provam "
      "comportamento correto sob partição real da rede nem dono global exclusivo. Dois grupos "
      "isolados podem anunciar hospedagens concorrentes; essa condição está fora dos ensaios locais de processo.")

    section(12, "R1: reinício completo e persistência")
    p("Os três brokers recebem SIGKILL em 5 s. B1, B2 e B3 são iniciados novamente em 11, 12 e 13 s, "
      "cada um com o mesmo diretório de dados. Publishers e subscribers permanecem vivos. "
      "Esse caso verifica recuperação após indisponibilidade total; não demonstra disponibilidade "
      "durante o intervalo em que nenhum broker atende.")
    figure("recovery-full-restart", "Figura 5. Repetição 1. Ausência de entregas durante a parada total "
           "é esperada. Após o retorno, são verificadas entregas nos mesmos LogicalIDs e em todos os subscribers.", 4/9.3)
    table(["Rep.", "Confirmação após último start*", "Erros API", "Desc. gerador", "Ausentes"], [
        [r["repeat"], "Não observada" if r.get("restart_confirmed_seconds_after_last_start") is None else fmt(r["restart_confirmed_seconds_after_last_start"])+" s",
         r["publish_errors"], r["generator_dropped"], r["missing"]]
        for r in runs("recovery-full-restart")], [.1, .36, .18, .18, .18])
    p("*Fim das primeiras duas janelas estáveis para todos os tópicos e subscribers, contadas "
      "após o último start efetivo. A entrega pode ter voltado antes desse marco.", "small")
    h("Conclusão do ensaio")
    p(f"R1 atendeu aos critérios em {passed('recovery-full-restart')} execuções. Os CSVs relacionam "
      "cada entrega a uma publicação e a um LogicalID original. O teste funcional persistente "
      "complementa esse resultado ao verificar mudança de geração, preservação da origem, "
      "restauração de inscrições e persistência de tombstones após retorno de disco atrasado.")
    p("As publicações feitas na parada podem falhar ou desaparecer. Mensagens não são persistidas "
      "e não devem reaparecer depois. Preservar o catálogo e recuperar a sessão resolve um problema "
      "diferente de garantir entrega durável de cada payload.")

    section(13, "Confiabilidade da entrega e limitações")
    table(["Condição", "Erros API (média)", "Ausentes (média)", "Descartes (média)", "Cobertura média"], [
        [LABELS[name].split(" - ")[0], fmt(statistics.mean(r["publish_errors"] for r in runs(name)),1),
         fmt(statistics.mean(r["missing"] for r in runs(name)),1),
         fmt(statistics.mean(r["generator_dropped"] for r in runs(name)),1),
         fmt(statistics.mean(r["coverage_percent"] for r in runs(name)))+"%"] for name in LABELS
    ], [.16, .22, .22, .22, .18])
    h("Três formas diferentes de não entregar")
    p("Descartes do gerador são oportunidades que não chegaram a Publish, por backlog, atraso ou "
      "fim de prazo. Erros da API são chamadas tentadas que retornaram falha. Ausências após drain "
      "são cópias esperadas de chamadas sem erro que não chegaram ao destinatário até o fim da "
      "observação. Somar ou comparar esses números sem respeitar suas unidades confunde publicações "
      "com cópias por subscriber.")
    p("As identidades de contagem são verificadas: programadas = sucessos locais + erros + descartes; "
      "esperadas = sucessos locais × subscribers; ausentes = esperadas - entregas únicas válidas. "
      "LossPercent usa esperadas como denominador e não inclui os erros da API. Cobertura usa "
      "programadas × subscribers e torna esses efeitos visíveis em conjunto.")
    h("Evidências do contrato best effort")
    p("O teste controlado demonstra 40 envios locais bem-sucedidos e apenas 30 entregas quando dez "
      "datagramas são descartados. A recuperação do catálogo não gera replay na janela observada. "
      "O teste de fila mostra descarte de 17 mensagens antigas após inserir 67 numa capacidade de 50. "
      "Esses resultados verificam ausência de garantia de entrega e limitação de backlog; não medem "
      "a taxa natural de perda da rede.")
    h("Validade e alcance")
    p("Todos os componentes disputam CPU, memória, disco e escalonamento na mesma máquina. "
      "Instâncias de clientes vivem em um processo gerador; brokers são processos separados. "
      "Não houve isolamento de frequência ou de programas externos. O registro por mensagem tem "
      "custo e cresce com carga e fanout. Três repetições mostram variação inicial; não estabelecem "
      "um limite máximo de capacidade ou um intervalo de confiança para produção.")
    p("Os gráficos de falha separam origem dos tópicos, mas não instrumentam filas internas nem "
      "identificam a causa de cada perda. A análise temporal usa janelas de 1 s e confirmação de 2 s; "
      "não mede RTO com precisão de milissegundos. Latência descreve apenas entregas observadas: "
      "uma redução aparente durante a falha pode decorrer do desaparecimento das mensagens lentas.")

    section(14, "Reprodução e conclusão técnica")
    h("Executar a mesma avaliação")
    for command in [
        "go test -race -count=1 ./...",
        "go vet ./...",
        "python3 -m unittest discover -s scripts -p 'test_*.py' -v",
        "python3 scripts/validate_requirements.py \\",
        "  --out results/validacao-nova --repeats 3",
        "python3 scripts/analyze_requirements.py results/validacao-nova",
    ]:
        p(escape(command), "mono")
    p("A matriz compila os executáveis, executa os testes e inicia seus próprios brokers. As portas "
      "8001-8003 e 9001-9003 devem estar livres, e o diretório de saída deve ser novo. Os cenários "
      "também podem ser executados individualmente por scripts/run_scenario.py. Para regenerar o PDF, "
      "instale scripts/requirements-report.txt em um ambiente virtual e use build_project_report.py "
      "com --evidence apontando para a matriz completa.")
    h("Pacote de evidências desta edição")
    p(f"Diretório: <b>{escape(evidence.name)}</b>, sob results/. matrix.json registra revisão, "
      "hashes SHA-256 dos executáveis e fontes, ordem, critérios e condições. source.diff registra "
      "alterações rastreadas; os hashes incluem fontes novas. O código medido contém alterações "
      "locais e não deve ser tratado como apenas a revisão base. Cada execução conserva configuração, "
      "ambiente, checkpoints, eventos efetivos, recursos, publicações e entregas em CSV.")
    p("acceptance.json detalha cada critério por repetição; acceptance.csv apresenta o quadro "
      "numérico. tests.log contém a suíte Go com detector de corridas; vet.log e analysis-tests.log "
      "registram verificações complementares. report-figures contém PNG e SVG com séries em cores "
      "derivados exclusivamente dos dados dessas execuções.")
    h("Conclusão")
    p(f"A avaliação produziu {accepted_count}/15 execuções aceitas nos critérios declarados. "
      "O conjunto permite verificar latência ponta a ponta em carga nominal e maior fanout, "
      "recuperação de tópicos antes do retorno dos originais, operação sem maioria e restauração "
      "do catálogo com clientes vivos. Os testes determinísticos tornam explícito que sucesso de "
      "envio UDP e recuperação de metadata não equivalem a entrega confiável.")
    p("A disponibilidade demonstrada é condicionada a processos sobreviventes e à convergência. "
      "Há interrupção e perda durante transições, e indisponibilidade quando todos os membros estão "
      "parados. A latência reduzida é sustentada pelas condições medidas, sem extrapolação para "
      "outras máquinas ou redes. Esses limites fazem parte do resultado técnico, assim como os casos aprovados.")
    h("Referências internas")
    p("[1] docs/DECISOES.md: arquitetura e decisões. [2] docs/PROTOCOLOS.md: contratos de rede. "
      "[3] docs/BIBLIOTECA.md: ciclo de vida e API. [4] docs/AVALIACAO_DESEMPENHO.md: métricas e "
      "metodologia. [5] docs/CASOS_DE_TESTE.md: procedimentos. [6] Fontes Go e scripts citados nas "
      "seções anteriores, identificados por hashes no manifesto. As referências são locais ao repositório.", "small")

    args.output.parent.mkdir(parents=True, exist_ok=True)
    class Report(BaseDocTemplate):
        def afterFlowable(self, flowable):
            if isinstance(flowable, Paragraph) and flowable.style.name == "h1":
                label = flowable.getPlainText()
                key = f"section-{self.page}"
                self.canv.bookmarkPage(key)
                self.canv.addOutlineEntry(label, key, 0)
    doc = Report(str(args.output), pagesize=A4, leftMargin=margin, rightMargin=margin,
                 topMargin=23*mm, bottomMargin=20*mm,
                 title="DASH - Implementação e validação experimental",
                 author="Projeto DASH", subject="Disponibilidade, latência e entrega best effort")
    frame = Frame(margin, 20*mm, usable, height-43*mm, leftPadding=0, rightPadding=0, topPadding=0, bottomPadding=0)
    def decoration(canvas, document):
        canvas.setFillColor(colors.black)
        canvas.setStrokeColor(colors.black)
        canvas.setFont("Sans", 7)
        canvas.drawString(margin, height-14*mm, "DASH | RELATÓRIO TÉCNICO")
        canvas.drawRightString(width-margin, height-14*mm, f"{measured_date} | base {manifest['revision'][:7]}")
        canvas.setLineWidth(.5)
        canvas.line(margin, height-17*mm, width-margin, height-17*mm)
        canvas.line(margin, 15.5*mm, width-margin, 15.5*mm)
        canvas.drawString(margin, 11.5*mm, "Implementação, critérios e evidências experimentais locais")
        canvas.drawRightString(width-margin, 11.5*mm, str(document.page))
    doc.addPageTemplates(PageTemplate(id="report", frames=[frame], onPage=decoration))
    doc.build(story)
    print(args.output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--output", type=Path, default=Path("output/pdf/relatorio_dash_arquitetura_desempenho.pdf"))
    build(parser.parse_args())


if __name__ == "__main__":
    main()
