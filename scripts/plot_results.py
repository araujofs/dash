#!/usr/bin/env python3
"""Generate PNG/SVG figures, a comparison CSV and a draft report from load runs."""
import argparse
import csv
import json
from pathlib import Path
import sys


def rows(path):
    with path.open(newline="") as f:
        return list(csv.DictReader(f))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", nargs="+", help="scenario directory or direct cmd/load output")
    parser.add_argument("--out", required=True, help="new report directory")
    args = parser.parse_args()
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        from cycler import cycler
    except ImportError:
        parser.error("install scripts/requirements.txt in a Python virtual environment")
    plt.rcParams.update({
        "axes.prop_cycle": cycler(color=["#0072B2", "#D55E00", "#009E73", "#CC79A7", "#56B4E9", "#E69F00"]),
        "text.color": "black", "axes.labelcolor": "black", "axes.edgecolor": "black",
        "xtick.color": "black", "ytick.color": "black",
    })
    out = Path(args.out)
    if out.exists():
        parser.error("--out must not exist")
    runs = []
    for value in args.runs:
        root = Path(value)
        data = root / "load" if (root / "load").is_dir() else root
        summary = json.loads((data / "summary.json").read_text())
        if summary["status"] != "complete":
            parser.error(f"incomplete run {value}: {summary['status']}; inspect its logs")
        if (root / "scenario-summary.json").exists():
            state = json.loads((root / "scenario-summary.json").read_text())
            if state["status"] != "complete":
                parser.error(f"failed scenario {value}: {state}")
        runs.append((root, data, summary, json.loads((data / "config.json").read_text())))
    out.mkdir(parents=True)
    (out / "plot-environment.json").write_text(json.dumps({"python": sys.version, "matplotlib": matplotlib.__version__}, indent=2) + "\n")
    comparison = []

    def save(fig, target):
        fig.savefig(str(target) + ".png", dpi=160)
        fig.savefig(str(target) + ".svg")
        plt.close(fig)

    for index, (root, data, s, manifest) in enumerate(runs):
        label = f"{index+1:02d}-{root.name}"
        dest = out / label
        dest.mkdir()
        cfg = manifest["config"]
        interval = cfg["sample_interval_ns"] / 1e9
        series = rows(data / "timeseries.csv")
        t = [float(r["elapsed_seconds"]) for r in series]
        events = rows(root / "events.csv") if (root / "events.csv").exists() else []
        fig, axes = plt.subplots(2, 2, figsize=(13, 8), layout="constrained")
        ax = axes[0, 0]
        for key, text in [("offered", "Carga programada"), ("sent", "Publicações aceitas localmente"), ("delivered", "Entregas únicas"), ("generator_dropped", "Descartes do gerador")]:
            ax.step(t, [float(r[key])/interval for r in series], where="post", label=text)
        ax.set_ylabel("Mensagens/s ou entregas/s")
        ax.legend(fontsize=8)
        axes[0, 1].plot(t, [float(r["latency_p95_ms"]) if int(r["delivered"]) else float("nan") for r in series], label="p95 das entregas por janela")
        axes[0, 1].set_ylabel("Latência ponta a ponta (ms)")
        if (root / "resources.csv").exists():
            resources = rows(root / "resources.csv")
            roles = sorted({(r["role"], r["broker"]) for r in resources})
            for role, broker in roles:
                selected = [r for r in resources if (r["role"], r["broker"]) == (role, broker)]
                x = [float(r["elapsed_seconds"]) for r in selected]
                name = f"{role} {broker}".strip()
                axes[1, 0].plot(x, [float(r["cpu_percent"]) for r in selected], label=name)
                axes[1, 1].plot(x, [float(r["rss_bytes"])/2**20 for r in selected], label=name)
            axes[1, 0].legend(fontsize=8)
            axes[1, 1].legend(fontsize=8)
        else:
            for ax in axes[1]:
                ax.text(.5, .5, "CPU/RSS: use run_scenario.py", ha="center", transform=ax.transAxes)
        axes[1, 0].set_ylabel("CPU (% de um núcleo)")
        axes[1, 1].set_ylabel("RSS (MiB)")
        for ax in axes.flat:
            ax.set_xlabel("Tempo desde início da medição (s)")
            ax.grid(alpha=.2)
            ax.axvline(s["measurement_seconds"], color="grey", linestyle=":", alpha=.7)
            for event in events:
                ax.axvline(float(event["actual_seconds"]), color="#B23A33" if event["action"] == "kill" else "#32704C", alpha=.6,
                           linestyle="--" if event["action"] == "kill" else ":")
        description = "; ".join(f"{e['action']} B{e['broker']} em {float(e['actual_seconds']):.2f}s" for e in events)
        fig.suptitle(f"{label} — {cfg['target_messages_per_second']} msg/s, {cfg['subscribers']} assinantes\n{description or 'Sem falhas injetadas'}")
        save(fig, dest / "timeseries")
        successful = {r["sequence"] for r in rows(data / "publications.csv") if r["success"] == "true"}
        latency = sorted(float(r["latency_ms"]) for r in rows(data / "deliveries.csv") if r["duplicate"] == "false" and r["sequence"] in successful)
        fig, ax = plt.subplots(figsize=(7, 4), layout="constrained")
        if latency:
            ax.step(latency, [(i+1)/len(latency) for i in range(len(latency))], where="post")
        ax.set(xlabel="Latência ponta a ponta (ms)", ylabel="Fração acumulada das entregas únicas", ylim=(0, 1.01), title=f"{label}: ausências após drain = {s['loss_percent']:.2f}%")
        ax.grid(alpha=.2)
        save(fig, dest / "latency-cdf")
        comparison.append(dict(run=label, run_id=manifest["run_id"], target_rate=cfg["target_messages_per_second"],
                               publishers=cfg["publishers"], subscribers=cfg["subscribers"], topics=cfg["topics"], payload_bytes=cfg["payload_bytes"],
                               publish_per_second=s["publish_success_per_second"], delivery_per_second=s["delivery_per_second"],
                               loss_percent=s["loss_percent"], generator_dropped=s["generator_dropped"], publish_errors=s["publish_errors"],
                               p50_ms=s["end_to_end_latency"]["p50_ms"], p95_ms=s["end_to_end_latency"]["p95_ms"], p99_ms=s["end_to_end_latency"]["p99_ms"]))
    with (out / "comparison.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(comparison[0]))
        w.writeheader()
        w.writerows(comparison)
    fig, axes = plt.subplots(1, 3, figsize=(13, 4), layout="constrained")
    for ax, key, title in zip(axes, ("publish_per_second", "p95_ms", "loss_percent"), ("Publicações locais/s", "Latência p95 (ms)", "Ausências após drain (%)")):
        ax.bar([r["run"] for r in comparison], [r[key] for r in comparison])
        ax.set_title(title)
        ax.tick_params(axis="x", labelrotation=35, labelsize=8)
        ax.grid(axis="y", alpha=.2)
    save(fig, out / "comparison")
    lines = ["# Relatório de execução", "", "Rascunho gerado a partir dos arquivos brutos. Acrescente objetivo, hardware, versões, repetições e interpretação antes de publicar.", "",
             "| Execução | Alvo msg/s | Publicações/s | Entregas/s | p95 ms | Ausências % | Descartes gerador | Erros publish |",
             "|---|---:|---:|---:|---:|---:|---:|---:|"]
    for r in comparison:
        lines.append(f"| {r['run']} | {r['target_rate']} | {r['publish_per_second']:.2f} | {r['delivery_per_second']:.2f} | {r['p95_ms']:.3f} | {r['loss_percent']:.3f} | {r['generator_dropped']} | {r['publish_errors']} |")
    lines += ["", "![Comparação](comparison.png)", "", "Publicação aceita significa sucesso local da API UDP; não comprova processamento pelo broker. Entregas incluem fanout. Ausências são medidas após o período de drain. Latência descreve apenas mensagens entregues.", "", "Brokers e gerador compartilham a máquina. CSVs e rastreamento por mensagem acrescentam custo. Execuções curtas servem para validar o mecanismo e não sustentam conclusões de capacidade."]
    for (root, data, _, _), r in zip(runs, comparison):
        lines += ["", f"## {r['run']}", "", f"Origem: `{data.resolve()}`. Configuração e ambiente estão nos arquivos JSON dessa execução.", "", f"![Série temporal]({r['run']}/timeseries.png)", "", f"![Distribuição de latência]({r['run']}/latency-cdf.png)"]
    (out / "report.md").write_text("\n".join(lines) + "\n")
    print(out / "report.md")
    return 0


if __name__ == "__main__":
    sys.exit(main())
