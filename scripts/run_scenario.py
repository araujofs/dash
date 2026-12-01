#!/usr/bin/env python3
"""Run an isolated three-process local experiment. Python standard library only."""
import argparse
import csv
import json
import os
import platform
from pathlib import Path
import re
import signal
import socket
import subprocess
import sys
import time


def duration(value):
    """Parse positive Go durations used by the scenario flags."""
    value = str(value)
    if value == "0":
        return 0.0
    units = {"h": 3600, "m": 60, "s": 1, "ms": .001, "us": .000001, "ns": 1e-9}
    parts = list(re.finditer(r"(\d+(?:\.\d+)?)(ms|us|ns|h|m|s)", value))
    if not parts or "".join(p.group() for p in parts) != value:
        raise ValueError(f"invalid duration: {value}")
    return sum(float(p[1]) * units[p[2]] for p in parts)


DEFAULTS = dict(duration="30s", warmup="3s", drain="2s", sample_interval="1s",
                timeout="2s", setup_timeout="30s", max_lag="100ms", rate=100,
                publishers=1, subscribers=1, topics=3, payload_bytes=256, queue=0,
                sync_interval="500ms", failover_after="1500ms", broker_timeout="500ms", events=[])
LOAD_KEYS = ("duration", "warmup", "drain", "sample_interval", "timeout", "setup_timeout",
             "max_lag", "rate", "publishers", "subscribers", "topics", "payload_bytes", "queue")


def proc_sample(pid):
    # Linux /proc stat: process names can contain spaces and parentheses.
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    ticks = int(fields[11]) + int(fields[12])
    return ticks / os.sysconf("SC_CLK_TCK"), int(fields[21]) * os.sysconf("SC_PAGE_SIZE")


def run(args):
    if not sys.platform.startswith("linux"):
        raise ValueError("resource collection requires Linux /proc; use cmd/load directly on other systems")
    provided = json.loads(Path(args.config).read_text())
    unknown = set(provided) - set(DEFAULTS)
    if unknown:
        raise ValueError(f"unknown scenario keys: {sorted(unknown)}")
    cfg = DEFAULTS | provided
    seconds = duration(cfg["duration"])
    events = sorted(cfg["events"], key=lambda e: e["at_seconds"])
    for e in events:
        if e["broker"] not in (1, 2, 3) or e["action"] not in ("start", "stop", "kill") or not 0 <= e["at_seconds"] < seconds:
            raise ValueError(f"invalid event: {e}")
    for key in ("duration", "warmup", "drain", "sample_interval", "timeout", "setup_timeout", "max_lag", "sync_interval", "failover_after", "broker_timeout"):
        duration(cfg[key])
    broker_bin, load_bin = Path(args.broker).resolve(), Path(args.load).resolve()
    for binary in (broker_bin, load_bin):
        if not binary.is_file() or not os.access(binary, os.X_OK):
            raise ValueError(f"build the executable first: {binary}")
    # Fixed ports belong to this experiment only; never stop foreign processes.
    reservations = []
    try:
        for port in (8001, 8002, 8003, 9001, 9002, 9003):
            sock = socket.socket()
            reservations.append(sock)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(("127.0.0.1", port))
    finally:
        for sock in reservations:
            sock.close()
    out = Path(args.out).resolve()
    out.mkdir(parents=True, exist_ok=False)
    (out / "scenario.json").write_text(json.dumps(cfg, indent=2) + "\n")
    (out / "environment.json").write_text(json.dumps({
        "platform": platform.platform(), "machine": platform.machine(),
        "python": sys.version, "cpu_count": os.cpu_count(),
        "cpu_affinity": sorted(os.sched_getaffinity(0)),
        "cpuinfo": Path("/proc/cpuinfo").read_text(),
        "meminfo": Path("/proc/meminfo").read_text(),
        "broker_binary": str(broker_bin), "load_binary": str(load_bin),
    }, indent=2) + "\n")
    processes, logs, planned_down, previous = {}, [], set(), {}
    load = None
    t0 = None
    status = "failed"
    error = None

    def start(broker):
        old = processes.get(broker)
        if old is not None and old.poll() is None:
            raise ValueError(f"broker {broker} already running")
        log = (out / f"broker-{broker}.log").open("a")
        logs.append(log)
        cmd = [str(broker_bin), "--id", str(broker), "--data-dir", str(out / "state" / f"broker-{broker}"),
               "--sync-interval", cfg["sync_interval"], "--failover-after", cfg["failover_after"], "--timeout", cfg["broker_timeout"]]
        processes[broker] = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT)
        planned_down.discard(broker)
        return processes[broker].pid

    def stop_process(p, abrupt=False):
        if p is None or p.poll() is not None:
            return
        p.kill() if abrupt else p.terminate()
        try:
            p.wait(timeout=5)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait(timeout=5)

    try:
        for broker in (1, 2, 3):
            start(broker)
        deadline = time.monotonic() + 10
        pending = {8001, 8002, 8003, 9001, 9002, 9003}
        while pending:
            for broker, p in processes.items():
                if p.poll() is not None:
                    raise RuntimeError(f"broker {broker} exited; see broker-{broker}.log")
            for port in list(pending):
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=.1):
                        pending.remove(port)
                except OSError:
                    pass
            if time.monotonic() > deadline:
                raise TimeoutError(f"brokers did not open ports: {pending}")
            time.sleep(.02)
        log = (out / "load.log").open("w")
        logs.append(log)
        cmd = [str(load_bin), "--out", str(out / "load")]
        for key in LOAD_KEYS:
            cmd.extend(["--" + key.replace("_", "-"), str(cfg[key])])
        load = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT)
        deadline = time.monotonic() + duration(cfg["setup_timeout"]) + duration(cfg["warmup"]) + seconds + duration(cfg["drain"]) + 20
        with (out / "events.csv").open("w", newline="") as ef, (out / "resources.csv").open("w", newline="") as rf:
            ew, rw = csv.writer(ef), csv.writer(rf)
            ew.writerow(["requested_seconds", "actual_seconds", "broker", "action", "pid"])
            rw.writerow(["elapsed_seconds", "role", "broker", "pid", "alive", "cpu_percent", "rss_bytes"])
            event_index, next_sample = 0, 0
            while load.poll() is None:
                now = time.monotonic()
                if now > deadline:
                    raise TimeoutError("scenario timed out; see load.log")
                ready = out / "load" / "ready.json"
                if t0 is None and ready.exists():
                    ready_data = json.loads(ready.read_text())
                    t0 = now + (ready_data["measurement_start_unix_ns"] / 1e9 - time.time())
                    next_sample = t0
                if t0 is not None:
                    elapsed = now - t0
                    while event_index < len(events) and events[event_index]["at_seconds"] <= elapsed:
                        e = events[event_index]
                        actual = time.monotonic() - t0
                        broker = e["broker"]
                        if e["action"] == "start":
                            pid = start(broker)
                        else:
                            p = processes[broker]
                            if p.poll() is not None:
                                raise ValueError(f"broker {broker} already stopped")
                            pid = p.pid
                            planned_down.add(broker)
                            # Timestamp denotes signal/start request, not completion of recovery.
                            stop_process(p, abrupt=e["action"] == "kill")
                        ew.writerow([e["at_seconds"], f"{actual:.6f}", broker, e["action"], pid])
                        ef.flush()
                        event_index += 1
                    if now >= next_sample:
                        children = [("broker", b, p) for b, p in processes.items()] + [("load", "", load)]
                        for role, broker, p in children:
                            alive = p.poll() is None
                            cpu, rss = 0.0, 0
                            if alive:
                                try:
                                    used, rss = proc_sample(p.pid)
                                    before = previous.get(p.pid)
                                    if before:
                                        cpu = 100 * (used - before[0]) / (now - before[1])
                                    previous[p.pid] = (used, now)
                                except (OSError, ValueError, IndexError):
                                    alive = p.poll() is None
                            rw.writerow([f"{elapsed:.6f}", role, broker, p.pid, int(alive), f"{cpu:.6f}", rss])
                        rf.flush()
                        next_sample = now + .5
                for broker, p in processes.items():
                    if broker not in planned_down and p.poll() is not None:
                        raise RuntimeError(f"broker {broker} exited unexpectedly; see broker-{broker}.log")
                time.sleep(.01)
            if load.returncode != 0:
                raise RuntimeError(f"load exited with {load.returncode}; see load.log")
            if event_index != len(events):
                raise RuntimeError("load ended before executing all events")
        status = "complete"
    except BaseException as exc:
        error = str(exc) or type(exc).__name__
        raise
    finally:
        stop_process(load)
        for p in processes.values():
            stop_process(p)
        for log in logs:
            log.close()
        (out / "scenario-summary.json").write_text(json.dumps({"status": status, "error": error}, indent=2) + "\n")
    print(out / "load" / "summary.json")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", default="./bin/broker")
    parser.add_argument("--load", default="./bin/load")
    parser.add_argument("--config", required=True)
    parser.add_argument("--out", required=True, help="new directory; must not exist")
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    try:
        run(args)
    except (OSError, ValueError, RuntimeError, TimeoutError) as exc:
        print(f"scenario: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
