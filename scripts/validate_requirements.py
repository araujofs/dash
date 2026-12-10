#!/usr/bin/env python3
"""Execute the report's evidence matrix sequentially, retaining raw evidence."""
import argparse
import datetime as dt
import hashlib
import json
from pathlib import Path
import random
import subprocess
import sys

SCENARIOS = (
    "latency-nominal", "latency-fanout", "availability-failover",
    "availability-single-survivor", "recovery-full-restart",
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, help="new evidence directory")
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error("--repeats must be positive")
    root = Path(__file__).resolve().parents[1]
    out = Path(args.out).resolve()
    out.mkdir(parents=True, exist_ok=False)
    def run(command, log):
        with (out / log).open("w") as stream:
            subprocess.run(command, cwd=root, stdout=stream, stderr=subprocess.STDOUT, check=True)
    manifest = {
        "created_at": dt.datetime.now(dt.timezone.utc).isoformat(),
        "revision": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip(),
        "repetitions": args.repeats, "shuffle_seed": 20261210, "executions": [],
        "criteria": {"p95_ms": 10, "p99_ms": 25, "minimum_nominal_coverage": .99,
                     "maximum_nominal_generator_drop_fraction": .001,
                     "minimum_window_coverage": .8, "stable_windows": 2, "window_seconds": 1},
    }
    (out / "source.diff").write_bytes(subprocess.check_output(["git", "diff", "HEAD"], cwd=root))
    def save():
        (out / "matrix.json").write_text(json.dumps(manifest, indent=2) + "\n")
    save()
    print("Compiling executables and running race tests / vet...", flush=True)
    run(["go", "build", "-o", "bin/", "./cmd/..."], "build.log")
    run(["go", "test", "-race", "-count=1", "-v", "./..."], "tests.log")
    run(["go", "vet", "./..."], "vet.log")
    run([sys.executable, "-m", "unittest", "discover", "-s", "scripts", "-p", "test_*.py", "-v"], "analysis-tests.log")
    manifest["checks"] = {"build": "passed", "race_tests": "passed", "vet": "passed", "analysis_tests": "passed"}
    manifest["binaries_sha256"] = {name: hashlib.sha256((root / "bin" / name).read_bytes()).hexdigest()
                                    for name in ("broker", "load")}
    # Include new, untracked files as well as tracked ones in the provenance.
    paths = subprocess.check_output(["git", "ls-files", "--cached", "--others", "--exclude-standard"],
                                    cwd=root, text=True).splitlines()
    manifest["source_sha256"] = {path: hashlib.sha256((root / path).read_bytes()).hexdigest()
                                  for path in paths if path.endswith((".go", ".mod", ".py", ".json"))}
    schedule = []
    rng = random.Random(manifest["shuffle_seed"])
    for repeat in range(1, args.repeats + 1):
        names = list(SCENARIOS)
        rng.shuffle(names)
        schedule.extend((name, repeat) for name in names)
    save()
    for order, (name, repeat) in enumerate(schedule, 1):
        dest = out / f"{name}-r{repeat}"
        print(f"{order}/{len(schedule)}: {name}, repetition {repeat}", flush=True)
        config = root / "scenarios" / f"{name}.json"
        run([sys.executable, "scripts/run_scenario.py", "--config", str(config), "--out", str(dest)],
            f"{name}-r{repeat}.log")
        manifest["executions"].append({"condition": name, "repeat": repeat, "order": order,
                                        "directory": dest.name,
                                        "scenario_sha256": hashlib.sha256(config.read_bytes()).hexdigest()})
        save()
    subprocess.run([sys.executable, "scripts/analyze_requirements.py", str(out)], cwd=root, check=True)
    print(f"Evidence: {out}", flush=True)


if __name__ == "__main__":
    main()
