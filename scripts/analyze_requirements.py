#!/usr/bin/env python3
"""Evaluate predeclared local criteria; do not treat completion as acceptance."""
import argparse
from collections import Counter
import csv
import json
import math
from pathlib import Path


def rows(path):
    with path.open(newline="") as stream:
        return list(csv.DictReader(stream))


def analyze(directory, criteria):
    load = directory / "load"
    summary = json.loads((load / "summary.json").read_text())
    if summary["status"] != "complete" or json.loads((directory / "scenario-summary.json").read_text())["status"] != "complete":
        raise ValueError(f"Incomplete scenario: {directory}")
    config = json.loads((load / "config.json").read_text())["config"]
    ready = json.loads((load / "ready.json").read_text())
    topics, subscribers = ready["topics"], config["subscribers"]
    duration, rate = int(summary["measurement_seconds"]), config["target_messages_per_second"]
    offered = math.floor(summary["measurement_seconds"] * rate)
    if summary["offered"] != offered or summary["publish_success"] + summary["publish_errors"] + summary["generator_dropped"] != offered:
        raise ValueError(f"Broken publication accounting: {directory}")
    if (summary["expected_deliveries"] != summary["publish_success"] * subscribers
            or summary["missing_deliveries_after_drain"] != summary["expected_deliveries"] - summary["unique_successful_deliveries"]):
        raise ValueError(f"Broken delivery accounting: {directory}")
    publications = {row["sequence"]: row for row in rows(load / "publications.csv")}
    expected = Counter()
    for sequence in range(offered):
        expected[(int(sequence / rate), topics[sequence % len(topics)])] += 1
    counts = Counter()
    unique_pairs = set()
    observed_topics = set()
    for row in rows(load / "deliveries.csv"):
        pub = publications.get(row["sequence"])
        if not pub or pub["success"] != "true" or row["duplicate"] != "false":
            continue
        if row["logical_id"] != pub["topic"] or row["publisher"] != pub["publisher"]:
            raise ValueError(f"Invalid delivery identity: {directory}")
        pair = (row["sequence"], row["subscriber"])
        if pair in unique_pairs:
            raise ValueError(f"Unmarked duplicate: {directory}")
        unique_pairs.add(pair)
        observed_topics.add(row["logical_id"])
        counts[(int(float(row["elapsed_seconds"])), row["logical_id"], int(row["subscriber"]))] += 1
    if len(unique_pairs) != summary["unique_successful_deliveries"]:
        raise ValueError(f"CSV / summary mismatch: {directory}")
    coverage = summary["unique_successful_deliveries"] / (offered * subscribers)
    result = dict(directory=directory.name, offered=offered, subscribers=subscribers,
                  rate=rate, topics=len(topics), publish_errors=summary["publish_errors"],
                  generator_dropped=summary["generator_dropped"],
                  missing=summary["missing_deliveries_after_drain"], loss_percent=summary["loss_percent"],
                  coverage_percent=coverage * 100, p50_ms=summary["end_to_end_latency"]["p50_ms"],
                  p95_ms=summary["end_to_end_latency"]["p95_ms"], p99_ms=summary["end_to_end_latency"]["p99_ms"],
                  delivered=summary["unique_successful_deliveries"], expected=summary["expected_deliveries"],
                  delivery_per_second=summary["delivery_per_second"], checks={})
    result["checks"]["accounting_and_identity"] = summary["invalid_deliveries"] == 0 and observed_topics == set(topics)
    events = rows(directory / "events.csv")
    if not events:
        latency = summary["end_to_end_latency"]
        result["checks"].update(
            latency=latency["count"] > 0 and latency["p95_ms"] <= criteria["p95_ms"] and latency["p99_ms"] <= criteria["p99_ms"],
            nominal_coverage=coverage >= criteria["minimum_nominal_coverage"],
            generator=summary["generator_dropped"] / offered <= criteria["maximum_nominal_generator_drop_fraction"],
        )
    else:
        kills = [event for event in events if event["action"] == "kill"]
        starts = [event for event in events if event["action"] == "start"]
        killed = {int(event["broker"]) for event in kills}
        affected = {route["LogicalID"] for route in ready["initial_routes"] if route["HomeBrokerID"] in killed}
        unaffected = set(topics) - affected
        failure = max(float(event["actual_seconds"]) for event in kills)
        first_start = min(float(event["actual_seconds"]) for event in starts)
        last_start = max(float(event["actual_seconds"]) for event in starts)
        def window_coverage(slot, selected):
            return min((counts[(slot, key, subscriber)] / expected[(slot, key)]
                        for key in selected for subscriber in range(subscribers)), default=1.0)
        def stable_onset(after, before, selected):
            for slot in range(math.ceil(after), math.floor(before) - criteria["stable_windows"] + 1):
                if all(window_coverage(s, selected) >= criteria["minimum_window_coverage"]
                       for s in range(slot, slot + criteria["stable_windows"])):
                    return slot
            return None
        if len(killed) < 3:
            onset = stable_onset(failure, first_start, affected)
            result["recovery_onset_seconds_after_failure"] = None if onset is None else onset - failure
            result["recovery_confirmed_seconds_after_failure"] = None if onset is None else onset + criteria["stable_windows"] - failure
            result["checks"]["recovery_before_any_original_returns"] = onset is not None
            continuity = min((window_coverage(slot, unaffected) for slot in range(math.ceil(failure), math.floor(first_start))), default=1.0)
            result["unaffected_minimum_window_coverage_percent"] = continuity * 100
            result["checks"]["unaffected_topics_continue"] = continuity >= criteria["minimum_window_coverage"]
        restored = stable_onset(last_start, duration, set(topics))
        result["post_return_onset_seconds"] = restored
        result["checks"]["all_original_logical_ids_deliver_after_return"] = restored is not None
        if len(killed) == 3:
            result["restart_confirmed_seconds_after_last_start"] = None if restored is None else restored + criteria["stable_windows"] - last_start
        result["events"] = events
    result["accepted"] = all(result["checks"].values())
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("evidence", type=Path)
    args = parser.parse_args()
    manifest = json.loads((args.evidence / "matrix.json").read_text())
    results = []
    for execution in manifest["executions"]:
        result = analyze(args.evidence / execution["directory"], manifest["criteria"])
        result.update(condition=execution["condition"], repeat=execution["repeat"])
        results.append(result)
    complete = len(results) == 5 * manifest["repetitions"]
    payload = dict(criteria=manifest["criteria"], complete=complete,
                   accepted=complete and all(result["accepted"] for result in results), runs=results)
    (args.evidence / "acceptance.json").write_text(json.dumps(payload, indent=2) + "\n")
    keys = ("condition", "repeat", "rate", "subscribers", "p50_ms", "p95_ms", "p99_ms", "coverage_percent",
            "publish_errors", "generator_dropped", "missing", "loss_percent", "accepted")
    with (args.evidence / "acceptance.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=keys, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(results)
    print(f"{sum(result['accepted'] for result in results)}/{len(results)} accepted; matrix complete={complete}")


if __name__ == "__main__":
    main()
