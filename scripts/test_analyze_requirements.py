"""Protect conclusions against aggregate traffic masking failed topics."""
import csv
import json
from pathlib import Path
import tempfile
import unittest

from analyze_requirements import analyze


CRITERIA = dict(p95_ms=10, p99_ms=25, minimum_nominal_coverage=.99,
                maximum_nominal_generator_drop_fraction=.001,
                minimum_window_coverage=.8, stable_windows=2, window_seconds=1)


class EvidenceAnalysisTest(unittest.TestCase):
    def fixture(self, root, recovered):
        load = root / "load"
        load.mkdir()
        def json_file(path, value):
            path.write_text(json.dumps(value))
        def csv_file(path, fields, values):
            with path.open("w", newline="") as stream:
                writer = csv.DictWriter(stream, fieldnames=fields)
                writer.writeheader()
                writer.writerows(values)
        json_file(root / "scenario-summary.json", {"status": "complete"})
        json_file(load / "config.json", {"config": {"subscribers": 2, "target_messages_per_second": 10}})
        json_file(load / "ready.json", {"topics": ["healthy", "affected"], "initial_routes": [
            {"LogicalID": "healthy", "HomeBrokerID": 1}, {"LogicalID": "affected", "HomeBrokerID": 2}]})
        publications, deliveries = [], []
        for sequence in range(100):
            topic = "healthy" if sequence % 2 == 0 else "affected"
            slot = sequence // 10
            publications.append(dict(sequence=sequence, publisher=0, topic=topic, success="true"))
            if topic == "affected" and 1 <= slot < (3 if recovered else 6):
                continue
            for subscriber in range(2):
                deliveries.append(dict(sequence=sequence, publisher=0, subscriber=subscriber,
                                       logical_id=topic, duplicate="false", elapsed_seconds=sequence/10+.001))
        csv_file(load / "publications.csv", ["sequence", "publisher", "topic", "success"], publications)
        csv_file(load / "deliveries.csv", ["sequence", "publisher", "subscriber", "logical_id", "duplicate", "elapsed_seconds"], deliveries)
        csv_file(root / "events.csv", ["action", "broker", "actual_seconds"], [
            dict(action="kill", broker=2, actual_seconds=1.01),
            dict(action="start", broker=2, actual_seconds=6.01)])
        json_file(load / "summary.json", dict(status="complete", measurement_seconds=10,
            offered=100, publish_success=100, publish_errors=0, generator_dropped=0,
            unique_successful_deliveries=len(deliveries), expected_deliveries=200,
            missing_deliveries_after_drain=200-len(deliveries),
            loss_percent=100*(200-len(deliveries))/200, invalid_deliveries=0,
            end_to_end_latency=dict(count=len(deliveries), p50_ms=.1, p95_ms=.2, p99_ms=.3),
            delivery_per_second=len(deliveries)/10))

    def test_healthy_traffic_does_not_prove_recovery_of_failed_topic(self):
        with tempfile.TemporaryDirectory() as value:
            root = Path(value)
            self.fixture(root, recovered=False)
            result = analyze(root, CRITERIA)
            self.assertTrue(result["checks"]["unaffected_topics_continue"])
            self.assertFalse(result["checks"]["recovery_before_any_original_returns"])
            self.assertFalse(result["accepted"])

    def test_recovery_requires_every_subscriber_and_two_stable_windows(self):
        with tempfile.TemporaryDirectory() as value:
            root = Path(value)
            self.fixture(root, recovered=True)
            result = analyze(root, CRITERIA)
            self.assertTrue(result["accepted"])
            self.assertAlmostEqual(result["recovery_confirmed_seconds_after_failure"], 3.99)
            # The second subscriber loses all affected deliveries. The aggregate
            # still contains healthy and affected traffic, but acceptance fails.
            path = root / "load" / "deliveries.csv"
            with path.open(newline="") as stream:
                reader = csv.DictReader(stream)
                fields = reader.fieldnames
                data = [row for row in reader if not (row["subscriber"] == "1" and row["logical_id"] == "affected")]
            with path.open("w", newline="") as stream:
                writer = csv.DictWriter(stream, fieldnames=fields)
                writer.writeheader()
                writer.writerows(data)
            summary_path = root / "load" / "summary.json"
            summary = json.loads(summary_path.read_text())
            summary["unique_successful_deliveries"] = len(data)
            summary["missing_deliveries_after_drain"] = summary["expected_deliveries"] - len(data)
            summary_path.write_text(json.dumps(summary))
            self.assertFalse(analyze(root, CRITERIA)["checks"]["recovery_before_any_original_returns"])

    def test_inconsistent_raw_counts_cannot_support_a_report(self):
        with tempfile.TemporaryDirectory() as value:
            root = Path(value)
            self.fixture(root, recovered=True)
            path = root / "load" / "summary.json"
            summary = json.loads(path.read_text())
            summary["unique_successful_deliveries"] += 1
            summary["missing_deliveries_after_drain"] -= 1
            path.write_text(json.dumps(summary))
            with self.assertRaisesRegex(ValueError, "CSV / summary mismatch"):
                analyze(root, CRITERIA)


if __name__ == "__main__":
    unittest.main()
