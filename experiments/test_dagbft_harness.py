"""Fixture tests for sharded_dagbft suites, terminal acceptance gate, and telemetry. No hosts are contacted."""

import csv
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import run_cluster as cluster
import run_experiments as rx


class ShardedDAGBFTHarnessFixtures(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.run = Path(temporary.name)
        (self.run / "stdout").mkdir()
        for shard in range(2):
            for node in range(4):
                self.write_replica(shard, node)

    def write_replica(
        self, shard, node, *,
        log_height=6, csv_height=6,
        log_state=None, csv_state=None,
        log_location=None, csv_location=None,
        pending=0, executed=50,
        terminal=True, telemetry=True, csv_exists=True,
    ):
        state = f"{shard + 1}" * 64
        location = f"{shard + 5}" * 64
        log = self.run / "stdout" / f"node_s{shard}_n{node}.log"
        lines = []
        if terminal:
            lines.append(
                f'msg="DAGBFT terminal commit" shard={shard} node={node} '
                f'"block height"={log_height} "state root"={log_state or state} '
                f'"location root"={log_location or location} "committed wave"=4 '
                f'"executed txs"={executed} "pending txs"={pending}'
            )
        if telemetry:
            lines.append(
                f'msg="DAGBFT telemetry totals" shard={shard} node={node} '
                f'dagbft_rounds={8 + shard} dagbft_waves={4 + shard} '
                f'dagbft_certs=8 dagbft_votes=24 dagbft_missing_pulls={1 if node == 3 else 0}'
            )
        lines.append(f'msg="consensus node is closing" shard={shard} node={node}')
        log.write_text("\n".join(lines))

        path = self.run / "exp" / "block_record" / f"shard={shard}_node={node}" / "block_record.csv"
        path.parent.mkdir(parents=True, exist_ok=True)
        if csv_exists:
            with path.open("w", newline="") as f:
                w = csv.writer(f)
                w.writerow(("StateRoot", "Number", "LocationRoot"))
                w.writerow((csv_state or state, csv_height, csv_location or location))
        elif path.exists():
            path.unlink()

    def metrics(self):
        return rx.dagbft_replica_metrics(str(self.run), 2, 4)

    def gate(self):
        m = self.metrics()
        return cluster.evaluate_acceptance_gate({
            "consensus": "sharded_dagbft",
            "exit_ok": 1,
            "tx_number": 60,
            "committed": 60,
            "inner": 20,
            "cross": 40,
            "detail_rows": 60,
            "detail_unique_rows": 60,
            "bftdest_records": 60,
            "executed_eq_inner_plus_2cross": int(m["sum_shard_executed_txs"] == 20 + 2 * 40),
            **m,
        }, str(self.run))

    def test_suite_definitions_and_run_counts(self):
        expected = {
            "00_dagbft_smoke": (4, 1, 4),
            "01_dagbft_A_hi": (5, 5, 25),
            "01_dagbft_scaling_S2_A": (3, 5, 15),
            "01_dagbft_A_lo": (4, 3, 12),
            "01_dagbft_B_hi": (4, 3, 12),
        }
        formal_total = 0
        for name, (case_cnt, seed_cnt, run_cnt) in expected.items():
            cases = cluster.SUITES[name]()
            seeds = cluster.DAGBFT_SEEDS[name]
            self.assertEqual(len(cases), case_cnt, name)
            self.assertEqual(len(seeds), seed_cnt, name)
            self.assertEqual(len(cases) * len(seeds), run_cnt, name)
            self.assertTrue(all(c["consensus"] == "sharded_dagbft" for c in cases), name)
            if name != "00_dagbft_smoke":
                formal_total += run_cnt
        self.assertEqual(formal_total, 64)

        smoke_names = [c["name"] for c in cluster.suite_dagbft_smoke()]
        self.assertEqual(smoke_names, [
            "S8N4_hi_A_sharded_dagbft",
            "S8N4_hi_B_sharded_dagbft",
            "S2N8_hi_A_sharded_dagbft",
            "S4N8_hi_A_sharded_dagbft",
        ])
        self.assertTrue(cluster.ALL_SOTA_OUT.endswith("p6_baselines_all_sota"))
        self.assertEqual(cluster.ALL_SOTA_REMOTE_ROOT, f"{cluster.load_hosts()[1]}_all_sota")

        # Existing CLPA + ShardCutter suites remain intact (4 smoke + 98 formal).
        clpa_formal = sum(
            len(cluster.SUITES[k]()) * len(v)
            for k, v in cluster.BASELINE_SEEDS.items()
            if k != "00_baselines_ext_smoke"
        )
        self.assertEqual(clpa_formal, 98)

    def test_matching_roots_and_dagbft_telemetry(self):
        gate = self.gate()
        self.assertTrue(gate["pass"], gate["reasons"])
        self.assertEqual(gate["dagbft"], {
            "dagbft_rounds": 17,       # 8 + 9 across 2 shard leaders
            "dagbft_waves": 9,         # 4 + 5 across 2 shard leaders
            "dagbft_certs": 64,        # 8 * 8 validators
            "dagbft_votes": 192,       # 24 * 8 validators
            "dagbft_missing_pulls": 2, # 1 per shard on node 3
        })

    def test_reject_divergent_or_incomplete_terminal_evidence(self):
        for changes, reason in [
            ({"log_height": 5}, "height_match=0"),
            ({"csv_height": 5}, "stateroot_match=0"),
            ({"csv_state": "f" * 64}, "stateroot_match=0"),
            ({"csv_location": "f" * 64}, "stateroot_match=0"),
            ({"pending": 1}, "pending=1"),
            ({"terminal": False}, "height_match=0"),
            ({"telemetry": False}, "missing_dagbft_rounds"),
            ({"csv_exists": False}, "stateroot_match=0"),
        ]:
            with self.subTest(changes=changes):
                self.write_replica(1, 3, **changes)
                gate = self.gate()
                self.assertFalse(gate["pass"])
                self.assertIn(reason, gate["reasons"])
                self.write_replica(1, 3)

    def test_summary_appends_dagbft_trailing_columns(self):
        trial = self.run / "trial"
        trial.mkdir()
        (trial / "exit_codes.txt").touch()
        legacy_fields = {"case": "S8N4_hi_A_sharded_dagbft", "run": 1, "gate_pass": 1}
        rec = {"case": "S8N4_hi_A_sharded_dagbft", **self.metrics(), **legacy_fields}
        with patch.object(rx, "summarize_run", return_value=rec):
            rx.write_summary(str(self.run))
        with (self.run / "summary.csv").open(newline="") as f:
            columns = next(csv.reader(f))
        self.assertEqual(columns[-len(rx.DAGBFT_SUMMARY_FIELDS):], list(rx.DAGBFT_SUMMARY_FIELDS))
        self.assertEqual([col for col in columns if col in legacy_fields], list(legacy_fields))


if __name__ == "__main__":
    unittest.main()
