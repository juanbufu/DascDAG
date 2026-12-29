"""Fixture tests for the CLPA terminal acceptance gate. No hosts are contacted."""

import csv
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import run_cluster as cluster
import run_experiments as rx


class CLPACloseoutFixtures(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.run = Path(temporary.name)
        (self.run / "stdout").mkdir()
        for shard in range(2):
            for node in range(2):
                self.write_replica(shard, node)

    def write_replica(self, shard, node, *, log_height=12, csv_height=12,
                      log_state=None, csv_state=None, log_location=None, csv_location=None,
                      terminal=True, csv_exists=True):
        state = str(shard + 1) * 64
        location = str(shard + 3) * 64
        log = self.run / "stdout" / f"node_s{shard}_n{node}.log"
        lines = ['msg="block is added" "block height"=12']
        if terminal:
            lines.append(f'msg="CLPA terminal commit" "block height"={log_height} '
                         f'"state root"={log_state or state} "location root"={log_location or location}')
        if node == 0:
            lines.append(f'msg="CLPA migration totals" "completed epochs"={2+shard} '
                         f'"migrated accounts"={3+shard} "held payer txs"=5 "concurrent tx segments"=6')
        lines.append('msg="consensus node is closing"')
        log.write_text("\n".join(lines))
        path = self.run / "exp" / "block_record" / f"shard={shard}_node={node}" / "block_record.csv"
        path.parent.mkdir(parents=True, exist_ok=True)
        if csv_exists:
            with path.open("w", newline="") as f:
                writer = csv.writer(f)
                writer.writerow(("StateRoot", "Number", "LocationRoot"))
                writer.writerow((csv_state or state, csv_height, csv_location or location))
        else:
            path.unlink()

    def metrics(self):
        return rx.pbft_replica_metrics(str(self.run), 2, 2, require_all_roots=True)

    def gate(self):
        return cluster.evaluate_acceptance_gate({
            "consensus": "shardcutter_ftl", "exit_ok": 1,
            "tx_number": 3, "committed": 3, "detail_rows": 3,
            "detail_unique_rows": 3, "bftdest_records": 3,
            **self.metrics(),
        }, str(self.run))

    def test_matching_roots_and_migration_totals(self):
        gate = self.gate()
        self.assertTrue(gate["pass"], gate["reasons"])
        self.assertEqual(gate["migration"], {
            "clpa_epochs_completed": 2, "clpa_migrated_accounts": 7,
            "ftl_held_payer_txs": 10, "ftl_concurrent_tx_segments": 12,
        })

    def test_reject_stale_missing_or_inconsistent_terminal_evidence(self):
        for changes, reason in [
            ({"log_height": 11}, "height_match=0"),
            ({"csv_height": 11}, "stateroot_match=0"),
            ({"csv_state": "f" * 64}, "stateroot_match=0"),
            ({"csv_location": "f" * 64}, "locationroot_match=0"),
            ({"log_location": "f" * 64, "csv_location": "f" * 64}, "locationroot_match=0"),
            ({"terminal": False}, "height_match=0"),
            ({"csv_exists": False}, "locationroot_match=0"),
        ]:
            with self.subTest(changes=changes):
                self.write_replica(1, 1, **changes)
                gate = self.gate()
                self.assertFalse(gate["pass"])
                self.assertIn(reason, gate["reasons"])

    def test_summary_appends_optional_columns(self):
        trial = self.run / "trial"
        trial.mkdir()
        (trial / "exit_codes.txt").touch()
        legacy_fields = {"case": "case", "run": 1, "gate_pass": 1}
        rec = {"case": "case", **self.metrics(), **legacy_fields}
        with patch.object(rx, "summarize_run", return_value=rec):
            rx.write_summary(str(self.run))
        with (self.run / "summary.csv").open(newline="") as f:
            columns = next(csv.reader(f))
        self.assertEqual(columns[-len(rx.CLPA_SUMMARY_FIELDS):], list(rx.CLPA_SUMMARY_FIELDS))
        self.assertEqual([col for col in columns if col in legacy_fields], list(legacy_fields))

    def test_legacy_leader_only_csv_still_accepted(self):
        self.write_replica(0, 1, csv_exists=False, terminal=False)
        self.write_replica(1, 1, csv_exists=False, terminal=False)
        metrics = rx.pbft_replica_metrics(str(self.run), 2, 2)
        self.assertEqual(metrics["shard_stateroot_match"], 1)
        self.assertEqual(metrics["all_replica_height_match"], 1)
        self.assertNotIn("shard_locationroot_match", metrics)


if __name__ == "__main__":
    unittest.main()
