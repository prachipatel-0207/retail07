"""Full-flow barriers, billing gate, idempotent retries and CDC recovery safety."""

import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from retail.cdc_pipeline import recover_retention_gap
from retail.full_flow import Coordinator, input_token, run
from retail.validation import ContractError


class FullFlowTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        jobs = {
            "bronze_" + s: {"id": i} for i, s in enumerate(("api", "batch", "cdc", "stream"), 1)
        }
        jobs["silver_ingestion"] = {"id": 5}
        (self.root / "bundle.json").write_text(json.dumps({"resources": {"jobs": jobs}}))
        self.states = {}

        def api(method, path, *args):
            if "runs/list" in path:
                return {"runs": []}
            rid = int(path.split("run_id=")[1])
            return {"state": self.states.get(rid, {"life_cycle_state": "RUNNING"})}

        self.workspace = SimpleNamespace(
            state=self.root,
            account={"source_epoch": "test"},
            api=Mock(side_effect=api),
            run_source=Mock(
                side_effect=lambda s, **k: {
                    "run_id": {"api": 101, "batch": 102, "cdc": 103, "stream": 104}[s]
                }
            ),
            run_silver=Mock(return_value={"run_id": 201}),
        )
        self.fps = {s: s + "-new" for s in ("api", "batch", "cdc", "stream")}

    def test_observation_samples_preserve_bad_json_without_exposing_api_bodies(self):
        from retail.databricks_silver import observation_payload

        self.assertIn("unparsed_json", observation_payload("{bad"))
        self.assertEqual(
            observation_payload('{"http_status":200,"body":{"secret":"value"}}'),
            {"http_status": 200},
        )
        self.assertEqual(
            observation_payload('{"raw_payload":{"sale_id":"S1","__$operation":4}}')["raw_payload"][
                "__$operation"
            ],
            4,
        )

    def test_cloud_test_verifier_refuses_an_incomplete_flow(self):
        from retail.cloud_test import verify_test

        data = self.root / "data/state"
        data.mkdir(parents=True)
        (data / "full-flow.json").write_text(json.dumps({"status": "RUNNING", "test_id": "a" * 32}))
        reports = Mock()
        workspace = SimpleNamespace(account={}, reports=reports)
        with (
            patch("retail.cloud_test.ROOT", self.root),
            patch("retail.cloud_test.protected_trial", return_value={}),
        ):
            with self.assertRaisesRegex(ContractError, "COMPLETE"):
                verify_test(workspace)
        reports.assert_not_called()

    def test_all_four_bronze_successes_trigger_one_silver_and_reserve_its_budget(self):
        c = Coordinator(self.workspace, 5)
        c.tick(self.fps, "masters", 1000)
        self.assertEqual(self.workspace.run_source.call_count, 4)
        self.assertEqual(c.remaining(), 1)
        self.workspace.run_silver.assert_not_called()
        self.states[101] = {"result_state": "SUCCESS"}
        c.tick(self.fps, "masters", 1100)
        self.workspace.run_silver.assert_not_called()
        self.assertEqual(self.workspace.run_source.call_count, 4)
        self.states.update({i: {"result_state": "SUCCESS"} for i in (102, 103, 104)})
        c.tick(self.fps, "masters", 1200)
        self.workspace.run_silver.assert_called_once()
        self.states[201] = {"result_state": "SUCCESS"}
        c.tick(self.fps, "masters", 1300)
        self.assertEqual(
            c.state["silver"]["committed_fingerprint"], input_token(c.state["sources"], "masters")
        )
        self.assertFalse(c.active())
        c.tick(self.fps, "masters", 1400)
        self.assertEqual(self.workspace.run_silver.call_count, 1)

    def test_failed_required_source_blocks_silver_even_after_other_successes(self):
        c = Coordinator(self.workspace, 6)
        c.tick(self.fps, "masters", 1000)
        self.states.update({i: {"result_state": "SUCCESS"} for i in (101, 102, 104)})
        self.states[103] = {"result_state": "FAILED"}
        c.tick(self.fps, "masters", 1100)
        self.workspace.run_silver.assert_not_called()
        c.tick(self.fps, "masters", 1301)
        self.workspace.run_silver.assert_not_called()
        self.states[103] = {"result_state": "SUCCESS"}
        c.tick(self.fps, "masters", 1400)
        self.workspace.run_silver.assert_called_once()

    def test_legacy_acknowledgements_cannot_skip_the_new_bronze_jobs(self):
        old = {
            "source_epoch": "test",
            "sources": {s: {"committed_fingerprint": fp} for s, fp in self.fps.items()},
            "days": {},
        }
        (self.root / "source-scheduler.json").write_text(json.dumps(old))
        c = Coordinator(self.workspace, 5)
        c.tick(self.fps, "masters", 1000)
        self.assertEqual(self.workspace.run_source.call_count, 4)
        self.workspace.run_silver.assert_not_called()

    def test_upload_readiness_gate_blocks_even_a_reference_only_silver_run(self):
        c = Coordinator(self.workspace, 5)
        for source, fp in self.fps.items():
            c.state["sources"][source].update(
                committed_fingerprint=fp, committed_job_id=c.job_ids[source]
            )
        c.tick(self.fps, "new-master-files", 1000, allow_bronze=False)
        self.workspace.run_silver.assert_not_called()
        self.workspace.run_source.assert_not_called()

    def test_cohort_is_not_partially_started_without_its_silver_budget(self):
        c = Coordinator(self.workspace, 5)
        c.starts = 1
        c.tick(self.fps, "masters", 1000)
        self.workspace.run_source.assert_not_called()
        self.assertTrue(c.state["blocked_reason"].startswith("BUDGET_"))

    def test_reserved_inflight_runs_do_not_poison_the_next_session_budget(self):
        c = Coordinator(self.workspace, 5)
        c.tick(self.fps, "masters", 1000)
        c.tick(self.fps, "masters", 1100)
        self.assertNotIn("blocked_reason", c.state)
        self.states.update({i: {"result_state": "SUCCESS"} for i in (101, 102, 103, 104)})
        c.tick(self.fps, "masters", 1200)
        self.states[201] = {"result_state": "SUCCESS"}
        c.tick(self.fps, "masters", 1300)
        self.assertNotIn("blocked_reason", c.state)
        # A prior session may legitimately exhaust its session cap. A fresh
        # session must recompute its budget rather than stop generation early.
        c.state["blocked_reason"] = "BUDGET_REQUIRES_4_STARTS"
        c.save()
        resumed = Coordinator(self.workspace, 5)
        self.assertNotIn("blocked_reason", resumed.state)
        self.assertEqual(resumed.remaining(), 5)

    def test_unknown_post_result_retries_same_token_without_reserving_twice(self):
        c = Coordinator(self.workspace, 5)
        self.workspace.run_source.side_effect = [TimeoutError("lost response"), {"run_id": 101}]
        with self.assertRaises(TimeoutError):
            c.submit("api", "new", 1000)
        token = c.state["sources"]["api"]["submission_token"]
        c.poll()
        self.assertEqual(c.starts, 1)
        self.assertEqual(
            self.workspace.run_source.call_args_list[0].kwargs["idempotency_token"], token
        )
        self.assertEqual(
            self.workspace.run_source.call_args_list[1].kwargs["idempotency_token"], token
        )

    def test_trial_failure_precedes_generation_and_sql_mutation(self):
        with (
            patch("retail.full_flow.protected_trial", side_effect=ContractError("trial required")),
            patch("retail.full_flow.Runtime") as runtime,
            patch("retail.full_flow.connect_source") as sql,
        ):
            with self.assertRaises(ContractError):
                run(self.workspace, 10, 5, 300)
            runtime.assert_not_called()
            sql.assert_not_called()

    def test_failed_bronze_does_not_acknowledge_new_input(self):
        c = Coordinator(self.workspace, 5)
        c.submit("api", "new", 1000)
        self.states[101] = {"result_state": "FAILED"}
        c.poll()
        self.assertNotIn("committed_fingerprint", c.state["sources"]["api"])
        self.workspace.run_silver.assert_not_called()

    def test_stopped_agent_blocks_recovery_generation_and_cloud_jobs(self):
        sql = Mock()
        sql._rows.return_value = [{"status_desc": "Stopped"}]
        with (
            patch("retail.full_flow.ROOT", self.root),
            patch("retail.full_flow.preflight", return_value=({"source_epoch": "test"}, {})),
            patch("retail.full_flow.connect_source") as connection,
            patch("retail.full_flow.Runtime") as runtime,
            patch("retail.full_flow.recover_retention_gap") as recovery,
        ):
            connection.return_value.__enter__.return_value = sql
            with self.assertRaisesRegex(ContractError, "Administrator"):
                run(self.workspace, 10, 5, 300)
            runtime.assert_not_called()
            recovery.assert_not_called()
            self.workspace.run_source.assert_not_called()

    def test_stop_does_not_retry_an_unconfirmed_submission(self):
        c = Coordinator(self.workspace, 5)
        self.workspace.run_source.side_effect = TimeoutError("lost response")
        with self.assertRaises(TimeoutError):
            c.submit("api", "new", 1000)
        c.poll(retry_submissions=False)
        self.assertEqual(self.workspace.run_source.call_count, 1)

    def test_retention_recovery_keeps_old_cursor_until_snapshot_succeeds(self):
        root = self.root / "dataset"
        (root / "state").mkdir(parents=True)
        old = {
            "source_epoch": "test",
            "last_spooled_lsn": "0x00000000000000000010",
            "bootstrap_delivery": "old",
        }
        path = root / "state/cdc.json"
        path.write_text(json.dumps(old))
        sql = SimpleNamespace(
            cdc_bounds=Mock(
                return_value=(bytes.fromhex("00" * 9 + "20"), bytes.fromhex("00" * 9 + "30"))
            )
        )
        with patch(
            "retail.cdc_pipeline.bootstrap", side_effect=RuntimeError("capture unavailable")
        ):
            with self.assertRaises(RuntimeError):
                recover_retention_gap(sql, {"source_epoch": "test"}, root)
        self.assertEqual(json.loads(path.read_text()), old)
        with patch(
            "retail.cdc_pipeline.bootstrap",
            return_value={
                "source_epoch": "test",
                "last_spooled_lsn": "0x00000000000000000030",
                "bootstrap_delivery": "new",
            },
        ):
            result = recover_retention_gap(sql, {"source_epoch": "test"}, root)
        self.assertFalse(result["expired_before_after_images_reconstructed"])
        self.assertTrue(result["old_spool_preserved"])
        self.assertEqual(json.loads(path.read_text())["last_spooled_lsn"], "0x00000000000000000030")
