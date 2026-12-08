"""Content reuse and source scheduler recovery invariants."""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from retail.databricks_silver import storage_plan
from retail.source_scheduler import due


class StorageReuseTests(unittest.TestCase):
    def test_unchanged_tables_reuse_the_original_partition_across_many_runs(self):
        first = storage_plan("p1", {"dim_product": "hash"}, {"dim_product": 667}, [])
        for i in range(2, 8):
            first = storage_plan("p" + str(i), {"dim_product": "hash"}, {"dim_product": 667}, first)
            self.assertEqual(first[0]["storage_publication_id"], "p1")

    def test_changed_content_and_count_require_new_storage(self):
        previous = storage_plan("p1", {"fact_sales": "a"}, {"fact_sales": 12}, [])
        self.assertEqual(
            storage_plan("p2", {"fact_sales": "b"}, {"fact_sales": 12}, previous)[0][
                "storage_publication_id"
            ],
            "p2",
        )
        self.assertEqual(
            storage_plan("p2", {"fact_sales": "a"}, {"fact_sales": 13}, previous)[0][
                "storage_publication_id"
            ],
            "p2",
        )
        self.assertEqual(previous[0]["publication_id"], "p1")

    def test_missing_table_never_reuses_an_unrelated_table(self):
        self.assertEqual(
            storage_plan("p2", {"fact_returns": "a"}, {"fact_returns": 0}, [])[0][
                "storage_publication_id"
            ],
            "p2",
        )


class SourceCadenceTests(unittest.TestCase):
    def test_no_inputs_or_unchanged_inputs_never_start_idle_spark(self):
        self.assertFalse(due("stream", None, {}, 1000))
        self.assertFalse(due("api", "a", {"committed_fingerprint": "a"}, 1000))

    def test_pending_runs_and_source_specific_intervals_prevent_overlap(self):
        self.assertFalse(due("stream", "a", {"run_id": 1}, 1000))
        self.assertFalse(due("cdc", "a", {"last_started": 800}, 1000))
        self.assertTrue(due("stream", "a", {"last_started": 800}, 1000))
        self.assertTrue(due("cdc", "a", {"last_started": 700}, 1000))

    def test_failed_delivery_is_retried_but_only_after_cadence(self):
        failed = {"last_started": 900, "last_result": "FAILED", "committed_fingerprint": "old"}
        self.assertFalse(due("cdc", "new", failed, 1000))
        self.assertTrue(due("cdc", "new", failed, 1200))


class IndependentRoutingTests(unittest.TestCase):
    def test_each_source_submits_only_its_own_job(self):
        from retail.databricks_deploy import Workspace

        with tempfile.TemporaryDirectory() as temporary:
            state = Path(temporary)
            ids = {
                source: index for index, source in enumerate(("api", "batch", "cdc", "stream"), 1)
            }
            (state / "bundle.json").write_text(
                json.dumps(
                    {
                        "resources": {
                            "jobs": {
                                "bronze_" + source: {"id": job_id} for source, job_id in ids.items()
                            }
                        }
                    }
                )
            )
            for source, job_id in ids.items():
                workspace = object.__new__(Workspace)
                workspace.account = {}
                workspace.state = state
                workspace.api = Mock(side_effect=[{"runs": []}, {"run_id": job_id * 100}])
                with patch("retail.databricks_deploy.protected_trial") as guard:
                    result = workspace.run_source(source)
                guard.assert_called_once_with({})
                self.assertEqual(result["source"], source)
                workspace.api.assert_called_with(
                    "post", "/api/2.2/jobs/run-now", {"job_id": job_id}
                )
