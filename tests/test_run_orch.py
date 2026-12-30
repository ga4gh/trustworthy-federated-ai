"""Tests for the orchestrator with fake TES clients. Run with: python -m unittest discover tests"""
import contextlib
import io
import os
import sys
import unittest
from types import SimpleNamespace
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import run_orch


class FakeTES:
    """Completes each task, unless ``outcomes`` names another state or an exception for it."""

    def __init__(self, dispatched, outcomes):
        self.dispatched = dispatched
        self.outcomes = outcomes

    def create_task(self, task):
        self.dispatched.append(task.name)
        return task.name

    def get_task(self, task_id, view):
        outcome = self.outcomes.get(task_id, "COMPLETE")
        if isinstance(outcome, Exception):
            raise outcome
        return SimpleNamespace(state=outcome)


class TestOrchestrator(unittest.TestCase):
    def run_pipeline(self, outcomes):
        """Returns the names of the dispatched tasks and the error that stopped the run."""
        dispatched = []
        fake = FakeTES(dispatched, outcomes)
        clients = mock.patch.dict(run_orch.TES_CLIENTS, {node: fake for node in run_orch.TES_CLIENTS})
        with clients, contextlib.redirect_stdout(io.StringIO()):
            try:
                run_orch.main()
            except run_orch.TaskFailed as error:
                return dispatched, str(error)
        return dispatched, None

    def test_each_round_is_aggregated_after_its_sites(self):
        dispatched, error = self.run_pipeline({})
        self.assertIsNone(error)
        self.assertEqual(dispatched.pop(0), "Server-Bootstrap")
        for r in range(1, run_orch.ROUNDS + 1):
            clients, dispatched = dispatched[:len(run_orch.SITES)], dispatched[len(run_orch.SITES):]
            self.assertCountEqual(clients, [f"Client_Site_{site}_Round_{r}" for site in run_orch.SITES])
            self.assertEqual(dispatched.pop(0), f"Server_Aggregation_Round_{r}")
        self.assertEqual(dispatched, [])

    def test_failed_site_stops_the_round_before_the_aggregation(self):
        for outcome in ("EXECUTOR_ERROR", "SYSTEM_ERROR", "CANCELED", ConnectionError("TES is down")):
            with self.subTest(outcome=outcome):
                dispatched, error = self.run_pipeline({"Client_Site_2_Round_3": outcome})
                self.assertIn("Server_Aggregation_Round_2", dispatched)
                self.assertNotIn("Server_Aggregation_Round_3", dispatched)
                self.assertIn("Round 3", error)
                self.assertIn("Site-2", error)
                self.assertNotIn("Site-1", error)

    def test_failed_central_task_stops_the_run(self):
        dispatched, error = self.run_pipeline({"Server_Aggregation_Round_1": "SYSTEM_ERROR"})
        self.assertIn("Central-Node", error)
        self.assertEqual(dispatched[-1], "Server_Aggregation_Round_1")


if __name__ == "__main__":
    unittest.main()
