"""SDK 0.27.0 tests. No service, provider, API key or network required."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from live_trace import LocalTrace, capture_demo
import outbox
import reconcile
from runner_check import run_check
from test_outbox import EVENTS, PLAN, TREE


class CaptureTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.db = Path(directory.name) / "queue"
        self.seal = self.db.with_name("seal")

    def test_six_callbacks_eleven_references_eight_unique(self):
        with patch.object(outbox, "MAX_REFERENCES", 11):
            _, _, accepted = capture_demo(self.db, "a")
            self.assertEqual(outbox.capacity(self.db)["referencesRemaining"], 0)
        self.assertEqual(outbox.capture(self.db, "a"), accepted)
        self.assertEqual(accepted["status"], "CLOSED")
        self.assertEqual(accepted["acceptedCallbacks"], 6)
        self.assertEqual(accepted["acceptedReferences"], 11)
        self.assertEqual(accepted["uniqueEvents"], 8)
        with self.assertRaises(ValueError):
            outbox.enqueue(self.db, "a", TREE, EVENTS)
        with self.assertRaises(ValueError):
            capture_demo(self.db, "a")
        with patch.object(outbox, "_deliver", return_value=(None, False, 0)):
            self.assertEqual(outbox.drain(self.db)["delivered"], 6)
        pin = reconcile.seal(self.db, self.seal)
        restored = reconcile._plan_hash(TREE), {e["eventId"]: outbox.digest(e) for e in EVENTS}
        with patch.object(reconcile, "_read_run", return_value=restored):
            comparison = reconcile.compare(self.seal, pin)
        self.assertTrue(comparison["valid"])
        self.assertEqual(comparison["closedCaptures"], ["a"])

    def test_nine_of_eleven_stops_even_after_drain(self):
        with patch.object(outbox, "MAX_REFERENCES", 9):
            with self.assertRaisesRegex(RuntimeError, "OPEN.*OverflowError"):
                capture_demo(self.db, "a")
            self.assertEqual(outbox.capacity(self.db)["referencesRemaining"], 0)
        with patch.object(outbox, "_deliver", return_value=(None, False, 0)):
            self.assertEqual(outbox.drain(self.db)["delivered"], 5)
        self.assertEqual(outbox.stats(self.db), dict(pending=0, dead=0))
        self.assertEqual(outbox.capture(self.db, "a"), dict(run="a", status="OPEN",
                         expectedCallbacks=6, acceptedCallbacks=5, expectedReferences=11,
                         acceptedReferences=9, uniqueEvents=7, matches=False))
        with self.assertRaisesRegex(AssertionError, "Incomplete capture"):
            outbox.close_capture(self.db, "a")
        with self.assertRaisesRegex(AssertionError, "Open capture"):
            reconcile.seal(self.db, self.seal)
        self.assertFalse(self.seal.exists())

    def test_interrupt_before_closing_persists_open_marker(self):
        with patch.object(LocalTrace, "finish", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                capture_demo(self.db, "a")
        self.assertEqual(outbox.capture(self.db, "a")["status"], "OPEN")
        self.assertEqual(outbox.capacity(self.db)["openCaptures"], 1)
        with self.assertRaisesRegex(AssertionError, "Open capture"):
            reconcile.seal(self.db, self.seal)

    def test_equal_counts_cannot_hide_missing_callback(self):
        outbox.open_capture(self.db, "a", PLAN)
        for start, end in [(0, 2), (2, 5), (2, 5)]:
            outbox.enqueue(self.db, "a", TREE, EVENTS[start:start+1], callback=True)
            outbox.enqueue(self.db, "a", TREE, EVENTS[start:end], callback=True)
        self.assertEqual(outbox.capacity(self.db)["references"], 11)
        with self.assertRaisesRegex(AssertionError, "Incomplete capture"):
            outbox.close_capture(self.db, "a")

    def test_runner_allocates_ids_and_keeps_inferred_coverage_unknown(self):
        first, second = run_check(), run_check()
        self.assertNotEqual(first["traceId"], second["traceId"])
        self.assertTrue({e["eventId"] for e in first["events"]}.isdisjoint(
                        e["eventId"] for e in second["events"]))
        self.assertIsNone(first["mappedCoverage"])
        self.assertEqual(first["capture"], "UNVERIFIED")
        self.assertNotIn("local prompt", json.dumps(first))
        self.assertNotIn("local response", json.dumps(first))


if __name__ == "__main__":
    unittest.main()
