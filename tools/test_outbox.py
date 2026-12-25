"""Exercise capture and retry policy without the SDK, database service or network."""
from concurrent.futures import ThreadPoolExecutor
from email.utils import formatdate
import json
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from contextlib import redirect_stdout
from io import StringIO
from unittest.mock import Mock, patch

import outbox
import reconcile
from lab import ROOT
from sdk_import import normalize

PLAN = json.loads((ROOT / "examples/retry-plan.json").read_text())
_, TREE, EVENTS = normalize((ROOT / "examples/retry.jsonl").read_text().splitlines(), PLAN)


def reply(status=200, run="a", after=None):
    response = Mock(status=status)
    response.getheader.return_value = after
    response.read.return_value = json.dumps(dict(runId=run, cursor=8)).encode()
    return response


class OutboxTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.db = Path(directory.name) / "private" / "queue.sqlite3"
        http = patch("outbox.http.client.HTTPConnection")
        self.http = http.start().return_value
        self.addCleanup(http.stop)

    def add(self, run="a", **kwargs):
        return outbox.enqueue(self.db, run, TREE, EVENTS, **kwargs)

    def test_private_files_and_unexpected_data(self):
        self.add()
        self.assertEqual(self.db.stat().st_mode & 0o777, 0o600)
        self.assertEqual(self.db.parent.stat().st_mode & 0o777, 0o700)
        with self.assertRaises(AssertionError):
            outbox.enqueue(self.db, "a", TREE, [dict(EVENTS[0], prompt="private")])
        self.assertNotIn(b"private", self.db.read_bytes())
        self.db.chmod(0o644)
        with self.assertRaises(PermissionError):
            self.add()
        self.db.chmod(0o600)
        self.db.parent.chmod(0o755)
        with self.assertRaises(PermissionError):
            self.add()

    def test_read_only_inspection_never_creates_a_missing_queue(self):
        for read in (outbox.stats, outbox.capacity, outbox.inspect, outbox.metrics):
            with self.assertRaises(FileNotFoundError):
                read(self.db)
            self.assertFalse(self.db.parent.exists())
        self.add()
        typo = self.db.with_name("typo")
        with self.assertRaises(FileNotFoundError):
            outbox.capture(typo, "a")
        self.assertFalse(typo.exists())
        before = self.db.read_bytes()
        space = outbox.capacity(self.db)
        self.assertEqual(self.db.read_bytes(), before)
        self.assertEqual(space["batchesRemaining"], 9999)
        self.assertEqual(space["runsRemaining"], 9999)
        self.assertEqual(space["referencesRemaining"], 128000-len(EVENTS))
        self.assertEqual(space["unverifiedRuns"], 1)
        self.http.getresponse.return_value = reply()
        outbox.drain(self.db)
        after = outbox.capacity(self.db)
        self.assertEqual(after["batchesRemaining"], 10000)
        self.assertEqual(space["referencesRemaining"], after["referencesRemaining"])

    def test_legacy_queue_and_seal_remain_confirmed_only(self):
        self.add()
        with outbox._connect(self.db) as conn, conn:
            conn.execute("PRAGMA foreign_keys=OFF")
            conn.execute("CREATE TABLE v4(run TEXT PRIMARY KEY, tree TEXT NOT NULL)")
            conn.execute("INSERT INTO v4 SELECT run,tree FROM runs")
            conn.execute("DROP TABLE runs")
            conn.execute("ALTER TABLE v4 RENAME TO runs")
            conn.execute("PRAGMA user_version=4")
        before = self.db.read_bytes()
        self.assertEqual(outbox.capture(self.db, "a")["status"], "UNVERIFIED")
        self.assertEqual(outbox.capacity(self.db)["unverifiedRuns"], 1)
        self.assertEqual(before, self.db.read_bytes())
        self.http.getresponse.return_value = reply()
        self.assertEqual(outbox.drain(self.db)["delivered"], 1)
        self.assertEqual(outbox.capture(self.db, "a")["status"], "UNVERIFIED")
        path, _ = self.freeze()
        data = json.loads(path.read_text())
        data.pop("closedCaptures")
        data["version"] = 1
        path.write_text(json.dumps(data, sort_keys=True, separators=(",", ":")))
        result = self.compare_restore((path, outbox.digest(data)))
        self.assertTrue(result["valid"])
        self.assertEqual(result["scope"], "confirmedEvents")
        self.assertEqual(result["closedCaptures"], [])

    def test_atomic_capacity(self):
        def try_add(_):
            try:
                return self.add(limit=3)
            except OverflowError:
                return None
        with ThreadPoolExecutor(max_workers=6) as pool:
            accepted = [n for n in pool.map(try_add, range(12)) if n]
        self.assertEqual(len(set(accepted)), 3)
        self.assertEqual(outbox.stats(self.db), dict(pending=3, dead=0))

    def test_ledger_capacity_and_old_database(self):
        with patch.object(outbox, "MAX_REFERENCES", len(EVENTS)):
            self.add()
            self.http.getresponse.side_effect = [reply(), reply()]
            outbox.drain(self.db)
            with self.assertRaises(OverflowError):
                self.add()
        self.assertEqual(outbox.stats(self.db)["pending"], 0)
        old = self.db.with_name("legacy.sqlite")
        old.touch(mode=0o600)
        legacy = sqlite3.connect(old)
        legacy.execute("CREATE TABLE runs(run TEXT PRIMARY KEY, tree TEXT NOT NULL)")
        legacy.close()
        with self.assertRaisesRegex(ValueError, "Unsupported queue"):
            outbox.stats(old)

    def test_ack_and_removal_roll_back_together(self):
        self.add()
        with outbox._connect(self.db) as conn:
            conn.execute("""CREATE TRIGGER inject BEFORE DELETE ON batches
                            BEGIN SELECT RAISE(ABORT, 'injected crash'); END""")
        self.http.getresponse.return_value = reply()
        with self.assertRaises(sqlite3.IntegrityError):
            outbox.drain(self.db)
        self.assertEqual(outbox.metrics(self.db)["retrying"], 1)
        with outbox._connect(self.db) as conn:
            self.assertIsNone(conn.execute("SELECT acked FROM receipts").fetchone()[0])
            conn.execute("DROP TRIGGER inject")
        self.assertEqual(outbox.drain(self.db)["delivered"], 1)
        self.assertEqual(outbox.metrics(self.db)["oldestPendingSeconds"], 0)

    def freeze(self, name="ledger.json"):
        target = self.db.with_name(name)
        return target, reconcile.seal(self.db, target)

    def compare_restore(self, seal, events=EVENTS, tree=TREE):
        check = reply()
        check.read.return_value = json.dumps(dict(valid=True, runId="a", eventCount=len(events),
                                                committedCursor=len(events))).encode()
        plan = reply()
        plan.read.return_value = json.dumps(tree).encode()
        stream = reply()
        stream.__iter__ = Mock(return_value=iter(
            line for i, event in enumerate(events, 1)
            for line in (f"id: {i}\n".encode(), b"event: agent\n",
                         f"data: {json.dumps(event)}\n".encode(), b"\n")))
        self.http.getresponse.side_effect = [check, plan, stream]
        return reconcile.compare(*seal)

    def test_reconciliation_observes_event_contents(self):
        self.add()
        self.add()
        self.http.getresponse.return_value = reply()
        self.assertEqual(outbox.drain(self.db)["delivered"], 2)
        target, pin = self.freeze()
        self.assertEqual(target.stat().st_mode & 0o777, 0o600)
        self.assertNotIn("USAGE_UNKNOWN", target.read_text())
        self.assertNotIn("tokens", target.read_text())
        result = self.compare_restore((target, pin), EVENTS[::-1])
        self.assertTrue(result["valid"])
        self.assertEqual(result["eventCount"], 8)
        self.assertTrue(result["resetCursor"])
        partial = self.compare_restore((target, pin), EVENTS[:6])
        self.assertFalse(partial["valid"])
        self.assertEqual(partial["confirmedMissingCount"], 2)
        self.assertEqual([x["eventId"] for x in partial["missing"]], [e["eventId"] for e in EVENTS[6:]])
        altered = [dict(e, kind="USAGE_ZERO") if e["kind"] == "USAGE_UNKNOWN" else e for e in EVENTS]
        changed = self.compare_restore((target, pin), altered)
        self.assertFalse(changed["valid"])
        self.assertEqual(len(changed["conflicts"]), 1)
        extra = self.compare_restore((target, pin), EVENTS+[dict(EVENTS[0], eventId="extra")])
        self.assertFalse(extra["valid"])
        self.assertEqual(extra["unexpected"], [dict(run="a", eventId="extra")])
        wrong = self.compare_restore((target, pin), tree=dict(TREE, sourceDigest="0"*64))
        self.assertFalse(wrong["valid"])
        self.http.getresponse.side_effect = [reply(404)]
        absent = reconcile.compare(target, pin)
        self.assertEqual(absent["missingRuns"], ["a"])
        self.assertEqual(absent["confirmedMissingCount"], 8)
        self.assertFalse(absent["valid"])

    def test_seal_rejects_gaps_and_untrusted_evidence(self):
        self.add()
        self.http.getresponse.return_value = reply()
        outbox.drain(self.db)
        first, pin = self.freeze()
        with self.assertRaises(FileExistsError):
            self.freeze()
        self.add()
        outbox.drain(self.db)
        second, pin2 = self.freeze("second.json")
        for path, key in [(first, pin2), (second, pin), (second, ""), (first, None)]:
            result = reconcile.compare(path, key)
            self.assertFalse(result["valid"])
            self.assertEqual(result["reason"], "invalid_seal")
            self.assertIsNone(result["confirmedMissingCount"])
        self.http.getresponse.side_effect = TimeoutError()
        failure = reconcile.compare(second, pin2)
        self.assertFalse(failure["valid"])
        self.assertEqual(failure["reason"], "unverified_service")
        with outbox._connect(self.db) as conn, conn:
            conn.execute("DELETE FROM receipts WHERE id=2")
        with self.assertRaises(AssertionError):
            self.freeze("gap.json")

    def test_pending_and_dead_never_match(self):
        self.add()
        self.http.getresponse.side_effect = [reply(), reply(409)]
        outbox.drain(self.db)
        self.add()
        self.assertEqual(outbox.metrics(self.db)["dead"], 1)
        result = self.compare_restore(self.freeze())
        self.assertEqual(result["reason"], "unconfirmed")
        self.assertEqual(len(result["unconfirmed"]), 2)
        self.assertFalse(result["valid"])
        self.assertIsNone(result["confirmedMissingCount"])

    def test_frozen_even_after_success(self):
        self.add()
        self.http.getresponse.side_effect = [reply(), reply()]
        self.assertEqual(outbox.drain(self.db)["delivered"], 1)
        for changed in (dict(TREE, sourceDigest="0"*64), dict(TREE, tasks=TREE["tasks"][:1])):
            with self.assertRaises(ValueError):
                outbox.enqueue(self.db, "a", changed, EVENTS)
        outbox.enqueue(self.db, "a", dict(TREE, tasks=TREE["tasks"][::-1]), EVENTS)
        self.assertEqual(outbox.stats(self.db)["pending"], 1)

    def test_conflict_isolation_and_requeue(self):
        key = self.add()
        self.add("b")
        self.http.getresponse.side_effect = [reply(), reply(409), reply(run="b"), reply(run="b")]
        self.assertEqual(outbox.drain(self.db), dict(dead=1, pending=0, delivered=1, attempted=2))
        self.assertEqual(outbox.inspect(self.db)[0]["error"], "HTTP 409")
        self.assertEqual(outbox.drain(self.db)["attempted"], 0)
        with self.assertRaises(OverflowError):
            self.add(limit=1)
        outbox.requeue(self.db, key)
        with self.assertRaises(ValueError):
            outbox.requeue(self.db, key)
        self.http.getresponse.side_effect = [reply(), reply()]
        self.assertEqual(outbox.drain(self.db)["delivered"], 1)
        posts = [call.args[2] for call in self.http.request.call_args_list
                 if call.args[1] == "/runs/a/events"]
        self.assertEqual(len(posts), 2)
        self.assertEqual(posts[0], posts[1])

    def test_retry_after_and_invalid_ack(self):
        self.add()
        self.http.getresponse.side_effect = [
            reply(503, after=formatdate(115, usegmt=True)), reply(429, after="30"),
            reply(), reply(run="wrong"), reply(), TimeoutError("private")]
        for instant, earliest, latest in [(100,115,115), (115,145,145), (145,149,153), (154,162,170)]:
            with patch("outbox.time.time", return_value=instant):
                self.assertEqual(outbox.drain(self.db)["pending"], 1)
                row, = outbox.inspect(self.db)
                self.assertLessEqual(earliest, row["due"])
                self.assertLessEqual(row["due"], latest)
                self.assertNotIn("private", str(row))
                self.assertEqual(outbox.drain(self.db)["attempted"], 0)

    def test_attempt_budget_survives_interrupted_send(self):
        self.add()
        self.http.getresponse.side_effect = KeyboardInterrupt
        for n in range(1, 9):
            with self.assertRaises(KeyboardInterrupt):
                outbox.drain(self.db)
            self.assertEqual(outbox.inspect(self.db)[0]["attempts"], n)
        self.assertEqual(outbox.drain(self.db), dict(dead=1, pending=0, delivered=0, attempted=0))

    def test_worker_retries_until_ack(self):
        self.add()

        def respond():
            if self.http.getresponse.call_count == 1:
                return reply(503)
            if self.http.getresponse.call_count == 3:
                signal.raise_signal(signal.SIGINT)
            return reply()

        self.http.getresponse.side_effect = respond
        with redirect_stdout(StringIO()):
            self.assertEqual(outbox.worker(self.db), dict(worker="stopped", pending=0, dead=0))
        self.assertEqual(self.http.getresponse.call_count, 3)

    def test_worker_owns_sender_until_ctrl_c(self):
        command = [sys.executable, "-B", outbox.__file__, "--db", str(self.db), "worker"]
        with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as process:
            try:
                self.assertEqual(json.loads(process.stdout.readline())["worker"], "started")
                with self.assertRaises(BlockingIOError):
                    outbox.drain(self.db)
                process.send_signal(signal.SIGINT)
                output, _ = process.communicate(timeout=5)
                self.assertEqual(json.loads(output)["worker"], "stopped")
            finally:
                if process.poll() is None:
                    process.kill()
        self.assertEqual(outbox.drain(self.db)["attempted"], 0)


if __name__ == "__main__":
    unittest.main()
