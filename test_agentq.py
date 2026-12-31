import io
import json
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

import agentq


class FakeClock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


class QueueTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.db = Path(folder.name) / "test.db"
        self.clock = FakeClock()
        self.queue = agentq.Queue(self.db, clock=self.clock)

    def run_cli(self, *args):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = agentq.main(["--db", str(self.db), *args])
        return code, out.getvalue(), err.getvalue()

    def test_claims_oldest_first_then_none(self):
        first, second = self.queue.add("one"), self.queue.add("two")
        self.assertEqual(self.queue.claim("a")["id"], first)
        self.assertEqual(self.queue.claim("b")["id"], second)
        self.assertIsNone(self.queue.claim("c"))

    def test_threads_never_claim_the_same_job(self):
        ids = [self.queue.add(f"job {n}") for n in range(30)]

        def drain(name):
            claimed = []
            while job := self.queue.claim(name):
                claimed.append(job["id"])
            return claimed

        with ThreadPoolExecutor(6) as pool:
            batches = list(pool.map(drain, "abcdef"))
        self.assertEqual(sorted(sum(batches, [])), ids)

    def test_locked_file_is_skipped_even_when_spelled_differently(self):
        self.queue.add("one", ["src/api.py"])
        self.queue.add("two", [".\\SRC\\api.py"])
        free = self.queue.add("three", ["src/db.py"])
        self.queue.claim("a")
        self.assertEqual(self.queue.claim("b")["id"], free)
        self.assertIsNone(self.queue.claim("c"))

    def test_finish_frees_the_file(self):
        self.queue.add("one", ["a.py"])
        second = self.queue.add("two", ["a.py"])
        job = self.queue.claim("a")
        self.assertEqual(self.queue.finish(job["id"], job["attempt"]), "done")
        self.assertEqual(self.queue.claim("b")["id"], second)

    def test_blocked_job_does_not_hold_its_other_files(self):
        self.queue.add("one", ["a.py"])
        self.queue.add("both", ["a.py", "b.py"])
        third = self.queue.add("three", ["b.py"])
        self.queue.claim("a")
        self.assertEqual(self.queue.claim("b")["id"], third)

    def test_heartbeat_keeps_the_lease(self):
        self.queue.add("slow")
        job = self.queue.claim("a", lease=10)
        self.clock.now += 8
        self.queue.heartbeat(job["id"], job["attempt"], lease=10)
        self.clock.now += 8
        self.assertIsNone(self.queue.claim("b"))
        self.assertEqual(self.queue.finish(job["id"], job["attempt"]), "done")

    def test_expired_job_moves_on_and_old_worker_is_refused(self):
        self.queue.add("job", ["a.py"])
        old = self.queue.claim("same-name", lease=10)
        self.clock.now += 10
        new = self.queue.claim("same-name", lease=10)
        self.assertEqual((new["id"], new["attempt"]), (old["id"], 2))
        with self.assertRaises(agentq.LeaseLost):
            self.queue.finish(old["id"], old["attempt"])
        with self.assertRaises(agentq.LeaseLost):
            self.queue.heartbeat(old["id"], old["attempt"])
        self.assertEqual(self.queue.finish(new["id"], new["attempt"]), "done")

    def test_errors_retry_up_to_the_cap(self):
        self.queue.add("bad", max_attempts=2)
        states = []
        for _ in range(2):
            job = self.queue.claim("a")
            states.append(self.queue.finish(job["id"], job["attempt"], error="boom"))
        self.assertEqual(states, ["queued", "failed"])
        self.assertIsNone(self.queue.claim("a"))
        self.assertEqual(self.queue.rows()[0]["error"], "boom")

    def test_expiry_counts_towards_the_cap(self):
        self.queue.add("crashes", max_attempts=1)
        self.queue.claim("a", lease=5)
        self.clock.now += 6
        row = self.queue.rows()[0]
        self.assertEqual((row["state"], row["error"]), ("failed", "lease expired"))

    def test_bad_input_is_rejected(self):
        with self.assertRaises(ValueError):
            self.queue.add("job", max_attempts=0)
        with self.assertRaises(ValueError):
            self.queue.add("job", [" "])
        self.assertEqual(self.queue.rows(), [])
        self.queue.add("job")
        with self.assertRaises(ValueError):
            self.queue.claim("a", lease=0)
        self.assertEqual(self.queue.rows()[0]["state"], "queued")

    def test_status_shows_worker_lease_and_totals(self):
        self.queue.add("fix bug", ["a.py"])
        self.queue.add("later")
        self.queue.claim("agent-1", lease=60)
        lines = agentq.status_text(self.queue).splitlines()
        self.assertEqual(lines[1].split(),
                         ["1", "running", "1/3", "agent-1", "60s", "a.py", "fix", "bug"])
        self.assertEqual(lines[-1], "queued 1, running 1, done 0, failed 0")

    def test_command_line_round_trip(self):
        self.assertEqual(self.run_cli("add", "fix", "--file", "a.py")[1], "added job 1\n")
        code, out, _ = self.run_cli("claim", "--worker", "agent-1")
        self.assertEqual((code, json.loads(out)),
                         (0, {"id": 1, "attempt": 1, "task": "fix", "files": ["a.py"]}))
        self.assertEqual(self.run_cli("heartbeat", "1", "1")[0], 0)
        self.assertEqual(self.run_cli("done", "1", "1", "--note", "ok")[1], "job 1 done\n")
        self.assertEqual(self.run_cli("claim", "--worker", "agent-1")[:2], (1, "null\n"))
        code, _, err = self.run_cli("done", "1", "1")
        self.assertEqual(code, 2)
        self.assertIn("does not hold a live lease", err)

    def test_demo_passes(self):
        code, out, _ = self.run_cli("demo")
        self.assertEqual(code, 0)
        self.assertIn("Jobs started: 12\nJobs run twice: 0\n", out)
        self.assertIn("File lock clashes: 0\nResult: PASS\n", out)


if __name__ == "__main__":
    unittest.main()
