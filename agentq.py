"""agentq: a small job queue on sqlite3 for running several coding agents."""
import argparse
import json
import posixpath
import sqlite3
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

JOBS_TABLE = """CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT, task TEXT NOT NULL, files TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'queued', attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL, worker TEXT, lease_until REAL, result TEXT, error TEXT)"""
LOCKS_TABLE = "CREATE TABLE IF NOT EXISTS locks (path TEXT PRIMARY KEY, job_id INTEGER)"
ROW = "{:>3}  {:<7}  {:<5}  {:<8}  {:<5}  {:<22}  {}"
COMMANDS = {"demo": "", "status": "", "add": "task --file --max-attempts",
            "claim": "--worker --lease", "heartbeat": "id attempt --lease",
            "done": "id attempt --note", "fail": "id attempt --note"}
ARGUMENTS = {"task": {}, "id": {"type": int}, "attempt": {"type": int},
             "--file": {"action": "append", "help": "path to lock, repeatable"},
             "--max-attempts": {"type": int, "default": 3}, "--worker": {"required": True},
             "--lease": {"type": float, "default": 300, "help": "seconds, default 300"},
             "--note": {"default": "", "help": "result or error text"}}


class LeaseLost(Exception):
    """The caller no longer holds this job."""


def lock_key(path):
    """Give different spellings of one path the same key. Case is ignored."""
    if not path.strip():
        raise ValueError("file path must not be empty")
    return posixpath.normpath(path.replace("\\", "/")).casefold()


class Queue:
    def __init__(self, path, clock=time.time):
        self.path, self.clock = str(path), clock
        with self._transaction() as db:
            db.execute(JOBS_TABLE)
            db.execute(LOCKS_TABLE)

    @contextmanager
    def _transaction(self):
        """One connection per call. IMMEDIATE lets in one writer at a time."""
        db = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        db.row_factory = sqlite3.Row
        try:
            with db:  # commits on success, rolls back on error
                db.execute("BEGIN IMMEDIATE")
                yield db
        finally:
            db.close()

    def add(self, task, files=(), max_attempts=3):
        if max_attempts < 1:
            raise ValueError("max attempts must be at least 1")
        for path in files:
            lock_key(path)  # reject bad paths before saving
        with self._transaction() as db:
            return db.execute("INSERT INTO jobs (task, files, max_attempts) VALUES (?, ?, ?)",
                              (task, json.dumps(list(files)), max_attempts)).lastrowid

    def claim(self, worker, lease=300):
        """Take the oldest queued job whose files are all free, or return None."""
        with self._transaction() as db:
            self._expire(db)
            until = self._lease_end(lease)
            held = {row["path"] for row in db.execute("SELECT path FROM locks")}
            for row in db.execute("SELECT * FROM jobs WHERE state = 'queued' ORDER BY id").fetchall():
                files, attempt = json.loads(row["files"]), row["attempts"] + 1
                keys = {lock_key(path) for path in files}
                if keys & held:
                    continue
                db.execute("UPDATE jobs SET state = 'running', attempts = ?, worker = ?, "
                           "lease_until = ? WHERE id = ?", (attempt, worker, until, row["id"]))
                db.executemany("INSERT INTO locks VALUES (?, ?)", [(key, row["id"]) for key in keys])
                return {"id": row["id"], "attempt": attempt, "task": row["task"], "files": files}
        return None

    def heartbeat(self, job_id, attempt, lease=300):
        """Extend the lease to `lease` seconds from now."""
        with self._transaction() as db:
            self._owned(db, job_id, attempt)
            db.execute("UPDATE jobs SET lease_until = ? WHERE id = ?",
                       (self._lease_end(lease), job_id))

    def finish(self, job_id, attempt, result="", error=None):
        """Close this attempt. An error means retry, or failed at the cap."""
        with self._transaction() as db:
            return self._close(db, self._owned(db, job_id, attempt), result, error)

    def rows(self):
        with self._transaction() as db:
            self._expire(db)
            return [dict(row) for row in db.execute("SELECT * FROM jobs ORDER BY id")]

    def _lease_end(self, lease):
        if not lease > 0:
            raise ValueError("lease must be more than 0 seconds")
        return self.clock() + lease

    def _owned(self, db, job_id, attempt):
        """The attempt number stops a late worker touching a newer run."""
        row = db.execute("SELECT * FROM jobs WHERE id = ? AND attempts = ? AND state = 'running' "
                         "AND lease_until > ?", (job_id, attempt, self.clock())).fetchone()
        if row is None:
            raise LeaseLost(f"job {job_id} attempt {attempt} does not hold a live lease")
        return row

    def _expire(self, db):
        for row in db.execute("SELECT * FROM jobs WHERE state = 'running' AND lease_until <= ?",
                              (self.clock(),)).fetchall():
            self._close(db, row, None, "lease expired")

    def _close(self, db, row, result, error):
        """Set the next state and free the file locks."""
        state = "done" if error is None else "queued"
        if error is not None and row["attempts"] >= row["max_attempts"]:
            state = "failed"
        db.execute("UPDATE jobs SET state = ?, result = ?, error = ?, worker = NULL, "
                   "lease_until = NULL WHERE id = ?", (state, result, error, row["id"]))
        db.execute("DELETE FROM locks WHERE job_id = ?", (row["id"],))
        return state


def status_text(queue):
    rows = queue.rows()
    lines = [ROW.format("ID", "STATE", "TRIES", "WORKER", "LEASE", "FILES", "TASK")]
    for row in rows:
        running = row["state"] == "running"
        left = f"{max(0, int(row['lease_until'] - queue.clock()))}s" if running else "-"
        note = f" [{row['error']}]" if row["error"] else ""
        lines.append(ROW.format(
            row["id"], row["state"], f"{row['attempts']}/{row['max_attempts']}",
            row["worker"] or "-", left, ", ".join(json.loads(row["files"])) or "-",
            " ".join((row["task"] + note).split())))
    states = [row["state"] for row in rows]
    lines.append(", ".join(f"{s} {states.count(s)}" for s in ("queued", "running", "done", "failed")))
    return "\n".join(lines)


def run_demo():
    """Run fake jobs on 4 threads and check the queue with separate records."""
    jobs = json.loads(Path(__file__).with_name("sample_jobs.json").read_text(encoding="utf-8"))
    starts, holding, clashes, guard = [], set(), [], threading.Lock()
    with tempfile.TemporaryDirectory() as folder:
        queue = Queue(Path(folder) / "demo.db")
        ids = [queue.add(job["task"], job["files"]) for job in jobs]

        def work(name):
            while any(row["state"] in ("queued", "running") for row in queue.rows()):
                job = queue.claim(name, lease=30)
                if job is None:
                    time.sleep(0.01)
                    continue
                with guard:
                    starts.append(job["id"])
                    clashes.extend(holding.intersection(job["files"]))
                    holding.update(job["files"])
                time.sleep(0.02)  # pretend to work
                queue.heartbeat(job["id"], job["attempt"], lease=30)
                with guard:
                    holding.difference_update(job["files"])
                queue.finish(job["id"], job["attempt"], "ok")

        with ThreadPoolExecutor(4) as pool:
            list(pool.map(work, ["agent-1", "agent-2", "agent-3", "agent-4"]))
        print(status_text(queue))
    passed = sorted(starts) == ids and not clashes
    print(f"\nJobs started: {len(starts)}\nJobs run twice: {len(starts) - len(set(starts))}")
    print(f"File lock clashes: {len(clashes)}\nResult: {'PASS' if passed else 'FAIL'}")
    return 0 if passed else 1


def run_command(args):
    if args.command == "demo":
        return run_demo()
    queue = Queue(args.db)
    if args.command == "status":
        print(status_text(queue))
    elif args.command == "add":
        print(f"added job {queue.add(args.task, args.file or [], args.max_attempts)}")
    elif args.command == "claim":
        job = queue.claim(args.worker, args.lease)
        print(json.dumps(job))  # prints null when nothing can be claimed
        return 0 if job else 1
    elif args.command == "heartbeat":
        queue.heartbeat(args.id, args.attempt, args.lease)
        print(f"job {args.id} lease extended")
    else:
        error = (args.note or "failed") if args.command == "fail" else None
        print(f"job {args.id} {queue.finish(args.id, args.attempt, args.note, error)}")
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(prog="agentq", description=__doc__)
    parser.add_argument("--db", default="agentq.db", help="queue file, default agentq.db")
    commands = parser.add_subparsers(dest="command", required=True)
    for name, arguments in COMMANDS.items():
        command = commands.add_parser(name)
        for argument in arguments.split():
            command.add_argument(argument, **ARGUMENTS[argument])
    try:
        return run_command(parser.parse_args(argv))
    except (LeaseLost, ValueError, sqlite3.Error) as error:
        print(f"error: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    sys.exit(main())
