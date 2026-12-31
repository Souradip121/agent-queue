# agent-queue

Run several coding agents from one job list without two of them taking the same job or the same file.

## Quick start

You need Python 3.10 or newer. There is nothing to install. If your system has no `python` command, use `python3`.

```
git clone https://github.com/Souradip121/agent-queue
cd agent-queue
python agentq.py demo
python -m unittest -v
```

Use it for real work:

```
python agentq.py add "fix login bug" --file src/auth.py
python agentq.py claim --worker agent-1
python agentq.py heartbeat 1 1
python agentq.py done 1 1 --note "fixed"
python agentq.py status
```

The two numbers after `heartbeat`, `done` and `fail` are the job id and the attempt number. `claim` prints both as JSON. If nothing can be claimed, it prints `null` and exits with code 1.

A lease lasts 300 seconds unless you pass `--lease`. Jobs live in `agentq.db` in the current folder. To use another file, put `--db` before the command: `python agentq.py --db other.db status`.

## Example output

`python agentq.py demo` runs the 12 fake jobs in `sample_jobs.json` on 4 threads and prints:

```
 ID  STATE    TRIES  WORKER    LEASE  FILES                   TASK
  1  done     1/3    -         -      src/auth.py             fix login bug
  2  done     1/3    -         -      src/api.py              add paging
  3  done     1/3    -         -      src/db.py               add an index
  4  done     1/3    -         -      README.md               write install notes
  5  done     1/3    -         -      src/api.py, src/db.py   rename user field
  6  done     1/3    -         -      src/auth.py, README.md  document login
  7  done     1/3    -         -      src/api.py              add rate limit
  8  done     1/3    -         -      src/auth.py             hash old tokens
  9  done     1/3    -         -      src/db.py               close idle connections
 10  done     1/3    -         -      README.md               fix typos
 11  done     1/3    -         -      -                       review open issues
 12  done     1/3    -         -      src/api.py              return clear errors
queued 0, running 0, done 12, failed 0

Jobs started: 12
Jobs run twice: 0
File lock clashes: 0
Result: PASS
```

The worker and lease columns are filled in only while a job is running.

## How it works

1. Jobs and file locks are two tables in one sqlite3 file.
2. Each claim is a single write transaction, so only one worker can pick at a time.
3. A claim takes the oldest queued job whose files are all free, and locks them together.
4. The worker gets a lease and sends heartbeats to extend it.
5. If the lease runs out, the next claim or status call puts the job back in the queue and frees its files.
6. Each claim uses up one attempt. At the cap (3 by default) the job is marked failed.
7. The attempt number changes on every claim, so a late worker cannot close a newer run.

## What it does not do

- It does not start agents or run commands. Your agents call it.
- It does not stop a program from editing a file. Locks work only if every worker uses the queue.
- It does not promise a job runs only once after a crash or an expired lease. The job is retried, so make jobs safe to repeat.
- It does not link a folder to the files inside it, or a relative path to its absolute form. Use paths relative to the repo root.
- It does not treat names that differ only by case as different files.
- It does not wait between retries, set priorities or work across machines. Keep the database on a local disk.

Made by Souradip Pal ([@Souradip3000](https://x.com/Souradip3000))

MIT licence
