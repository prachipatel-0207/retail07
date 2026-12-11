"""Durable local queue, task journal, and one-writer process lock."""

import hashlib
import json
import os
import sqlite3
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

from retail.validation import ContractError


@contextmanager
def writer_lock(root, name="writer.lock"):
    if name not in {
        "writer.lock",
        "silver.lock",
        "cloud-watch.lock",
        "trial-budget.lock",
        "deployment.lock",
        "source-files.lock",
    }:
        raise ContractError("Unknown local writer lock")
    path = Path(root) / "state" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+b") as handle:
        handle.seek(0, 2)
        if not handle.tell():
            handle.write(b"0")
            handle.flush()
        handle.seek(0)
        try:
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            raise ContractError(
                "Another workflow writer is running. Use status/query, or stop it first."
            ) from error
        try:
            yield
        finally:
            handle.seek(0)
            if os.name == "nt":
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(handle, fcntl.LOCK_UN)


class State:
    def __init__(self, path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.db() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS tasks(
                  name TEXT PRIMARY KEY,sequence INTEGER NOT NULL DEFAULT 0,next_due REAL NOT NULL,
                  pending TEXT,successes INTEGER NOT NULL DEFAULT 0,failures INTEGER NOT NULL DEFAULT 0,
                  last_error TEXT,last_result TEXT,last_finished REAL);
                CREATE TABLE IF NOT EXISTS history(
                  id INTEGER PRIMARY KEY,name TEXT,sequence INTEGER,finished REAL,result TEXT);
                CREATE TABLE IF NOT EXISTS files(path TEXT PRIMARY KEY,digest TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS batches(
                  business_date TEXT PRIMARY KEY,revision INTEGER NOT NULL,signature TEXT NOT NULL);
            """)

    @contextmanager
    def db(self):
        db = sqlite3.connect(self.path, timeout=30)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=FULL")
        try:
            with db:
                yield db
        finally:
            db.close()

    def meta(self, key, default=None):
        with self.db() as db:
            row = db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return json.loads(row[0]) if row else default

    def set_meta(self, key, value):
        with self.db() as db:
            db.execute("INSERT OR REPLACE INTO meta VALUES(?,?)", (key, json.dumps(value)))

    def task(self, name, initial_due):
        with self.db() as db:
            db.execute(
                "INSERT OR IGNORE INTO tasks(name,next_due) VALUES(?,?)", (name, initial_due)
            )
            return dict(db.execute("SELECT * FROM tasks WHERE name=?", (name,)).fetchone())

    def plan(self, name, payload):
        # One thread owns each task, and the process lock excludes other runners.
        with self.db() as db:
            db.execute(
                "UPDATE tasks SET pending=? WHERE name=? AND pending IS NULL",
                (json.dumps(payload), name),
            )
            return json.loads(
                db.execute("SELECT pending FROM tasks WHERE name=?", (name,)).fetchone()[0]
            )

    def complete(self, name, sequence, result, next_due):
        with self.db() as db:
            db.execute(
                "INSERT INTO history(name,sequence,finished,result) VALUES(?,?,?,?)",
                (name, sequence, time.time(), json.dumps(result)),
            )
            db.execute(
                """UPDATE tasks SET sequence=sequence+1,next_due=?,pending=NULL,
                       successes=successes+1,last_error=NULL,last_result=?,last_finished=? WHERE name=?""",
                (next_due, json.dumps(result), time.time(), name),
            )

    def failed(self, name, error):
        with self.db() as db:
            db.execute(
                "UPDATE tasks SET failures=failures+1,last_error=?,next_due=? WHERE name=?",
                (f"{type(error).__name__}: {error}", time.time() + 5, name),
            )

    def tasks(self):
        with self.db() as db:
            return [
                dict(r)
                for r in db.execute(
                    "SELECT name,sequence,next_due,successes,failures,last_error,last_finished FROM tasks ORDER BY name"
                )
            ]

    def file_seen(self, path, digest):
        with self.db() as db:
            row = db.execute("SELECT digest FROM files WHERE path=?", (str(path),)).fetchone()
        if row and row[0] != digest:
            raise ContractError("An already ingested immutable manifest changed")
        return bool(row)

    def acknowledge_file(self, path, digest):
        with self.db() as db:
            db.execute("INSERT OR IGNORE INTO files VALUES(?,?)", (str(path), digest))

    def batch(self, day):
        with self.db() as db:
            row = db.execute("SELECT * FROM batches WHERE business_date=?", (day,)).fetchone()
        return dict(row) if row else None

    def save_batch(self, day, revision, signature):
        with self.db() as db:
            db.execute("INSERT OR REPLACE INTO batches VALUES(?,?,?)", (day, revision, signature))


class Broker:
    def __init__(self, path, identity):
        self.state = State(path)
        with self.state.db() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS messages(
                  offset INTEGER PRIMARY KEY,event_id TEXT UNIQUE NOT NULL,body BLOB NOT NULL);
                CREATE TABLE IF NOT EXISTS consumers(name TEXT PRIMARY KEY,next_offset INTEGER NOT NULL);
            """)
            row = db.execute("SELECT value FROM meta WHERE key='identity'").fetchone()
            if row and json.loads(row[0]) != identity:
                raise ContractError("Local broker belongs to another source identity")
            if not row:
                db.execute("INSERT INTO meta VALUES('identity',?)", (json.dumps(identity),))
            db.execute(
                "INSERT OR IGNORE INTO meta VALUES('broker_id',?)", (json.dumps(uuid.uuid4().hex),)
            )
        self.id = self.state.meta("broker_id")
        self.topic = "pos-local-live-" + self.id[:12]

    def append(self, event_id, body):
        with self.state.db() as db:
            db.execute("BEGIN IMMEDIATE")
            old = db.execute(
                "SELECT offset,body FROM messages WHERE event_id=?", (event_id,)
            ).fetchone()
            if old:
                if bytes(old["body"]) != body:
                    raise ContractError("Local event ID was reused with a different payload")
                return old["offset"]
            offset = db.execute("SELECT COALESCE(MAX(offset),-1)+1 FROM messages").fetchone()[0]
            db.execute("INSERT INTO messages VALUES(?,?,?)", (offset, event_id, body))
        return offset

    def read(self, limit=1000):
        with self.state.db() as db:
            db.execute("INSERT OR IGNORE INTO consumers VALUES('bronze',0)")
            next_offset = db.execute(
                "SELECT next_offset FROM consumers WHERE name='bronze'"
            ).fetchone()[0]
            return [
                dict(r)
                for r in db.execute(
                    "SELECT * FROM messages WHERE offset>=? ORDER BY offset LIMIT ?",
                    (next_offset, limit),
                )
            ]

    def acknowledge(self, next_offset):
        with self.state.db() as db:
            db.execute(
                "UPDATE consumers SET next_offset=MAX(next_offset,?) WHERE name='bronze'",
                (next_offset,),
            )

    def stats(self):
        with self.state.db() as db:
            count = db.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
            cursor = db.execute("SELECT next_offset FROM consumers WHERE name='bronze'").fetchone()
        return {"topic": self.topic, "messages": count, "next_offset": cursor[0] if cursor else 0}


def signature(lines):
    keys = sorted((r["sale_id"], r["line_no"], r["revision"]) for r in lines)
    return hashlib.sha256(json.dumps(keys).encode()).hexdigest()
