"""SQLite history. The runner writes; the API only reads."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from brokerbench.core.models import ExperimentRequest

_SCHEMA = """
CREATE TABLE IF NOT EXISTS experiments (
  id TEXT PRIMARY KEY, name TEXT NOT NULL, preset TEXT NOT NULL, request TEXT NOT NULL,
  config_hash TEXT NOT NULL, status TEXT NOT NULL, note TEXT, manifest TEXT,
  created_utc TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS trials (
  id TEXT PRIMARY KEY, experiment_id TEXT NOT NULL REFERENCES experiments(id),
  broker TEXT NOT NULL, variant TEXT NOT NULL, repetition INTEGER NOT NULL,
  position INTEGER NOT NULL, mode TEXT NOT NULL, status TEXT NOT NULL, note TEXT,
  config TEXT NOT NULL, fixture TEXT, summary TEXT, started_utc TEXT, finished_utc TEXT
);
CREATE INDEX IF NOT EXISTS trials_by_experiment ON trials(experiment_id, position);
"""
_JSON_COLUMNS = ("request", "manifest", "config", "summary")


def utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def _decode(row: sqlite3.Row) -> dict[str, Any]:
    item = dict(row)
    for column in _JSON_COLUMNS:
        if item.get(column):
            item[column] = json.loads(item[column])
    return item


class Store:
    def __init__(self, results: Path) -> None:
        self._path = results / "history.sqlite"

    @contextmanager
    def _open(self) -> Iterator[sqlite3.Connection]:
        connection = sqlite3.connect(self._path, timeout=10)
        connection.row_factory = sqlite3.Row
        try:
            with connection:
                yield connection
        finally:
            connection.close()

    def initialise(self) -> None:
        """Create tables, and mark anything left running by a crash as interrupted."""
        with self._open() as db:
            db.executescript("PRAGMA journal_mode=WAL;" + _SCHEMA)
            for table in ("experiments", "trials"):
                db.execute(
                    f"UPDATE {table} SET status='interrupted', note='The runner restarted' "
                    "WHERE status IN ('queued', 'running')"
                )

    def add_experiment(self, identity: str, request: ExperimentRequest) -> None:
        with self._open() as db:
            db.execute(
                "INSERT INTO experiments VALUES (?,?,?,?,?,?,?,?,?)",
                (
                    identity,
                    request.name,
                    request.preset,
                    request.model_dump_json(),
                    request.config.digest(),
                    "queued",
                    None,
                    None,
                    utc_now(),
                ),
            )

    def add_trial(self, trial: dict[str, Any]) -> None:
        row = {
            **trial,
            "config": json.dumps(trial["config"]),
            "status": "running",
            "started_utc": utc_now(),
        }
        names = ",".join(row)
        with self._open() as db:
            db.execute(
                f"INSERT INTO trials ({names}) VALUES ({','.join('?' * len(row))})",
                tuple(row.values()),
            )

    def update(self, table: str, identity: str, **fields: Any) -> None:
        if table not in ("experiments", "trials"):
            raise ValueError(table)
        values = [json.dumps(v) if isinstance(v, dict | list) else v for v in fields.values()]
        assignments = ",".join(f"{name}=?" for name in fields)
        with self._open() as db:
            db.execute(f"UPDATE {table} SET {assignments} WHERE id=?", (*values, identity))

    def experiments(self) -> list[dict[str, Any]]:
        query = """
            SELECT e.*, count(t.id) AS trial_count,
                   group_concat(DISTINCT t.broker) AS brokers
            FROM experiments e LEFT JOIN trials t ON t.experiment_id = e.id
            GROUP BY e.id ORDER BY e.created_utc DESC LIMIT 200
        """
        with self._open() as db:
            return [_decode(r) for r in db.execute(query)]

    def experiment(self, identity: str) -> dict[str, Any] | None:
        with self._open() as db:
            row = db.execute("SELECT * FROM experiments WHERE id=?", (identity,)).fetchone()
            if row is None:
                return None
            trials = db.execute(
                "SELECT * FROM trials WHERE experiment_id=? ORDER BY position", (identity,)
            )
            return {**_decode(row), "trials": [_decode(t) for t in trials]}

    def trial(self, identity: str) -> dict[str, Any] | None:
        with self._open() as db:
            row = db.execute("SELECT * FROM trials WHERE id=?", (identity,)).fetchone()
        return _decode(row) if row else None
