"""SQLite 存储层：建表、连接、摄入、更正、增量重算、快照查询。

写入模型
--------
* ``raw_lines``  保存每个启动编号下行号的最新原文（更正直接覆盖）。
* ``runs``        每个启动编号一行，dirty=1 表示行内容有变动、尚未重算。
* ``stacks``      重算产物；(run_id, start_line) 唯一，同次启动同一起始行只记一次。
* ``pending_items`` 重算产物：不完整堆栈的缺行/等末行待补项。
* ``groups``      归组维度表（异常类型 + 最后一帧文件 + 最后一帧行号）。

每次写入只把相关启动编号标记为 dirty，不在写路径上归组；查询时在一个
BEGIN IMMEDIATE 事务里只重算 dirty 启动，再读取全部结果，因此一次响应里的
分组计数、组内堆栈、待补项必然取自同一时点，且响应会列出本次实际重算的
启动编号。
"""

from __future__ import annotations

import json
import os
import sqlite3
from datetime import datetime, timezone
from typing import Any

from .parser import parse_lines

SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    run_id            TEXT PRIMARY KEY,
    dirty             INTEGER NOT NULL DEFAULT 1,
    created_at        TEXT NOT NULL,
    updated_at        TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS raw_lines (
    run_id            TEXT NOT NULL,
    line_no           INTEGER NOT NULL,
    content           TEXT NOT NULL,
    received_batch    TEXT,
    corrected         INTEGER NOT NULL DEFAULT 0,
    created_at        TEXT NOT NULL,
    updated_at        TEXT NOT NULL,
    PRIMARY KEY (run_id, line_no),
    FOREIGN KEY (run_id) REFERENCES runs(run_id)
);

CREATE TABLE IF NOT EXISTS groups (
    group_id          INTEGER PRIMARY KEY AUTOINCREMENT,
    exception_type    TEXT NOT NULL,
    last_file         TEXT NOT NULL,
    last_line         INTEGER NOT NULL,
    UNIQUE (exception_type, last_file, last_line)
);

CREATE TABLE IF NOT EXISTS stacks (
    run_id            TEXT NOT NULL,
    start_line        INTEGER NOT NULL,
    terminal_line     INTEGER NOT NULL,
    group_id          INTEGER,
    exception_type    TEXT NOT NULL,
    exception_message TEXT NOT NULL,
    last_file         TEXT NOT NULL,
    last_line         INTEGER NOT NULL,
    frames_json       TEXT NOT NULL,
    PRIMARY KEY (run_id, start_line),
    FOREIGN KEY (run_id) REFERENCES runs(run_id),
    FOREIGN KEY (group_id) REFERENCES groups(group_id)
);

CREATE TABLE IF NOT EXISTS pending_items (
    run_id            TEXT NOT NULL,
    start_line        INTEGER NOT NULL,
    through_line      INTEGER NOT NULL,
    missing_lines     TEXT NOT NULL,
    awaiting_terminal INTEGER NOT NULL,
    reason            TEXT NOT NULL,
    frames_json       TEXT NOT NULL,
    PRIMARY KEY (run_id, start_line),
    FOREIGN KEY (run_id) REFERENCES runs(run_id)
);

CREATE TABLE IF NOT EXISTS meta (
    key               TEXT PRIMARY KEY,
    value             TEXT NOT NULL
);
"""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def connect(db_path: str | None = None) -> sqlite3.Connection:
    path = db_path or os.environ.get("GROUPER_DB", "/data/grouper.db")
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(path, timeout=30, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 30000")
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA)
    conn.execute(
        "INSERT OR IGNORE INTO meta(key, value) VALUES('snapshot_seq', '0')"
    )
    conn.commit()


def _mark_dirty(conn: sqlite3.Connection, run_id: str) -> None:
    now = _now()
    conn.execute(
        """
        INSERT INTO runs(run_id, dirty, created_at, updated_at)
        VALUES (?, 1, ?, ?)
        ON CONFLICT(run_id) DO UPDATE SET dirty = 1, updated_at = excluded.updated_at
        """,
        (run_id, now, now),
    )


def ingest_batch(
    conn: sqlite3.Connection, batch_id: str, items: list[dict[str, Any]]
) -> dict[str, Any]:
    """分批接收 stderr 行；同批重复行不写入，已存在行需走更正接口。"""
    seen: set[tuple[str, int]] = set()
    inserted = 0
    unchanged = 0
    conflicts: list[dict[str, Any]] = []
    duplicates: list[dict[str, Any]] = []
    touched_runs: set[str] = set()
    now = _now()

    conn.execute("BEGIN IMMEDIATE")
    try:
        for item in items:
            run_id = str(item["run_id"])
            line_no = int(item["line_no"])
            content = item["content"]
            key = (run_id, line_no)
            if key in seen:
                duplicates.append(
                    {"run_id": run_id, "line_no": line_no, "reason": "duplicate_in_batch"}
                )
                continue
            seen.add(key)

            row = conn.execute(
                "SELECT content FROM raw_lines WHERE run_id = ? AND line_no = ?",
                (run_id, line_no),
            ).fetchone()
            if row is not None:
                if row["content"] == content:
                    unchanged += 1
                    continue
                conflicts.append(
                    {
                        "run_id": run_id,
                        "line_no": line_no,
                        "reason": "line_exists",
                        "stored_content": row["content"],
                    }
                )
                continue

            _mark_dirty(conn, run_id)
            touched_runs.add(run_id)
            conn.execute(
                """
                INSERT INTO raw_lines(run_id, line_no, content, received_batch,
                                      corrected, created_at, updated_at)
                VALUES (?, ?, ?, ?, 0, ?, ?)
                """,
                (run_id, line_no, content, batch_id, now, now),
            )
            inserted += 1
        conn.commit()
    except Exception:
        conn.rollback()
        raise

    return {
        "batch_id": batch_id,
        "received": len(items),
        "inserted": inserted,
        "unchanged": unchanged,
        "conflicts": conflicts,
        "duplicates": duplicates,
        "touched_runs": sorted(touched_runs),
    }


def correct_line(
    conn: sqlite3.Connection, run_id: str, line_no: int, new_content: str
) -> dict[str, Any] | None:
    """按启动编号 + 行号更正原文。内容不变视为无效更正。"""
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = conn.execute(
            "SELECT content FROM raw_lines WHERE run_id = ? AND line_no = ?",
            (run_id, line_no),
        ).fetchone()
        if row is None:
            conn.rollback()
            return None

        old_content = row["content"]
        now = _now()
        if old_content == new_content:
            conn.rollback()
            return {
                "run_id": run_id,
                "line_no": line_no,
                "old_content": old_content,
                "new_content": new_content,
                "changed": False,
            }

        conn.execute(
            """
            UPDATE raw_lines
               SET content = ?, corrected = 1, updated_at = ?
             WHERE run_id = ? AND line_no = ?
            """,
            (new_content, now, run_id, line_no),
        )
        _mark_dirty(conn, run_id)
        conn.commit()
        return {
            "run_id": run_id,
            "line_no": line_no,
            "old_content": old_content,
            "new_content": new_content,
            "changed": True,
        }
    except Exception:
        conn.rollback()
        raise


def _recompute_dirty(conn: sqlite3.Connection) -> list[str]:
    """只重算 dirty 启动，保留仍被引用的组，组计数随堆栈插入/删除自动更新。"""
    dirty_rows = conn.execute(
        "SELECT run_id FROM runs WHERE dirty = 1 ORDER BY run_id"
    ).fetchall()
    recalculated = [r["run_id"] for r in dirty_rows]

    for run_id in recalculated:
        line_rows = conn.execute(
            "SELECT line_no, content FROM raw_lines WHERE run_id = ? ORDER BY line_no",
            (run_id,),
        ).fetchall()
        lines = {r["line_no"]: r["content"] for r in line_rows}
        parsed = parse_lines(lines)

        conn.execute("DELETE FROM stacks WHERE run_id = ?", (run_id,))
        conn.execute("DELETE FROM pending_items WHERE run_id = ?", (run_id,))

        for stack in parsed["stacks"]:
            group_row = conn.execute(
                "SELECT group_id FROM groups WHERE exception_type = ?"
                " AND last_file = ? AND last_line = ?",
                (stack["exception_type"], stack["last_file"], stack["last_line"]),
            ).fetchone()
            if group_row is None:
                cur = conn.execute(
                    "INSERT INTO groups(exception_type, last_file, last_line)"
                    " VALUES (?, ?, ?)",
                    (stack["exception_type"], stack["last_file"], stack["last_line"]),
                )
                group_id = cur.lastrowid
            else:
                group_id = group_row["group_id"]

            conn.execute(
                """
                INSERT INTO stacks(run_id, start_line, terminal_line, group_id,
                                   exception_type, exception_message,
                                   last_file, last_line, frames_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    stack["start_line"],
                    stack["terminal_line"],
                    group_id,
                    stack["exception_type"],
                    stack["exception_message"],
                    stack["last_file"],
                    stack["last_line"],
                    json.dumps(stack["frames"], ensure_ascii=False),
                ),
            )

        for item in parsed["pending"]:
            conn.execute(
                """
                INSERT INTO pending_items(run_id, start_line, through_line,
                                          missing_lines, awaiting_terminal,
                                          reason, frames_json)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    item["start_line"],
                    item["through_line"],
                    json.dumps(item["missing_lines"]),
                    1 if item["awaiting_terminal"] else 0,
                    item["reason"],
                    json.dumps(item["frames"], ensure_ascii=False),
                ),
            )

        conn.execute(
            "UPDATE runs SET dirty = 0, updated_at = ? WHERE run_id = ?",
            (_now(), run_id),
        )

    if recalculated:
        conn.execute("DELETE FROM groups WHERE group_id NOT IN"
                     " (SELECT DISTINCT group_id FROM stacks)")
        conn.execute(
            "UPDATE meta SET value = value + 1 WHERE key = 'snapshot_seq'"
        )
    return recalculated


def get_snapshot(conn: sqlite3.Connection, run_id: str | None = None) -> dict[str, Any]:
    """单事务：重算 dirty 启动 → 读分组计数/组内堆栈/待补项 → 提交。"""
    conn.execute("BEGIN IMMEDIATE")
    try:
        recalculated = _recompute_dirty(conn)
        seq_row = conn.execute(
            "SELECT value FROM meta WHERE key = 'snapshot_seq'"
        ).fetchone()
        snapshot_seq = int(seq_row["value"])

        where_run = " WHERE s.run_id = ?" if run_id else ""
        params: tuple[Any, ...] = (run_id,) if run_id else ()

        group_rows = conn.execute(
            f"""
            SELECT g.group_id, g.exception_type, g.last_file, g.last_line,
                   COUNT(*) AS stack_count
              FROM groups g
              JOIN stacks s ON s.group_id = g.group_id
            {where_run}
             GROUP BY g.group_id
             ORDER BY g.group_id
            """,
            params,
        ).fetchall()

        groups: list[dict[str, Any]] = []
        for grow in group_rows:
            stack_rows = conn.execute(
                """
                SELECT run_id, start_line, terminal_line, exception_type,
                       exception_message, last_file, last_line, frames_json
                  FROM stacks
                 WHERE group_id = ?
                 ORDER BY run_id, start_line
                """,
                (grow["group_id"],),
            ).fetchall()
            groups.append(
                {
                    "group_id": grow["group_id"],
                    "exception_type": grow["exception_type"],
                    "last_file": grow["last_file"],
                    "last_line": grow["last_line"],
                    "stack_count": grow["stack_count"],
                    "stacks": [
                        {
                            "run_id": r["run_id"],
                            "start_line": r["start_line"],
                            "terminal_line": r["terminal_line"],
                            "exception_type": r["exception_type"],
                            "exception_message": r["exception_message"],
                            "last_file": r["last_file"],
                            "last_line": r["last_line"],
                            "frames": json.loads(r["frames_json"]),
                        }
                        for r in stack_rows
                    ],
                }
            )

        pending_rows = conn.execute(
            """
            SELECT run_id, start_line, through_line, missing_lines,
                   awaiting_terminal, reason, frames_json
              FROM pending_items
            WHERE (? IS NULL OR run_id = ?)
             ORDER BY run_id, start_line
            """,
            (run_id, run_id),
        ).fetchall()
        pending = [
            {
                "run_id": r["run_id"],
                "start_line": r["start_line"],
                "through_line": r["through_line"],
                "missing_lines": json.loads(r["missing_lines"]),
                "awaiting_terminal": bool(r["awaiting_terminal"]),
                "reason": r["reason"],
                "frames": json.loads(r["frames_json"]),
            }
            for r in pending_rows
        ]
        conn.commit()
    except Exception:
        conn.rollback()
        raise

    return {
        "snapshot": {
            "snapshot_seq": snapshot_seq,
            "snapshot_at": _now(),
            "recalculated_runs": recalculated,
            "total_groups": len(groups),
            "total_stacks": sum(g["stack_count"] for g in groups),
            "total_pending": len(pending),
        },
        "groups": groups,
        "pending": pending,
    }


def list_lines(conn: sqlite3.Connection, run_id: str) -> list[dict[str, Any]]:
    """读取某启动编号当前原文（独立只读事务，不触发重算）。"""
    rows = conn.execute(
        """
        SELECT line_no, content, received_batch, corrected, updated_at
          FROM raw_lines
         WHERE run_id = ?
         ORDER BY line_no
        """,
        (run_id,),
    ).fetchall()
    return [dict(r) for r in rows]


def run_exists(conn: sqlite3.Connection, run_id: str) -> bool:
    return conn.execute(
        "SELECT 1 FROM runs WHERE run_id = ?", (run_id,)
    ).fetchone() is not None
