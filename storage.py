import sqlite3
import threading
from pathlib import Path
from typing import List, Tuple


class PollStorage:
    """持久化记录每次轮询查到的水电余量，供定时推送绘制趋势图。"""

    def __init__(self, db_path: Path):
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(db_path), check_same_thread=False)
        self._lock = threading.Lock()
        with self._lock:
            self._conn.execute('PRAGMA journal_mode=WAL')
            self._conn.execute(
                '''
                CREATE TABLE IF NOT EXISTS poll_record (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    group_name TEXT NOT NULL,
                    room_key TEXT NOT NULL,
                    room_name TEXT NOT NULL,
                    ts REAL NOT NULL,
                    electricity REAL NOT NULL,
                    water REAL NOT NULL
                )
                '''
            )
            self._conn.execute(
                'CREATE INDEX IF NOT EXISTS idx_poll_group_room_ts '
                'ON poll_record (group_name, room_key, ts)'
            )
            self._conn.commit()

    def record(self, group_name: str, room_key: str, room_name: str,
               ts: float, electricity: float, water: float):
        with self._lock:
            self._conn.execute(
                'INSERT INTO poll_record '
                '(group_name, room_key, room_name, ts, electricity, water) '
                'VALUES (?, ?, ?, ?, ?, ?)',
                (group_name, room_key, room_name, ts, electricity, water),
            )
            self._conn.commit()

    def rooms(self, group_name: str) -> List[Tuple[str, str]]:
        """返回该配置组下出现过的房间，按最近一次记录时间倒序。"""
        with self._lock:
            rows = self._conn.execute(
                'SELECT room_key, room_name FROM poll_record WHERE group_name = ? '
                'GROUP BY room_key ORDER BY MAX(ts) DESC',
                (group_name,),
            ).fetchall()
        return [(row[0], row[1]) for row in rows]

    def history(self, group_name: str, room_key: str,
                since_ts: float) -> List[Tuple[float, float, float]]:
        """返回 (时间戳, 电量, 水量) 列表，按时间升序。"""
        with self._lock:
            rows = self._conn.execute(
                'SELECT ts, electricity, water FROM poll_record '
                'WHERE group_name = ? AND room_key = ? AND ts >= ? ORDER BY ts',
                (group_name, room_key, since_ts),
            ).fetchall()
        return [(float(row[0]), float(row[1]), float(row[2])) for row in rows]

    def prune(self, before_ts: float):
        with self._lock:
            self._conn.execute('DELETE FROM poll_record WHERE ts < ?', (before_ts,))
            self._conn.commit()

    def close(self):
        with self._lock:
            self._conn.close()
