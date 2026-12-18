"""datacore 核心（SPEC §2）。

鐵律落地（SPEC §0）：
- 本模組**不得出現任何刪除路徑**：記錄只標不刪；lease 釋放是 UPDATE、
  deletion 只寫申請 log（test_nodelete 對本目錄做原文面掃，禁用 SQL 面掃）。
- 9p 教訓：連線一律 busy_timeout=30000；**不開 WAL**（WAL 的 shm 在
  9p/D 碟不可靠），用預設 journal 模式＋單寫者 lease。
- STALE 不阻擋（讀是資訊層的事）；缺輪到閘才標 gone_at。
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import time
from pathlib import Path

from .envelope import validate_envelope
from .errors import DatacoreError

_NAME_RE = re.compile(r"^[a-z0-9_]{1,64}$")
_BUSY_MS = 30000
_DEFAULT_LEASE_TIMEOUT_S = 1800
# 落盤強度可配（12-18 實測：WSL 上 FULL/NORMAL 每 commit fsync 0.16~0.25s、
# OFF≈0）。預設 NORMAL＝程序崩潰安全；測資環境用 OFF（tests/conftest 設定）。
# 語意邊界見 SPEC §0-7：斷電可能掉最後數輪 ingest，池＝可重掃衍生資料。
_SYNC = os.environ.get("HERMES_DATACORE_SYNC", "NORMAL").upper()

_POOL_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS records(
  key TEXT PRIMARY KEY,
  payload TEXT NOT NULL,
  payload_hash TEXT NOT NULL,
  source_url TEXT,
  fetched_at INTEGER,
  lat REAL, lng REAL,
  gone_at INTEGER,
  missing_rounds INTEGER NOT NULL DEFAULT 0,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS revisions(
  rev INTEGER PRIMARY KEY AUTOINCREMENT,
  key TEXT NOT NULL, ts INTEGER NOT NULL,
  diff TEXT NOT NULL, trace_id TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS writer_lease(
  pool TEXT PRIMARY KEY, pid INTEGER NOT NULL,
  acquired_ts REAL NOT NULL, heartbeat_ts REAL NOT NULL);
CREATE TABLE IF NOT EXISTS schema_version(v INTEGER NOT NULL);
INSERT OR IGNORE INTO schema_version(v) VALUES (1);
"""

# 池庫建立後另建視圖 v_<pool>（SPEC §2.5：整理好的唯讀關聯入口；
# payload 保持不透明 JSON，展平屬域層——L1 中性，不展域欄）。
_VIEW_SQL = ("CREATE VIEW IF NOT EXISTS v_{name} AS SELECT key,payload,"
             "source_url,fetched_at,lat,lng,gone_at,missing_rounds,"
             "created_at,updated_at FROM records")

# 行程層 validator 註冊表（SPEC §2.2）：域層啟動時註冊，L1 中性不內含域驗證。
_validators: dict[str, object] = {}


def register_validator(validator_id: str, fn) -> None:
    """fn(payload)->None 合法；抛 ValueError=駁回。重註冊＝覆蓋（升版語意）。"""
    if not isinstance(validator_id, str) or not validator_id:
        raise DatacoreError("bad_args", "validator_id 需為非空字串")
    if not callable(fn):
        raise DatacoreError("bad_args", "validator 需可呼叫")
    _validators[validator_id] = fn


def _conn(path: Path, readonly: bool = False) -> sqlite3.Connection:
    uri = f"file:{path.as_posix()}?mode=ro" if readonly else str(path)
    # isolation_level=None＝autocommit＋顯式 BEGIN/COMMIT 自己管交易
    # （預設 legacy 模式会在 DML 前隱式 BEGIN，和顯式 BEGIN 互斥炸掉——12-18 實測）
    c = sqlite3.connect(uri, uri=True, timeout=_BUSY_MS / 1000, isolation_level=None)
    c.execute(f"PRAGMA busy_timeout={_BUSY_MS}")
    if not readonly and _SYNC != "NORMAL":
        c.execute(f"PRAGMA synchronous={_SYNC}")
    c.row_factory = sqlite3.Row
    return c


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True  # 存在但非本使用者：視為活著
    return True


def _diff(old: dict, new: dict) -> dict:
    """頂層欄位級 diff：{欄: [old, new]}（SPEC §2.6）。"""
    out = {}
    for k in set(old) | set(new):
        o, n = old.get(k), new.get(k)
        if o != n:
            out[k] = [o, n]
    return out


class Datacore:
    def __init__(self, data_dir: str | Path = "/mnt/d/h-data/datacore"):
        self.data_dir = Path(data_dir)
        self.pools_dir = self.data_dir / "pools"
        self.pools_dir.mkdir(parents=True, exist_ok=True)
        self.reg_path = self.data_dir / "registry.db"
        fresh = not self.reg_path.exists()
        c = _conn(self.reg_path)
        c.executescript("""
        CREATE TABLE IF NOT EXISTS pools(
          name TEXT PRIMARY KEY,
          source_url TEXT NOT NULL,
          freshness_max_days INTEGER NOT NULL CHECK(freshness_max_days > 0),
          rescan_rule TEXT,
          validator_id TEXT,
          prefilter TEXT NOT NULL DEFAULT '[]',
          gone_rounds INTEGER NOT NULL DEFAULT 3 CHECK(gone_rounds >= 1),
          created_at INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS deletion_log(
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          pool TEXT NOT NULL, reason TEXT NOT NULL,
          status TEXT NOT NULL DEFAULT 'pending', ts INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS events(
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          ts REAL NOT NULL, pool TEXT NOT NULL,
          event TEXT NOT NULL, detail TEXT NOT NULL DEFAULT '{}');
        """)
        c.commit()
        if not fresh:
            try:
                c.execute("SELECT 1 FROM pools LIMIT 1").fetchone()
            except sqlite3.DatabaseError as e:
                raise DatacoreError("state_corrupt", f"registry.db: {e}")
        c.close()

    # ---- 內部 ----------------------------------------------------------
    def _event(self, pool: str, event: str, **detail):
        """事件一律寫 registry.db 的 events 表（自開連線，避免誤用池連線）。"""
        c = _conn(self.reg_path)
        try:
            c.execute("INSERT INTO events(ts,pool,event,detail) VALUES(?,?,?,?)",
                      (time.time(), pool, event,
                       json.dumps(detail, ensure_ascii=False, default=str)))
        finally:
            c.close()

    def _pool_db(self, name: str) -> Path:
        if not _NAME_RE.match(name or ""):
            raise DatacoreError("bad_args", f"池名需符合 [a-z0-9_]1..64：{name!r}")
        p = self.pools_dir / f"{name}.db"
        if not p.exists():
            raise DatacoreError("pool_unknown", name)
        return p

    def _pool_row(self, name: str) -> sqlite3.Row:
        c = _conn(self.reg_path, readonly=True)
        try:
            row = c.execute("SELECT * FROM pools WHERE name=?", (name,)).fetchone()
        finally:
            c.close()
        if row is None:
            raise DatacoreError("pool_unknown", name)
        return row

    # ---- 2.1 註冊 ------------------------------------------------------
    def pool_register(self, name: str, *, source_url: str, freshness_max_days: int,
                      rescan_rule: str | None = None, validator_id: str | None = None,
                      prefilter: list[str] | None = None, gone_rounds: int = 3) -> dict:
        if not _NAME_RE.match(name or ""):
            raise DatacoreError("bad_args", f"池名需符合 [a-z0-9_]1..64：{name!r}")
        if not isinstance(source_url, str) or not source_url:
            raise DatacoreError("bad_args", "source_url 必填非空字串")
        if not isinstance(freshness_max_days, int) or isinstance(freshness_max_days, bool) \
                or freshness_max_days <= 0:
            raise DatacoreError("bad_args", "freshness_max_days 需為正整數")
        if not isinstance(gone_rounds, int) or isinstance(gone_rounds, bool) or gone_rounds < 1:
            raise DatacoreError("bad_args", "gone_rounds 需為 ≥1 整數")
        if prefilter is None:
            prefilter = []
        if not isinstance(prefilter, list) or any(not isinstance(x, str) for x in prefilter):
            raise DatacoreError("bad_args", "prefilter 需為字串清單")
        if validator_id is not None and (not isinstance(validator_id, str) or not validator_id):
            raise DatacoreError("bad_args", "validator_id 需為非空字串或 None")
        pool_db = self.pools_dir / f"{name}.db"
        c = _conn(self.reg_path)
        try:
            try:
                c.execute("INSERT INTO pools(name,source_url,freshness_max_days,"
                          "rescan_rule,validator_id,prefilter,gone_rounds,created_at) "
                          "VALUES(?,?,?,?,?,?,?,?)",
                          (name, source_url, freshness_max_days, rescan_rule,
                           validator_id, json.dumps(prefilter, ensure_ascii=False),
                           gone_rounds, int(time.time())))
            except sqlite3.IntegrityError:
                raise DatacoreError("pool_exists", name)
            pc = _conn(pool_db)
            pc.executescript(_POOL_SCHEMA)
            pc.execute(_VIEW_SQL.format(name=name))
            pc.commit()
            pc.close()
            self._event(name, "pool_registered",
                        prefilter=prefilter, gone_rounds=gone_rounds)
            c.commit()
        finally:
            c.close()
        return self.pool_get(name)

    def pool_update(self, name, /, **fields) -> dict:
        allowed = {"source_url", "freshness_max_days", "rescan_rule",
                   "validator_id", "prefilter", "gone_rounds"}
        bad = set(fields) - allowed
        if bad:
            raise DatacoreError("bad_args", f"不可改欄位 {sorted(bad)}")
        if not fields:
            raise DatacoreError("bad_args", "pool_update 需至少一個欄位")
        if "prefilter" in fields:
            fields["prefilter"] = json.dumps(fields["prefilter"], ensure_ascii=False)
        sets = ",".join(f"{k}=?" for k in fields)
        c = _conn(self.reg_path)
        try:
            cur = c.execute(f"UPDATE pools SET {sets} WHERE name=?",
                            (*fields.values(), name))
            if cur.rowcount == 0:
                raise DatacoreError("pool_unknown", name)
            self._event(name, "pool_updated", fields=sorted(fields))
            c.commit()
        finally:
            c.close()
        return self.pool_get(name)

    def pool_get(self, name: str) -> dict:
        row = self._pool_row(name)
        d = dict(row)
        d["prefilter"] = json.loads(d["prefilter"])
        return d

    def pool_list(self) -> list[dict]:
        c = _conn(self.reg_path, readonly=True)
        try:
            rows = c.execute("SELECT name FROM pools ORDER BY name").fetchall()
        finally:
            c.close()
        return [self.pool_get(r["name"]) for r in rows]

    # ---- 2.3 ingest ----------------------------------------------------
    def ingest(self, name: str, records: list[dict], *, trace_id: str,
               full_round: bool = False, now: int | None = None) -> dict:
        if not isinstance(trace_id, str) or not trace_id:
            raise DatacoreError("bad_args", "trace_id 必填非空字串")
        if not isinstance(records, list):
            raise DatacoreError("bad_args", "records 需為清單")
        pool = self._pool_row(name)
        now = int(time.time()) if now is None else now
        # 第一段：全批驗證（envelope＋域 validator）。任何一筆錯→零寫入（SPEC §2.3）
        validators = _validators.get(pool["validator_id"]) if pool["validator_id"] else None
        if pool["validator_id"] and validators is None:
            raise DatacoreError("bad_args",
                                f"validator {pool['validator_id']!r} 未註冊")
        checked = []
        for i, rec in enumerate(records):
            validate_envelope(rec, i)
            if validators is not None:
                try:
                    validators(rec["payload"])
                except ValueError as e:
                    raise DatacoreError("invalid_record", f"records[{i}] validator: {e}")
            checked.append(rec)

        c = _conn(self._pool_db(name))
        try:
            self._lease_acquire(c, name)
            rrow = c.execute("SELECT v FROM meta WHERE k='round'").fetchone()
            cur_round = (int(rrow["v"]) if rrow is not None else 0) + 1
            counts = {"inserted": 0, "updated": 0, "unchanged": 0, "marked_gone": 0}
            seen: set[str] = set()
            try:
                c.execute("BEGIN")
                for rec in checked:
                    key = rec["key"]
                    seen.add(key)
                    payload = rec["payload"]
                    phash = json.dumps(payload, ensure_ascii=False, sort_keys=True)
                    old = c.execute("SELECT * FROM records WHERE key=?", (key,)).fetchone()
                    if old is None:
                        c.execute("INSERT INTO records(key,payload,payload_hash,"
                                  "source_url,fetched_at,lat,lng,missing_rounds,"
                                  "created_at,updated_at) VALUES(?,?,?,?,?,?,?,0,?,?)",
                                  (key, json.dumps(payload, ensure_ascii=False), phash,
                                   rec.get("source_url"),
                                   rec.get("fetched_at", now), rec.get("lat"),
                                   rec.get("lng"), now, now))
                        c.execute("INSERT INTO revisions(key,ts,diff,trace_id) "
                                  "VALUES(?,?,?,?)",
                                  (key, now, json.dumps(
                                      {k: [None, v] for k, v in payload.items()},
                                      ensure_ascii=False, default=str), trace_id))
                        counts["inserted"] += 1
                    elif old["payload_hash"] == phash:
                        counts["unchanged"] += 1
                        # 再出現＝復活：clear gone_at＋缺輪歸零（SPEC §2.3）
                        if old["gone_at"] is not None or old["missing_rounds"] > 0:
                            c.execute("UPDATE records SET missing_rounds=0,"
                                      "gone_at=NULL WHERE key=?", (key,))
                            if old["gone_at"] is not None:
                                self._event(name, "reappeared", key=key,
                                            round=cur_round)
                    else:
                        old_payload = json.loads(old["payload"])
                        d = _diff(old_payload, payload)
                        c.execute("UPDATE records SET payload=?,payload_hash=?,"
                                  "source_url=?,fetched_at=?,lat=?,lng=?,gone_at=NULL,"
                                  "missing_rounds=0,updated_at=? WHERE key=?",
                                  (json.dumps(payload, ensure_ascii=False), phash,
                                   rec.get("source_url", old["source_url"]),
                                   rec.get("fetched_at", now), rec.get("lat"),
                                   rec.get("lng"), now, key))
                        c.execute("INSERT INTO revisions(key,ts,diff,trace_id) "
                                  "VALUES(?,?,?,?)",
                                  (key, now, json.dumps(d, ensure_ascii=False,
                                                        default=str), trace_id))
                        counts["updated"] += 1
                if full_round:
                    # 缺輪計數只在全量輪進行；已 gone 的記錄不重複累加。
                    for row in c.execute("SELECT key,missing_rounds,gone_at "
                                         "FROM records").fetchall():
                        if row["key"] in seen:
                            if row["missing_rounds"] > 0 or row["gone_at"] is not None:
                                c.execute("UPDATE records SET missing_rounds=0,"
                                          "gone_at=NULL WHERE key=?", (row["key"],))
                                if row["gone_at"] is not None:
                                    self._event(name, "reappeared",
                                                key=row["key"], round=cur_round)
                            continue
                        if row["gone_at"] is not None:
                            continue
                        nm = row["missing_rounds"] + 1
                        if nm >= pool["gone_rounds"]:
                            c.execute("UPDATE records SET missing_rounds=?,"
                                      "gone_at=? WHERE key=?", (nm, now, row["key"]))
                            counts["marked_gone"] += 1
                            self._event(name, "marked_gone", key=row["key"],
                                        round=cur_round)
                        else:
                            c.execute("UPDATE records SET missing_rounds=? "
                                      "WHERE key=?", (nm, row["key"]))
                c.execute("INSERT OR REPLACE INTO meta(k,v) VALUES('round',?)",
                          (str(cur_round),))
                c.execute("INSERT OR REPLACE INTO meta(k,v) VALUES('last_ingest_at',?)",
                          (str(now),))
                c.commit()
            except Exception:
                c.rollback()
                raise
            self._event(name, "ingest_round", full_round=full_round,
                        round=cur_round, trace_id=trace_id, **counts)
            c.commit()
            self._lease_release(c, name)
            return {"inserted": counts["inserted"], "updated": counts["updated"],
                    "unchanged": counts["unchanged"],
                    "marked_gone": counts["marked_gone"], "round": cur_round}
        finally:
            c.close()

    # ---- lease（SPEC §2.9）---------------------------------------------
    def _lease_acquire(self, c: sqlite3.Connection, pool: str,
                       lease_timeout_s: int = _DEFAULT_LEASE_TIMEOUT_S) -> None:
        row = c.execute("SELECT * FROM writer_lease WHERE pool=?", (pool,)).fetchone()
        now = time.time()
        if row is not None:
            stale = (not _pid_alive(row["pid"])) or \
                    (now - row["heartbeat_ts"] > lease_timeout_s)
            if not stale and row["pid"] != os.getpid():
                raise DatacoreError("lease_busy",
                                    f"pool={pool} pid={row['pid']}")
            if stale and row["pid"] != os.getpid():
                self._event(pool, "stale_lease_reclaimed", old_pid=row["pid"])
        c.execute("INSERT OR REPLACE INTO writer_lease(pool,pid,acquired_ts,"
                  "heartbeat_ts) VALUES(?,?,?,?)", (pool, os.getpid(), now, now))

    def _lease_release(self, c: sqlite3.Connection, pool: str) -> None:
        c.execute("UPDATE writer_lease SET pid=0, heartbeat_ts=0 WHERE pool=?",
                  (pool,))
        c.commit()

    # ---- 2.4 freshness --------------------------------------------------
    def freshness(self, name: str, *, now: int | None = None) -> dict:
        pool = self._pool_row(name)
        p = self.pools_dir / f"{name}.db"
        c = _conn(p, readonly=True)
        try:
            row = c.execute("SELECT v FROM meta WHERE k='last_ingest_at'").fetchone()
        finally:
            c.close()
        if row is None:
            return {"status": "UNKNOWN", "as_of": None, "age_days": None}
        as_of = int(row["v"])
        now = int(time.time()) if now is None else now
        age_days = (now - as_of) / 86400
        status = "FRESH" if age_days <= pool["freshness_max_days"] else "STALE"
        return {"status": status, "as_of": as_of, "age_days": round(age_days, 3)}

    # ---- 2.5 query ------------------------------------------------------
    def query(self, name: str, sql: str, params: tuple = ()) -> list[dict]:
        first = sql.strip().split(None, 1)[0].lower() if sql.strip() else ""
        if first not in ("select", "with"):
            raise DatacoreError("not_select", f"只准單條 SELECT/with，收到 {first!r}")
        c = _conn(self._pool_db(name), readonly=True)
        try:
            return [dict(r) for r in c.execute(sql, params).fetchall()]
        except (sqlite3.OperationalError, sqlite3.ProgrammingError) as e:
            # 多語句注入（ProgrammingError: one statement at a time）也算非單條 SELECT
            raise DatacoreError("not_select", str(e))
        finally:
            c.close()

    # ---- 2.6 revisions ---------------------------------------------------
    def revisions(self, name: str, key: str | None = None, since: int | None = None,
                  limit: int = 100) -> list[dict]:
        if limit < 1:
            raise DatacoreError("bad_args", "limit 需 ≥1")
        sql, args = "SELECT rev,key,ts,diff,trace_id FROM revisions", []
        wh = []
        if key is not None:
            wh.append("key=?")
            args.append(key)
        if since is not None:
            wh.append("ts>=?")
            args.append(since)
        if wh:
            sql += " WHERE " + " AND ".join(wh)
        sql += " ORDER BY rev LIMIT ?"
        args.append(limit)
        c = _conn(self._pool_db(name), readonly=True)
        try:
            out = []
            for r in c.execute(sql, args).fetchall():
                d = dict(r)
                d["diff"] = json.loads(d["diff"])
                out.append(d)
            return out
        finally:
            c.close()

    # ---- 2.7 migrate ------------------------------------------------------
    def migrate(self, name: str, migrations_dir: str | Path) -> dict:
        d = Path(migrations_dir)
        all_migs = sorted((int(f.name[:3]), f) for f in d.glob("[0-9][0-9][0-9]_*.sql"))
        pool_db = self._pool_db(name)
        c = _conn(pool_db)
        try:
            frm = int(c.execute("SELECT MAX(v) FROM schema_version").fetchone()[0])
            migs = [(num, f) for num, f in all_migs if num > frm]  # 冪等：只套更新的
            if migs:
                # 先整套套到備份庫驗證（SPEC §2.7：壞 SQL 整組回滚、真庫不動）
                tmp = self.data_dir / f".migrate_check_{name}_{int(time.time()*1000)}.db"
                src = _conn(pool_db, readonly=True)
                dst = _conn(tmp)
                src.backup(dst)
                src.close()
                try:
                    for num, f in migs:
                        try:
                            dst.executescript(f.read_text(encoding="utf-8"))
                        except sqlite3.Error as e:
                            raise DatacoreError("migration_failed", f"{f.name}: {e}")
                finally:
                    dst.close()
                    tmp.unlink(missing_ok=True)
                # 驗證過 → 真庫依序套；每檔記版號（崩潰後重跑從中斷點續）
                for num, f in migs:
                    try:
                        c.executescript(f.read_text(encoding="utf-8"))
                        c.execute("UPDATE schema_version SET v=?", (num,))
                    except sqlite3.Error as e:
                        raise DatacoreError("migration_failed", f"{f.name}: {e}")
            to = migs[-1][0] if migs else frm
            self._event(name, "migration_applied",
                        frm=frm, to=to, files=[f.name for _, f in migs])
            return {"from": frm, "to": to}
        finally:
            c.close()

    def schema_version(self, name: str) -> int:
        c = _conn(self._pool_db(name), readonly=True)
        try:
            return int(c.execute("SELECT MAX(v) FROM schema_version").fetchone()[0])
        finally:
            c.close()

    # ---- 2.8 request_deletion（只寫 log，不刪任何东西）--------------------
    def request_deletion(self, name: str, reason: str) -> int:
        self._pool_row(name)  # 池要存在（但資料一律不動）
        if not isinstance(reason, str) or not reason:
            raise DatacoreError("bad_args", "reason 必填非空字串")
        c = _conn(self.reg_path)
        try:
            cur = c.execute("INSERT INTO deletion_log(pool,reason,ts) VALUES(?,?,?)",
                            (name, reason, int(time.time())))
            self._event(name, "deletion_requested", reason=reason)
            c.commit()
            return int(cur.lastrowid)
        finally:
            c.close()

    def deletion_requests(self) -> list[dict]:
        c = _conn(self.reg_path, readonly=True)
        try:
            return [dict(r) for r in c.execute(
                "SELECT * FROM deletion_log ORDER BY id").fetchall()]
        finally:
            c.close()
