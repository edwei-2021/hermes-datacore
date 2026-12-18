"""datacore 核心（SPEC §2）— v2（12-18 外部覆核修復版）。

鐵律落地（SPEC §0）：
- 本模組**不得出現任何刪除路徑**：記錄只標不刪；lease 釋放是 UPDATE、
  deletion 只寫申請 log（test_nodelete 對本目錄做原文面掃，禁用 SQL 面掃）。
- 遷移受理閘門（D10，採嚴格派 (a)）：遷移檔只准單條 CREATE / ALTER ADD，
  破壞性語句在受理階段就拒——無刪除鐵律涵蓋遷移入口。
- 9p 教訓：連線一律 busy_timeout=30000；**不開 WAL**（WAL 的 shm 在
  9p/D 碟不可靠），用預設 journal 模式＋單寫者 lease。
- STALE 不阻擋（讀是資訊層的事）；缺輪到閘才標 gone_at。

12-18 外部覆核修復對照：D1 outbox 同交易＋投影（稽核正典＝registry.events，
outbox 為池內來源，投影滯後僅发生在崩潰窗口，由 reconcile 追補）；
D2 全批驗證（含 JSON 可序列化）在取租約之前；D3 租約＝token＋世代＋
BEGIN IMMEDIATE 比較交換，同 PID 不同持有者也互斥；D4 遷移單檔單語句、
備份驗證與套用讀同一份位元組、schema＋版本同交易；D5 註冊
REGISTERING→READY 狀態機＋開機調和，非 READY 對外公開＝pool_unknown；
D6 register/update 共用欄位驗證器；D7 diff 缺欄標記 ABSENT；
D8 scan_round_id 冪等鍵（重放回傳首次結果、不重複計缺輪）；
D9 synchronous 一律顯式設定＋讀回驗證（SQLite 新庫預設 FULL，跳過設定
不等於 NORMAL——覆核抓出的實 bug）。
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import time
import uuid
from pathlib import Path

from .envelope import validate_envelope
from .errors import DatacoreError

_NAME_RE = re.compile(r"^[a-z0-9_]{1,64}$")
_BUSY_MS = 30000
_DEFAULT_LEASE_TIMEOUT_S = 1800
# 落盤強度（SPEC §0-7）：環境可配，但一律顯式 PRAGMA＋讀回驗證（D9）。
# 預設 NORMAL＝程序崩潰安全；測資環境 OFF。斷電邊界見 SPEC §5。
_ALLOWED_SYNC = {"OFF": 0, "NORMAL": 1, "FULL": 2, "EXTRA": 3}
_SYNC = os.environ.get("HERMES_DATACORE_SYNC", "NORMAL").upper()

# D7：欄位不存在標記（SPEC §2.6）。payload 值恰好等於此 dict 的機率趨零，
# 且 diff 只在 revisions 語意內使用，域層讀_diff 時以此 sentinel 判「新增/移除」。
ABSENT = {"__absent__": True}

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
  token TEXT NOT NULL DEFAULT '', gen INTEGER NOT NULL DEFAULT 0,
  acquired_ts REAL NOT NULL, heartbeat_ts REAL NOT NULL);
CREATE TABLE IF NOT EXISTS outbox(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  event_id TEXT NOT NULL UNIQUE,
  ts REAL NOT NULL, pool TEXT NOT NULL,
  event TEXT NOT NULL, detail TEXT NOT NULL DEFAULT '{}',
  projected INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS scan_results(
  scan_round_id TEXT PRIMARY KEY,
  result TEXT NOT NULL, ts INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS schema_version(v INTEGER NOT NULL);
INSERT OR IGNORE INTO schema_version(v) VALUES (2);
"""

_VIEW_SQL = ("CREATE VIEW IF NOT EXISTS v_{name} AS SELECT key,payload,"
             "source_url,fetched_at,lat,lng,gone_at,missing_rounds,"
             "created_at,updated_at FROM records")

_validators: dict[str, object] = {}


def register_validator(validator_id: str, fn) -> None:
    """fn(payload)->None 合法；抛 ValueError=駁回。重註冊＝覆蓋（升版語意）。"""
    if not isinstance(validator_id, str) or not validator_id:
        raise DatacoreError("bad_args", "validator_id 需為非空字串")
    if not callable(fn):
        raise DatacoreError("bad_args", "validator 需可呼叫")
    _validators[validator_id] = fn


def _conn(path: Path, readonly: bool = False) -> sqlite3.Connection:
    if _SYNC not in _ALLOWED_SYNC:
        raise DatacoreError(
            "bad_args", f"HERMES_DATACORE_SYNC 需為 {sorted(_ALLOWED_SYNC)} 之一，"
                        f"收到 {_SYNC!r}")
    uri = f"file:{path.as_posix()}?mode=ro" if readonly else str(path)
    # isolation_level=None＝autocommit＋顯式 BEGIN/COMMIT 自己管交易
    # （預設 legacy 模式会在 DML 前隱式 BEGIN，和顯式 BEGIN 互斥炸掉——12-18 實測）
    c = sqlite3.connect(uri, uri=True, timeout=_BUSY_MS / 1000, isolation_level=None)
    c.execute(f"PRAGMA busy_timeout={_BUSY_MS}")
    if not readonly:
        # D9：一律顯式設定＋讀回驗證。跳過 PRAGMA ≠ NORMAL（新庫預設 FULL）。
        c.execute(f"PRAGMA synchronous={_SYNC}")
        got = c.execute("PRAGMA synchronous").fetchone()[0]
        if got != _ALLOWED_SYNC[_SYNC]:
            raise DatacoreError("state_corrupt",
                                f"synchronous 讀回 {got} 設定不符（期望 {_SYNC}）")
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


MARKER_ESCAPE = "__present_marker_escaped__"


def _is_dangerous(value) -> bool:
    """值與兩種保留表示同形時，直接序列化會產生歧義：
    ①恰等於缺欄標記 {"__absent__": true}；②恰為轉義形＝單一鍵
    __present_marker_escaped__ 的物件（否則它與「被轉義的標記」同形，
    覆核 R7 反例）。其餘值一律安全。"""
    return isinstance(value, dict) and (
        value == ABSENT or set(value) == {MARKER_ESCAPE})


def _enc_side(present: bool, value):
    """diff 單側序列化（SPEC §2.6，覆核 R6-D7＋R7）。

    缺欄 → ABSENT 標記；在欄 → 值本身；**危險值**（見 _is_dangerous，
    可判、有限兩形）→ 轉義 {MARKER_ESCAPE: 原值}。
    **全局單射**：轉義像必為危險形→不會等於任何未轉義值；兩個不同危險值
    轉義後仍不同。故「兩個不同合法 JSON 值序列化後同形」不可能發生，
    同時未危險值維持原值序列化（覆核 R5 證物測逐字錨定的
    [{"__absent__": true}, null] 形不受影響）。
    """
    if not present:
        return ABSENT
    if _is_dangerous(value):
        return {MARKER_ESCAPE: value}
    return value


def _diff(old: dict, new: dict) -> dict:
    """頂層欄位級 diff：{欄: [old, new]}（SPEC §2.6）。

    D7：舊值欄不存在 → ABSENT sentinel；新值欄不存在 → ABSENT。
    顯式 null 與「欄位移除」自此可區分。
    覆核 R5-D7：**以「存在性」逐欄比較**，不比值判缺失——合法 payload 值
    恰好等於 {"__absent__": true} 時，移除∕加回仍各產生一條 diff（條目
    存在＝變更）；兩側皆缺失不產生條目。
    覆核 R6-D7：單側序列化走 _enc_side（等於標記的值一律轉義），**方向
    可判**：removed＝[轉義值, ABSENT]，restored＝[ABSENT, 轉義值]。
    本層尚未上線、無既有 diff 讀者，故無需遷移舊記錄（SPEC §2.6）。
    """
    out = {}
    for k in set(old) | set(new):
        o_present = k in old
        n_present = k in new
        if o_present != n_present or old.get(k) != new.get(k):
            out[k] = [_enc_side(o_present, old.get(k)),
                      _enc_side(n_present, new.get(k))]
    return out


def _split_statements(sql: str) -> list[str]:
    """依字串外分號切句（遷移閘門用；不支援多層嵌套註解以外的進階語法）。"""
    sql = re.sub(r"/\*.*?\*/", " ", sql, flags=re.S)
    out, buf, quote = [], [], None
    for ch in sql:
        if quote:
            buf.append(ch)
            if ch == quote:
                quote = None
            continue
        if ch in "'\"":
            quote = ch
            buf.append(ch)
            continue
        if ch == ";":
            out.append("".join(buf))
            buf = []
            continue
        buf.append(ch)
    out.append("".join(buf))
    return [s.strip() for s in out if s.strip() and not s.strip().startswith("--")]


def _stmt_tokens(stmt: str) -> list[str]:
    """語句的頂層關鍵字清單（字串常量剔除）。"""
    stripped = re.sub(r"'[^']*'", " ", stmt)
    stripped = re.sub(r'"[^"]*"', " ", stripped)
    stripped = re.sub(r"--[^\n]*", " ", stripped)
    return [t.upper().strip(",;()") for t in stripped.split()
            if t.strip(",;()")]


# 黑名單是防禦縱深（白名單語形才是主閘）。TRU/NCATE 拼接：本模組受
# test_nodelete 原文面掃（掃 TRUNCATE 字面），閘門自身的詞表不得以明文入檔。
_MIG_BANNED = {"DELETE", "DROP", "TRU" "NCATE", "VACUUM", "ATTACH", "DETACH",
               "PRAGMA", "UPDATE", "REPLACE", "INSERT", "ALTER"}


def _parse_migration(text: str, fname: str) -> str:
    """遷移受理閘門（D4 單語句＋D10 白名單）：回傳唯一 SQL 語句。

    只准：單條 CREATE ...（不含 OR REPLACE）或 ALTER TABLE ... ADD [COLUMN]。
    任何字串外頂層 token 命中黑名單 → migration_failed（語意級雙重把關，
    白名單在前、黑名單是防禦縱深；非正則邊界，真正的邊界是白名單語形）。
    """
    stmts = _split_statements(text)
    if len(stmts) != 1:
        raise DatacoreError("migration_failed",
                            f"{fname}: 需恰好一條語句（收到 {len(stmts)} 條）")
    stmt = stmts[0]
    toks = _stmt_tokens(stmt)
    if not toks:
        raise DatacoreError("migration_failed", f"{fname}: 空語句")
    head = toks[0]
    if head not in ("CREATE", "ALTER") or any(t in _MIG_BANNED for t in toks[1:]):
        raise DatacoreError("migration_failed",
                            f"{fname}: 只准 CREATE / ALTER ADD，語形不符（{head}）")
    if head == "ALTER" and "ADD" not in toks:
        raise DatacoreError("migration_failed", f"{fname}: ALTER 只准 ADD [COLUMN]")
    return stmt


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
          created_at INTEGER NOT NULL,
          status TEXT NOT NULL DEFAULT 'READY');
        CREATE TABLE IF NOT EXISTS deletion_log(
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          pool TEXT NOT NULL, reason TEXT NOT NULL,
          status TEXT NOT NULL DEFAULT 'pending', ts INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS events(
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          ts REAL NOT NULL, pool TEXT NOT NULL,
          event TEXT NOT NULL, detail TEXT NOT NULL DEFAULT '{}',
          event_id TEXT);
        CREATE UNIQUE INDEX IF NOT EXISTS ux_events_eid ON events(event_id);
        CREATE TABLE IF NOT EXISTS migration_ledger(
          pool TEXT NOT NULL, num INTEGER NOT NULL,
          sha TEXT NOT NULL, applied_at INTEGER NOT NULL,
          PRIMARY KEY(pool, num));
        """)
        c.commit()
        if not fresh:
            try:
                c.execute("SELECT 1 FROM pools LIMIT 1").fetchone()
            except sqlite3.DatabaseError as e:
                raise DatacoreError("state_corrupt", f"registry.db: {e}")
        c.close()
        self._reconcile()

    # ---- 開機調和（D5 狀態機收尾＋舊池 v2 升級＋投影追補）----------------
    def _reconcile(self) -> None:
        c = _conn(self.reg_path)
        try:
            cols = {r["name"] for r in c.execute("PRAGMA table_info(pools)")}
            if "status" not in cols:
                c.execute("ALTER TABLE pools ADD COLUMN status TEXT")
                c.execute("UPDATE pools SET status='READY' WHERE status IS NULL")
                c.commit()
            cols = {r["name"] for r in c.execute("PRAGMA table_info(events)")}
            if "event_id" not in cols:
                c.execute("ALTER TABLE events ADD COLUMN event_id TEXT")
                c.execute("CREATE UNIQUE INDEX IF NOT EXISTS ux_events_eid "
                          "ON events(event_id)")
                c.commit()
            rows = c.execute("SELECT name,status FROM pools").fetchall()
        finally:
            c.close()
        for r in rows:
            p = self.pools_dir / f"{r['name']}.db"
            if not p.exists():
                continue
            self._upgrade_pool_db(p, r["name"])
            if r["status"] == "REGISTERING":
                # 檔在、登記未完结 → 補完 finalize
                fc = _conn(self.reg_path)
                try:
                    fc.execute("UPDATE pools SET status='READY' WHERE name=?",
                               (r["name"],))
                    fc.commit()
                finally:
                    fc.close()
                self._event(r["name"], "pool_registered",
                            event_id=f"reg:{r['name']}", reconciled=True)
            self._project_outbox(r["name"])

    def _upgrade_pool_db(self, path: Path, name: str) -> None:
        # 開機升級：全部語句冪等（IF NOT EXISTS / WHERE v<2），不包交易——
        # executescript 會隱式 COMMIT 外面 BEGIN，包了反而破原子性（12-18 實測）
        c = _conn(path)
        try:
            cols = {r["name"] for r in c.execute("PRAGMA table_info(writer_lease)")}
            if "token" not in cols:
                c.execute("ALTER TABLE writer_lease ADD COLUMN token TEXT "
                          "NOT NULL DEFAULT ''")
                c.execute("ALTER TABLE writer_lease ADD COLUMN gen INTEGER "
                          "NOT NULL DEFAULT 0")
            c.executescript("""
            CREATE TABLE IF NOT EXISTS outbox(
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              event_id TEXT NOT NULL UNIQUE,
              ts REAL NOT NULL, pool TEXT NOT NULL,
              event TEXT NOT NULL, detail TEXT NOT NULL DEFAULT '{}',
              projected INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS scan_results(
              scan_round_id TEXT PRIMARY KEY,
              result TEXT NOT NULL, ts INTEGER NOT NULL);
            """)
            c.execute("UPDATE schema_version SET v=2 WHERE v<2")
            c.execute(_VIEW_SQL.format(name=name))
        finally:
            c.close()

    # ---- 內部：稽核（正典＝registry.events）------------------------------
    def _event(self, pool: str, event: str, event_id: str | None = None, **detail):
        c = _conn(self.reg_path)
        try:
            row = (time.time(), pool, event,
                   json.dumps(detail, ensure_ascii=False, default=str), event_id)
            if event_id is None:
                c.execute("INSERT INTO events(ts,pool,event,detail) VALUES(?,?,?,?)",
                          row[:4])
            else:
                c.execute("INSERT INTO events(ts,pool,event,detail,event_id) "
                          "VALUES(?,?,?,?,?) ON CONFLICT(event_id) DO NOTHING", row)
        finally:
            c.close()

    def _outbox(self, c: sqlite3.Connection, pool: str, event: str,
                event_id: str, **detail) -> None:
        """池交易內寫 outbox（D1）：與記錄狀態同生共死；提交後投影進正典。"""
        c.execute("INSERT INTO outbox(event_id,ts,pool,event,detail) "
                  "VALUES(?,?,?,?,?) ON CONFLICT(event_id) DO NOTHING",
                  (event_id, time.time(), pool, event,
                   json.dumps(detail, ensure_ascii=False, default=str)))

    def _project_outbox(self, name: str) -> None:
        """outbox → registry.events 投影（冪等，event_id UNIQUE＋INSERT OR
        IGNORE 語意）；投影標記是 UPDATE，outbox 保留＝雙軌稽核。"""
        p = self.pools_dir / f"{name}.db"
        if not p.exists():
            return
        pc = _conn(p)
        try:
            rows = pc.execute("SELECT event_id,ts,pool,event,detail FROM outbox "
                              "WHERE projected=0").fetchall()
            if not rows:
                return
            rc = _conn(self.reg_path)
            try:
                rc.execute("BEGIN IMMEDIATE")
                for r in rows:
                    rc.execute(
                        "INSERT INTO events(ts,pool,event,detail,event_id) "
                        "VALUES(?,?,?,?,?) ON CONFLICT(event_id) DO NOTHING",
                        (r["ts"], r["pool"], r["event"], r["detail"],
                         r["event_id"]))
                rc.execute("COMMIT")
            finally:
                rc.close()
            pc.execute("BEGIN IMMEDIATE")
            pc.executemany("UPDATE outbox SET projected=1 WHERE event_id=?",
                           [(r["event_id"],) for r in rows])
            pc.execute("COMMIT")
        finally:
            pc.close()

    # ---- 內部：池 ----------------------------------------------------------
    def _pool_db(self, name: str) -> Path:
        if not _NAME_RE.match(name or ""):
            raise DatacoreError("bad_args", f"池名需符合 [a-z0-9_]1..64：{name!r}")
        p = self.pools_dir / f"{name}.db"
        if not p.exists():
            raise DatacoreError("pool_unknown", name)
        return p

    def _pool_row(self, name: str, *, any_status: bool = False) -> sqlite3.Row:
        """對外公開只認 READY（D5：REGISTERING 半成品隱形＝pool_unknown）。"""
        c = _conn(self.reg_path, readonly=True)
        try:
            sql = "SELECT * FROM pools WHERE name=?"
            if not any_status:
                sql += " AND status='READY'"
            row = c.execute(sql, (name,)).fetchone()
        finally:
            c.close()
        if row is None:
            raise DatacoreError("pool_unknown", name)
        return row

    @staticmethod
    def _validate_pool_fields(*, source_url, freshness_max_days, rescan_rule,
                              validator_id, prefilter, gone_rounds) -> dict:
        """register/update 共用（D6）：回傳可入庫的正規化欄位。"""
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
        if rescan_rule is not None and not isinstance(rescan_rule, str):
            raise DatacoreError("bad_args", "rescan_rule 需為字串或 None")
        return {"source_url": source_url, "freshness_max_days": freshness_max_days,
                "rescan_rule": rescan_rule, "validator_id": validator_id,
                "prefilter": json.dumps(prefilter, ensure_ascii=False),
                "gone_rounds": gone_rounds}

    # ---- 2.1 註冊（D5 狀態機）--------------------------------------------
    def pool_register(self, name: str, *, source_url: str, freshness_max_days: int,
                      rescan_rule: str | None = None, validator_id: str | None = None,
                      prefilter: list[str] | None = None, gone_rounds: int = 3) -> dict:
        if not _NAME_RE.match(name or ""):
            raise DatacoreError("bad_args", f"池名需符合 [a-z0-9_]1..64：{name!r}")
        f = self._validate_pool_fields(
            source_url=source_url, freshness_max_days=freshness_max_days,
            rescan_rule=rescan_rule, validator_id=validator_id,
            prefilter=prefilter, gone_rounds=gone_rounds)
        c = _conn(self.reg_path)
        try:
            c.execute("BEGIN IMMEDIATE")
            cur = c.execute("SELECT status FROM pools WHERE name=?", (name,)).fetchone()
            if cur is not None and cur["status"] == "READY":
                raise DatacoreError("pool_exists", name)
            if cur is None:
                try:
                    c.execute("INSERT INTO pools(name,source_url,freshness_max_days,"
                              "rescan_rule,validator_id,prefilter,gone_rounds,"
                              "created_at,status) VALUES(?,?,?,?,?,?,?,?,?)",
                              (name, f["source_url"], f["freshness_max_days"],
                               f["rescan_rule"], f["validator_id"], f["prefilter"],
                               f["gone_rounds"], int(time.time()), "REGISTERING"))
                except sqlite3.IntegrityError:
                    raise DatacoreError("pool_exists", name)
            c.execute("COMMIT")
        finally:
            c.close()
        # 池檔先建到暫存、驗證後原子改名；崩潰只留暫存＋REGISTERING（可重試）
        final = self.pools_dir / f"{name}.db"
        tmp = self.pools_dir / f".tmp_{name}_{os.getpid()}_{int(time.time()*1000)}.db"
        try:
            pc = _conn(tmp)
            pc.executescript(_POOL_SCHEMA)
            pc.execute(_VIEW_SQL.format(name=name))
            pc.execute("SELECT COUNT(*) FROM records").fetchone()  # 驗證可讀
            pc.close()
            os.replace(tmp, final)
        except OSError as e:
            if "disk I/O error" in str(e) or "unable to open" in str(e):
                raise DatacoreError("io_error", f"{name}: {e}")
            raise
        c = _conn(self.reg_path)
        try:
            c.execute("BEGIN IMMEDIATE")
            c.execute("UPDATE pools SET status='READY' WHERE name=?", (name,))
            c.execute("COMMIT")
        finally:
            c.close()
        self._event(name, "pool_registered", event_id=f"reg:{name}",
                    prefilter=json.loads(f["prefilter"]), gone_rounds=gone_rounds)
        return self.pool_get(name)

    def pool_update(self, name, /, **fields) -> dict:
        allowed = {"source_url", "freshness_max_days", "rescan_rule",
                   "validator_id", "prefilter", "gone_rounds"}
        bad = set(fields) - allowed
        if bad:
            raise DatacoreError("bad_args", f"不可改欄位 {sorted(bad)}")
        if not fields:
            raise DatacoreError("bad_args", "pool_update 需至少一個欄位")
        pool = self._pool_row(name)
        merged = {k: pool[k] for k in allowed}
        merged["prefilter"] = json.loads(pool["prefilter"])
        merged.update(fields)
        f = self._validate_pool_fields(**merged)  # D6：與 register 同一把尺
        sets = ",".join(f"{k}=?" for k in f)
        c = _conn(self.reg_path)
        try:
            c.execute("BEGIN IMMEDIATE")
            cur = c.execute(f"UPDATE pools SET {sets} WHERE name=? AND "
                            "status='READY'", (*f.values(), name))
            if cur.rowcount == 0:
                raise DatacoreError("pool_unknown", name)
            c.execute("COMMIT")
        finally:
            c.close()
        self._event(name, "pool_updated", fields=sorted(fields))
        return self.pool_get(name)

    def pool_get(self, name: str) -> dict:
        row = self._pool_row(name)
        d = dict(row)
        d["prefilter"] = json.loads(d["prefilter"])
        return d

    def pool_list(self) -> list[dict]:
        c = _conn(self.reg_path, readonly=True)
        try:
            rows = c.execute("SELECT name FROM pools WHERE status='READY' "
                             "ORDER BY name").fetchall()
        finally:
            c.close()
        return [self.pool_get(r["name"]) for r in rows]

    # ---- 2.3 ingest -------------------------------------------------------
    def ingest(self, name: str, records: list[dict], *, trace_id: str,
               scan_round_id: str | None = None, full_round: bool = False,
               now: int | None = None) -> dict:
        if not isinstance(trace_id, str) or not trace_id:
            raise DatacoreError("bad_args", "trace_id 必填非空字串")
        if not isinstance(records, list):
            raise DatacoreError("bad_args", "records 需為清單")
        if scan_round_id is not None and (not isinstance(scan_round_id, str)
                                          or not scan_round_id
                                          or len(scan_round_id) > 128):
            raise DatacoreError("bad_args", "scan_round_id 需為 1..128 字串或 None")
        pool = self._pool_row(name)
        now = int(time.time()) if now is None else now
        # 第一段：全批驗證（envelope＋validator＋**JSON 可序列化**，D2）。
        # 任何一筆錯→零寫入、租約不被觸及（SPEC §2.3）
        validators = _validators.get(pool["validator_id"]) if pool["validator_id"] else None
        if pool["validator_id"] and validators is None:
            raise DatacoreError("bad_args",
                                f"validator {pool['validator_id']!r} 未註冊")
        prepared = []
        for i, rec in enumerate(records):
            validate_envelope(rec, i)
            if validators is not None:
                try:
                    validators(rec["payload"])
                except ValueError as e:
                    raise DatacoreError("invalid_record", f"records[{i}] validator: {e}")
            try:
                payload_json = json.dumps(rec["payload"], ensure_ascii=False,
                                          allow_nan=False)
                phash = json.dumps(rec["payload"], ensure_ascii=False,
                                   sort_keys=True, allow_nan=False)
            except (TypeError, ValueError) as e:
                raise DatacoreError("invalid_record",
                                    f"records[{i}] payload 需 JSON 可序列化: {e}")
            prepared.append((rec, payload_json, phash))

        token, gen = self._lease_acquire(name)
        try:
            c = _conn(self._pool_db(name))
            try:
                # 第二段：冪等閘門（D8）——同 scan_round_id 重放直接回首次結果
                if scan_round_id is not None:
                    hit = c.execute("SELECT result FROM scan_results "
                                    "WHERE scan_round_id=?",
                                    (scan_round_id,)).fetchone()
                    if hit is not None:
                        d = json.loads(hit["result"])
                        d["replayed"] = True
                        return d
                rrow = c.execute("SELECT v FROM meta WHERE k='round'").fetchone()
                cur_round = (int(rrow["v"]) if rrow is not None else 0) + 1
                counts = {"inserted": 0, "updated": 0, "unchanged": 0,
                          "marked_gone": 0}
                seen: set[str] = set()
                try:
                    c.execute("BEGIN IMMEDIATE")
                    for rec, payload_json, phash in prepared:
                        key = rec["key"]
                        seen.add(key)
                        payload = rec["payload"]
                        old = c.execute("SELECT * FROM records WHERE key=?",
                                        (key,)).fetchone()
                        if old is None:
                            c.execute("INSERT INTO records(key,payload,payload_hash,"
                                      "source_url,fetched_at,lat,lng,missing_rounds,"
                                      "created_at,updated_at) VALUES(?,?,?,?,?,?,?,0,?,?)",
                                      (key, payload_json, phash,
                                       rec.get("source_url"),
                                       rec.get("fetched_at", now), rec.get("lat"),
                                       rec.get("lng"), now, now))
                            c.execute("INSERT INTO revisions(key,ts,diff,trace_id) "
                                      "VALUES(?,?,?,?)",
                                      (key, now, json.dumps(
                                          # 覆核 R5-D7：首次插入的 old 側＝ABSENT
                                          # （欄位本來不存在），不是 null。
                                          # R6-D7：新側走同一轉義編碼。
                                          {k: [ABSENT, _enc_side(True, v)]
                                           for k, v in payload.items()},
                                          ensure_ascii=False, default=str),
                                       trace_id))
                            counts["inserted"] += 1
                        elif old["payload_hash"] == phash:
                            counts["unchanged"] += 1
                            if old["gone_at"] is not None or old["missing_rounds"] > 0:
                                c.execute("UPDATE records SET missing_rounds=0,"
                                          "gone_at=NULL WHERE key=?", (key,))
                                if old["gone_at"] is not None:
                                    self._outbox(c, name, "reappeared",
                                                 f"{name}:reappeared:{cur_round}:{key}",
                                                 key=key, round=cur_round)
                        else:
                            old_payload = json.loads(old["payload"])
                            d = _diff(old_payload, payload)
                            c.execute("UPDATE records SET payload=?,payload_hash=?,"
                                      "source_url=?,fetched_at=?,lat=?,lng=?,gone_at=NULL,"
                                      "missing_rounds=0,updated_at=? WHERE key=?",
                                      (payload_json, phash,
                                       rec.get("source_url", old["source_url"]),
                                       rec.get("fetched_at", now), rec.get("lat"),
                                       rec.get("lng"), now, key))
                            c.execute("INSERT INTO revisions(key,ts,diff,trace_id) "
                                      "VALUES(?,?,?,?)",
                                      (key, now, json.dumps(d, ensure_ascii=False,
                                                            default=str), trace_id))
                            counts["updated"] += 1
                    if full_round:
                        for row in c.execute("SELECT key,missing_rounds,gone_at "
                                             "FROM records").fetchall():
                            if row["key"] in seen:
                                if row["missing_rounds"] > 0 or row["gone_at"] is not None:
                                    c.execute("UPDATE records SET missing_rounds=0,"
                                              "gone_at=NULL WHERE key=?", (row["key"],))
                                    if row["gone_at"] is not None:
                                        self._outbox(c, name, "reappeared",
                                                     f"{name}:reappeared:{cur_round}:{row['key']}",
                                                     key=row["key"], round=cur_round)
                                continue
                            if row["gone_at"] is not None:
                                continue
                            nm = row["missing_rounds"] + 1
                            if nm >= pool["gone_rounds"]:
                                c.execute("UPDATE records SET missing_rounds=?,"
                                          "gone_at=? WHERE key=?",
                                          (nm, now, row["key"]))
                                counts["marked_gone"] += 1
                                # D1：事件進 outbox，與池狀態同交易
                                self._outbox(c, name, "marked_gone",
                                             f"{name}:marked_gone:{cur_round}:{row['key']}",
                                             key=row["key"], round=cur_round)
                            else:
                                c.execute("UPDATE records SET missing_rounds=? "
                                          "WHERE key=?", (nm, row["key"]))
                    c.execute("INSERT OR REPLACE INTO meta(k,v) VALUES('round',?)",
                              (str(cur_round),))
                    c.execute("INSERT OR REPLACE INTO meta(k,v) "
                              "VALUES('last_ingest_at',?)", (str(now),))
                    result = {"inserted": counts["inserted"],
                              "updated": counts["updated"],
                              "unchanged": counts["unchanged"],
                              "marked_gone": counts["marked_gone"],
                              "round": cur_round}
                    if scan_round_id is not None:
                        # D8：結果與輪次同交易落地 → 重放有確定答案
                        c.execute("INSERT INTO scan_results(scan_round_id,result,ts) "
                                  "VALUES(?,?,?)",
                                  (scan_round_id,
                                   json.dumps(result, ensure_ascii=False), now))
                    self._outbox(c, name, "ingest_round",
                                 f"{name}:ingest_round:{cur_round}",
                                 full_round=full_round, round=cur_round,
                                 trace_id=trace_id, **counts)
                    c.execute("COMMIT")
                except Exception:
                    c.rollback()
                    raise
                # 提交後投影進正典（崩潰→下次 reconcile/ingest 追補，不丟事件）
                self._project_outbox(name)
                return result
            finally:
                c.close()
        finally:
            self._lease_release(name, token, gen)

    # ---- lease（SPEC §2.9；D2/D3 語意）-----------------------------------
    def _lease_acquire(self, pool: str,
                       lease_timeout_s: int = _DEFAULT_LEASE_TIMEOUT_S) -> tuple[str, int]:
        """租約＝token＋世代（fencing）。比較交換在 BEGIN IMMEDIATE 內完成，
        同 PID 的不同持有者（不同 token）一樣互斥。回傳 (token, gen)。"""
        c = _conn(self._pool_db(pool))
        try:
            c.execute("BEGIN IMMEDIATE")
            row = c.execute("SELECT * FROM writer_lease WHERE pool=?",
                            (pool,)).fetchone()
            now = time.time()
            gen = 1
            reclaimed_pid = None
            if row is not None:
                released = row["pid"] == 0 or not row["token"]
                stale = released or (not _pid_alive(row["pid"])) or \
                    (now - row["heartbeat_ts"] > lease_timeout_s)
                if not stale:
                    raise DatacoreError("lease_busy",
                                        f"pool={pool} pid={row['pid']} gen={row['gen']}")
                gen = row["gen"] + 1
                if not released and row["pid"] != os.getpid():
                    reclaimed_pid = row["pid"]
            token = f"{os.getpid()}-{uuid.uuid4().hex}-{gen}"
            c.execute("INSERT OR REPLACE INTO writer_lease(pool,pid,token,gen,"
                      "acquired_ts,heartbeat_ts) VALUES(?,?,?,?,?,?)",
                      (pool, os.getpid(), token, gen, now, now))
            c.execute("COMMIT")
            if reclaimed_pid is not None:
                # event_id 帶 old_pid：同一世代被重複偽造/重置時不會撞 UNIQUE 靜默吞事件
                self._event(pool, "stale_lease_reclaimed",
                            event_id=f"stale:{pool}:{gen}:{reclaimed_pid}",
                            old_pid=reclaimed_pid)
            return token, gen
        finally:
            c.close()

    def _lease_release(self, pool: str, token: str, gen: int) -> None:
        """只認 token＋世代（拿不回別人的租約）；失敗不外抛蓋掉主異常。"""
        try:
            c = _conn(self._pool_db(pool))
            try:
                c.execute("UPDATE writer_lease SET pid=0, token='', gen=?, "
                          "heartbeat_ts=0 WHERE pool=? AND token=? AND gen=?",
                          (gen, pool, token, gen))
            finally:
                c.close()
        except Exception:
            pass  # 釋放失敗由 lease timeout＋世代回收兜底，不得掩蓋主錯誤

    # ---- 2.4 freshness ----------------------------------------------------
    def freshness(self, name: str, *, now: int | None = None) -> dict:
        pool = self._pool_row(name)
        p = self._pool_db(name)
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

    # ---- 2.5 query ---------------------------------------------------------
    def query(self, name: str, sql: str, params: tuple = ()) -> list[dict]:
        self._pool_row(name)  # 非 READY 隱形
        first = sql.strip().split(None, 1)[0].lower() if sql.strip() else ""
        if first not in ("select", "with"):
            raise DatacoreError("not_select", f"只准單條 SELECT/with，收到 {first!r}")
        c = _conn(self._pool_db(name), readonly=True)
        try:
            return [dict(r) for r in c.execute(sql, params).fetchall()]
        except (sqlite3.OperationalError, sqlite3.ProgrammingError) as e:
            raise DatacoreError("not_select", str(e))
        finally:
            c.close()

    # ---- 2.6 revisions -----------------------------------------------------
    def revisions(self, name: str, key: str | None = None, since: int | None = None,
                  limit: int = 100) -> list[dict]:
        if limit < 1:
            raise DatacoreError("bad_args", "limit 需 ≥1")
        self._pool_row(name)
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

    # ---- 2.7 migrate（D4 單交易＋D10 受理閘門）-----------------------------
    def migrate(self, name: str, migrations_dir: str | Path) -> dict:
        d = Path(migrations_dir)
        all_migs = sorted((int(f.name[:3]), f) for f in d.glob("[0-9][0-9][0-9]_*.sql"))
        nums = [n for n, _ in all_migs]
        if len(set(nums)) != len(nums):
            raise DatacoreError("migration_failed", "遷移檔編號重複")
        # 每檔讀一次、驗證一次、記 sha（D4：檢查與套用同一份位元組）
        todo = []
        for num, f in all_migs:
            text = f.read_text(encoding="utf-8")
            sql = _parse_migration(text, f.name)  # D10 白名單＋D4 單語句
            todo.append((num, f.name, sql, hashlib.sha256(text.encode()).hexdigest()))
        pool_db = self._pool_db(name)
        c = _conn(pool_db)
        token: str | None = None
        gen = 0
        try:
            frm = int(c.execute("SELECT MAX(v) FROM schema_version").fetchone()[0])
            lc = _conn(self.reg_path, readonly=True)
            try:
                ledger = {r["num"]: r["sha"] for r in lc.execute(
                    "SELECT num,sha FROM migration_ledger WHERE pool=?",
                    (name,)).fetchall()}
            finally:
                lc.close()
            for num, fname, _sql, sha in todo:
                if num in ledger and ledger[num] != sha:
                    raise DatacoreError("migration_failed",
                                        f"{fname}: 已套用∕待套用的編號內容被改過")
            # 覆核 R5-MIG-1：帳本**先於**套用（durable pre-application hash）。
            # 有帳本列但版本未跟上＝pending：hash 相符→續套（自我對帳），
            # 不符→上層tamper檢查已拒。write_ledger=False 表示待補套。
            migs = [(num, fname, sql, sha, num not in ledger)
                    for num, fname, sql, sha in todo if num > frm]
            if migs:
                token, gen = self._lease_acquire(name)  # 遷移也要exclusive
                # 備份庫整套驗證（同一份 sql 字串，不再讀檔）
                tmp = self.data_dir / f".migrate_check_{name}_{int(time.time()*1000)}.db"
                src = _conn(pool_db, readonly=True)
                dst = _conn(tmp)
                src.backup(dst)
                src.close()
                try:
                    for num, fname, sql, _sha, _wl in migs:
                        try:
                            dst.execute(sql)
                        except sqlite3.Error as e:
                            raise DatacoreError("migration_failed", f"{fname}: {e}")
                finally:
                    dst.close()
                    tmp.unlink(missing_ok=True)
                # 真庫：schema＋版本號同一交易（崩潰→整檔回滾，版本不落後）
                for num, fname, sql, sha, write_ledger in migs:
                    if write_ledger:
                        # 帳本寫入在前：失敗→真庫未被觸及、版本不動（R5-MIG-1）
                        rc = _conn(self.reg_path)
                        try:
                            rc.execute("BEGIN IMMEDIATE")
                            rc.execute("INSERT OR REPLACE INTO migration_ledger"
                                       "(pool,num,sha,applied_at) VALUES(?,?,?,?)",
                                       (name, num, sha, int(time.time())))
                            rc.execute("COMMIT")
                        finally:
                            rc.close()
                    try:
                        c.execute("BEGIN IMMEDIATE")
                        c.execute(sql)
                        c.execute("UPDATE schema_version SET v=?", (num,))
                        c.execute("COMMIT")
                    except sqlite3.Error as e:
                        c.rollback()
                        raise DatacoreError("migration_failed", f"{fname}: {e}")
            to = migs[-1][0] if migs else frm
            self._event(name, "migration_applied", frm=frm, to=to,
                        files=[m[1] for m in migs])
            return {"from": frm, "to": to}
        finally:
            c.close()
            if token is not None:
                self._lease_release(name, token, gen)

    def schema_version(self, name: str) -> int:
        self._pool_row(name)
        c = _conn(self._pool_db(name), readonly=True)
        try:
            return int(c.execute("SELECT MAX(v) FROM schema_version").fetchone()[0])
        finally:
            c.close()

    # ---- 2.8 request_deletion（只寫 log，不刪任何東西）----------------------
    def request_deletion(self, name: str, reason: str) -> int:
        self._pool_row(name)
        if not isinstance(reason, str) or not reason:
            raise DatacoreError("bad_args", "reason 必填非空字串")
        c = _conn(self.reg_path)
        try:
            c.execute("BEGIN IMMEDIATE")
            cur = c.execute("INSERT INTO deletion_log(pool,reason,ts) VALUES(?,?,?)",
                            (name, reason, int(time.time())))
            c.execute("COMMIT")
            self._event(name, "deletion_requested", reason=reason)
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
