#!/usr/bin/env python3
"""
IPO Command Center — multi-account Indian IPO tracker.
Single-file backend: FastAPI + SQLite.
Run:  python3 server.py   (then open http://localhost:8000)
"""

import base64
import hashlib
import html as html_mod   # fix #33: entity-safe scraping
import json
import os
import re
import secrets
import sqlite3
import threading
import time
import atexit
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

IST = timezone(timedelta(hours=5, minutes=30))


def ist_now():
    return datetime.now(IST)

import requests
from fastapi import FastAPI, HTTPException, Body, Response, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import HTMLResponse, JSONResponse, FileResponse
from fastapi.staticfiles import StaticFiles

BASE = Path(__file__).parent
DATA = BASE / "data"
DATA.mkdir(exist_ok=True)
DB = Path(os.environ.get("IPO_DB", str(DATA / "ipo.db")))

LOCK = threading.Lock()
_BOOT_TS = time.time()          # fix #38 — lets /healthz report real uptime
BUILD = 46                      # fix #38 — bumped on every deploy: the fallback
                                # marker when no git info is reachable at runtime


def _git_head() -> str:
    """fix #38 — best-effort running commit, for /healthz. Render does NOT
    always inject RENDER_GIT_COMMIT_SHA (it was empty on the live instance), so
    fall back to reading the clone's own git metadata. Returns "" when nothing
    is available; /healthz must never break the uptime monitor."""
    try:
        sha = (os.environ.get("RENDER_GIT_COMMIT_SHA") or "").strip()
        if sha:
            return sha[:10]
        git = Path(__file__).resolve().parent / ".git"
        if git.is_file():                       # worktree: "gitdir: <path>"
            git = Path(git.read_text().split(":", 1)[1].strip())
        head = (git / "HEAD").read_text().strip()
        if head.startswith("ref: "):
            return (git / head[5:].strip()).read_text().strip()[:10]
        return head[:10]
    except Exception:
        return ""


_GIT_HEAD = _git_head()
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
      "Accept-Language": "en-US,en;q=0.9"}

# ----------------------------------------------------------------------------
# DB
# ----------------------------------------------------------------------------

def get_db():
    con = sqlite3.connect(DB, check_same_thread=False)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA foreign_keys=ON")
    return con


def init_db():
    with LOCK, get_db() as con:
        con.executescript("""
        CREATE TABLE IF NOT EXISTS accounts(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            holder TEXT NOT NULL,
            pan TEXT DEFAULT '',
            cdsl TEXT DEFAULT '',
            broker TEXT DEFAULT '',
            bank TEXT DEFAULT '',
            upi TEXT DEFAULT '',
            notes TEXT DEFAULT '',
            active INTEGER DEFAULT 1,
            created_at TEXT DEFAULT (datetime('now','localtime'))
        );
        CREATE TABLE IF NOT EXISTS ipos(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            registrar TEXT DEFAULT 'Other',
            registrar_ref TEXT DEFAULT '',
            open_date TEXT DEFAULT '',
            close_date TEXT DEFAULT '',
            price_min REAL DEFAULT 0,
            price_max REAL DEFAULT 0,
            lot_size INTEGER DEFAULT 0,
            allotment_date TEXT DEFAULT '',
            listing_date TEXT DEFAULT '',
            board TEXT DEFAULT 'Mainboard',
            symbol TEXT DEFAULT '',
            cmp REAL DEFAULT 0,
            gmp REAL DEFAULT 0,
            source TEXT DEFAULT 'manual',
            notes TEXT DEFAULT '',
            created_at TEXT DEFAULT (datetime('now','localtime'))
        );
        CREATE TABLE IF NOT EXISTS applications(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ipo_id INTEGER NOT NULL REFERENCES ipos(id) ON DELETE CASCADE,
            account_id INTEGER NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
            applied INTEGER DEFAULT 1,
            app_no TEXT DEFAULT '',
            lots INTEGER DEFAULT 1,
            category TEXT DEFAULT 'Retail',
            amount REAL DEFAULT 0,
            upi TEXT DEFAULT '',
            mandate_status TEXT DEFAULT 'pending',     -- pending approved rejected expired
            allotment TEXT DEFAULT 'pending',          -- pending allotted not_allotted
            allotted_qty INTEGER DEFAULT 0,
            refund TEXT DEFAULT 'na',                  -- na pending received
            sell_qty INTEGER DEFAULT 0,
            sell_price REAL DEFAULT 0,
            sold_on TEXT DEFAULT '',
            checked_note TEXT DEFAULT '',
            updated_at TEXT DEFAULT (datetime('now','localtime')),
            UNIQUE(ipo_id, account_id)
        );
        CREATE INDEX IF NOT EXISTS idx_app_ipo ON applications(ipo_id);
        CREATE TABLE IF NOT EXISTS push_subs(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            endpoint TEXT UNIQUE,
            sub_json TEXT DEFAULT '',
            created_at TEXT DEFAULT (datetime('now','localtime'))
        );
        CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT DEFAULT '');
        -- profit-share partner (fix #13): partner supplies HIS UPI IDs for
        -- applications (ASBA blocks/unblocks in HIS banks — money never passes
        -- through the user's hands); a per-IPO profit share % applies to the
        -- applications filed with those UPI IDs; settlements are ONE direction
        -- only (user -> partner) after the listing-day sale.
        CREATE TABLE IF NOT EXISTS friends(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            note TEXT DEFAULT '',
            active INTEGER DEFAULT 1,
            created_at TEXT DEFAULT (datetime('now','localtime'))
        );
        CREATE TABLE IF NOT EXISTS friend_vpas(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            friend_id INTEGER NOT NULL REFERENCES friends(id) ON DELETE CASCADE,
            vpa TEXT NOT NULL UNIQUE
        );
        -- fix #17: shorthand labels the user types on applications ("n sbi")
        -- that ALSO mean partner money. from_date gates the partnership start —
        -- the same shorthand on pre-partnership IPOs must NOT count.
        CREATE TABLE IF NOT EXISTS friend_aliases(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            friend_id INTEGER NOT NULL REFERENCES friends(id) ON DELETE CASCADE,
            label TEXT NOT NULL,
            from_date TEXT DEFAULT '',
            created_at TEXT DEFAULT (datetime('now','localtime')),
            UNIQUE(label)
        );
        -- fix #18: khata — manual money entries NOT tied to an IPO (advances,
        -- adjustments). Always us -> him; they reduce the running khata balance.
        CREATE TABLE IF NOT EXISTS friend_cash(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            friend_id INTEGER NOT NULL REFERENCES friends(id) ON DELETE CASCADE,
            amount REAL NOT NULL,
            note TEXT DEFAULT '',
            paid_on TEXT DEFAULT '',
            created_at TEXT DEFAULT (datetime('now','localtime'))
        );
        CREATE TABLE IF NOT EXISTS friend_ipo_pct(
            friend_id INTEGER NOT NULL REFERENCES friends(id) ON DELETE CASCADE,
            ipo_id INTEGER NOT NULL REFERENCES ipos(id) ON DELETE CASCADE,
            pct REAL NOT NULL,
            updated_at TEXT DEFAULT (datetime('now','localtime')),
            UNIQUE(friend_id, ipo_id)
        );
        CREATE TABLE IF NOT EXISTS friend_settlements(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            friend_id INTEGER NOT NULL REFERENCES friends(id) ON DELETE CASCADE,
            ipo_id INTEGER NOT NULL REFERENCES ipos(id) ON DELETE CASCADE,
            amount REAL NOT NULL,
            paid_on TEXT DEFAULT '',
            note TEXT DEFAULT '',
            created_at TEXT DEFAULT (datetime('now','localtime'))
        );
        -- fix #26: UPI ownership map — one tap per UPI shows who won which
        -- allotment; a never-seen UPI makes the app ask whom it belongs to.
        CREATE TABLE IF NOT EXISTS upi_owners(
            key TEXT PRIMARY KEY,          -- trimmed, whitespace-collapsed, case-folded UPI/label
            upi TEXT NOT NULL,             -- preferred display spelling
            owner TEXT DEFAULT '',         -- free-text owner name
            friend_id INTEGER,             -- set when the UPI belongs to a partner
            created_at TEXT DEFAULT (datetime('now','localtime'))
        );
        CREATE TABLE IF NOT EXISTS gmp_hist(
            ipo_id INTEGER NOT NULL,
            day TEXT NOT NULL,
            gmp REAL DEFAULT 0,
            PRIMARY KEY (ipo_id, day)
        );
        """)
init_db()


def migrate():
    with LOCK, get_db() as con:
        for ddl in ("ALTER TABLE accounts ADD COLUMN auth_mode TEXT DEFAULT ''",
                    "ALTER TABLE ipos ADD COLUMN cmp_at TEXT DEFAULT ''",
                    "ALTER TABLE ipos ADD COLUMN sub_json TEXT DEFAULT ''",
                    "ALTER TABLE ipos ADD COLUMN sub_at TEXT DEFAULT ''",
                    "ALTER TABLE ipos ADD COLUMN mkt_json TEXT DEFAULT ''",
                    "ALTER TABLE ipos ADD COLUMN mkt_at TEXT DEFAULT ''",
                    "ALTER TABLE ipos ADD COLUMN gmp_feed REAL DEFAULT 0",
                    "ALTER TABLE accounts ADD COLUMN sort INTEGER DEFAULT 0"):
            try:
                con.execute(ddl)
            except sqlite3.OperationalError:
                pass
        con.execute("UPDATE accounts SET sort=id*10 WHERE sort=0")   # one-time backfill
        con.commit()


migrate()

import arthan  # noqa: E402 — market-intelligence engine (self-verifying IPO data)


# ----------------------------------------------------------------------------
# backup / restore
# Render free tier has an EPHEMERAL filesystem: the SQLite file vanishes on
# redeploys/restarts. So: (1) every change triggers a debounced backup saved
# locally AND pushed to the user's private GitHub repo (when GITHUB_TOKEN and
# GITHUB_REPO env vars are set); (2) on boot with an empty DB we auto-restore
# from GitHub, then local file, then the seed backup that ships in the repo.
# ----------------------------------------------------------------------------

BACKUP_TABLES = ("accounts", "ipos", "applications", "push_subs", "kv",
                 "friends", "friend_vpas", "friend_ipo_pct", "friend_settlements",
                 "friend_aliases", "friend_cash", "upi_owners")
# mirror paths follow the DB location (identical in production — DB lives in
# DATA — but a test box pointing IPO_DB elsewhere no longer inherits the
# production mirror file as its "local backup" restore source)
LOCAL_BACKUP = DB.parent / "live-backup.json"
SEED_BACKUP = DB.parent / "seed-backup.json"
_GH_TOKEN = os.environ.get("GITHUB_TOKEN", "").strip()
_GH_REPO = os.environ.get("GITHUB_REPO", "").strip()  # "username/repo"
_GH_PATH = "data/live-backup.json"
_GH_BRANCH = "data-backup"  # backups live on this branch so Render's builds (main) never see them —
                            # every backup commit on main used to burn paid pipeline minutes AND
                            # restart the live app mid-session (the cause of the table-rollback bug)
_branch_state = {"checked": False, "ok": False}
_bak_timer = None
_bak_pending = False
_bak_last_ok = ""  # IST timestamp of the last write that became durable somewhere
                   # (GitHub push, or at least the on-disk local copy). Surfaced
                   # in /api/state so the phone can show a visible "saved" pulse —
                   # if a tap doesn't move this clock, the user can SEE it.


def _mark_backup_ok():
    global _bak_last_ok
    _bak_last_ok = ist_now().isoformat(timespec="seconds")


def export_backup() -> dict:
    with LOCK, get_db() as con:
        tables = {t: [dict(r) for r in con.execute(f"SELECT * FROM {t} ORDER BY rowid")]
                  for t in BACKUP_TABLES}
    return {"version": 1, "app": "ipo-command-center",
            "exported_at": ist_now().isoformat(timespec="seconds"),
            "tables": tables}


def restore_backup(payload: dict) -> dict:
    tables = (payload or {}).get("tables") or {}
    if not any(t in tables for t in BACKUP_TABLES):
        raise ValueError("not an IPO Command Center backup file")
    counts = {}
    with LOCK, get_db() as con:
        for t in BACKUP_TABLES:
            rows = tables.get(t) or []
            con.execute(f"DELETE FROM {t}")
            if rows:
                # column list = UNION of keys across all rows, in first-seen
                # order. (Old code trusted only row #1's keys: a backup whose
                # first row was emitted before later schema growth silently
                # DROPPED newer columns for every row — sell history could
                # have landed in the wrong field if column order drifted.)
                cols = []
                for r in rows:
                    for k in r.keys():
                        if k not in cols:
                            cols.append(k)
                q = f"INSERT INTO {t} ({','.join(cols)}) VALUES ({','.join('?' for _ in cols)})"
                con.executemany(q, [[r.get(c) for c in cols] for r in rows])
            counts[t] = len(rows)
    return counts


def _gh_headers():
    return {"Authorization": f"Bearer {_GH_TOKEN}",
            "Accept": "application/vnd.github+json",
            "User-Agent": "ipo-command-center"}


def _gh_branch_ready():
    """Ensure the backup branch exists. Success is cached for the process; a
    FAILURE is never cached — the next push re-checks, so one transient GitHub
    blip at boot can't pin a whole process to pushing backups onto main (each
    such push = a pointless Render build + session wipe). When the check fails
    we still fall back to main for THAT push — the data matters more than the
    deploy noise — but we heal as soon as the API answers again."""
    if _branch_state["checked"] and _branch_state["ok"]:
        return True
    _branch_state["checked"] = True
    try:
        base = f"https://api.github.com/repos/{_GH_REPO}/git"
        r = requests.get(f"{base}/ref/heads/{_GH_BRANCH}", headers=_gh_headers(), timeout=15)
        if r.status_code == 200:
            _branch_state["ok"] = True
            return True
        m = requests.get(f"{base}/ref/heads/main", headers=_gh_headers(), timeout=15)
        m.raise_for_status()
        main_sha = m.json()["object"]["sha"]
        c = requests.post(f"{base}/refs", headers=_gh_headers(), timeout=15,
                          json={"ref": f"refs/heads/{_GH_BRANCH}", "sha": main_sha})
        _branch_state["ok"] = c.status_code in (201, 422)  # 422 = race: already exists
        if not _branch_state["ok"]:
            print(f"[backup] branch create returned {c.status_code} (using main)", flush=True)
    except Exception as e:
        print("[backup] backup-branch check failed (using main):", e, flush=True)
        _branch_state["ok"] = False
    return _branch_state["ok"]


def _github_push(content: str):
    br = _GH_BRANCH if _gh_branch_ready() else "main"
    api = f"https://api.github.com/repos/{_GH_REPO}/contents/{_GH_PATH}"
    sha = None
    r = requests.get(api, headers=_gh_headers(), params={"ref": br}, timeout=15)
    if r.status_code == 200:
        sha = r.json().get("sha")
    body = {"message": "auto-backup (data branch, no deploy)", "branch": br,
            "content": base64.b64encode(content.encode()).decode()}
    if sha:
        body["sha"] = sha
    requests.put(api, headers=_gh_headers(), json=body, timeout=20).raise_for_status()


def _github_fetch():
    if not (_GH_TOKEN and _GH_REPO):
        return None
    api = f"https://api.github.com/repos/{_GH_REPO}/contents/{_GH_PATH}"
    # newest writes live on the data-backup branch; backups written by older
    # app versions only ever existed on main — read branch first, fall back so
    # nothing gets stranded
    best = None
    for params in ({"ref": _GH_BRANCH}, {}):
        # the branch is where new writes go, but a freshly-created branch can
        # momentarily hold an OLDER copy than main — always compare exported_at
        # and restore the newest valid payload
        try:
            r = requests.get(api, headers=_gh_headers(), params=params, timeout=15)
            if r.status_code != 200:
                continue
            d = json.loads(base64.b64decode(r.json()["content"]).decode())
            if not (isinstance(d, dict) and d.get("tables")):
                print(f"[backup] payload on ref {params.get('ref', 'main')} is not a backup — trying next", flush=True)
                continue
            if best is None or str(d.get("exported_at", "")) > str(best.get("exported_at", "")):
                best = d
        except Exception as e:
            print("[backup] GitHub fetch failed:", e, flush=True)
    return best


def _do_backup():
    global _bak_pending
    try:
        payload = json.dumps(export_backup(), ensure_ascii=False)
        try:
            LOCAL_BACKUP.write_text(payload, encoding="utf-8")
            _mark_backup_ok()
        except Exception:
            pass
        if _GH_TOKEN and _GH_REPO:
            try:
                _github_push(payload)
                _bak_pending = False
                _mark_backup_ok()
                print("[backup] pushed to GitHub", flush=True)
            except Exception as e:
                print("[backup] GitHub push failed (local copy kept):", e, flush=True)
    except Exception as e:
        print("[backup] failed:", e, flush=True)


def schedule_backup():
    global _bak_timer, _bak_pending
    _bak_pending = True
    if _bak_timer and _bak_timer.is_alive():
        return
    _bak_timer = threading.Timer(25.0, _do_backup)
    _bak_timer.daemon = True
    _bak_timer.start()


def _flush_backup_on_exit():
    """Container hosts (Render etc.) send SIGTERM before killing an instance.
    Uvicorn shuts down cleanly on SIGTERM, so this atexit hook runs — flush
    any not-yet-pushed changes so the restart can't silently roll them back
    (this is the last gap a plain 25 s debounce leaves open)."""
    global _bak_pending
    try:
        if _bak_pending and _GH_TOKEN and _GH_REPO:
            _github_push(json.dumps(export_backup(), ensure_ascii=False))
            _bak_pending = False
            _mark_backup_ok()
    except Exception:
        pass


atexit.register(_flush_backup_on_exit)


def backup_now():
    """Immediate (synchronous) backup — for sensitive one-time config changes
    (passcode, fingerprint credential) where even the normal ~25 s debounce
    window is too long: a free-host restart inside that window would silently
    roll the change back once the older backup is restored."""
    try:
        payload = json.dumps(export_backup(), ensure_ascii=False)
        try:
            LOCAL_BACKUP.write_text(payload, encoding="utf-8")
            _mark_backup_ok()
        except Exception:
            pass
        if _GH_TOKEN and _GH_REPO:
            try:
                _github_push(payload)
                _mark_backup_ok()
            except Exception as e:
                print("[backup] instant GitHub push failed (local copy kept):", e, flush=True)
    except Exception as e:
        print("[backup] instant backup failed:", e, flush=True)


def boot_restore():
    with LOCK, get_db() as con:
        n = con.execute("SELECT COUNT(*) AS c FROM accounts").fetchone()["c"]
    if n:
        return
    candidates = [("GitHub", _github_fetch())]
    for path, label in ((LOCAL_BACKUP, "local backup"), (SEED_BACKUP, "seed backup")):
        try:
            if path.exists():
                candidates.append((label, json.loads(path.read_text(encoding="utf-8"))))
        except Exception:
            pass
    # restore the NEWEST payload available, never just the first working one —
    # an older restore that later gets auto-pushed would silently roll newer
    # data back (this is how a passcode change once got wiped).

    def _exported_at(item):
        try:
            return (item[1] or {}).get("exported_at") or ""
        except Exception:
            return ""
    candidates = sorted((c for c in candidates if c[1]), key=_exported_at, reverse=True)
    for label, payload in candidates:
        try:
            counts = restore_backup(payload)
            # seed the visible save pulse with the restored backup's own clock —
            # otherwise the header shows "💾 —" until this boot's first write
            global _bak_last_ok
            _bak_last_ok = (payload.get("exported_at") or "")
            print(f"[backup] restored from {label} (export {(payload.get('exported_at') or '?')[:19]}): {counts}",
                  flush=True)
            return
        except Exception as e:
            print(f"[backup] restore from {label} failed: {e}", flush=True)
    print("[backup] empty DB and no backup found — starting fresh", flush=True)


boot_restore()


# ----------------------------------------------------------------------------
# Web Push (VAPID) — real notifications on the phone even when the app is closed
# ----------------------------------------------------------------------------

# VAPID keys: (1) env vars VAPID_PUB / VAPID_PRIV win; (2) else a pair is
# generated once and persisted in kv (survives restarts); (3) in-repo default
# only as a last-resort fallback so config-less boots still run.

def _vapid_keys():
    pub, priv = os.environ.get("VAPID_PUB", ""), os.environ.get("VAPID_PRIV", "")
    if pub and priv:
        return pub.strip(), priv.strip()
    if _BAKED_VAPID_PUB and _BAKED_VAPID_PRIV:
        return _BAKED_VAPID_PUB, _BAKED_VAPID_PRIV    # existing installs: stable keys
    try:
        cached = kv_get("vapid_keys")
        if cached:
            j = json.loads(cached)
            if j.get("pub") and j.get("priv"):
                return j["pub"], j["priv"]            # fresh installs: generated once, persisted
    except Exception:
        pass
    try:
        from py_vapid import Vapid
        import base64
        v = Vapid()
        v.generate_keys()
        raw = v.public_key.public_numbers()
        x = raw.x.to_bytes(32, "big"); y = raw.y.to_bytes(32, "big")
        pub = base64.urlsafe_b64encode(b"\x04" + x + y).rstrip(b"=").decode()
        priv_val = v.private_key.private_numbers().private_value
        priv = base64.urlsafe_b64encode(priv_val.to_bytes(32, "big")).rstrip(b"=").decode()
        kv_set("vapid_keys", json.dumps({"pub": pub, "priv": priv}))
        print("[push] generated fresh VAPID keypair for this install", flush=True)
        return pub, priv
    except Exception as e:
        print("[push] VAPID generation failed:", e, flush=True)
        return "", ""

_BAKED_VAPID_PUB = ""
_BAKED_VAPID_PRIV = ""
VAPID_PUB, VAPID_PRIV = "", ""          # resolved lazily below
VAPID_SUB = "mailto:ipo-command-center@localhost"


def vapid_keys():
    global VAPID_PUB, VAPID_PRIV
    if not VAPID_PUB:
        VAPID_PUB, VAPID_PRIV = _vapid_keys()
    return VAPID_PUB, VAPID_PRIV


# ---- notification manners (fix #12): five pushers used to fire independently,
# 24x7, with no clock, no pacing and no "is this NEW?" check. One traffic cop now
# stands between every pusher and the phone:
#   🌙 quiet hours 22:00-07:00 IST  — automatic pushes are HELD and flushed as a
#      single combined digest when quiet hours end (true silence overnight)
#   ⏱ pacing                       — max 1 automatic push per 45 min, 8/day
#      ("urgent" = fresh allotment verdicts skip the gap, still capped)
#   🧾 data_check findings never push — in-app drawer only
# kind="test" (the manual settings-page button) bypasses every rule.
QUIET_START = 22 * 60          # 10:00 PM IST
QUIET_END = 7 * 60             # 7:00 AM IST
PUSH_MIN_GAP = 45 * 60         # seconds between automatic pushes
PUSH_DAILY_CAP = 8             # automatic pushes per day, hard stop
# fix #28: "Allotment check due" nag is drawer-ONLY from now on — results
# actually land ~21:30–22:30+ IST when he's asleep, and every evening alert
# batch dragged that title back into a fresh push. The real news channel
# (📢 allotment out!, notify_alotment_result) is untouched; re-enable by
# removing "allotment" here.
# fix #36: the 15-minute alert-diff channel no longer pushes ANY of these —
# his spec is a fixed daily rhythm, so every reminder now comes from a timed
# window in smart_alerts() (or from a live verdict / the 07:00 brief). These
# stay in the 🔔 drawer with their live counts, they just never buzz the phone.
#   data_check  hygiene findings          allotment  "check due" nag
#   mandate     rides the closing-day push   listing  rides the 09:55 SELL push
#   tpin        has its own 08:00 push
PUSH_NO_PUSH_KINDS = ("data_check", "allotment", "mandate", "listing", "tpin")


def _quiet_now() -> bool:
    n = ist_now()
    hm = n.hour * 60 + n.minute
    return hm >= QUIET_START or hm < QUIET_END


def _gate_no_count(kind: str, title: str) -> bool:
    """fix #39 — the cap + 45-min gap are for CHATTER only. A verdict/warning
    (urgent, always: a win, no-allotment, a hold, a T2T sell-or-lose warning)
    may never be silenced by a counter that an earlier chatty push inflated.
    It is logged separately (push_hist) so the count can still be rebuilt from
    what actually went out."""
    if push_prefs().get("quiet", True) and _quiet_now():
        held = json.loads(kv_get("push_held", "[]") or "[]")
        held.append({"t": title, "k": kind})
        kv_set("push_held", json.dumps(held[-20:]))
        print(f"[push] held overnight: {title[:50]}", flush=True)
        return False
    _record_push(kind)
    return True


def _record_push(kind: str):
    """Single source of truth for 'what went out today' (fix #39). Every push
    that actually leaves is stamped in push_hist, and push_pace is REBUILT from
    it — so the counter can never drift or be inflated by a held push."""
    t = time.time()
    today = ist_now().date().isoformat()
    hist = json.loads(kv_get("push_hist", "[]") or "[]")
    hist = [h for h in hist if t - h.get("ts", 0) < 86400]
    hist.append({"ts": t, "kind": kind, "day": today})
    kv_set("push_hist", json.dumps(hist[-60:]))
    n_today = len([h for h in hist if h.get("day") == today])
    kv_set("push_pace", json.dumps({"day": today, "n": n_today, "last": t}))


def _push_gate(kind: str, title: str) -> bool:
    """True = the push may go out now. Automatic pushes during quiet hours are
    remembered (push_held) and flushed as one digest at the end of quiet hours.

    fix #39 — WHY HIS ALLOTMENT PUSHES WERE MISSING: the 07:00 brief was
    re-evaluated every 15-minute scheduler tick and had no once-a-day guard, so
    it fired again and again all morning (the mandate to-do never clears) and
    burned all 12 urgent slots by ~08:30. Real verdicts later that morning then
    hit "urgent capped for today" and were dropped silently. Two fixes:
      (a) only 'auto' chatter is paced/capped — 'urgent' news is never counted
          away (it can still be held overnight, and the brief tells him then);
      (b) morning_brief() has a once-per-day guard (brief_day).
    """
    if kind == "urgent":
        return _gate_no_count(kind, title)
    if push_prefs().get("quiet", True) and _quiet_now():
        held = json.loads(kv_get("push_held", "[]") or "[]")
        held.append({"t": title, "k": kind})
        kv_set("push_held", json.dumps(held[-20:]))
        print(f"[push] held overnight: {title[:50]}", flush=True)
        return False
    st = json.loads(kv_get("push_pace", "{}") or "{}")
    today = ist_now().date().isoformat()
    if st.get("day") != today:
        st = {"day": today, "n": 0, "last": 0.0}
    n_today, last_at = int(st.get("n", 0)), float(st.get("last", 0))
    if n_today >= PUSH_DAILY_CAP or time.time() - last_at < PUSH_MIN_GAP:
        print(f"[push] paced/capped ({n_today} today): {title[:50]}", flush=True)
        return False
    _record_push(kind)
    return True


# fix #41 — THE reason a push could vanish with no error anywhere:
# pywebpush's `webpush()` defaults to **ttl=0**, which the Push spec defines as
# "deliver immediately or DISCARD". If the phone is asleep, off-screen, in
# battery saver or briefly offline, the message is dropped by the push service
# itself — no exception here, nothing in our logs. His words: "i didn't
# recognised, i'm off screen". Now every push carries an explicit TTL:
#   urgent news (a verdict, the manual test)  12 h   — must survive the night
#   chatter (GMP swing, new-IPO batch)         1 h   — stale chatter is noise
# Urgency is set to "high" only for the manual test (it should buzz now); real
# news keeps "normal" so it stays subject to Android's own quiet behaviour.
PUSH_TTL_URGENT = 12 * 3600
PUSH_TTL_AUTO = 1 * 3600


def send_push(title: str, body: str = "", url: str = "/", kind: str = "auto",
              _pre_gated: bool = False):
    """Fire a push notification to every subscribed device. Never raises.
    kind: 'test' (manual tap — no rules) / 'urgent' (fresh verdict — never
    counted away, held overnight) / 'auto' (all rules).
    Returns True only if at least ONE device actually accepted the message —
    callers rely on that to decide whether the news has really been delivered."""
    if not _pre_gated and kind != "test" and not _push_gate(kind, title):
        return False
    try:
        from pywebpush import webpush
    except ImportError:
        print("[push] pywebpush not installed — skipping", flush=True)
        return False
    subs = rows("SELECT * FROM push_subs")
    if not subs:
        print("[push] no subscribed devices", flush=True)
        return False
    # stable per-title tag: a re-sent alert REPLACES itself in the shade
    # instead of stacking (distinct alerts still stack separately)
    tag = "ipo-" + re.sub(r"[^a-z0-9]+", "-", (title or "").lower()).strip()[:40]
    ttl = PUSH_TTL_URGENT if kind in ("urgent", "test") else PUSH_TTL_AUTO
    headers = {"Urgency": "high"} if kind == "test" else None
    dead, stale, ok_n, last_err = [], [], 0, ""
    for s2 in subs:
        try:
            webpush(subscription_info=json.loads(s2["sub_json"]),
                    data=json.dumps({"title": title, "body": body, "url": url, "tag": tag}),
                    vapid_private_key=vapid_keys()[1],
                    vapid_claims={"sub": VAPID_SUB}, ttl=ttl, headers=headers, timeout=12)
            ok_n += 1
        except Exception as e:
            last_err = str(e)[:120]
            code = getattr(getattr(e, "response", None), "status_code", None)
            print(f"[push] failed ({code or '?'}) {last_err[:70]}", flush=True)
            if code in (404, 410) or "410" in str(e) or "404" in str(e):
                dead.append(s2["id"])          # subscription is gone for good
            elif code in (401, 403):
                stale.append(s2["id"])         # VAPID mismatch — re-subscribe needed
    for i in dead:
        run("DELETE FROM push_subs WHERE id=?", (i,))
    if stale:
        kv_set("push_stale_subs", json.dumps({"ids": stale,
                                              "at": ist_now().strftime("%Y-%m-%d %H:%M")}))
        print(f"[push] {len(stale)} device(s) rejected our VAPID key — re-subscribe needed", flush=True)
    if not ok_n:
        kv_set("push_last_fail", json.dumps({"title": title[:60], "err": last_err,
                                             "at": ist_now().strftime("%Y-%m-%d %H:%M")}))
    print(f"[push] sent to {ok_n}/{len(subs)} devices: {title[:40]}", flush=True)
    return ok_n > 0


# ---------------------------------------------------------------------------
# fix #46 — TELEGRAM AS A SECOND CHANNEL.
# Web Push is best-effort by design: the phone must be awake, the push service
# must accept the message (see fix #41's ttl=0 discovery), and Android's Doze
# can still delay it. Telegram has none of those failure modes: it is a plain
# HTTPS call, it lands in a chat that his phone already notifies, and it is
# retained on Telegram's servers so he sees it whenever he opens the app —
# even days later. Verdicts now go to BOTH channels; Telegram also becomes a
# valid destination on its own (no phone subscription required at all).
TELEGRAM_API = "https://api.telegram.org"


def telegram_conf() -> dict:
    """Stored in kv (never in git): {"token": "...", "chat_id": "..."}."""
    try:
        return json.loads(kv_get("telegram", "{}") or "{}")
    except Exception:
        return {}


def telegram_ready() -> bool:
    c = telegram_conf()
    return bool(c.get("token") and c.get("chat_id"))


def _tg_escape(t: str) -> str:
    """Plain text is safest — no parse_mode, so no escaping traps with the
    emoji and · characters these titles are full of."""
    return (t or "")[:3800]


def send_telegram(text: str) -> bool:
    """Send one message. Never raises. Returns True only on a 2xx from Telegram."""
    c = telegram_conf()
    if not (c.get("token") and c.get("chat_id")):
        return False
    try:
        r = requests.post(f"{TELEGRAM_API}/bot{c['token']}/sendMessage",
                          json={"chat_id": c["chat_id"], "text": _tg_escape(text),
                                "disable_web_page_preview": True}, timeout=12)
        if 200 <= r.status_code < 300 and r.json().get("ok"):
            kv_set("telegram_last_ok", ist_now().strftime("%Y-%m-%d %H:%M"))
            return True
        try:
            desc = r.json().get("description", "")[:120]
        except Exception:
            desc = r.text[:120]
        kv_set("telegram_last_fail", json.dumps({"at": ist_now().strftime("%Y-%m-%d %H:%M"),
                                                 "http": r.status_code, "err": desc}))
        print(f"[tg] send failed ({r.status_code}): {desc}", flush=True)
    except Exception as e:
        kv_set("telegram_last_fail", json.dumps({"at": ist_now().strftime("%Y-%m-%d %H:%M"),
                                                 "http": 0, "err": str(e)[:120]}))
        print(f"[tg] send error: {str(e)[:80]}", flush=True)
    return False


def deliver(title: str, body: str = "", url: str = "/", kind: str = "auto") -> bool:
    """fix #46 — ONE funnel that fans out to every configured channel.
    Returns True if at least ONE channel actually accepted the message.

    fix #46b — the traffic cop is applied HERE, once, before any channel is
    touched. It used to live inside send_push only, so Telegram walked straight
    past quiet hours and messaged him at 23:30 (caught by the test, not by me).
    One gate decision now governs the phone AND Telegram: held overnight, paced
    when it is chatter, and never counted away when it is a verdict.
    """
    pre_gated = False
    if kind != "test":
        if not _push_gate(kind, title):
            return False          # held for the 07:00 brief, or paced — no channel sends
        pre_gated = True
    pushed = False
    try:
        pushed = bool(send_push(title, body, url, kind, _pre_gated=pre_gated))
    except Exception as e:
        print(f"[push] send_push raised: {str(e)[:80]}", flush=True)
    teleg = False
    if telegram_ready():
        teleg = send_telegram(f"{title}\n{body}".strip())
    return pushed or teleg


def telegram_ok_count() -> int:
    """Channel count for the guards that used to demand a web-push device."""
    n = 0
    try:
        n += 1 if rows("SELECT 1 x FROM push_subs LIMIT 1") else 0
    except Exception:
        pass
    n += 1 if telegram_ready() else 0
    return n


def morning_brief():
    """fix #34 — the 07:00 brief. Everything suppressed overnight goes out as
    ONE push, WINS FIRST (a 🏆 buried inside "3 overnight updates" is how the
    most important news of his day used to read), then the day's to-dos:
    what closes, what lists (sell!), how many mandates still need approving."""
    if not push_prefs().get("quiet", True) or _quiet_now():
        return
    now = ist_now()
    today = now.date().isoformat()
    # fix #39: ONE brief per day. Without this the 15-min scheduler re-fired it
    # all morning (the mandate to-do never clears) and ate the 12-push budget.
    if kv_get("brief_day", "") == today:
        return
    held = json.loads(kv_get("push_held", "[]") or "[]")
    ipos_ = rows("SELECT * FROM ipos")
    st = {i["id"]: ipo_status(i) for i in ipos_}
    nm = {i["id"]: i for i in ipos_}
    apps_ = rows("SELECT * FROM applications WHERE applied=1")
    accs = len(rows("SELECT 1 x FROM accounts WHERE active=1")) or 1

    wins = [str(h.get("t", "")) for h in held if str(h.get("t", "")).startswith("\U0001F3C6")]
    rest = [str(h.get("t", "")) for h in held if not str(h.get("t", "")).startswith("\U0001F3C6")]

    todo = []
    for i in ipos_:
        if st.get(i["id"]) == "open" and i.get("close_date") == today:
            n = sum(1 for a in apps_ if a["ipo_id"] == i["id"])
            todo.append(f"{i['name'][:16]} closes ({n}/{accs} applied)")
        if i.get("listing_date") == today:
            sh = sum((a.get("allotted_qty") or 0) for a in apps_
                     if a["ipo_id"] == i["id"] and a.get("allotment") == "allotted"
                     and (a.get("allotted_qty") or 0) > (a.get("sell_qty") or 0))
            if sh:
                todo.append(f"{i['name'][:16]} LISTS — sell {sh} sh")
    mand = sum(1 for a in apps_ if a.get("mandate_status") == "pending"
               and st.get(a["ipo_id"]) == "open")
    if mand:
        todo.append(f"{mand} mandate{'s' if mand > 1 else ''} to approve")
    # fix #37: "results awaited" used to match ANY result_pending IPO with a
    # stale pending row — he has ~185 of those on long-listed IPOs, so `todo`
    # was never empty and the brief fired EVERY morning with nothing to say.
    # Now it counts only results genuinely DUE TODAY (allotment_date == today).
    due = [nm[k] for k, v in st.items() if v == "result_pending"
           and nm[k].get("allotment_date") == today
           and any(a["ipo_id"] == k and a["allotment"] == "pending" for a in apps_)]
    if due:
        todo.append(f"results due today: {due[0]['name'][:14]}" +
                    (f" +{len(due) - 1}" if len(due) > 1 else ""))

    kv_set("push_held", "[]")
    # nothing happened overnight AND nothing is due today -> stay completely silent
    if not held and not todo:
        return
    parts = []
    if wins:
        parts.append(" · ".join(w.replace("\U0001F3C6 ", "")[:36] for w in wins[:2])
                     + ("…" if len(wins) > 2 else ""))
    if rest:
        parts.append(f"{len(rest)} other overnight note{'s' if len(rest) > 1 else ''}")
    if todo:
        parts.append("Today: " + " · ".join(todo[:3]) + ("…" if len(todo) > 3 else ""))
    # fix #37: the title must never read "0 overnight updates". If nothing was
    # held, the title comes from what today actually needs.
    if wins:
        title = f"\U0001F3C6 YOU WON overnight — {len(wins)} IPO{'s' if len(wins) > 1 else ''}"
    elif held:
        title = f"\U0001F305 {len(held)} overnight update{'s' if len(held) > 1 else ''}"
    else:
        title = f"\U0001F4CC Today: {todo[0][:40]}"
    if deliver(title[:60], " | ".join(parts)[:220] or "Nothing new — have a good session.",
               kind="urgent"):
        kv_set("brief_day", today)          # fix #39: today's brief is done

# ----------------------------------------------------------------------------
# helpers
# ----------------------------------------------------------------------------

def rows(sql, args=()):
    with LOCK, get_db() as con:
        cur = con.execute(sql, args)
        return [dict(r) for r in cur.fetchall()]


def run(sql, args=()):
    with LOCK, get_db() as con:
        cur = con.execute(sql, args)
        con.commit()
        return cur.lastrowid


def norm_name(s: str) -> str:
    s = s.upper().replace("&", " AND ")
    s = re.sub(r"\b(LIMITED|LTD|IPO|INDIA|IND)\b\.?", "", s)
    s = re.sub(r"[^A-Z0-9]", "", s)
    return s


# --- input coercion: garbage in a numeric/date field used to explode as a
#     500 (also a stored-self-XSS path, since raw values were echoed back into
#     HTML inputs). Reject cleanly with 400 instead. --------------------------
def _f(v, field="number", lo=None, hi=None):
    try:
        x = float(v)
    except (TypeError, ValueError):
        raise HTTPException(400, f"{field} must be a number")
    if x != x or x in (float("inf"), float("-inf")):
        raise HTTPException(400, f"{field} must be a finite number")
    if lo is not None and x < lo:
        raise HTTPException(400, f"{field} looks too small")
    if hi is not None and x > hi:
        raise HTTPException(400, f"{field} looks too large")
    return x


def _i(v, field="number", lo=None, hi=None):
    x = _f(v, field, lo, hi)
    if x != int(x):
        raise HTTPException(400, f"{field} must be a whole number")
    return int(x)


_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")


def _dt(v, field="date"):
    v = (str(v) if v is not None else "").strip()
    if not v:
        return ""
    if not _DATE_RE.fullmatch(v):
        raise HTTPException(400, f"{field} must be YYYY-MM-DD")
    try:
        date.fromisoformat(v)
    except ValueError:
        raise HTTPException(400, f"{field} is not a real calendar date")
    return v


def today_str():
    return ist_now().date().isoformat()


def ipo_status(ipo: dict) -> str:
    t = today_str()
    od, cd, ld = ipo.get("open_date") or "", ipo.get("close_date") or "", ipo.get("listing_date") or ""
    if ld and t >= ld:
        return "listed"
    if od and t < od:
        return "upcoming"
    if cd and od <= t <= cd:
        return "open"
    if cd and t > cd:
        # fix #41: this used to fall through to `return "open" if od else
        # "upcoming"` at the bottom when listing_date was blank — so an issue
        # that had already CLOSED was reported as still open for application
        # (and kept being swept). A closed issue can never be 'open' again.
        # closed — results are "out" once ANY applied account has a verdict;
        # rows left pending are review-only (missing PAN/BO ID) and must not
        # keep the whole IPO in RESULT AWAITED forever.
        decided = rows("""SELECT COUNT(*) c FROM applications
                          WHERE ipo_id=? AND applied=1 AND allotment IN ('allotted','not_allotted')""",
                       (ipo["id"],))
        if decided and decided[0]["c"]:
            return "allotment_done"
        # no verdicts tracked here at all (e.g. an IPO you never applied in):
        # the result PHASE still ends on allotment day — the chip must not say
        # "awaited" for a month after results are public.
        ad = ipo.get("allotment_date") or cd
        return "allotment_done" if t > ad else "result_pending"
    if cd:
        return "result_pending"       # closed but no verdicts/deadline known yet
    return "open" if od else "upcoming"


REGISTRAR_LINKS = {
    "Link Intime": "https://in.mpms.mufg.com/Initial_Offer/public-issues.html",
    "KFin": "https://ipostatus.kfintech.com/",
    "Bigshare": "https://ipo.bigshareonline.com/ipo_status.html",
    "Cameo": "https://appfrontend.cameoindia.in/",
    "Other": "",
}

# ----------------------------------------------------------------------------
# Registrar allotment engines (best-effort, graceful fallbacks)
# ----------------------------------------------------------------------------

_cache = {"bigshare_companies": (0, []), "kfin_companies": (0, []), "mufg_companies": (0, []),
          "cameo_companies": (0, [])}

# --- MUFG Intime (prev Link Intime) — verified 2026-08-14 ----------------------
MUFG_BASE = "https://in.mpms.mufg.com/Initial_Offer/IPO.aspx/"

# --- KFin (ipostatus.kfintech.com) — verified 2026-08-14 ----------------------
KFIN_API = "https://0uz601ms56.execute-api.ap-south-1.amazonaws.com/prod/api/query?type="
KFIN_FALLBACK = [{"id": "81387868980", "name": "MOLBIO DIAGNOSTICS LIMITED"},
                 {"id": "94818267561", "name": "DHOOT TRANSMISSION LIMITED"}]


def kfin_companies(force=False):
    ts, comps = _cache["kfin_companies"]
    if not force and comps and time.time() - ts < 1800:
        return comps
    # the SPA embeds its IPO dropdown as JSON inside its JS bundle
    r = requests.get("https://ipostatus.kfintech.com/", headers=UA, timeout=15)
    m = re.search(r'src="\.?(/static/js/main\.[0-9a-f]+\.js)"', r.text)
    if not m:
        raise ValueError("KFin bundle not found")
    r = requests.get("https://ipostatus.kfintech.com" + m.group(1), headers=UA, timeout=30)
    raw = None
    for m in re.finditer(r"JSON\.parse\('((?:[^'\\]|\\.)*)'\)", r.text):
        if "clientId" in m.group(1):
            raw = m.group(1); break
    if not raw:
        raise ValueError("KFin company list not found in bundle")
    data = json.loads(raw.encode().decode("unicode_escape"))
    comps = [{"id": str(c["clientId"]), "name": c["name"]} for c in data]
    merged = {c["id"]: c for c in (comps + KFIN_FALLBACK)}
    out = list(merged.values())
    _cache["kfin_companies"] = (time.time(), out)
    print(f"[kfin] {len(out)} companies loaded", flush=True)
    return out

RESULT_TEMPLATES = {
    "ok": "ok", "not_found": "not_found", "manual": "manual", "error": "error",
}


# fix #23: the primary server's DROPDOWN lags days behind on fresh issues
# (their redesign ships them to the mirror servers first), while the search
# backend itself is global and answers for every company id on any mirror.
# The page itself advertises the mirrors as SERVER 2 / SERVER 3 — merge the
# dropdowns of all three so a just-published company never reads as
# "not in Bigshare live list".
BS_MIRRORS = ("https://ipo.bigshareonline.com",
              "https://ipo1.bigshareonline.com",
              "https://ipo2.bigshareonline.com")


def bigshare_companies(force=False):
    ts, comps = _cache["bigshare_companies"]
    if not force and comps and time.time() - ts < 1800:
        return comps
    seen = {}
    ok_any = False
    last_err = None
    for origin in BS_MIRRORS:
        try:
            r = requests.get(origin + "/ipo_status.html", headers=UA, timeout=15)
            r.raise_for_status()
        except Exception as e:
            last_err = e
            continue
        ok_any = True
        m = re.search(r'<select id="ddlCompany">(.*?)</select>', r.text, re.S)
        if not m:
            continue
        for val, name in re.findall(r'<option value="(\d+)">([^<]+)</option>', m.group(1)):
            if val not in seen:
                seen[val] = {"id": val, "name": name.strip()}
    if not ok_any:
        raise (last_err or RuntimeError("no Bigshare mirror reachable"))
    comps = [seen[k] for k in sorted(seen, key=int)]
    _cache["bigshare_companies"] = (time.time(), comps)
    return comps




# ---- Bigshare no-captcha search (fix #22) ---------------------------------
# Bigshare redesigned ipo_status.html (late Sep 2026): the captcha is GONE.
# Their page posts only Applicationno/Company/SelectionType/PanNo/txtcsdl/
# txtDPID/txtClId/ddlType/lang to Data.aspx/FetchIpodetails — their own JS
# literally comments "No captcha" — and the old captcha endpoint now 302s
# into an error page, so the fix-#20 OCR ladder (ddddocr) is dead weight. Status vocabulary
# is unchanged (OK / NOTFOUND / RATELIMIT / WARMING); 429/503 = hard throttle.


def _bs_lookup(match, pan, boid, max_tries=4):
    """Session GET (cookies) -> POST the captcha-free search contract, with a
    polite back-off ladder for RATELIMIT/WARMING. Returns (Status, dict)."""
    ses = requests.Session()
    ses.get(BS_PAGE, headers=UA, timeout=20)            # session cookies
    payload = {"Applicationno": "", "Company": match["id"],
               "SelectionType": "PN" if pan else "BN",
               "PanNo": pan, "txtcsdl": boid, "txtDPID": "", "txtClId": "",
               "ddlType": "" if pan else "CDSL", "lang": "en"}
    last = ""
    for _ in range(max_tries):
        r = ses.post(BS_ORIGIN + "/Data.aspx/FetchIpodetails", json=payload,
                     headers={**UA, "Content-Type": "application/json; charset=utf-8",
                              "X-Requested-With": "XMLHttpRequest"}, timeout=20)
        if r.status_code in (429, 503):
            last = "RATELIMIT"; time.sleep(8); continue     # hard throttle
        r.raise_for_status()
        d = r.json().get("d")
        if not isinstance(d, dict):
            return "WALL", {}
        st_ = d.get("Status") or ""
        if st_ == "RATELIMIT":
            last = st_; time.sleep(8); continue     # their page locks 30 s; we try 8-s steps
        if st_ == "WARMING":
            last = st_; time.sleep(3); continue
        return st_ or "?", d
    return (last or "?"), {}


def check_bigshare(ipo, acc, force=False):
    """Return dict(status, allotted_qty, note, matched_company)."""
    try:
        comps = bigshare_companies(force=force)
    except Exception as e:
        print(f"[bigshare] company list unreachable: {e}", flush=True)
        return {"status": "manual", "note": "Bigshare page is unreachable right now — retry in a few minutes",
                "link": REGISTRAR_LINKS["Bigshare"]}
    target = norm_name(ipo["name"])
    match = None
    if ipo.get("registrar_ref"):
        match = next((c for c in comps if c["id"] == str(ipo["registrar_ref"]).strip()), None)
    if not match:
        # exact-normalised then substring match
        for c in comps:
            if norm_name(c["name"]) == target:
                match = c; break
        if not match:
            for c in comps:
                n = norm_name(c["name"])
                if target and (target in n or n in target):
                    match = c; break
    if not match:
        return {"status": "manual", "note": "IPO not found in Bigshare live list (allotment not out yet, or different registrar?)",
                "link": REGISTRAR_LINKS["Bigshare"]}

    pan = (acc.get("pan") or "").strip().upper()
    boid = re.sub(r"\D", "", acc.get("cdsl") or "")
    if not pan and len(boid) != 16:
        return {"status": "manual", "note": "No PAN or CDSL BO ID stored for this account", "link": REGISTRAR_LINKS["Bigshare"]}
    if not pan and len(boid) == 16:
        pan = ""           # BN/CDSL path uses the 16-digit BO ID
    try:
        st_, d = _bs_lookup(match, pan, boid if not pan else "")
    except Exception as e:
        print(f"[bigshare] search transport failed: {e}", flush=True)
        return {"status": "manual", "matched_company": match["name"],
                "note": "Bigshare search failed mid-flight — retry in a minute",
                "link": REGISTRAR_LINKS["Bigshare"]}

    if st_ == "OK":
        mc = d.get("MatchCount")
        rec = d
        try:
            if mc and int(mc) > 1 and isinstance(d.get("Records"), list):
                recs = d["Records"]
                nm = norm_name(acc.get("holder") or "")
                hit = next((x for x in recs if norm_name(x.get("Name") or "") == nm), None)
                if not hit:
                    return {"status": "manual", "matched_company": match["name"],
                            "note": f"Bigshare shows {mc} records for this key — confirm once on the registrar page",
                            "link": REGISTRAR_LINKS["Bigshare"]}
                rec = hit
        except (TypeError, ValueError):
            pass
        qty_m = re.sub(r"\D", "", str(rec.get("ALLOTED") or "0"))
        app_m = re.sub(r"\D", "", str(rec.get("APPLIED") or "0"))
        qty = int(qty_m) if qty_m else 0
        if qty > 0:
            return {"status": "ok", "allotted_qty": qty, "matched_company": match["name"],
                    "note": f"Bigshare(auto): ALLOTTED {qty} shares"}
        return {"status": "not_found", "matched_company": match["name"],
                "note": f"Bigshare(auto): applied {app_m or '?'}, allotted 0"}
    if st_ == "NOTFOUND":
        # ambiguous: results may still be uploading, the account didn't apply
        # with this key, or (for already-LISTED IPOs) the registrar purged the
        # rows. NEVER commit a verdict on this — honest note, keep sweeping.
        return {"status": "manual", "matched_company": match["name"],
                "note": "Bigshare: no record for this key yet — results may still be uploading (or key mismatch); will keep checking"}
    if st_ in ("RATELIMIT", "WARMING"):
        return {"status": "manual", "matched_company": match["name"],
                "note": f"Bigshare is {'rate-limiting' if st_ == 'RATELIMIT' else 'warming up'} — auto-retries from the background sweep",
                "link": REGISTRAR_LINKS["Bigshare"]}
    return {"status": "manual", "matched_company": match["name"],
            "note": f"Bigshare answered {st_ or '?'} ({d.get('Message') or 'no detail'}) — retry in a minute",
            "link": REGISTRAR_LINKS["Bigshare"]}


def check_kfintech(ipo, acc, force=False):
    """KFin's ipostatus site (React SPA) calls an open AWS API-Gateway:
       GET .../api/query?type=pan|dpclid   headers: reqparam=<PAN|BOID>, client_id=<ipo id>
       200 -> [{Appln_No, Name, DP_CLID, Pan_No, App_Shares, All_Shares}, ...]
       404 -> {"error":"Record Not Found"}  (not allotted / not out yet)
       The company->clientId map is embedded in the site's JS bundle; we scrape
       and cache it, with a baked-in fallback for known IDs."""
    pan = (acc.get("pan") or "").strip().upper()
    cdsl = re.sub(r"\D", "", acc.get("cdsl") or "")
    if not pan and not cdsl:
        return {"status": "manual", "note": "No PAN or CDSL BO ID stored for this account",
                "link": REGISTRAR_LINKS["KFin"]}
    try:
        comps = kfin_companies(force=force)
    except Exception as e:
        return {"status": "manual", "note": f"KFin site unreachable ({e})", "link": REGISTRAR_LINKS["KFin"]}

    target = norm_name(ipo["name"])
    match = None
    if ipo.get("registrar_ref"):
        match = next((c for c in comps if c["id"] == str(ipo["registrar_ref"]).strip()), None)
    if not match:
        for c in comps:
            if norm_name(c["name"]) == target:
                match = c; break
        if not match:
            for c in comps:
                n = norm_name(c["name"])
                if target and (target in n or n in target):
                    match = c; break
    if not match:
        return {"status": "manual",
                "note": "IPO not in KFin live list yet (allotment not published, or different registrar?)",
                "link": REGISTRAR_LINKS["KFin"]}

    if pan:
        qtype, reqparam = "pan", pan
    else:
        if len(cdsl) != 16:
            return {"status": "manual",
                    "note": f"CDSL BO ID should be exactly 16 digits (stored value has {len(cdsl)}) — fix it in Accounts",
                    "link": REGISTRAR_LINKS["KFin"]}
        qtype, reqparam = "dpclid", cdsl
    hdr = {**UA, "reqparam": reqparam, "client_id": str(match["id"]),
           "Origin": "https://ipostatus.kfintech.com", "Referer": "https://ipostatus.kfintech.com/"}
    r = None
    for attempt in (1, 2):
        try:
            r = requests.get(KFIN_API + qtype, headers=hdr, timeout=15)
            if r.status_code in (429, 500, 502, 503, 504) and attempt == 1:
                time.sleep(2.5); continue
            break
        except requests.RequestException as e:
            if attempt == 2:
                return {"status": "manual", "note": f"KFin API error ({e})", "link": REGISTRAR_LINKS["KFin"]}
            time.sleep(2.5)
    if r is None:
        return {"status": "manual", "note": "KFin API no response", "link": REGISTRAR_LINKS["KFin"]}

    if r.status_code == 404:
        # KFin shows All_Shares=0 records for genuine non-allotments, so a 404
        # means "no application under this identifier" — needs human review
        # (PAN typo, or the application never reached the registrar).
        return {"status": "manual",
                "note": f"KFin has NO record under this PAN/BO ID at {match['name']} — check the PAN/BO ID is typed right; if correct, verify the application in Groww",
                "matched_company": match["name"], "link": REGISTRAR_LINKS["KFin"]}
    if r.status_code != 200:
        return {"status": "manual", "note": f"KFin API HTTP {r.status_code} — use one-click link",
                "link": REGISTRAR_LINKS["KFin"]}
    try:
        data = r.json()
    except ValueError:
        return {"status": "manual", "note": "KFin returned non-JSON — verify: " + r.text[:140],
                "link": REGISTRAR_LINKS["KFin"]}
    if isinstance(data, dict):
        # real payload: {"data": [ {All_Shares, App_Shares, Appln_No, ...}, ... ]}
        data = data.get("data") if isinstance(data.get("data"), list) else [data]
    if not isinstance(data, list) or not data:
        return {"status": "not_found", "note": f"KFin: empty result — likely not allotted",
                "matched_company": match["name"]}
    qty = 0
    applied = 0
    for rec in data:
        try:
            qty += int(str(rec.get("All_Shares") or "0").replace(",", "") or 0)
        except (TypeError, ValueError):
            pass
        try:
            applied += int(str(rec.get("App_Shares") or "0").replace(",", "") or 0)
        except (TypeError, ValueError):
            pass
    if qty > 0:
        return {"status": "ok", "allotted_qty": qty,
                "note": f"KFin: ALLOTTED {qty} shares (applied {applied or '?'}, {len(data)} record(s))",
                "matched_company": match["name"]}
    return {"status": "not_found",
            "note": f"KFin: applied {applied or '?'} shares, allotted 0 — NOT allotted ({match['name']})",
            "matched_company": match["name"]}


def mufg_companies(force=False):
    ts, comps = _cache["mufg_companies"]
    if not force and comps and time.time() - ts < 1800:
        return comps
    r = requests.post(MUFG_BASE + "GetDetails", json={}, headers=UA, timeout=20)
    d = r.json().get("d", "")
    rows = re.findall(r"<company_id>\s*(\d+)\s*</company_id>\s*<companyname>\s*([^<]+?)\s*</companyname>", d, re.I)
    if not rows:
        raise ValueError("MUFG company list empty")
    comps = [{"id": i, "name": n.replace(" - IPO", "")} for i, n in rows]
    _cache["mufg_companies"] = (time.time(), comps)
    print(f"[mufg] {len(comps)} companies loaded", flush=True)
    return comps


def check_linkintime(ipo, acc, force=False):
    """MUFG Intime (prev Link Intime) — new portal does NOT block servers.
       Chain: POST GetDetails (company list) -> generateToken -> SearchOnPan
       {clientid, PAN, IFSC:'', CHKVAL, token}. CHKVAL selects the search type:
       '1' PAN • '2' application no • '3' 16-digit DP/Client BO ID • '4' bank
       a/c+IFSC — the SAME 'PAN' payload field carries whichever key; the page
       proves it (hidden #hdnval). Verified live Sep 10: account with only a
       CDSL BO ID answered identically to a PAN search (Kanohar, co 11931).
       response d = XML rows <ALLOT>/<SHARES>. Empty dataset = no record.
       <Table1><Msg> = token hiccup -> regenerate the token once and retry."""
    pan = (acc.get("pan") or "").strip().upper()
    boid = re.sub(r"\D", "", acc.get("cdsl") or "")
    if len(boid) != 16:
        boid = ""
    if pan:                        # PAN accounts: unchanged behaviour
        key, chkval, mode = pan, "1", "PAN"
    elif boid:                     # BO-ID-only accounts: DP/Client search
        key, chkval, mode = boid, "3", "BO ID"
    else:
        return {"status": "manual",
                "note": "MUFG auto-check needs a PAN or a 16-digit CDSL BO ID — add one on the Accounts tab",
                "link": REGISTRAR_LINKS["Link Intime"]}
    try:
        comps = mufg_companies(force=force)
    except Exception as e:
        return {"status": "manual", "note": f"MUFG portal unreachable ({e})", "link": REGISTRAR_LINKS["Link Intime"]}
    target = norm_name(ipo["name"])
    match = None
    if ipo.get("registrar_ref"):
        match = next((c for c in comps if c["id"] == str(ipo["registrar_ref"]).strip()), None)
    if not match:
        for c in comps:
            if norm_name(c["name"]) == target:
                match = c; break
        if not match:
            for c in comps:
                n = norm_name(c["name"])
                if target and (target in n or n in target):
                    match = c; break
    if not match:
        return {"status": "manual", "note": "IPO not in MUFG live list yet (allotment not published?)",
                "link": REGISTRAR_LINKS["Link Intime"]}
    try:
        x = ""
        for _attempt in (1, 2):          # <Table1><Msg> = stale token → regenerate once
            tok = requests.post(MUFG_BASE + "generateToken", json={}, headers=UA, timeout=15).json()["d"]
            payload = {"clientid": match["id"], "PAN": key, "IFSC": "", "CHKVAL": chkval, "token": tok}
            r = requests.post(MUFG_BASE + "SearchOnPan", data=json.dumps(payload),
                              headers={**UA, "Content-Type": "application/json; charset=utf-8"}, timeout=20)
            x = r.json().get("d", "")
            if "<Table1" not in x:
                break
    except Exception as e:
        return {"status": "manual", "note": f"MUFG API error ({e})", "link": REGISTRAR_LINKS["Link Intime"]}
    if "<Table1" in x:
        return {"status": "manual",
                "note": "MUFG rejected the session token twice (their server mood) — retry in a minute",
                "matched_company": match["name"], "link": REGISTRAR_LINKS["Link Intime"]}
    rows_xml = re.findall(r"<Table>(.*?)</Table>", x, re.S)
    if not rows_xml:
        return {"status": "manual",
                "note": f"MUFG has NO record under this {mode} at {match['name']} — check {mode} typed right; if correct, verify the application in Groww",
                "matched_company": match["name"], "link": REGISTRAR_LINKS["Link Intime"]}
    allot = sum(int(v) for row in rows_xml
                for t, v in re.findall(r"<(ALLOT)>\s*(\d+)\s*</\1>", row))
    applied = sum(int(v) for row in rows_xml
                  for t, v in re.findall(r"<(SHARES)>\s*(\d+)\s*</\1>", row))
    if allot > 0:
        return {"status": "ok", "allotted_qty": allot,
                "note": f"MUFG({mode}): ALLOTTED {allot} shares (applied {applied or '?'}, {len(rows_xml)} record(s))",
                "matched_company": match["name"]}
    return {"status": "not_found",
            "note": f"MUFG({mode}): applied {applied or '?'} shares, allotted 0 — NOT allotted ({match['name']})",
            "matched_company": match["name"]}


# --- Cameo Corporate Services — verified live 2026-09-23 (ArMee Infotech) ----
# Angular app (appfrontend.cameoindia.in) reads its API base from
# /assets/config.json → CAMEO_API. Reverse-engineered contract:
#   POST company/getcompany {} → [{code:"ARM", name:"ARMEE INFOTECH LIMITED"}]
#   POST ipostatus {code, type:"pan"|"c"|"ano", value} → [] | rows
#        row = {holder, allotedName, allotedShares, refundAmount, refundMode}
# The on-screen "captcha" is 100% client-side (randomString painted onto a
# canvas and validated in JS) — the API itself is open. [] = no row for the
# key: results not out OR key didn't apply → NEVER commit on it (same rule as
# Bigshare NOTFOUND). A row with allotedShares=0 is an explicit NOT-allotted.
CAMEO_API = "https://appbackend.cameoindia.in/api/1.0"


def cameo_companies(force=False):
    ts, comps = _cache["cameo_companies"]
    if not force and comps and time.time() - ts < 1800:
        return comps
    r = requests.post(CAMEO_API + "/company/getcompany", json={}, headers=UA, timeout=15)
    r.raise_for_status()
    comps = [{"id": (c.get("code") or "").strip(), "name": (c.get("name") or "").strip()}
             for c in r.json() if isinstance(c, dict) and c.get("code")]
    if comps:
        _cache["cameo_companies"] = (time.time(), comps)
    return comps


def check_cameo(ipo, acc, force=False):
    """Return dict(status, allotted_qty, note, matched_company) — same shape as
    the other engines so run_allotment_checks commits it identically."""
    pan = (acc.get("pan") or "").strip().upper()
    boid = re.sub(r"\D", "", acc.get("cdsl") or "")
    if not pan and len(boid) != 16:
        return {"status": "manual", "note": "No PAN or CDSL BO ID stored for this account",
                "link": REGISTRAR_LINKS["Cameo"]}
    try:
        comps = cameo_companies(force=force)
    except Exception as e:
        return {"status": "manual", "note": f"Cameo API unreachable ({e})",
                "link": REGISTRAR_LINKS["Cameo"]}
    target = norm_name(ipo["name"])
    match = None
    if ipo.get("registrar_ref"):
        match = next((c for c in comps if c["id"] == str(ipo["registrar_ref"]).strip()), None)
    if not match:
        for c in comps:
            if norm_name(c["name"]) == target:
                match = c; break
        if not match:
            for c in comps:
                n = norm_name(c["name"])
                if target and (target in n or n in target):
                    match = c; break
    if not match:
        return {"status": "manual", "note": "IPO not found in Cameo's live list (allotment not out yet, or different registrar?)",
                "link": REGISTRAR_LINKS["Cameo"]}
    key, typ, mode = (pan, "pan", "PAN") if pan else (boid, "c", "BO ID")
    try:
        r = requests.post(CAMEO_API + "/ipostatus",
                          headers={**UA, "Content-Type": "application/json"},
                          json={"code": match["id"], "type": typ, "value": key}, timeout=20)
        r.raise_for_status()
        recs = r.json()
    except Exception as e:
        return {"status": "manual", "note": f"Cameo API error ({e})", "link": REGISTRAR_LINKS["Cameo"]}
    if not isinstance(recs, list):
        return {"status": "manual", "matched_company": match["name"],
                "note": "Cameo returned an unexpected response — retry in a bit"}
    if not recs:
        return {"status": "manual", "matched_company": match["name"],
                "note": f"Cameo: no record for this {mode} yet — results may still be uploading; will keep checking"}
    if len(recs) > 1:
        nm = norm_name(acc.get("holder") or "")
        hit = next((x for x in recs if norm_name(x.get("holder") or "") == nm), None)
        if not hit:
            return {"status": "manual", "matched_company": match["name"],
                    "note": f"Cameo shows {len(recs)} records for this key — confirm once on the registrar page",
                    "link": REGISTRAR_LINKS["Cameo"]}
        rec = hit
    else:
        rec = recs[0]
    qty_m = re.sub(r"\D", "", str(rec.get("allotedShares") or "0"))
    qty = int(qty_m) if qty_m else 0
    if qty > 0:
        return {"status": "ok", "allotted_qty": qty, "matched_company": match["name"],
                "note": f"Cameo({mode}): ALLOTTED {qty} shares"}
    return {"status": "not_found", "matched_company": match["name"],
            "note": f"Cameo({mode}): applied, allotted 0"}


ENGINES = {"Bigshare": check_bigshare, "KFin": check_kfintech, "Link Intime": check_linkintime,
           "Cameo": check_cameo}


# ----------------------------------------------------------------------------
# Live IPO list scraping (InvestorGain + Chittorgarh, best-effort merge)
# ----------------------------------------------------------------------------

MONTH_MAP = {m.lower(): i + 1 for i, m in enumerate(
    ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"])}


def _clean(x):
    x = re.sub(r"<[^>]+>", " ", x)
    x = x.replace("&#8377;", "₹").replace("&nbsp;", " ").replace("&amp;", "&")
    # fix #33: decode EVERY entity here, before any downstream code strips on
    # digits. A raw "&#x27;" inside "Shah Investor&#x27;s Home" used to survive
    # to the name extractor, whose digit-fallback then cut the name to
    # "Shah Investor&#x" and that junk went straight into the database.
    x = html_mod.unescape(x)
    x = re.sub(r"&#x?[0-9a-fA-F]*;?", " ", x)   # numeric entities, whole or cut off
    return re.sub(r"\s+", " ", x).strip()


# fix #33: a trailing issue-date suffix only ("28 - 30 Sep", "30 Sep - 05 Oct",
# "28 Sep", "28 Sep, 2026"). The old fallback stripped from the FIRST DIGIT,
# which is how entity fragments ate company names.
_DATE_TAIL = (r"\s+\d{1,2}\s*(?:-|\u2013|to)?\s*\d{0,2}\s*[A-Za-z]{3,9}\w*"
              r"(?:\s*(?:-|\u2013|to)\s*\d{1,2}\s*[A-Za-z]{3,9}\w*)?(?:\s*,?\s*\d{4})?\s*$")


def _mkdate(y, m, d):
    try:
        return date(int(y), int(m), int(d)).isoformat()
    except ValueError:
        return ""


def _parse_issue_dates(txt):
    """'11 to 13 Aug, 2026' / '28 Aug to 1 Sep, 2026' / 'Aug 28 – Sep 01, 2026' -> (open, close).
    Cross-month ranges used to slip past the range regex and hit the single-day
    fallback, returning (close, close) — ESDS/Priority/Purple showed a 1-day
    "window" and stayed 'upcoming' through their real open day."""
    SEP = r"(?:to|-|–|—|till|until)"
    ORD = r"(?:st|nd|rd|th)?"
    # day-first cross-month: 28 Aug to 1 Sep, 2026 | 28th Aug - 1st Sep
    m = re.search(rf"(\d{{1,2}}){ORD}\s+([A-Za-z]{{3}})\w*\s*{SEP}\s*(\d{{1,2}}){ORD}\s+([A-Za-z]{{3}})\w*[\s,]+(\d{{4}})", txt)
    if m:
        d1, mo1, d2, mo2, y = int(m.group(1)), m.group(2), int(m.group(3)), m.group(4), m.group(5)
        return _mkdate(y, MONTH_MAP.get(mo1[:3].lower()), d1), _mkdate(y, MONTH_MAP.get(mo2[:3].lower()), d2)
    # month-first cross-month: Aug 28 to Sep 1, 2026
    m = re.search(rf"([A-Za-z]{{3}})\w*\s+(\d{{1,2}}){ORD}\s*{SEP}\s*([A-Za-z]{{3}})\w*\s+(\d{{1,2}}){ORD}[\s,]+(\d{{4}})", txt)
    if m:
        mo1, d1, mo2, d2, y = m.group(1), int(m.group(2)), m.group(3), int(m.group(4)), m.group(5)
        return _mkdate(y, MONTH_MAP.get(mo1[:3].lower()), d1), _mkdate(y, MONTH_MAP.get(mo2[:3].lower()), d2)
    # same month: 11 to 13 Aug, 2026
    m = re.search(rf"(\d{{1,2}})\s*{SEP}\s*(\d{{1,2}})\s+([A-Za-z]{{3}})\w*[\s,]+(\d{{4}})", txt)
    if not m:
        m = re.search(r"(\d{1,2})\s+([A-Za-z]{3})\w*[\s,]+(\d{4})", txt)  # single day
        if m:
            d, mo, y = int(m.group(1)), MONTH_MAP.get(m.group(2)[:3].lower()), m.group(3)
            return _mkdate(y, mo, d), _mkdate(y, mo, d)
        return "", ""
    d1, d2, mo, y = int(m.group(1)), int(m.group(2)), MONTH_MAP.get(m.group(3)[:3].lower()), m.group(4)
    return _mkdate(y, mo, d1), _mkdate(y, mo, d2)


def _parse_loose_date(txt):
    """'Tue, Aug 18, 2026 ...' -> iso"""
    m = re.search(r"([A-Za-z]{3})\w*[\s,]+(\d{1,2})[\s,]+(\d{4})", txt)
    if not m:
        return ""
    return _mkdate(m.group(3), MONTH_MAP.get(m.group(1)[:3].lower()), int(m.group(2)))


def _registrar_from(html):
    low = html.lower()
    if "cameo" in low:
        return "Cameo"
    if "linkintime" in low or "link intime" in low or "mufg" in low:
        return "Link Intime"
    if "kfintech" in low or "kfin technologies" in low or "karvy" in low:
        return "KFin"
    if "bigshare" in low:
        return "Bigshare"
    return "Other"


def scrape_chittorgarh(max_detail=20):
    """Mainboard IPO dashboard -> detail pages. Returns list of IPO dicts."""
    r = requests.get("https://www.chittorgarh.com/ipo/", headers=UA, timeout=15)
    r.raise_for_status()
    out, seen = [], set()
    for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", r.text, re.S):
        link = re.search(r'href="(/ipo/[a-z0-9\-]+/\d+/)"', tr)
        if not link:
            continue
        cell = _clean(re.search(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, re.S).group(1))
        m = re.match(r"(.+?)\s*(?:\s+[A-Z]{1,3})?\s+(\d{1,2}\s*-\s*\d{1,2}\s+[A-Za-z]{3})\w*\s*$", cell)
        name = m.group(1).strip() if m else re.sub(_DATE_TAIL, "", cell).strip()
        name = re.sub(r"&[a-zA-Z]{1,8}$", "", name).strip()      # entity cut off at the end
        name = re.sub(r"\s+", " ", name).strip(" -\u2013\u2014\u00b7|:")
        date_txt = m.group(2) if m else ""
        if not name or "&#" in name or "<" in name or link.group(1) in seen:
            if name and ("&#" in name or "<" in name):
                print(f"[sync] skipped junk IPO name from Chittorgarh: {name!r}", flush=True)
            continue
        seen.add(link.group(1))
        out.append({"name": name, "dash_dates": date_txt,
                    "url": "https://www.chittorgarh.com" + link.group(1)})
        if len(out) >= max_detail:
            break
    # enrich from detail pages
    for item in out:
        try:
            d = requests.get(item["url"], headers=UA, timeout=12).text
            facts = {}
            for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", d, re.S):
                tds = re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, re.S)
                if len(tds) >= 2:
                    facts[_clean(tds[0])] = _clean(tds[1])
            item["open_date"], item["close_date"] = _parse_issue_dates(facts.get("IPO Date", "") or item["dash_dates"])
            item["listing_date"] = _parse_loose_date(facts.get("Listing Date", ""))
            band = [float(x.replace(",", "")) for x in re.findall(r"\d[\d,]*(?:\.\d+)?", facts.get("Price Band", ""))]
            item["price_min"], item["price_max"] = (min(band), max(band)) if band else (0, 0)
            lotm = re.search(r"(\d[\d,]*)", facts.get("Lot Size", ""))
            item["lot_size"] = int(lotm.group(1).replace(",", "")) if lotm else 0
            item["registrar"] = _registrar_from(d)
            item["gmp"] = 0.0  # GMP handled by ARTHAN market engine
            # allotment date from the timetable row ("Tentative Allotment ... Mon, Aug 17, 2026")
            am = (re.search(r'title="Tentative Allotment"[^<]*</a></span><span[^>]*>([^<]+)<', d, re.S)
                  or re.search(r">Allotment</(?:a|span)></span><span[^>]*>([^<]+)<", d, re.S)
                  or re.search(r"(?i)allotment[^<]*</t[dh]>\s*<td[^>]*>(.*?)</td>", d, re.S))
            item["allotment_date"] = _parse_loose_date(am.group(1)) if am else ""
        except Exception:
            item.setdefault("open_date", ""); item.setdefault("close_date", "")
            item.setdefault("registrar", "Other"); item.setdefault("gmp", 0.0)
            item.setdefault("price_min", 0); item.setdefault("price_max", 0); item.setdefault("lot_size", 0)
        # allotment date comes from the detail-page timetable; else blank (user-editable)
        item.setdefault("allotment_date", "")
        item["board"] = "Mainboard"
    return out


# ----------------------------------------------------------------------------
# GMP auto-refresh (IPO Ji) + live prices (Yahoo Finance)
# ----------------------------------------------------------------------------

def scrape_gmp():
    """IPO Ji GMP table -> [{name, board, gmp, gmp_pct, est_listing, price_min, price_max, status}]"""
    r = requests.get("https://www.ipoji.com/ipo-gmp", headers=UA, timeout=18)
    r.raise_for_status()
    tbl = re.search(r"<table[^>]*>(.*?)</table>", r.text, re.S)
    if not tbl:
        return []
    out = []
    for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", tbl.group(1), re.S):
        cells = [re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", c)).strip()
                 for c in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, re.S)]
        if len(cells) < 7 or cells[0].strip().lower() == "ipo":
            continue
        raw, typ, band, gmp_cell = cells[0], cells[1], cells[2], cells[3]
        # name like 'Milky Mist Dairy Food IPO Mainboard Open'
        name = re.sub(r"\s*IPO\s*(Mainboard|BSE SME|NSE SME|SME)?\s*(Open|Closed|Upcoming|Allotment Out|Listed)?\s*$",
                      "", raw, flags=re.I).strip()
        name = re.sub(r"\s+IPO$", "", name, flags=re.I).strip()
        gmp_m = re.search(r"([\-+]?)\s*₹?\s*(\d[\d,]*(?:\.\d+)?)", gmp_cell)
        gmp = 0.0
        if gmp_m and "—" not in gmp_cell:
            gmp = float(gmp_m.group(2).replace(",", ""))
            if gmp_m.group(1) == "-":
                gmp = -gmp
        nums = [float(x.replace(",", "")) for x in re.findall(r"\d[\d,]*(?:\.\d+)?", band)]
        out.append({"name": name,
                    "board": "SME" if "sme" in typ.lower() else "Mainboard",
                    "gmp": gmp,
                    "price_min": min(nums) if nums else 0,
                    "price_max": max(nums) if nums else 0,
                    "status": re.search(r"(Open|Closed|Upcoming|Listed|Allotment)", raw, re.I).group(1) if re.search(r"(Open|Closed|Upcoming|Listed|Allotment)", raw, re.I) else ""})
    return out


def _ipoji_subs():
    """Consolidated live subscription board incl. sHNI/bHNI split."""
    r = requests.get("https://www.ipoji.com/ipo-subscription-status",
                     headers=UA, timeout=30)
    r.raise_for_status()
    recs = {}
    for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", r.text, re.S):
        cells = [re.sub(r"<[^>]+>|\s+", " ", c).strip()
                 for c in re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S)]
        if len(cells) < 10:
            continue
        name = re.sub(r"\s{2,}", " ", re.sub(r"\b(NSE|BSE)\b", "", cells[0])).strip()
        def f(v):
            try:
                return float(v)
            except (TypeError, ValueError):
                return None
        key = norm_name(name)
        if len(key) < 3:
            # nameless artifact rows (their responsive table re-emits a
            # closed IPO's numbers with an empty name cell) — a blank key
            # would substring-match EVERYTHING downstream ('' in t is True)
            # and stamp phantom subscriptions onto unrelated IPOs (fix #25).
            continue
        recs[key] = {"name": name, "close_txt": cells[1],
                     "qib": f(cells[2]), "shni": f(cells[3]),
                     "bhni": f(cells[4]), "nii": f(cells[5]),
                     "rii": f(cells[6]), "emp": f(cells[7]),
                     "others": f(cells[8]), "total": f(cells[9])}
    return recs


def _chittorgarh_live_subs():
    """Chittorgarh's own exchange-sourced live subscription, per open IPO.
       Live table carries QIB / NII / Retail / Total (no HNI split)."""
    r = requests.get("https://www.chittorgarh.com/ipo/", headers=UA, timeout=20,
                     allow_redirects=True)
    r.raise_for_status()
    links = re.findall(r'href="(/ipo/([a-z0-9-]+)-ipo/(\d+))[^"]*"[^>]*>([^<]{4,60})<', r.text)
    out = {}
    sess = requests.Session()
    sess.headers.update(UA)
    for path, slug, iid, label in links[:18]:
        try:
            p = sess.get(f"https://www.chittorgarh.com/ipo_subscription/{slug}-ipo/{iid}/",
                         timeout=20, allow_redirects=True)
            for tbl in re.findall(r"<table[^>]*>(.*?)</table>", p.text, re.S):
                if "Subscription (times)" not in tbl:
                    continue
                rec = {}
                for row in re.findall(r"<tr[^>]*>(.*?)</tr>", tbl, re.S):
                    cells = [re.sub(r"<[^>]+>|\s+", " ", c).strip()
                             for c in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", row, re.S)]
                    if len(cells) < 2:
                        continue
                    key, val = cells[0].lower(), cells[1]
                    try:
                        num = float(re.sub(r"[^0-9.]", "", val) or "nan")
                    except ValueError:
                        continue
                    if "qualified" in key:      rec["qib"] = num
                    elif "non institutional" in key: rec["nii"] = num
                    elif "retail" in key:       rec["rii"] = num
                    elif "employee" in key:     rec["emp"] = num
                    elif "total" in key:        rec["total"] = num
                if rec:
                    lab = re.sub(r"\s*\(BSE\)|\s*\(NSE\)|\s*IPO\s*$", "", label, flags=re.I)
                    key = norm_name(lab)
                    if len(key) >= 3:   # same anti-phantom floor as _ipoji_subs (fix #25)
                        out[key] = rec
                break
        except Exception:
            continue
    return out


def refresh_subscriptions():
    """Merge feeds every 15 min: Chittorgarh (exchange-sourced) wins for
       QIB/NII/Retail/Total; IPO Ji supplies the sHNI/bHNI split + finals.

       Safety rules (fix #25 — phantom-subscription incident, 2026-10-08):
       * an IPO is only ever matched while it is inside its open window
         (open_date .. close_date + 1d for late finals): an UPCOMING or
         dateless IPO can never have genuine subscription numbers;
       * the fuzzy fallback demands >=5 chars on the SHORTER side,
         so junk pool keys ('', 'JIO', 'FIRE') can no longer substring-match
         unrelated IPOs ('' in t is True for every t);
       * rows outside the window that still carry data are WIPED when they
         are upcoming/dateless (impossible data) or when they hold the exact
         phantom payload the incident spread — better blank than wrong."""
    ipos_local = rows("SELECT id, name, open_date, close_date, sub_json FROM ipos")
    if not ipos_local:
        return {"ok": True, "matched": 0}
    iji = {}
    cg = {}
    errors = []
    try:
        iji = _ipoji_subs()
    except Exception as e:
        errors.append(f"ipoji: {e}")
    try:
        cg = _chittorgarh_live_subs()
    except Exception as e:
        errors.append(f"chittorgarh: {e}")
    matched = 0
    cleared = 0
    day = ist_now().date()
    now = ist_now().isoformat(timespec="seconds")

    def _d(v):
        try:
            return date.fromisoformat((v or "")[:10])
        except ValueError:
            return None

    def _in_window(ipo):
        od = _d(ipo.get("open_date"))
        if od is None:
            return False                    # dateless rows never match
        cd = _d(ipo.get("close_date")) or (od + timedelta(days=4))
        return od <= day <= cd + timedelta(days=1)

    def _wipe(ipo):
        nonlocal cleared
        run("UPDATE ipos SET sub_json='', sub_at='' WHERE id=?", (ipo["id"],))
        cleared += 1
        schedule_backup()

    for ipo in ipos_local:
        stored = ipo.get("sub_json") or ""
        if not _in_window(ipo):
            if stored:
                od = _d(ipo.get("open_date"))
                upcoming = od is None or day < od
                phantom = False
                try:
                    sj = json.loads(stored)
                    phantom = (sj.get("src") == "iji" and sj.get("qib") == 12.68
                               and sj.get("shni") == 4.09 and sj.get("bhni") == 7.78
                               and sj.get("total") == 5.71)
                except (TypeError, ValueError):
                    pass
                if upcoming or phantom:
                    _wipe(ipo)
            continue
        t = norm_name(ipo["name"])
        def find(pool):
            hit = pool.get(t)
            if hit:
                return hit
            return next((v for k, v in pool.items()
                         if t and k and min(len(k), len(t)) >= 5
                         and (t in k or k in t)), None)
        rec_ij = find(iji) or {}
        rec_cg = find(cg) or {}
        if not rec_ij and not rec_cg:
            continue
        merged = {"qib": None, "shni": None, "bhni": None, "nii": None,
                  "rii": None, "emp": None, "others": None, "total": None,
                  "src": ("cg+iji" if rec_cg and rec_ij else "cg" if rec_cg else "iji")}
        for k in ("shni", "bhni", "emp", "others"):
            merged[k] = rec_ij.get(k)
        merged["total"] = rec_ij.get("total")   # IPOJi total = base
        for k in ("qib", "nii", "rii", "total"):
            if rec_cg.get(k) is not None:
                merged[k] = rec_cg[k]           # Chittorgarh wins when live
            elif rec_ij.get(k) is not None:
                merged[k] = rec_ij[k]
        payload = json.dumps(merged)
        if payload != (ipo.get("sub_json") or ""):
            run("UPDATE ipos SET sub_json=?, sub_at=? WHERE id=?", (payload, now, ipo["id"]))
            schedule_backup()
        matched += 1
    print(f"[sub] matched {matched}/{len(ipos_local)} cleared {cleared} (cg:{len(cg)} iji:{len(iji)})", flush=True)
    return {"ok": True, "matched": matched, "cleared": cleared,
            "chittorgarh": len(cg), "ipoji": len(iji), "errors": errors}


def _ipoji_listing_date(name: str) -> str:
    """Fetch the authoritative listing date from IPOJi's per-IPO page.
    Every page embeds JSON-LD PropertyValues for the whole IPO calendar
    (machine-readable, no fragile table scraping)."""
    slug = re.sub(r"\b(limited|ltd|private|pvt)\b", "", name.lower())
    slug = re.sub(r"[^a-z0-9]+", "-", slug).strip("-")
    for cand in (slug + "-ipo", slug):
        try:
            t = requests.get(f"https://www.ipoji.com/ipo/{cand}", headers=UA, timeout=15).text
        except Exception:
            continue
        m = re.search(r'"IPO listing date"\s*,\s*"value"\s*:\s*"(\d{4}-\d{2}-\d{2})"', t)
        if m:
            return m.group(1)
    return ""


def recover_stale_listings(limit=12):
    """Auto-heal the RESULT AWAITED stragglers: an IPO whose tentative listing
    date wasn't published when the scrapers first saw it drops off the source
    dashboards once it closes, so nothing ever back-fills listing_date and the
    chip sticks at RESULT AWAITED forever. Sweep those rows via IPOJi's
    per-IPO calendar, then let the CMP cycle pick up live prices.

    Failure cooldown: a name IPOJi can't resolve gets 5 attempts, then is
    paused for 7 days so it can't starve newer IPOs of their daily sweep."""
    t = today_str()
    stale = rows("""SELECT id, name FROM ipos
                    WHERE COALESCE(listing_date,'')='' AND COALESCE(close_date,'')<>''
                      AND close_date < ? ORDER BY close_date ASC LIMIT ?""", (t, limit))
    try:
        fails = json.loads(kv_get("ipo_recover_fails", "{}") or "{}")
    except (TypeError, ValueError):
        fails = {}
    cutoff = (ist_now().date() - timedelta(days=7)).isoformat()
    fixed = []
    changed = False
    for i in stale:
        f = fails.get(str(i["id"]))
        if f and f[0] >= 5 and f[1] >= cutoff:
            continue  # in cooldown after repeated unrecoverable failures
        ld = _ipoji_listing_date(i["name"])
        if not ld:
            fails[str(i["id"])] = [(f[0] if f else 0) + 1, t]
            changed = True
            continue
        # never clobber a date the user set meanwhile (or another writer raced in)
        run("UPDATE ipos SET listing_date=? WHERE id=? AND COALESCE(listing_date,'')=''",
            (ld, i["id"]))
        if str(i["id"]) in fails:
            del fails[str(i["id"])]
            changed = True
        fixed.append({"name": i["name"], "listing_date": ld})
    if changed:
        kv_set("ipo_recover_fails", json.dumps(fails))
    if fixed or changed:
        schedule_backup()
    return fixed


def refresh_gmp():
    """Update gmp for tracked IPOs. Returns {'matched':n,'total':n}."""
    try:
        scraped = scrape_gmp()
    except Exception as e:
        return {"ok": False, "error": str(e)}
    scraped = [s for s in scraped if s["board"] == "Mainboard" and s["name"]]
    matched = 0
    for ipo in rows("SELECT id,name,gmp,listing_date FROM ipos"):
        if ipo.get("listing_date") and today_str() > ipo["listing_date"]:
            continue  # already listed — GMP irrelevant
        tgt = norm_name(ipo["name"])
        hit = None
        for s in scraped:
            ns = norm_name(s["name"])
            if ns == tgt or (len(tgt) > 5 and (tgt in ns or ns in tgt)):
                hit = s; break
        if hit:
            # IPOJi value lands in gmp_feed (cross-check store). The displayed
            # ipos.gmp is owned by the ARTHAN engine whenever it manages the IPO
            # (single flicker-free number); otherwise the legacy feed writes it.
            run("""UPDATE ipos SET gmp_feed=?,
                   gmp=CASE WHEN mkt_json='' THEN ? ELSE gmp END WHERE id=?""",
                (hit["gmp"], hit["gmp"], ipo["id"]))
            matched += 1
    return {"ok": True, "matched": matched, "total": len(scraped)}


# --- batch #11: GMP must feel live -----------------------------------------
# The free host sleeps whenever nobody is looking at the app, so the 15-min
# scheduler effectively only runs while (and shortly after) someone uses it.
# Result the user saw: stale GMP on screen mornings/odd hours, while the same
# number on the internet had moved on. Fix is event-driven: every /api/state
# call measures how old our newest GMP evidence is; older than 12 min -> kick
# a background sweep (throttled to one per 10 min) so whoever OPENS the app is
# looking at numbers minutes-old — not at the mercy of the wall clock.
_GMP_KICK = {"at": 0.0}
_IST = timezone(timedelta(hours=5, minutes=30))


def _ist_age_seconds(ts) -> float:
    try:
        t = datetime.fromisoformat(str(ts).strip())
        if t.tzinfo is None:
            t = t.replace(tzinfo=_IST)
        return (datetime.now(_IST) - t).total_seconds()
    except (TypeError, ValueError):
        return float("inf")  # unparsable/missing -> treat as ancient


def kick_gmp_refresh(reason="open") -> bool:
    """Spawn a throttled background GMP sweep (IPO Ji cross-check + ARTHAN
    boards). Returns True when a sweep was actually started."""
    now = time.time()
    if now - _GMP_KICK["at"] < 600:
        return False
    _GMP_KICK["at"] = now

    def _bg():
        try:
            print(f"[gmp kick:{reason}] ipoji:", refresh_gmp(), flush=True)
            res = arthan.refresh_market()
            print(f"[gmp kick:{reason}] arthan:",
                  {k: res.get(k) for k in ("ok", "matched", "verified")}, flush=True)
        except Exception as e:
            print(f"[gmp kick:{reason}] error:", e, flush=True)

    threading.Thread(target=_bg, daemon=True).start()
    return True


def gmp_evidence_stale(ipos) -> bool:
    """True when the youngest GMP timestamp we hold (per-IPO mkt stamp, or the
    ARTHAN engine's own last-refresh kv) is older than ~12 minutes — i.e. a
    human looking now is likely reading last-hour's internet."""
    stamps = [i.get("mkt_at") or "" for i in ipos]
    try:
        stamps.append(json.loads(kv_get("arthan_last", "{}") or "{}").get("at", ""))
    except (TypeError, ValueError):
        pass
    newest = max((s for s in stamps if s), default="")
    return not newest or _ist_age_seconds(newest) > 12 * 60


def yahoo_price(symbol):
    """Yahoo chart quote — returns (regularMarketPrice, resolved symbol).

    fix #27: this `def` line was once lost in an edit, leaving the body below
    it orphaned (unreachable) inside gmp_evidence_stale — py_compile can't see
    that, but every CMP update then crashed on NameError('yahoo_price')."""
    r = requests.get(f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}.NS"
                     if not symbol.endswith((".NS", ".BO")) else
                     f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}",
                     headers=UA, timeout=10)
    r.raise_for_status()
    meta = r.json()["chart"]["result"][0]["meta"]
    return float(meta.get("regularMarketPrice") or 0), meta.get("symbol", symbol)


def resolve_symbol(name):
    """Best-effort: find NSE symbol from company name via Yahoo search."""

    def _search(q):
        r = requests.get("https://query1.finance.yahoo.com/v1/finance/search",
                         params={"q": q, "quotesCount": 6, "newsCount": 0, "enableFuzzyQuery": True},
                         headers=UA, timeout=10)
        r.raise_for_status()
        return [x for x in r.json().get("quotes", []) if str(x.get("symbol", "")).endswith(".NS")]

    q = re.sub(r"\b(limited|ltd|india)\b", "", name, flags=re.I).strip()
    try:
        cands = _search(q)
        # the Indian ticker often only surfaces for the FULL company name —
        # e.g. "LEAP" returns US/HK noise, "LEAP India" returns LEAPIND.NS
        if not cands and q.lower() != name.strip().lower():
            cands = _search(name.strip()) or cands
        tgt = norm_name(name)
        for c in cands:
            cn = norm_name(c.get("shortname") or c.get("longname") or c.get("symbol", ""))
            if cn == tgt or (tgt and (tgt in cn or cn in tgt)):
                return c["symbol"].replace(".NS", "")
        # fix #27: NEVER blind-accept the fuzzy top hit — "Bonfiglioli
        # Transmissions" got pinned to DHOOTTRANS this way. A wrong symbol is
        # far worse than none (silent wrong CMP); unresolved stays manual.
        if cands:
            print(f"[symbol] no name match for '{name}' — rejected candidates: "
                  + ", ".join(c.get("symbol", "?") for c in cands[:6]), flush=True)
        return ""
    except Exception:
        return ""


def fetch_cmp_for(ipo):
    """Resolve symbol if needed, fetch CMP, persist. Returns (cmp, symbol, err)."""
    sym = (ipo.get("symbol") or "").strip()
    if not sym:
        sym = resolve_symbol(ipo["name"])
        if sym:
            run("UPDATE ipos SET symbol=? WHERE id=?", (sym, ipo["id"]))
    if not sym:
        return 0, "", "could not resolve NSE symbol — set it manually in Edit IPO"
    try:
        price, _ = yahoo_price(sym)
    except Exception as e:
        return 0, sym, str(e)
    if price:
        run("UPDATE ipos SET cmp=?, cmp_at=datetime('now') WHERE id=?", (price, ipo["id"]))
    return price, sym, ""


def refresh_listing_cmps():
    """Auto-refresh CMP for IPOs listed today or recently (keeps P&L live)."""
    t = today_str()
    due = rows("""SELECT * FROM ipos WHERE listing_date<>'' AND listing_date<=?
                  AND date(listing_date)>=date(?, '-14 day')""", (t, t))
    out = []
    for ipo in due:
        cmp_, sym, err = fetch_cmp_for(ipo)
        if cmp_:
            out.append({"name": ipo["name"], "cmp": cmp_, "symbol": sym})
    return out


_alert_seen = set()


def compute_alerts():
    t = today_str()
    alerts = []
    ipos = rows("SELECT * FROM ipos")
    apps = rows("""SELECT a.*, ac.holder, ac.auth_mode FROM applications a
                   JOIN accounts ac ON ac.id=a.account_id WHERE a.applied=1""")
    nm = {i["id"]: i for i in ipos}
    # fix #29: a flipped core toggle must never be invisible again — the
    # "allotment results" pref was OFF for days and the only evidence was
    # silence. Drawer card (sev med = never pushed, so this can't nag).
    try:
        if not push_prefs().get("allotment", True):
            alerts.append({"sev": "med", "kind": "prefs", "ipo_id": 0,
                           "title": "Allotment news is muted (wins still push)",
                           "detail": "'No-allotment' messages are OFF in 🔔 settings — tap it to turn back on"})
    except Exception:
        pass
    # partner UPI map for mandate nudges: when the pending mandate sits on the
    # PARTNER's UPI ID, the reminder must say whom to ping (fix #13)
    try:
        _pfrs, _pvpa, _pal, _ = _partner_maps()
        _pfname = {f["id"]: f["name"] for f in _pfrs}
    except Exception:
        _pvpa, _pal, _pfname = {}, {}, {}
    for a in apps:
        ipo = nm.get(a["ipo_id"])
        if not ipo:
            continue
        in_window = (ipo.get("open_date") or "9999") <= t <= (ipo.get("close_date") or "")
        if a["mandate_status"] == "pending" and in_window:
            _pf = _partner_fid(_pvpa, _pal, a.get("upi"), ipo)
            partner_tag = f" • on {_pfname[_pf]}'s UPI — ask him to approve" if _pf in _pfname else ""
            alerts.append({"sev": "high", "kind": "mandate", "ipo_id": ipo["id"],
                           "title": "UPI mandate pending",
                           "detail": f"{a['holder']} — {ipo['name']} • ₹{a['amount']:,.0f}{partner_tag}"})
        if a["allotment"] == "not_allotted" and a["refund"] == "pending":
            alerts.append({"sev": "med", "kind": "refund", "ipo_id": ipo["id"],
                           "title": "Refund/unblock pending",
                           "detail": f"{a['holder']} — {ipo['name']} • ₹{a['amount']:,.0f}"})
    for ipo in ipos:
        st = ipo_status(ipo)
        # fix #45 — this card read "Allotment check due" (sev HIGH) for ANY
        # IPO with an unanswered row, and shouted at the same volume for results
        # that were months old. Two problems: 10 of his IPOs (Knack, Kusumgar,
        # Caliber, Indo-MIM, Molbio, Milky Mist, Shiprocket, Gaja, Skyways,
        # Karamtara — 75 rows) sat in the drawer as high-severity items forever,
        # and once the sweep gave up on them (SWEEP_DAYS) they went INVISIBLE
        # instead — the rows still looked 'pending' with nothing saying why.
        # Now: fresh and actionable = HIGH. Past the retry window = LOW hygiene
        # note that says plainly "confirm on Groww". Nothing is silently dropped.
        anchor = ipo.get("allotment_date") or ""
        pending_n = sum(1 for a in apps
                        if a["ipo_id"] == ipo["id"] and a["allotment"] == "pending")
        if anchor and anchor <= t and pending_n:
            # NOTE: deliberately NOT gated on st == "result_pending". ipo_status()
            # reports "allotment_done" for an issue whose allotment date has
            # passed with nothing decided, so the day AFTER allotment an
            # unanswered IPO used to stop being flagged at all — even while the
            # sweep was still retrying it for ten days. Freshness is what decides
            # urgency, exactly like the sweep.
            if _within_days(anchor, STALE_VERDICT_DAYS):
                alerts.append({"sev": "high", "kind": "allotment", "ipo_id": ipo["id"],
                               "title": f"Allotment check due: {ipo['name']}",
                               "detail": f"{pending_n} application(s) still pending — run auto-check ({ipo['registrar']})"})
            elif not _within_days(anchor, SWEEP_DAYS):
                alerts.append({"sev": "low", "kind": "stale_verdict", "ipo_id": ipo["id"],
                               "title": f"Unconfirmed result: {ipo['name']}",
                               "detail": f"{pending_n} row(s) unanswered since {anchor} — auto-retry "
                                         f"stopped after {SWEEP_DAYS} days. Confirm on Groww, then clear "
                                         f"it from the IPO row (nothing is deleted)"})
        if ipo.get("listing_date") == t:
            open_pos = [a for a in apps if a["ipo_id"] == ipo["id"] and a["allotment"] == "allotted"
                        and (a["allotted_qty"] or 0) > (a["sell_qty"] or 0)]
            alerts.append({"sev": "high", "kind": "listing", "ipo_id": ipo["id"],
                           "title": f"🔔 {ipo['name']} lists today",
                           # keep detail STABLE (no CMP) — a changing detail makes
                           # the dedupe key change and re-pushes every CMP tick
                           "detail": "Opens ~10 AM — CMP auto-updates in the app" +
                                     (f" • open positions in {len(open_pos)} account(s)" if open_pos else "")})
            tpin = sorted({a["holder"] for a in open_pos if (a.get("auth_mode") or "") == "TPIN"})
            if tpin:
                alerts.append({"sev": "high", "kind": "tpin", "ipo_id": ipo["id"],
                               "title": "CDSL TPIN authorization needed to sell today",
                               "detail": f"{ipo['name']}: {', '.join(tpin)}"})
        # listing tomorrow → prep hint for GMP vs allocation
        if ipo.get("listing_date") and ipo["listing_date"] > t:
            delta = (date.fromisoformat(ipo["listing_date"]) - date.fromisoformat(t)).days
            if delta == 1:
                alerts.append({"sev": "info", "kind": "listing_soon", "ipo_id": ipo["id"],
                               "title": f"{ipo['name']} lists tomorrow",
                               "detail": f"GMP ₹{ipo['gmp'] or 0} • ensure DDPI/TPIN ready on allotted accounts"})
    # data-quality findings from the ARTHAN market engine (last 24 h only, newest 6)
    try:
        cutoff = (ist_now() - timedelta(hours=24)).isoformat(timespec="seconds")
        issues = [x for x in json.loads(kv_get("market_issues", "[]") or "[]")
                  if x.get("at", "") >= cutoff][-6:]
        for x in issues:
            alerts.append({"sev": x.get("sev", "med"), "kind": "data_check",
                           "title": x["title"], "detail": x["detail"]})
    except Exception:
        pass
    return alerts


def sync_live_ipos():
    """Merge scraped IPOs into DB by fuzzy name. Returns summary dict."""
    summary = {"fetched": 0, "added": 0, "updated": 0, "errors": []}
    scraped = []
    try:
        scraped = scrape_chittorgarh()
        summary["fetched"] = len(scraped)
    except Exception as e:
        summary["errors"].append(f"Chittorgarh: {e}")
    existing = rows("SELECT * FROM ipos")
    for s in scraped:
        tgt = norm_name(s["name"])
        if not tgt:
            continue
        hit = None
        for e in existing:
            ne = norm_name(e["name"])
            if ne == tgt or (len(tgt) > 6 and (tgt in ne or ne in tgt)):
                hit = e; break
        if hit:
            # keep live data fresh: dates/price/lot can shift (postponements,
            # price-band fixes) — refresh changed fields until the IPO lists;
            # never touch an already-listed IPO's history
            upd = {}
            STATUS_FROZEN = ipo_status(hit) == "listed"
            for f in ("open_date", "close_date", "allotment_date", "listing_date",
                      "price_min", "price_max", "lot_size"):
                nv = s.get(f)
                if not nv:
                    continue
                if not hit.get(f):
                    upd[f] = nv                        # fill empties as before
                elif not STATUS_FROZEN and str(nv) != str(hit.get(f) or ""):
                    upd[f] = nv                        # correct stale values
            if s.get("gmp"):
                upd["gmp"] = s["gmp"]
            if hit.get("registrar") in ("Other", "") and s.get("registrar") not in ("Other", ""):
                upd["registrar"] = s["registrar"]
            if upd:
                sets = ",".join(f"{k}=?" for k in upd)
                run(f"UPDATE ipos SET {sets} WHERE id=?", (*upd.values(), hit["id"]))
                summary["updated"] += 1
        else:
            last_id = run("""INSERT INTO ipos(name,registrar,open_date,close_date,price_min,price_max,
                   lot_size,allotment_date,listing_date,board,gmp,source)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,'live')""",
                (s["name"], s.get("registrar", "Other"), s.get("open_date", ""), s.get("close_date", ""),
                 s.get("price_min", 0), s.get("price_max", 0), s.get("lot_size", 0),
                 s.get("allotment_date", ""), s.get("listing_date", ""), "Mainboard", s.get("gmp", 0)))
            summary["added"] += 1
            # fix #33: a row inserted during this same run was invisible to the
            # matcher (the snapshot was taken before the loop), so one scrape
            # listing an IPO twice created duplicates — Sonaselection 97/98.
            existing.append(rows("SELECT * FROM ipos WHERE id=?", (last_id,))[0])
    try:
        summary["listings_recovered"] = recover_stale_listings()
    except Exception as e:
        summary["listings_recovered"] = f"skipped ({e})"
    return summary


# ----------------------------------------------------------------------------
# FastAPI app
# ----------------------------------------------------------------------------

app = FastAPI(title="IPO Command Center")
app.mount("/static", StaticFiles(directory=BASE / "static"), name="static")


# ----------------------------------------------------------------------------
# simple passcode gate (protects PAN/account data on the public tunnel)
# ----------------------------------------------------------------------------

CONF_FILE = DATA / "config.json"
if CONF_FILE.exists():
    CONF = json.loads(CONF_FILE.read_text())
else:
    CONF = {"passcode": "812627"}
    try:
        CONF_FILE.write_text(json.dumps(CONF))
    except Exception:
        pass  # ephemeral filesystems (e.g. Render free) — env/default still work

_ENV_PASSCODE = os.environ.get("PASSCODE", "").strip()


def _passcode() -> str:
    """Resolution: PASSCODE env (ops-pinned) > kv (user-changed via app, backed
    up to GitHub so it survives redeploys) > config file/default."""
    if _ENV_PASSCODE:
        return _ENV_PASSCODE
    try:
        k = kv_get("app_passcode")
        if k:
            return k
    except Exception:
        pass
    return CONF["passcode"]


def _auth_token() -> str:
    return hashlib.sha256((_passcode() + "-ipo-center").encode()).hexdigest()[:48]


# --- sliding sessions with server-side auto-lock ---------------------------
# The auth cookie is a RANDOM token (never derived from the passcode, so there
# is nothing to brute-force), remembered in memory with a last-activity stamp.
# If no request touches the session for SESS_TTL seconds, it is dead — that is
# the auto-lock: the app stops sending requests the moment it is closed (its
# heartbeat only runs while visible), so the lock engages ~5 min after closing.
# In-memory on purpose: a host restart simply asks for one unlock (1 tap with
# fingerprint) instead of trusting year-old cookies.
SESS_TTL = 300          # 5 minutes of no activity -> locked
SESS_MAX = 12           # phone + desktop + a few spares; oldest evicted
_sessions = {}          # token -> last activity epoch (hot cache)
SESS_KV = "auth_sessions"   # fix #30: sha256(token) -> ts, survives a redeploy


def _sess_hash(tok: str) -> str:
    return hashlib.sha256((tok or "").encode()).hexdigest()


def _sess_store() -> dict:
    """Durable half of the session table. Holds HASHES only, so the token can
    never be replayed from the GitHub backup branch."""
    try:
        d = json.loads(kv_get(SESS_KV, "{}") or "{}")
        return d if isinstance(d, dict) else {}
    except (TypeError, ValueError):
        return {}


def _sess_persist(store: dict):
    now = time.time()
    keep = {h: ts for h, ts in store.items() if now - float(ts) <= SESS_TTL}
    if len(keep) > SESS_MAX:                       # same cap as the hot cache
        keep = dict(sorted(keep.items(), key=lambda kv: kv[1])[-SESS_MAX:])
    kv_set(SESS_KV, json.dumps(keep))


def _sess_new() -> str:
    tok = secrets.token_urlsafe(32)
    now = time.time()
    if len(_sessions) >= SESS_MAX:
        for t, _ in sorted(_sessions.items(), key=lambda kv: kv[1])[:SESS_MAX // 2]:
            _sessions.pop(t, None)
    _sessions[tok] = now
    st = _sess_store()
    st[_sess_hash(tok)] = now
    _sess_persist(st)
    # the durable copy only survives a redeploy if it LEAVES this box: Render
    # hands every deploy a fresh container with no SQLite file, and boot
    # restores from the GitHub backup branch. /api/unlock is deliberately
    # excluded from backup scheduling, so the session write must ask itself.
    try:
        schedule_backup()
    except Exception:
        pass
    return tok


def _sess_ok(tok: str) -> bool:
    if not tok:
        return False
    now = time.time()
    ts = _sessions.get(tok)
    if ts is None:
        # fix #30: a redeploy used to wipe every session, so each deploy forced
        # an unlock (and a flaky fingerprint prompt read as "app is not
        # opening"). Rehydrate from the durable store instead.
        ts = _sess_store().get(_sess_hash(tok))
        if ts is None:
            return False
        _sessions[tok] = float(ts)
    if now - float(ts) > SESS_TTL:
        _sess_kill(tok)
        return False
    if now - float(ts) >= 60:          # slide: any activity resets the clock;
        st = _sess_store()             # the durable copy follows at most 1/min
        st[_sess_hash(tok)] = now
        _sess_persist(st)
    _sessions[tok] = now
    return True


def _sess_kill(tok: str):
    _sessions.pop(tok or "", None)
    if tok:
        st = _sess_store()
        if st.pop(_sess_hash(tok), None) is not None:
            _sess_persist(st)


UNLOCK_HTML = r"""<!DOCTYPE html><html><head><script>try{if(localStorage.getItem("ic-theme")==="light")document.documentElement.dataset.theme="light";}catch(_){}</script><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>IPO Center — Unlock</title>
<style>
:root{color-scheme:dark;--bg:#070d14;--card:#0f1824;--line:#1e2d3e;--txt:#e9eff6;--mut:#8fa3b8;--acc:#14b8a6;--acc2:#2dd4bf;--gold:#e3b23c;--input:#0b1420;--red:#f87171;
--glow:radial-gradient(1200px 620px at 72% -12%,rgba(20,184,166,.09),transparent 62%);--ring:0 0 0 3px rgba(20,184,166,.28);--ease:cubic-bezier(.2,.7,.3,1)}
:root[data-theme=light]{color-scheme:light;--bg:#f2f6f7;--card:#ffffff;--line:#dae3e8;--txt:#13212d;--mut:#5b7181;--acc:#0d9488;--acc2:#14b8a6;--gold:#a97e14;--input:#f3f7f8;--red:#dc2626;
--glow:radial-gradient(1200px 620px at 72% -12%,rgba(13,148,136,.06),transparent 62%);--ring:0 0 0 3px rgba(13,148,136,.22)}
*{box-sizing:border-box;margin:0;padding:0}
body{background:var(--bg);background-image:var(--glow);background-attachment:fixed;color:var(--txt);
font-family:system-ui,-apple-system,'Segoe UI',Roboto,Arial,sans-serif;display:flex;align-items:center;justify-content:center;
min-height:100vh;-webkit-font-smoothing:antialiased;padding:20px}
.box{background:var(--card);border:1px solid var(--line);border-radius:22px;padding:36px 30px;text-align:center;max-width:350px;width:100%;
box-shadow:inset 0 1px 0 rgba(255,255,255,.03),0 18px 48px rgba(0,0,0,.45);animation:pop .3s var(--ease)}
@keyframes pop{from{opacity:0;transform:scale(.96) translateY(8px)}to{opacity:1;transform:none}}
.mark{width:62px;height:62px;margin:0 auto 4px;border-radius:17px;display:flex;align-items:center;justify-content:center;font-size:30px;
background:linear-gradient(140deg,rgba(20,184,166,.28),rgba(227,178,60,.14));border:1px solid rgba(20,184,166,.45);
box-shadow:0 0 0 6px rgba(20,184,166,.07)}
h2{font-size:18px;font-weight:800;letter-spacing:-.2px;margin:12px 0 4px}
h2 span{background:linear-gradient(100deg,var(--gold),#f2cd6b);-webkit-background-clip:text;background-clip:text;color:transparent}
.sub{color:var(--mut);font-size:12.5px;line-height:1.55}
input{background:var(--input);border:1px solid var(--line);color:var(--txt);border-radius:13px;padding:14px;font-size:21px;width:100%;
text-align:center;letter-spacing:9px;margin:16px 0 12px;transition:border-color .16s var(--ease),box-shadow .16s var(--ease);
font-variant-numeric:tabular-nums}
input:focus{outline:none;border-color:var(--acc);box-shadow:var(--ring)}
button{background:linear-gradient(135deg,var(--acc),var(--acc2));border:none;color:#fff;border-radius:12px;padding:13px;width:100%;
font-size:15px;font-weight:700;letter-spacing:.2px;cursor:pointer;box-shadow:0 2px 10px rgba(20,184,166,.3);
transition:filter .16s var(--ease),transform .12s var(--ease)}
button:hover{filter:brightness(1.07)}
button:active{transform:scale(.97)}
button:focus-visible{outline:none;box-shadow:var(--ring)}
.err{color:var(--red);font-size:12.5px;min-height:18px;margin-top:10px;font-weight:600}
.hint{color:var(--mut);font-size:11px;margin-top:14px;line-height:1.55}</style></head><body>
<div class="box"><div class="mark">📈</div><h2>IPO <span>Command Center</span></h2>
<p class="sub">Enter your 6-digit passcode<br><span style="opacity:.8">Auto-locks 5 minutes after you close the app</span></p>
<input id="c" type="password" inputmode="numeric" maxlength="6" autocomplete="off" autofocus>
<button onclick="go()">Unlock</button>
<button id="fp" style="display:none;background:transparent;border:1px solid var(--acc);color:var(--acc2);margin-top:10px;box-shadow:none" onclick="fp()">👆 Unlock with fingerprint</button><div class="err" id="e"></div>
<p class="hint">Forgot it? If you set a PASSCODE in your hosting dashboard, change it there. Otherwise check the hosting logs for the line "FIRST-RUN PASSCODE".</p></div>
<script>
const go=async()=>{const r=await fetch('/api/unlock',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({code:document.getElementById('c').value})});
if(r.ok)location.href='/';else{let m='Wrong passcode — try again';try{const j=await r.json();if(j.detail)m=j.detail;}catch(_){}document.getElementById('e').textContent=m;}};
document.getElementById('c').addEventListener('keydown',e=>{if(e.key==='Enter')go()});
const b64d=s=>{const p=atob(s.replace(/-/g,'+').replace(/_/g,'/'));const a=new Uint8Array(p.length);for(let i=0;i<p.length;i++)a[i]=p.charCodeAt(i);return a.buffer;};
const b64e=b=>btoa(String.fromCharCode(...new Uint8Array(b))).replace(/\+/g,'-').replace(/\//g,'_').replace(/=+$/,'');
fetch('/api/webauthn/status').then(r=>r.json()).then(j=>{if(j.enabled)document.getElementById('fp').style.display='block';}).catch(()=>{});
const fp=async()=>{try{
  const o=await (await fetch('/api/webauthn/login/options',{method:'POST'})).json();
  o.challenge=b64d(o.challenge);o.allowCredentials=(o.allowCredentials||[]).map(c=>({type:c.type,id:b64d(c.id)}));
  const a=await navigator.credentials.get({publicKey:o});
  const r=await fetch('/api/webauthn/login/verify',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({id:a.id,clientDataJSON:b64e(a.response.clientDataJSON),authenticatorData:b64e(a.response.authenticatorData),signature:b64e(a.response.signature)})});
  if(r.ok)location.href='/';else document.getElementById('e').textContent='Fingerprint not recognized — use passcode';
}catch(_){document.getElementById('e').textContent='Fingerprint cancelled — use passcode';}};
</script></body></html>"""

PUBLIC_PATHS = {"/manifest.json", "/sw.js", "/favicon.ico", "/api/unlock", "/healthz",
                "/api/webauthn/status", "/api/webauthn/login/options",
                "/api/webauthn/login/verify"}


def _authed(req) -> bool:
    return _sess_ok(req.cookies.get("ipo_auth") or "")


# --- forged-cookie brake: the auth token is derivable from the 6-digit
#     passcode in principle, so guessing cookies must be throttled too, not
#     just /api/unlock. Only requests that PRESENT a wrong cookie count (normal
#     logged-out browsing sends no cookie at all and is never punished).
_cookie_fails = {}   # ip -> [timestamps]
_cookie_until = {}   # ip -> locked-until epoch
_gcookie_fails = []  # global rolling window (rotating-IP attackers)


def _cookie_brake(ip: str) -> bool:
    """Return True when this IP/global context is locked out for cookie guessing."""
    now = time.time()
    _gcookie_fails[:] = [t for t in _gcookie_fails if now - t < 600]
    if len(_gcookie_fails) >= 2000:
        return True
    if now < _cookie_until.get(ip, 0):
        return True
    fails = [t for t in _cookie_fails.get(ip, []) if now - t < 600]
    fails.append(now)
    _cookie_fails[ip] = fails
    _gcookie_fails.append(now)
    if len(fails) >= 200:
        _cookie_until[ip] = now + 600
        _cookie_fails.pop(ip, None)
        return True
    return False


@app.middleware("http")
async def passcode_gate(request, call_next):
    p = request.url.path
    if p in PUBLIC_PATHS or p.startswith("/static"):
        return await call_next(request)
    if p.startswith("/bs/"):
        # the assisted Bigshare page + its proxy carry account PANs — same
        # session gate as the rest of the app; assets/XHR just get a 401
        if _authed(request):
            return await call_next(request)
        if request.cookies.get("ipo_auth") and _cookie_brake(_client_ip(request)):
            return JSONResponse({"ok": False, "error": "too many tries — wait 10 minutes"},
                                status_code=429)
        if p.startswith("/bs/p/"):
            return JSONResponse({"ok": False, "error": "locked"}, status_code=401)
        return HTMLResponse(UNLOCK_HTML)
    if p.startswith("/assist/"):
        # assisted KFin/MUFG one-tap pages hold PANs + verdict controls too —
        # exact same session wall as /bs/ (their /api/assist/query data call is
        # already covered by the "/api" branch below)
        if _authed(request):
            return await call_next(request)
        if request.cookies.get("ipo_auth") and _cookie_brake(_client_ip(request)):
            return JSONResponse({"ok": False, "error": "too many tries — wait 10 minutes"},
                                status_code=429)
        return HTMLResponse(UNLOCK_HTML)
    if p == "/" or p.startswith("/api"):
        if _authed(request):
            resp = await call_next(request)
            if (request.method in ("POST", "PUT", "DELETE") and resp.status_code < 400
                    and p not in ("/api/unlock", "/api/backup", "/api/ping")):
                try:
                    schedule_backup()
                except Exception:
                    pass
            return resp
        if request.cookies.get("ipo_auth") and _cookie_brake(_client_ip(request)):
            return JSONResponse({"ok": False, "error": "too many tries — wait 10 minutes"},
                                status_code=429)
        if p.startswith("/api"):
            return JSONResponse({"ok": False, "error": "locked"}, status_code=401)
        return HTMLResponse(UNLOCK_HTML)
    return await call_next(request)


@app.middleware("http")
async def security_headers(request, call_next):
    """Baseline web hardening on every response. The app is all inline
    JS/CSS (single-file UI), so CSP keeps 'unsafe-inline' but still blocks
    external script loads, exfil to other origins, objects and framing."""
    resp = await call_next(request)
    resp.headers.setdefault("X-Content-Type-Options", "nosniff")
    resp.headers.setdefault("Referrer-Policy", "no-referrer")
    resp.headers.setdefault("X-Frame-Options", "DENY")
    resp.headers.setdefault(
        "Content-Security-Policy",
        "default-src 'self'; script-src 'self' 'unsafe-inline'; "
        "style-src 'self' 'unsafe-inline'; img-src 'self' data:; "
        "connect-src 'self'; font-src 'self' data:; object-src 'none'; "
        "base-uri 'self'; frame-ancestors 'none'; form-action 'self'")
    if request.url.path.startswith("/bs/"):
        # the proxied Bigshare page pulls its own jQuery/fonts/icons from
        # public CDNs and loads the captcha as a data: image — allow https:
        resp.headers["Content-Security-Policy"] = (
            "default-src 'self'; script-src 'self' 'unsafe-inline' https:; "
            "style-src 'self' 'unsafe-inline' https:; img-src 'self' data: https:; "
            "connect-src 'self'; font-src 'self' data: https:; "
            "object-src 'none'; base-uri 'self'")
    return resp


# --- unlock rate limiting: 5 wrong tries -> locked for 5 minutes (per IP),
#     plus a global brake (40 wrong tries in 10 min from anywhere -> 5-min global
#     lock) so rotating IPs can't brute force the passcode either ---
_unlock_fails = {}   # ip -> [timestamps of recent wrong attempts]
_unlock_until = {}   # ip -> locked-until epoch
_global_fails = []   # all wrong attempts, rolling
_global_until = 0.0


def _client_ip(request):
    # Render's edge APPENDS the real client IP to X-Forwarded-For, so the LAST
    # entry is the trustworthy one — the FIRST entry is whatever the caller
    # claimed (spoofable, which used to make per-IP rate limits meaningless).
    fwd = request.headers.get("x-forwarded-for", "")
    if fwd:
        parts = [p.strip() for p in fwd.split(",") if p.strip()]
        if parts:
            return parts[-1]
    return request.client.host if request.client else "?"


# ---------------------------------------------------------------------------
# Bigshare assisted manual check.
# Since the Sep-2026 redesign Bigshare's search needs NO captcha at all (their
# own JS says so; the payload carries no captcha fields), so this page is now
# nearly one-tap: /bs/open serves the registrar's REAL page through us —
# same-origin so its search AJAX keeps working — with the company, selection
# type and PAN/BO-ID already filled in. The user just taps SEARCH, then sends
# the verdict back with one more tap. Everything the page needs (assets,
# Data.aspx/FetchIpodetails) flows through /bs/p/... which forwards to
# Bigshare, so their cookies/rate-limits behave exactly like a direct visit.
# We save the typing — never the human decision.
# ---------------------------------------------------------------------------
BS_ORIGIN = "https://ipo.bigshareonline.com"
BS_PAGE = BS_ORIGIN + "/ipo_status.html"
_BS_BAD = re.compile(r"[^A-Za-z0-9._~/%-]")


def _bs_esc(s: str) -> str:
    return str(s).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _bs_rewrite_cookie(sc: str) -> str:
    """Re-scope an upstream Set-Cookie to our origin so the browser returns it
    only under /bs (and the proxy then forwards it to Bigshare)."""
    parts = [p.strip() for p in sc.split(";")
             if p.strip() and not p.strip().lower().startswith(("domain=", "path=", "samesite"))]
    parts.append("Path=/bs")
    parts.append("SameSite=Lax")
    return "; ".join(parts)


def _bs_set_cookies(resp, upstream) -> None:
    try:
        raw = upstream.raw.headers.getlist("set-cookie")
    except Exception:
        raw = []
    if not raw:  # fallback when raw headers are unavailable (mocks/tests)
        try:
            raw = [f"{k}={v}" for k, v in upstream.cookies.items()]
        except Exception:
            raw = []
    for sc in raw:
        resp.raw_headers.append((b"set-cookie", _bs_rewrite_cookie(sc).encode()))


def _bs_company_options(html: str):
    m = re.search(r'<select id="ddlCompany">(.*?)</select>', html, re.S)
    if not m:
        return []
    return [{"id": v, "name": n.strip()} for v, n in
            re.findall(r'<option value="(\d+)">([^<]+)</option>', m.group(1))]


def _bs_match_company(options, ipo):
    if ipo.get("registrar_ref"):
        hit = next((c for c in options if c["id"] == str(ipo["registrar_ref"]).strip()), None)
        if hit:
            return hit
    target = norm_name(ipo["name"])
    for c in options:
        if norm_name(c["name"]) == target:
            return c
    for c in options:
        n = norm_name(c["name"])
        if target and (target in n or n in target):
            return c
    return None


# Injected at the end of the proxied page: waits for the company list, selects
# our IPO, picks PAN (or BO ID) mode, fills the value and pins a guidance bar.
# Pure vanilla JS — jQuery may lag behind. No captcha exists here anymore.
_BS_FILL_SCRIPT = """<script>(function(){
var F=window.__BSFILL__||{},tries=0;
function bar(html){var d=document.getElementById('ipoassistbar');
if(!d){d=document.createElement('div');d.id='ipoassistbar';
d.style.cssText='position:fixed;left:8px;right:8px;bottom:8px;z-index:2147483000;background:#0f1824;color:#e9eff6;border:1px solid #14b8a6;border-radius:12px;padding:12px 40px 12px 14px;font:14px/1.55 system-ui,sans-serif;box-shadow:0 8px 30px rgba(0,0,0,.55)';
var x=document.createElement('button');x.textContent='\\u2715';
x.style.cssText='position:absolute;top:8px;right:10px;background:none;border:0;color:#8fa3b8;font-size:17px;cursor:pointer';
x.onclick=function(){d.remove();};
var s=document.createElement('span');d.appendChild(s);d.appendChild(x);
var m=document.createElement('button');m.textContent='▾';m.title='shrink / expand';
m.style.cssText='position:absolute;top:8px;right:32px;background:none;border:0;color:#8fa3b8;font-size:17px;cursor:pointer';
m.onclick=function(){var sp=d.querySelector('span');var w=document.getElementById('ipoassist-mark');
  if(d.dataset.min){delete d.dataset.min;sp.style.display='';if(w)w.style.display='';}
  else{d.dataset.min='1';sp.style.display='none';if(w)w.style.display='none';}};
d.appendChild(m);
(document.body||document.documentElement).appendChild(d);}
d.querySelector('span').innerHTML=html;}
// fix #22: Bigshare removed the captcha entirely — no picture to babysit.
// The value boxes (#PanNumber / #CDSLContent / #dp_sec / #ApplicationNo) start
// display:none and their page only reveals them via jQuery change handlers.
// We never rely on that: syncVis() mirrors the same show/hide matrix in plain
// JS, called after every fill AND on any manual dropdown change.
function syncVis(){var hd=function(id,on){var z=document.getElementById(id);if(z)z.style.display=on?'':'none';};
 var v='';try{v=(document.getElementById('SelectionType')||{}).value||'';}catch(e){}
 var t2='';try{t2=(document.getElementById('ddlType')||{}).value||'';}catch(e){}
 hd('PanNumber',v==='PN');hd('ApplicationNo',v==='AP');hd('BeneficiaryId',v==='BN');
 hd('CDSLContent',v==='BN'&&t2==='CDSL');hd('dp_sec',v==='BN'&&t2==='NSDL');}
// SEARCH: ONE code path for everyone, bound in the capture phase. Their own
// handler lives inside jQuery — and on this user's devices that dependency has
// failed in three different ways (dead button; the old "self-heal" guard
// silently reloading the page mid-tap; CDN stalls). We stop any other handler
// and run the exact same request contract ourselves.
(function(){var bs0=document.getElementById('btn_Search');
if(bs0){bs0.addEventListener('click',function(e){
  if(e.preventDefault)e.preventDefault();
  if(e.stopImmediatePropagation)e.stopImmediatePropagation();
  liteSearch();
},true);}})();
// The guidance bar is fixed at the bottom — without padding it literally COVERS
// the result table's last rows on short screens. Give the page scroll room.
setTimeout(function(){try{document.body.style.paddingBottom='150px';}catch(e){}},500);
// The result panel starts as an empty wireframe of labels — it must stay hidden
// until a REAL result lands (their jQuery / our liteSearch both re-show it);
// leaving it visible reads like a broken static page.
setTimeout(function(){try{var dp=document.getElementById('dPrint');
  if(dp&&!dp.textContent.match(/NON|ALLOTED|[0-9]{3,}/))dp.style.display='none';}catch(e){}},600);
function go(){var sel=document.getElementById('ddlCompany');
if(!sel){if(++tries<60)setTimeout(go,300);return;}
if((sel.options||[]).length<2){if(++tries<60)setTimeout(go,300);return;}
var okCo=false;
if(F.companyId){sel.value=F.companyId;okCo=(sel.value===F.companyId);}
if(!okCo&&F.companyName){var toks=String(F.companyName).toUpperCase().split(/[^A-Z0-9]+/).filter(function(w){return w.length>3});
for(var i=0;i<sel.options.length;i++){var t=(sel.options[i].text||'').toUpperCase();
if(toks.length&&toks.every(function(w){return t.indexOf(w)>=0})){sel.selectedIndex=i;okCo=true;break;}}}
try{sel.dispatchEvent(new Event('change',{bubbles:true}));}catch(e){}
var st=document.getElementById('SelectionType');
if(st&&F.selType){st.value=F.selType;try{st.dispatchEvent(new Event('change',{bubbles:true}));}catch(e){}}
var f2='';
if(F.selType==='PN'&&F.pan){var p=document.getElementById('txtpan');if(p){p.value=F.pan;f2='PAN <b>'+F.pan+'</b> filled';}}
else if(F.selType==='BN'&&F.cdsl){var ty=document.getElementById('ddlType');if(ty){ty.value='CDSL';try{ty.dispatchEvent(new Event('change',{bubbles:true}));}catch(e){}}
var c=document.getElementById('txtcsdl');if(c){c.value=F.cdsl;f2='BO ID <b>'+F.cdsl+'</b> filled';}}
try{syncVis();}catch(e){}
var co=sel.options[sel.selectedIndex]?sel.options[sel.selectedIndex].text:'';
bar((okCo?'\u2705 <b>'+co+'</b> selected':'\u26A0 <b>'+(F.companyName||'')+'</b> is <b>not in Bigshare\u2019s dropdown yet</b> — their list shows only <b>'+Math.max(0,(sel.options||[]).length-1)+'</b> live issue(s) right now. Allotment pages usually flip late in the evening — nothing is broken, recheck later tonight. The app\u2019s auto-check also keeps polling the registrar.')
+'<br>'+(f2?f2+' for <b>'+(F.accName||'')+'</b>.':'No PAN/BO ID stored for <b>'+(F.accName||'')+'</b> \u2014 type it yourself.')
+'<br><b>No captcha needed here anymore</b> \\ud83c\\udf89 company and PAN are already filled; just tap <b>SEARCH</b>.');
// once a result (or the "No Record" popup) is on screen, offer the one-tap verdict
var poll=setInterval(function(){
var dp=document.getElementById('dPrint');
var shown=dp&&dp.offsetHeight>0&&dp.offsetParent!==null;
var noRec=/No Record Found/i.test(document.body.innerText||'');
if(shown||noRec){clearInterval(poll);offerVerdict();}
},800);
setTimeout(function(){clearInterval(poll);},180000);}
if(document.readyState==='loading'){document.addEventListener('DOMContentLoaded',go);}else{go();}
function offerVerdict(){
var d=document.getElementById('ipoassistbar');if(!d)return;
if(document.getElementById('ipoassist-mark'))return;
var w=document.createElement('div');w.id='ipoassist-mark';
w.style.cssText='margin-top:9px;display:flex;gap:6px;flex-wrap:wrap';
bar('Result is on screen \u2014 send it back with ONE tap:');
var a=document.createElement('button');a.textContent='\u2705 Mark ALLOTTED';
var n=document.createElement('button');n.textContent='\u274C Mark NOT allotted';
[a,n].forEach(function(b){b.style.cssText='flex:1;min-width:130px;background:#14b8a6;color:#04110d;border:0;border-radius:9px;padding:10px;font-weight:700;font-size:13px;cursor:pointer'});
n.style.background='#f87171';n.style.color='#1d0505';
a.onclick=function(){saveVerdict(true)};n.onclick=function(){saveVerdict(false)};
w.appendChild(a);w.appendChild(n);d.appendChild(w);}
function saveVerdict(allotted){
var qty=0;
if(allotted){qty=parseInt(prompt('How many shares were allotted? (number in the result table)',String(F.lotSize||0))||'0',10);
if(!qty||qty<1){bar('\u26A0 Cancelled \u2014 no share count entered. Nothing was saved.');return;}}
bar('\u23F3 Saving verdict to the app\u2026');
fetch('/api/applications',{method:'POST',headers:{'Content-Type':'application/json'},
body:JSON.stringify({ipo_id:F.ipoId,account_id:F.accId,applied:1,
allotment:allotted?'allotted':'not_allotted',allotted_qty:allotted?qty:0})})
.then(function(r){if(!r.ok)throw new Error('http '+r.status);return r.json();})
.then(function(){bar(allotted?('\u2705 Saved: <b>'+F.accName+'</b> = ALLOTTED '+qty+' sh. Tap CLEAR (form top) and check the next account.')
:('\u2705 Saved: <b>'+F.accName+'</b> = NOT allotted \u2014 refund auto-queued in the app. Next account when ready.'));})
.catch(function(){bar('⚠ Save failed (session expired?) — note the verdict and mark this row in the app yourself.');});}
// ---------------------------------------------------------------------------
// LITE MODE — their page's SEARCH / refresh / CLEAR live inside jQuery, which
// comes from the Google CDN FIRST. On a slow phone network jQuery never lands,
// the buttons go dead and the empty result table
// stays visible. Detect once (~3s) and re-wire the essentials in plain JS —
// same endpoints, same payload contract as their own code. If jQuery is fine,
// we stand down and their page works natively.
// ---------------------------------------------------------------------------
function gv(id){var e=document.getElementById(id);return e?(e.value||''):'';}
function st(id,v){var e=document.getElementById(id);if(e)e.textContent=(v==null?'':String(v));}
var searchBusy=false;
function liteSearch(){
  if(searchBusy)return;searchBusy=true;
  var co=gv('ddlCompany'),st0=gv('SelectionType');
  if(!co||co==='--Select Company--'||co==='0'){searchBusy=false;bar('⚠ Pick the company from the list first.');return;}
  if(!st0||st0==='0'){searchBusy=false;bar('⚠ Pick the search mode (PAN / application / beneficiary) first.');return;}
  var payload={Applicationno:gv('txtapplication'),Company:co,SelectionType:st0,PanNo:gv('txtpan'),
    txtcsdl:gv('txtcsdl'),txtDPID:gv('txtDPID'),txtClId:gv('txtClId'),ddlType:gv('ddlType'),
    lang:gv('ddllang')||'en'};
  bar('⏳ Searching Bigshare — no captcha needed 🎉…');
  fetch('Data.aspx/FetchIpodetails',{method:'POST',headers:{'Content-Type':'application/json; charset=utf-8'},body:JSON.stringify(payload)})
  .then(function(r){if(!r.ok)throw new Error('http '+r.status);return r.json();})
  .then(function(d){
    searchBusy=false;
    var C=(d&&d.d)||{};var cs=C.Status||'';
    if(cs&&cs!=='OK'&&cs!=='NOTFOUND'){
      var msg=C.Message||'Please try again.';
      if(cs==='RATELIMIT')msg='Bigshare is rate-limiting — wait ~30 seconds and tap SEARCH again.';
      if(cs==='WARMING')msg='Bigshare is warming up — try again in a few seconds.';
      bar('⚠ '+msg);return;}
    if(cs==='NOTFOUND'){
      bar('❌ No Record Found for this key — either this account did not apply, or the registrar has no row yet. If you are sure you applied, recheck the PAN / BO ID.');return;}
    st('lbl1',C.APPLICATION_NO);st('lbl2',C.DPID);st('lbl3',C.Name);st('lbl4',C.APPLIED);st('lbl5',C.ALLOTED);
    st('th1',C.H_APPLICATION_NO||'Application No');st('th2',C.H_DPID||'DP ID/CL ID or Folio');st('th3',C.H_Name||'Name');st('th4',C.H_APPLIED||'Applied');st('th5',C.H_ALLOTED||'Alloted');
    var dm=document.getElementById('dMore');
    if(dm&&C.MatchCount>1&&C.Records){
      var h='<b>'+C.MatchCount+' applications found for this search. All listed below.</b><table class="table table-striped table-bordered" style="width:100%"><tr><th></th><th>'+esc(C.H_APPLICATION_NO||'Application No')+'</th><th>'+esc(C.H_DPID||'DP ID/CL ID or Folio')+'</th><th>'+esc(C.H_Name||'Name')+'</th><th>'+esc(C.H_APPLIED||'Applied')+'</th><th>'+esc(C.H_ALLOTED||'Alloted')+'</th></tr>';
      C.Records.forEach(function(R,i){h+='<tr><td>'+(i+1)+'</td><td>'+esc(R.APPLICATION_NO)+'</td><td>'+esc(R.DPID)+'</td><td>'+esc(R.Name)+'</td><td>'+esc(R.APPLIED)+'</td><td>'+esc(R.ALLOTED)+'</td></tr>';});
      dm.innerHTML=h+'</table>';dm.style.display='';}
    var dp=document.getElementById('dPrint');if(dp){dp.style.display='';}
    var sc=document.getElementById('dPrint');if(sc){try{sc.scrollIntoView({block:'center'});}catch(e){}}
    bar('✅ Result is on screen — send it back with ONE tap:');
  })
  .catch(function(e){searchBusy=false;bar('⚠ Search failed ('+e.message+') — tap SEARCH again.');});
}
setTimeout(function(){
  try{if(window.jQuery)return;}catch(e){}
  bar('⚡ <b>No captcha anymore</b> — company and PAN are already filled; just tap <b>SEARCH</b>.');
  var bc=document.getElementById('btn_clear');
  if(bc){bc.addEventListener('click',function(){location.reload();});}
  var s0=document.getElementById('SelectionType');if(s0)s0.addEventListener('change',function(){try{syncVis();}catch(e){}});
  var t0=document.getElementById('ddlType');if(t0)t0.addEventListener('change',function(){try{syncVis();}catch(e){}});
  try{syncVis();}catch(e){}
  var dp=document.getElementById('dPrint');if(dp&&!dp.textContent.match(/NON|ALLOTED|[0-9]{3,}/)){dp.style.display='none';}
},3200);
function esc(s){return String(s==null?'':s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');}
})();</script>"""

_BS_DOWN_HTML = """<!doctype html><meta name="viewport" content="width=device-width,initial-scale=1">
<body style="font-family:system-ui,sans-serif;background:#070d14;color:#e9eff6;padding:26px;line-height:1.6">
<h2 style="margin:0 0 10px">Couldn&#39;t reach Bigshare just now</h2>
<p class="mut" style="color:#8fa3b8">__MSG__</p>
<p>Fallback: open the registrar page directly — pre-fill won&#39;t apply there, so pick the company and type your PAN yourself:<br>
<a style="color:#2dd4bf" href="https://ipo.bigshareonline.com/ipo_status.html">ipo.bigshareonline.com/ipo_status.html</a></p></body>"""


@app.get("/bs/open")
def bs_open(ipo: int = 0, acc: int = 0):
    ipo_r = rows("SELECT * FROM ipos WHERE id=?", (ipo,))
    acc_r = rows("SELECT * FROM accounts WHERE id=?", (acc,))
    if not ipo_r or not acc_r:
        raise HTTPException(404, "unknown ipo/account")
    i, a = ipo_r[0], acc_r[0]
    if (i.get("registrar") or "").strip().lower() != "bigshare":
        raise HTTPException(400, "assisted check exists only for Bigshare IPOs")
    try:
        r = requests.get(BS_PAGE, headers=UA, timeout=25)
        r.raise_for_status()
    except Exception as e:
        print(f"[bs-assist] upstream fetch failed: {e}", flush=True)
        return HTMLResponse(_BS_DOWN_HTML.replace("__MSG__", _bs_esc(e)), status_code=502)
    page = r.text
    comp = _bs_match_company(_bs_company_options(page), i)
    pan = (a.get("pan") or "").strip().upper()
    cdsl = re.sub(r"\D", "", a.get("cdsl") or "")
    fill = {"ipoName": i["name"], "accName": a.get("holder", ""),
            "ipoId": i["id"], "accId": a["id"], "lotSize": i.get("lot_size") or 0,
            "companyId": comp["id"] if comp else "",
            "companyName": comp["name"] if comp else i["name"],
            "selType": "PN" if pan else ("BN" if cdsl else ""),
            "pan": pan, "cdsl": cdsl}
    # every same-page reference (css/js/img/XHR) must stay inside the proxy:
    # <base> rewrites RELATIVE urls to /bs/p/x/... ('x/' absorbs '../' hops and
    # is stripped by the proxy); absolute https:// links are left untouched
    if "<base" not in page.lower():
        m = re.search(r"<head[^>]*>", page, re.I)
        if m:
            page = page[:m.end()] + '<base href="/bs/p/x/">' + page[m.end():]
    inject = "<script>window.__BSFILL__=" + json.dumps(fill) + ";</script>" + _BS_FILL_SCRIPT
    low = page.lower()
    if "</body>" in low:
        idx = low.rfind("</body>")
        page = page[:idx] + inject + page[idx:]
    else:
        page += inject
    resp = HTMLResponse(page, headers={"Cache-Control": "no-store", "Pragma": "no-cache"})
    _bs_set_cookies(resp, r)
    print(f"[bs-assist] opened for ipo={ipo} acc={acc} company={fill['companyId'] or '-'}", flush=True)
    return resp


def _bs_rewrite_location(loc: str, base_url: str) -> str:
    from urllib.parse import urljoin, urlparse
    absu = urljoin(base_url, loc)
    p = urlparse(absu)
    if p.netloc and p.netloc.lower() != urlparse(BS_ORIGIN).netloc:
        return absu  # leaving Bigshare entirely — let the browser go directly
    out = "/bs/p" + (p.path if p.path.startswith("/") else "/" + p.path)
    return out + (("?" + p.query) if p.query else "")


@app.api_route("/bs/p/{upath:path}", methods=["GET", "POST", "HEAD"])
async def bs_proxy(upath: str, request: Request):
    if upath.startswith("x/"):
        upath = upath[2:]
    if not upath or ".." in upath or _BS_BAD.search(upath):
        raise HTTPException(400, "bad upstream path")
    url = BS_ORIGIN + "/" + upath
    if request.url.query:
        url += "?" + request.url.query
    ck = {k: v for k, v in request.cookies.items() if k != "ipo_auth"}
    hdrs = dict(UA)
    hdrs["Referer"] = BS_PAGE
    for h in ("content-type", "x-requested-with", "accept"):
        v = request.headers.get(h)
        if v:
            hdrs[h.title()] = v
    body = await request.body() if request.method == "POST" else None
    try:
        r = await run_in_threadpool(
            lambda: requests.request(request.method, url, data=body, headers=hdrs,
                                     cookies=ck, timeout=30, allow_redirects=False))
    except Exception as e:
        return JSONResponse({"ok": False, "error": f"Bigshare unreachable: {e}"}, status_code=502)
    resp = Response(content=r.content, status_code=r.status_code)
    if r.headers.get("content-type"):
        resp.headers["content-type"] = r.headers["content-type"]
    if url.rsplit("?", 1)[0].lower().endswith((".ashx", ".aspx")) or "Data.aspx" in url:
        # search responses must NEVER be cached — otherwise a
        # page refresh shows yesterday's picture while the token has moved on.
        resp.headers["cache-control"] = "no-store"
        resp.headers["pragma"] = "no-cache"
    if r.headers.get("location"):
        resp.headers["location"] = _bs_rewrite_location(r.headers["location"], url)
    if r.headers.get("retry-after"):
        resp.headers["retry-after"] = r.headers["retry-after"]
    _bs_set_cookies(resp, r)
    return resp


# ----------------------------------------------------------------------------
# Assisted ONE-TAP allotment check for KFin + MUFG (Link Intime).
# These registrars do NOT gate searches behind a captcha, so instead of
# proxying their sites (React SPA / ASP.NET webservices — fragile in an iframe)
# we run that single account's query server-side with the same engines the
# auto-check uses, force-fresh, and show the registrar's OWN answer on a clean
# app page. The human reads the live record once and files the verdict with a
# single tap — the identical save path as the Bigshare assisted flow
# (/api/applications → batch-#6 refund invariants kick in automatically).
# Auto-check stays untouched; this exists for "let me confirm it myself"
# moments and for rows the sweep flags manual/error.
# ----------------------------------------------------------------------------
_ASSIST_REGS = {
    "kfin":        {"label": "KFin",               "engine": "KFin",
                    "link": REGISTRAR_LINKS["KFin"]},
    "link intime": {"label": "MUFG (Link Intime)", "engine": "Link Intime",
                    "link": REGISTRAR_LINKS["Link Intime"]},
    "mufg":        {"label": "MUFG (Link Intime)", "engine": "Link Intime",
                    "link": REGISTRAR_LINKS["Link Intime"]},
    "cameo":       {"label": "Cameo",              "engine": "Cameo",
                    "link": REGISTRAR_LINKS["Cameo"]},
}
_ASSIST_FORCE_AT = {}   # ipo id -> epoch of last forced company-list refresh


def _assist_meta(ipo: dict):
    return _ASSIST_REGS.get((ipo.get("registrar") or "").strip().lower())


@app.get("/api/assist/query")
def assist_query(ipo: int = 0, acc: int = 0):
    """Run the registrar engine for ONE account, force-fresh company list, and
    return the raw verdict the assisted page renders. Writes nothing — the
    human still taps to save, exactly like the Bigshare assisted flow."""
    ipo_r = rows("SELECT * FROM ipos WHERE id=?", (ipo,))
    acc_r = rows("SELECT * FROM accounts WHERE id=?", (acc,))
    if not ipo_r or not acc_r:
        raise HTTPException(404, "unknown ipo/account")
    i, meta_acc = ipo_r[0], acc_r[0]
    meta = _assist_meta(i)
    if not meta:
        raise HTTPException(400, "no assisted engine for this registrar")
    # On allotment day a stale "not published yet" company list is worthless, so
    # manual taps always WANT force=True — but the human hops through 15
    # accounts in a row, and force=True re-scrapes the company source every
    # time. Cap the heavy refresh at one per IPO per 2 minutes.
    last = _ASSIST_FORCE_AT.get(str(ipo), 0.0)
    force = (time.time() - last) > 120
    if force:
        _ASSIST_FORCE_AT[str(ipo)] = time.time()
    try:
        res = ENGINES[meta["engine"]](i, meta_acc, force=force)
    except Exception as e:
        print(f"[assist] engine crashed for ipo={ipo} acc={acc}: {e}", flush=True)
        res = {"status": "error", "note": f"{meta['label']} check failed ({e})",
               "link": meta["link"]}
    res = dict(res or {})
    res.setdefault("link", meta["link"])
    res["registrar"] = meta["label"]
    return res


_ASSIST_PAGE = """<!doctype html>
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Assisted check — __REG__</title>
<body style="margin:0;background:#070d14;color:#e9eff6;font:15px/1.55 system-ui,sans-serif">
<div style="max-width:640px;margin:0 auto;padding:18px 14px 40px">
  <div style="color:#14b8a6;font-weight:700;letter-spacing:.4px;text-transform:uppercase;font-size:12px">__REG__ assisted check · one tap</div>
  <h2 style="margin:6px 0 14px">__IPO__</h2>
  <div style="background:#0f1824;border:1px solid #223247;border-radius:14px;padding:13px 15px;margin-bottom:12px">
    <div style="display:flex;justify-content:space-between;gap:10px"><span style="color:#8fa3b8">Account</span><b>__ACC__</b></div>
    <div style="display:flex;justify-content:space-between;gap:10px;margin-top:5px"><span style="color:#8fa3b8">PAN</span><b>__PAN__</b></div>
  </div>
  <div id="res" style="background:#0f1824;border:1px solid #223247;border-radius:14px;padding:16px 15px;margin-bottom:12px;color:#8fa3b8">
    ⏳ Reading the live record from __REG__… (a few seconds)
  </div>
  <div id="acts" style="display:flex;gap:8px;flex-wrap:wrap;margin-bottom:14px"></div>
  <div style="background:#0f1824;border:1px solid #223247;border-radius:14px;padding:13px 15px">
    <div style="color:#8fa3b8;font-size:13px;margin-bottom:8px">Accounts applied to this IPO — hop to the next one without going back:
      <span id="nextlink"></span></div>
    <div id="chips" style="display:flex;gap:7px;flex-wrap:wrap">__CHIPS__</div>
  </div>
  <div style="margin-top:16px;font-size:13px;color:#8fa3b8">
    Doubt the answer? <a href="__REG_LINK__" target="_blank" rel="noopener" style="color:#2dd4bf">Open the __REG__ site yourself ↗</a>
  </div>
</div>
<script>
var F=__FILL__;
function esc(s){var d=document.createElement('div');d.textContent=String(s==null?'':s);return d.innerHTML;}
function render(d){
  var res=document.getElementById('res'),acts=document.getElementById('acts');
  var qty=+d.allotted_qty||0;
  var head='',cls='#223247';
  acts.innerHTML='';
  if(d.status==='ok'){
    cls='#1d7a4f';res.style.borderColor=cls;
    head='<div style="font-size:20px;font-weight:800;color:#6ee7b7">\\u2705 ALLOTTED '+(qty?qty+' shares':'')+'</div>';
    acts.appendChild(mkBtn('\\u2705 Save ALLOTTED'+(qty?' '+qty+' sh':''),function(){save(true,qty)},false));
  }else if(d.status==='not_found'){
    cls='#a33';res.style.borderColor=cls;
    head='<div style="font-size:20px;font-weight:800;color:#f87171">\\u274C NOT allotted</div>';
    acts.appendChild(mkBtn('\\u274C Save NOT allotted',function(){save(false,0)},true));
  }else{
    cls='#8a6d1d';res.style.borderColor=cls;
    head='<div style="font-size:20px;font-weight:800;color:#fbbf24">\\ud83d\\udd90 Needs your eyes</div>'+
         '<div style="color:#8fa3b8;margin-top:6px">'+esc(d.note||'The registrar did not give a clear answer.')+'</div>'+
         '<div style="color:#8fa3b8;margin-top:6px">Check it once on the manual site link below if you like, then file it:</div>';
    acts.appendChild(mkBtn('\\u2705 Mark ALLOTTED',function(){save(true,0)},false));
    acts.appendChild(mkBtn('\\u274C Mark NOT allotted',function(){save(false,0)},true));
  }
  res.innerHTML=head+
    (d.status!=='manual'&&d.status!=='error'&&d.note?'<div style="color:#8fa3b8;margin-top:6px">'+esc(d.note)+'</div>':'')+
    (d.matched_company?'<div style="color:#5f7488;margin-top:6px;font-size:13px">registrar list: '+esc(d.matched_company)+'</div>':'');
}
function mkBtn(label,fn,bad){
  var b=document.createElement('button');
  b.textContent=label;
  b.style.cssText='flex:1;min-width:150px;border:0;border-radius:10px;padding:13px 10px;font-weight:800;font-size:14px;cursor:pointer;'+
    (bad?'background:#f87171;color:#1d0505':'background:#14b8a6;color:#04110d');
  b.onclick=function(){b.disabled=true;fn();};
  return b;
}
function save(allotted,qty){
  if(allotted){
    qty=parseInt(prompt('How many shares were allotted? (number in the result)',String(qty||F.lotSize||0))||'0',10);
    if(!qty||qty<1){alert('Cancelled — no share count entered. Nothing was saved.');document.getElementById('acts').innerHTML='';render({status:'manual',note:'Save cancelled — pick the verdict again when ready.'});return;}
  }
  var res=document.getElementById('res');
  res.innerHTML='\\u23F3 Saving verdict to the app\\u2026';
  fetch('/api/applications',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({ipo_id:F.ipoId,account_id:F.accId,applied:1,
      allotment:allotted?'allotted':'not_allotted',allotted_qty:allotted?qty:0})})
  .then(function(r){if(!r.ok)throw new Error('http '+r.status);return r.json();})
  .then(function(){
    res.style.borderColor='#1d7a4f';
    res.innerHTML='\\u2705 Saved: <b>'+esc(F.accName)+'</b> = '+(allotted?('ALLOTTED '+qty+' sh'):'NOT allotted \\u2014 refund auto-queued')+'.';
    var chip=document.getElementById('chip-'+F.accId);if(chip){chip.style.background='#14b8a6';chip.style.color='#04110d';}
    var nxt=F.nextAcc?document.getElementById('chip-'+F.nextAcc):null;
    var nl=document.getElementById('nextlink');
    if(nxt&&N_ACC){nl.innerHTML='Next up: <b>'+esc(N_ACC)+'</b> \\u2192';nxt.style.boxShadow='0 0 0 2px #fbbf24';}
    else{nl.innerHTML='That was the last pending account — you\\u2019re done here. \\u2705';}
  })
  .catch(function(){res.innerHTML='\\u26A0 Save failed (session expired?) \\u2014 note the verdict and mark this row in the app yourself.';});
}
var N_ACC=__NEXT_NAME__;
fetch('/api/assist/query?ipo='+F.ipoId+'&acc='+F.accId)
  .then(function(r){if(!r.ok)throw new Error('http '+r.status);return r.json();})
  .then(function(d){render(d);})
  .catch(function(e){render({status:'error',note:'Could not reach the check ('+e.message+'). Use the manual site link below.'});});
</script>
"""


@app.get("/assist/open")
def assist_open(ipo: int = 0, acc: int = 0):
    ipo_r = rows("SELECT * FROM ipos WHERE id=?", (ipo,))
    acc_r = rows("SELECT * FROM accounts WHERE id=?", (acc,))
    if not ipo_r or not acc_r:
        raise HTTPException(404, "unknown ipo/account")
    i, a = ipo_r[0], acc_r[0]
    meta = _assist_meta(i)
    if not meta:
        reg = (i.get("registrar") or "").strip()
        if reg.lower() == "bigshare":
            raise HTTPException(400, "Bigshare IPOs use their own assisted page — tap the 🔗 name in the Applications table (it opens /bs/open).")
        raise HTTPException(400, f"No assisted one-tap check for registrar '{reg or 'unknown'}' — use the registrar link on the IPO.")

    # account chips: everyone who applied to this IPO (mirrors the Applications
    # table roster), so the user can hop through the whole family list without
    # going back after every verdict
    accs = rows("SELECT id, holder, active FROM accounts ORDER BY sort, id")
    apps = rows("SELECT account_id, applied, allotment FROM applications WHERE ipo_id=?", (ipo,))
    amap = {x["account_id"]: x for x in apps}
    chips, applied_ids = [], []
    for x in accs:
        ap = amap.get(x["id"])
        if not (x["active"] or ap):
            continue
        if not ap or not ap["applied"]:
            continue
        applied_ids.append(x["id"])
        icon = "✅" if ap["allotment"] == "allotted" else ("❌" if ap["allotment"] == "not_allotted" else "⏳")
        cur = (x["id"] == acc)
        style = ("background:#0e2f28;color:#6ee7b7;border-color:#14b8a6;font-weight:800" if cur
                 else "background:#131f30;color:#c8d6e5;border-color:#223247")
        chips.append(
            f'<a id="chip-{x["id"]}" href="/assist/open?ipo={ipo}&acc={x["id"]}" '
            f'style="border:1px solid;border-radius:20px;padding:7px 13px;text-decoration:none;font-size:13px;{style}">'
            f'{icon} {_bs_esc(x["holder"])}</a>')
    next_acc = None
    pending_ids = [aid for aid in applied_ids
                   if (amap[aid]["allotment"] or "pending") == "pending" and aid != acc]
    if acc in applied_ids:
        ordered = applied_ids[applied_ids.index(acc) + 1:] + applied_ids[:applied_ids.index(acc)]
        next_acc = next((aid for aid in ordered if aid in pending_ids), None)
    if next_acc is None:
        next_acc = next((aid for aid in pending_ids), None) if pending_ids else None
    next_name = next((x["holder"] for x in accs if x["id"] == next_acc), "")

    fill = {"ipoId": i["id"], "accId": a["id"], "ipoName": i["name"],
            "accName": a.get("holder", ""), "lotSize": i.get("lot_size") or 0,
            "pan": (a.get("pan") or "").strip().upper(), "nextAcc": next_acc}
    fill_js = json.dumps(fill).replace("</", "<\\/")
    page = (_ASSIST_PAGE
            .replace("__REG__", _bs_esc(meta["label"]))
            .replace("__IPO__", _bs_esc(i["name"]))
            .replace("__ACC__", _bs_esc(a.get("holder", "")))
            .replace("__PAN__", _bs_esc(fill["pan"] or "— (no PAN stored)"))
            .replace("__CHIPS__", "".join(chips) or '<span style="color:#8fa3b8">Nobody has an applied row on this IPO yet.</span>')
            .replace("__REG_LINK__", _bs_esc(meta["link"]))
            .replace("__FILL__", fill_js)
            .replace("__NEXT_NAME__", json.dumps(next_name).replace("</", "<\\/")))
    print(f"[assist] opened for ipo={ipo} acc={acc} reg={meta['label']}", flush=True)
    return HTMLResponse(page)


@app.post("/api/unlock")
def unlock(request: Request, b: dict = Body(...)):
    global _global_until
    ip = _client_ip(request)
    now = time.time()
    code_ok = secrets.compare_digest(str(b.get("code", "")).strip(), _passcode())
    # A CORRECT code always opens the lock — even while brakes are engaged.
    # Attackers spamming wrong codes must never be able to lock the OWNER out
    # (denial-of-service via the rate limiter itself); they don't know the
    # code, so letting correct attempts through gives them nothing.
    if not code_ok:
        if now < _global_until:
            mins = max(1, int((_global_until - now + 59) // 60))
            raise HTTPException(429, f"Service temporarily locked — try again in {mins} min.")
        until = _unlock_until.get(ip, 0)
        if now < until:
            mins = max(1, int((until - now + 59) // 60))
            raise HTTPException(429, f"Too many wrong attempts — locked. Try again in {mins} min.")
        _global_fails.append(now)
        _global_fails[:] = [t for t in _global_fails if now - t < 600]
        if len(_global_fails) >= 40:
            _global_until = now + 300
            _global_fails.clear()
            raise HTTPException(429, "Service temporarily locked for 5 minutes")
        fails = [t for t in _unlock_fails.get(ip, []) if now - t < 600]
        fails.append(now)
        _unlock_fails[ip] = fails
        if len(fails) >= 5:
            _unlock_until[ip] = now + 300
            _unlock_fails.pop(ip, None)
            raise HTTPException(429, "Too many wrong attempts — LOCKED for 5 minutes")
        raise HTTPException(401, f"Wrong passcode — {5 - len(fails)} tries left before a 5-min lock")
    # success: clear counters
    _unlock_fails.pop(ip, None)
    _unlock_until.pop(ip, None)
    resp = JSONResponse({"ok": True})
    resp.set_cookie("ipo_auth", _sess_new(), max_age=30 * 86400,
                    httponly=True, samesite="lax",
                    secure=(request.url.scheme == "https"))
    return resp


@app.post("/api/logout")
def api_logout(request: Request):
    """Kill this device's session server-side (a stolen cookie dies with it),
       then clear the cookie. Other signed-in devices are unaffected."""
    _sess_kill(request.cookies.get("ipo_auth") or "")
    resp = JSONResponse({"ok": True})
    resp.delete_cookie("ipo_auth", httponly=True, samesite="lax")
    return resp


@app.post("/api/ping")
def api_ping():
    """Heartbeat from the open app (keeps the 5-minute auto-lock from sliding
       while you're actively using it). Returns 401 once the session expired,
       which is what makes the lock screen appear."""
    return {"ok": True}


# ----------------------------------------------------------------------------
# fingerprint / screen-lock unlock (WebAuthn, optional layer over the passcode)
# registration needs a logged-in session; login endpoints are public (they ARE
# the second auth path). Falls back to passcode if anything is unavailable.
# ----------------------------------------------------------------------------

def _b64e(b: bytes) -> str:
    return base64.urlsafe_b64encode(b).rstrip(b"=").decode()


def _b64d(s: str) -> bytes:
    return base64.urlsafe_b64decode(s.replace("-", "+").replace("_", "/")
                                    + "=" * (-len(s) % 4))


def _wa_server(host: str):
    try:
        from fido2.server import Fido2Server
        from fido2.webauthn import PublicKeyCredentialRpEntity
        return Fido2Server(PublicKeyCredentialRpEntity(id=host, name="IPO Command Center"))
    except Exception:
        return None


def _wa_cred():
    try:
        return json.loads(kv_get("wa_cred", "null") or "null")
    except (TypeError, ValueError):
        return None


def _wa_challenge():
    """Start a fresh ceremony. Challenges are stored in a SET (not one slot —
    WebAuthn spec: login challenges MUST NOT be reused), each expiring in
    5 min, and every challenge is consumed (one-time use) by _wa_take_state,
    which kills replay of a captured assertion outright."""
    from fido2.utils import websafe_encode
    challenge = secrets.token_bytes(32)
    try:
        st = json.loads(kv_get("wa_state", "{}") or "{}")
        if not isinstance(st, dict):
            st = {}
    except (TypeError, ValueError):
        st = {}
    now = time.time()
    st = {k: v for k, v in st.items()
          if isinstance(v, dict) and v.get("exp", 0) > now}
    st[websafe_encode(challenge)] = {"exp": now + 300, "uv": "preferred"}
    if len(st) > 20:  # cap: keep the newest entries only
        st = dict(sorted(st.items(), key=lambda kv: kv[1].get("exp", 0))[-20:])
    kv_set("wa_state", json.dumps(st))
    return challenge


def _wa_extract_challenge(b64_client: str):
    """Pull the challenge field out of a submitted clientDataJSON."""
    try:
        cd = json.loads(_b64d(b64_client).decode("utf-8", "replace"))
        return cd.get("challenge")
    except Exception:
        return None


def _wa_take_state(challenge_b64: str):
    """One-time use: returns the fido2-shaped state for this exact challenge
    (and deletes it), else None. Replay of a previously-completed ceremony is
    rejected here because its challenge no longer exists."""
    try:
        st = json.loads(kv_get("wa_state", "{}") or "{}")
        if not isinstance(st, dict):
            return None
    except (TypeError, ValueError):
        return None
    now = time.time()
    st = {k: v for k, v in st.items()
          if isinstance(v, dict) and v.get("exp", 0) > now}
    ent = st.pop(challenge_b64, None)
    kv_set("wa_state", json.dumps(st))
    if not ent:
        return None
    return {"challenge": challenge_b64,
            "user_verification": ent.get("uv", "preferred")}


def _wa_err(phase: str, e: Exception):
    """Remember the last ceremony failure (visible via /api/webauthn/diag) so a
    phone-only user can be debugged without server-log access."""
    try:
        kv_set("wa_lasterr", json.dumps({
            "phase": phase, "err": f"{e.__class__.__name__}: {str(e)[:200]}",
            "at": ist_now().isoformat(timespec="seconds")}))
    except Exception:
        pass


@app.get("/api/webauthn/status")
def wa_status():
    return {"enabled": _wa_cred() is not None}


@app.get("/api/webauthn/diag")
def wa_diag(request: Request):
    return {"registered": _wa_cred() is not None,
            "rp_id": request.url.hostname,
            "last_error": json.loads(kv_get("wa_lasterr", "null") or "null")}


@app.post("/api/webauthn/register/options")
def wa_register_options(request: Request):
    srv = _wa_server(request.url.hostname)
    if srv is None:
        raise HTTPException(503, "biometric library unavailable on server")
    challenge = _wa_challenge()
    return {"challenge": _b64e(challenge), "rp": {"name": "IPO Command Center"},
            "user": {"id": _b64e(b"owner"), "name": "owner", "displayName": "Owner"},
            "pubKeyCredParams": [{"type": "public-key", "alg": -7},
                                 {"type": "public-key", "alg": -257}],
            "timeout": 60000,
            "authenticatorSelection": {"authenticatorAttachment": "platform",
                                       "userVerification": "preferred"}}


@app.post("/api/webauthn/register/verify")
def wa_register_verify(request: Request, b: dict = Body(...)):
    srv = _wa_server(request.url.hostname)
    state = _wa_take_state(_wa_extract_challenge(b.get("clientDataJSON", "")) or "")
    if srv is None or state is None:
        raise HTTPException(400, "registration session expired — tap the button again")
    try:
        from fido2.webauthn import CollectedClientData, AttestationObject
        import fido2.cbor as cbor
        auth_data = srv.register_complete(
            state,
            CollectedClientData(_b64d(b["clientDataJSON"])),
            AttestationObject(_b64d(b["attestationObject"])))
        cd = auth_data.credential_data
        if cd is None:
            raise ValueError("authenticator sent no credential data")
        kv_set("wa_cred", json.dumps({"cred_id": _b64e(cd.credential_id),
                                      "key": _b64e(cbor.encode(cd.public_key)),
                                      "counter": int(getattr(auth_data, "counter", 0) or 0)}))
        kv_set("wa_lasterr", "null")
    except Exception as e:  # noqa: BLE001
        _wa_err("register", e)
        raise HTTPException(400, f"server rejected this fingerprint ({e.__class__.__name__}: {str(e)[:90]})")
    schedule_backup()
    backup_now()  # never lose the credential to a free-host restart
    return {"ok": True}


@app.post("/api/webauthn/login/options")
def wa_login_options(request: Request):
    cred = _wa_cred()
    if not cred:
        raise HTTPException(404, "no fingerprint registered on this server")
    challenge = _wa_challenge()
    return {"challenge": _b64e(challenge), "timeout": 60000,
            "userVerification": "preferred",
            "allowCredentials": [{"type": "public-key", "id": cred["cred_id"]}]}


@app.post("/api/webauthn/login/verify")
def wa_login_verify(request: Request, b: dict = Body(...)):
    srv = _wa_server(request.url.hostname)
    cred = _wa_cred()
    state = _wa_take_state(_wa_extract_challenge(b.get("clientDataJSON", "")) or "")
    if srv is None or not cred or state is None:
        raise HTTPException(400, "no active fingerprint challenge — tap again")
    try:
        from fido2.webauthn import (CollectedClientData, AuthenticatorData,
                                    AttestedCredentialData, Aaguid)
        from fido2.cose import CoseKey
        import fido2.cbor as cbor
        key = CoseKey.parse(cbor.decode(_b64d(cred["key"])))
        stored = AttestedCredentialData.create(Aaguid.NONE, _b64d(cred["cred_id"]), key)
        returned_auth_data = AuthenticatorData(_b64d(b["authenticatorData"]))
        srv.authenticate_complete(state, [stored],
                                  _b64d(cred["cred_id"]),
                                  CollectedClientData(_b64d(b["clientDataJSON"])),
                                  returned_auth_data,
                                  _b64d(b["signature"]))
        # signature counter: a strictly-increasing counter is the standard
        # cloned-authenticator tripwire (both zero == authenticator doesn't
        # support counters -> skip, per WebAuthn spec). fido2 1.1.x returns the
        # CREDENTIAL from authenticate_complete, so the counter comes from the
        # submitted auth_data we already parsed.
        new_cnt = int(getattr(returned_auth_data, "counter", 0) or 0)
        old_cnt = int(cred.get("counter") or 0)
        if (new_cnt or old_cnt) and new_cnt <= old_cnt:  # spec: must strictly increase when supported
            _wa_err("login", RuntimeError(f"sign counter not increasing {old_cnt} -> {new_cnt} (cloned key?)"))
            raise HTTPException(401, "fingerprint security check failed (counter regression)")
        if new_cnt != old_cnt:
            cred["counter"] = new_cnt
            kv_set("wa_cred", json.dumps(cred))
    except HTTPException:
        raise
    except Exception as e:  # noqa: BLE001
        _wa_err("login", e)
        raise HTTPException(401, f"fingerprint check failed ({e.__class__.__name__})")
    resp = JSONResponse({"ok": True})
    resp.set_cookie("ipo_auth", _sess_new(), max_age=30 * 86400,
                    httponly=True, samesite="lax",
                    secure=(request.url.scheme == "https"))
    return resp


@app.post("/api/passcode")
def change_passcode(request: Request, b: dict = Body(...)):
    """In-app passcode change (survives redeploys via the GitHub backup)."""
    if _ENV_PASSCODE:
        raise HTTPException(400, "passcode is pinned by the server's PASSCODE setting — change it in the hosting dashboard instead")
    cur = str(b.get("current", "")).strip()
    new = str(b.get("new", "")).strip()
    if not secrets.compare_digest(cur, _passcode()):
        raise HTTPException(403, "current passcode is wrong")
    if not re.fullmatch(r"\d{6}", new):
        raise HTTPException(400, "new passcode must be exactly 6 digits")
    kv_set("app_passcode", new)
    schedule_backup()
    backup_now()  # never lose a passcode change to a free-host restart
    # keep THIS device logged in: re-issue its cookie against the new code
    # (every other signed-in device is logged out and will need the new code)
    resp = JSONResponse({"ok": True})
    resp.set_cookie("ipo_auth", _sess_new(), max_age=30 * 86400,
                    httponly=True, samesite="lax",
                    secure=(request.url.scheme == "https"))
    return resp


@app.get("/healthz")
def healthz():
    # public, ultra-light — used by uptime monitors to keep the free host awake.
    # fix #38: also report the running commit + process start, so "is the fix
    # actually live?" can be answered from outside instead of guessed. Render
    # injects RENDER_GIT_COMMIT_SHA on every deploy; locally it is empty.
    return {"ok": True, "time": ist_now().isoformat(timespec="seconds"),
            "build": BUILD, "commit": _GIT_HEAD,
            "up_min": round((time.time() - _BOOT_TS) / 60, 1)}


@app.get("/api/backup")
def backup_download():
    payload = export_backup()
    fname = "ipo-backup-" + ist_now().strftime("%Y%m%d-%H%M") + ".json"
    return JSONResponse(payload, headers={"Content-Disposition": f'attachment; filename="{fname}"'})


@app.get("/api/push/vapid")
def push_vapid():
    return {"ok": True, "key": vapid_keys()[0]}


@app.post("/api/push/subscribe")
def push_subscribe(b: dict = Body(...)):
    sub = b.get("subscription") or {}
    ep = sub.get("endpoint") or ""
    if not ep:
        raise HTTPException(400, "subscription.endpoint missing")
    run("""INSERT INTO push_subs(endpoint, sub_json) VALUES(?,?)
           ON CONFLICT(endpoint) DO UPDATE SET sub_json=excluded.sub_json""",
        (ep, json.dumps(sub)))
    schedule_backup()
    return {"ok": True}


@app.delete("/api/push/subscribe")
def push_unsubscribe(b: dict = Body(...)):
    ep = ((b or {}).get("endpoint") or "")
    if ep:
        run("DELETE FROM push_subs WHERE endpoint=?", (ep,))
    return {"ok": True}


@app.post("/api/push/test")
def push_test():
    subs = rows("SELECT COUNT(*) c FROM push_subs")[0]["c"]
    if not telegram_ok_count():
        raise HTTPException(400, "no channel configured — tap 'Enable phone alerts', "
                                "or connect Telegram in 🔔 settings")
    ok = deliver("🔔 IPO Center",
                 "Notifications are ON — you'll get allotment & mandate alerts here.", kind="test")
    return {"ok": bool(ok), "devices": subs, "telegram": telegram_ready()}


# ---- fix #46: Telegram setup (token lives in kv, never in git) ----
@app.get("/api/telegram")
def telegram_status():
    c = telegram_conf()
    tok = c.get("token") or ""
    return {"ok": True, "ready": telegram_ready(),
            "token_set": bool(tok),
            "token_hint": (tok[:8] + "…" + tok[-4:]) if len(tok) > 14 else "",
            "chat_id": c.get("chat_id") or "",
            "last_ok": kv_get("telegram_last_ok", ""),
            "last_fail": json.loads(kv_get("telegram_last_fail", "{}") or "{}")}


@app.post("/api/telegram/updates")
def telegram_detect(b: dict = Body(default={})):
    """Find the chat id for him: he messages the bot once, then we ask Telegram
    who wrote. Needs only the token, so the token field can be saved first."""
    tok = (b.get("token") or telegram_conf().get("token") or "").strip()
    if not tok:
        raise HTTPException(400, "paste the bot token from @BotFather first")
    try:
        r = requests.get(f"{TELEGRAM_API}/bot{tok}/getUpdates", timeout=15)
        j = r.json()
    except Exception as e:
        raise HTTPException(400, f"could not reach Telegram: {str(e)[:100]}")
    if not j.get("ok"):
        raise HTTPException(400, "Telegram rejected the token — " +
                            str(j.get("description", ""))[:100])
    found = []
    for u in j.get("result", []):
        msg = u.get("message") or u.get("edited_message") or {}
        chat = msg.get("chat") or {}
        if chat.get("id"):
            found.append({"chat_id": str(chat["id"]),
                          "name": (chat.get("first_name") or chat.get("title") or
                                   chat.get("username") or "you"),
                          "text": (msg.get("text") or "")[:40]})
    # de-dupe, newest first
    seen, uniq = set(), []
    for f in reversed(found):
        if f["chat_id"] not in seen:
            seen.add(f["chat_id"])
            uniq.append(f)
    return {"ok": True, "found": uniq,
            "hint": ("Found your chat ✅" if uniq else
                     "No messages yet — open Telegram, send /start to your bot, then tap Detect again")}


@app.post("/api/telegram/config")
def telegram_config(b: dict = Body(...)):
    c = telegram_conf()
    if b.get("clear"):
        kv_set("telegram", "{}")
        schedule_backup()
        return {"ok": True, "ready": False}
    if b.get("token"):
        c["token"] = str(b["token"]).strip()
    if b.get("chat_id"):
        c["chat_id"] = str(b["chat_id"]).strip()
    kv_set("telegram", json.dumps(c))
    backup_now()          # a credential: never lose it to a free-host restart
    return {"ok": True, "ready": telegram_ready(), "chat_id": c.get("chat_id", "")}


@app.post("/api/telegram/test")
def telegram_test():
    if not telegram_ready():
        raise HTTPException(400, "Telegram is not connected yet — paste the token and hit Detect")
    ok = send_telegram("🔔 IPO Command Center\nThis is a test. Allotment results will now "
                       "reach you here as well.")
    if not ok:
        raise HTTPException(400, "Telegram rejected the message — check the chat id "
                                "(see last_fail in /api/telegram)")
    return {"ok": True}


@app.post("/api/backup")
def backup_restore(b: dict = Body(...)):
    try:
        counts = restore_backup(b)
    except ValueError as e:
        raise HTTPException(400, str(e))
    except Exception as e:
        raise HTTPException(400, f"restore failed: {e}")
    schedule_backup()
    return {"ok": True, "counts": counts}


@app.get("/manifest.json")
def manifest():
    return Response((BASE / "static" / "manifest.json").read_text(encoding="utf-8"),
                    media_type="application/manifest+json")


@app.get("/sw.js")
def service_worker():
    return Response((BASE / "static" / "sw.js").read_text(encoding="utf-8"),
                    media_type="text/javascript",
                    headers={"Cache-Control": "no-cache"})


@app.get("/", response_class=HTMLResponse)
def home():
    return (BASE / "static" / "index.html").read_text(encoding="utf-8")


_qr_cache = {"url": "", "b64": ""}


def mobile_info():
    """Current public tunnel URL + QR (data-URI), regenerated when URL changes."""
    try:
        url = (DATA / "public-url.txt").read_text().strip()
    except Exception:
        url = ""
    if not url:
        return {"url": "", "qr": ""}
    if _qr_cache["url"] != url:
        try:
            import base64, io, segno
            buf = io.BytesIO()
            segno.make(url).save(buf, kind="png", scale=4, dark="#0b1220", light="white", border=3)
            _qr_cache.update(url=url, b64="data:image/png;base64," + base64.b64encode(buf.getvalue()).decode())
        except Exception:
            _qr_cache.update(url=url, b64="")
    return {"url": url, "qr": _qr_cache["b64"]}


@app.get("/api/state")
def state():
    ipos = rows("SELECT * FROM ipos ORDER BY COALESCE(NULLIF(open_date,''),'9999') ASC, id DESC")
    for i in ipos:
        i["status"] = ipo_status(i)
        agg = rows("""SELECT COUNT(*) applied_cnt,
                             SUM(CASE WHEN mandate_status='approved'
                                       AND allotment<>'allotted'
                                       AND refund<>'received'
                                       AND COALESCE(sell_qty,0)=0 THEN amount ELSE 0 END) blocked_amd,
                             SUM(CASE WHEN allotment='allotted' THEN allotted_qty ELSE 0 END) allotted_qty,
                             SUM(CASE WHEN allotment='allotted' THEN amount ELSE 0 END) invested
                      FROM applications WHERE ipo_id=? AND applied=1""", (i["id"],))[0]
        i["applied_cnt"] = agg["applied_cnt"] or 0
        i["blocked_amt"] = agg["blocked_amd"] or 0
        i["allotted_qty"] = agg["allotted_qty"] or 0
        i["invested"] = agg["invested"] or 0
        i["registrar_link"] = REGISTRAR_LINKS.get(i["registrar"], "")
        try:
            i["sub"] = json.loads(i["sub_json"]) if i.get("sub_json") else None
        except (TypeError, ValueError):
            i["sub"] = None
        try:
            i["mkt"] = json.loads(i["mkt_json"]) if i.get("mkt_json") else None
        except (TypeError, ValueError):
            i["mkt"] = None
    try:
        _charges_month_roll()  # keep recurring monthly charges current
    except Exception as e:
        print("[charges] roll failed:", e, flush=True)
    # batch #11: opening the app on a slept-then-woke host must re-read the
    # internet — fire the background sweep when our GMP evidence is >12 min old
    try:
        if gmp_evidence_stale(ipos):
            kick_gmp_refresh("app open")
    except Exception as e:
        print("[gmp kick] freshness check failed:", e, flush=True)
    # partner money surface for the dashboard pill (full detail: GET /api/partner)
    try:
        _ps = partner_summary()
        partner_state = {"configured": bool(_ps["friends"]),
                         "pending_total": _ps["pending_total"], "pending_n": _ps["pending_n"],
                         "friends": [{"id": f["id"], "name": f["name"]} for f in _ps["friends"]]}
    except Exception as e:
        print("[partner] state summary failed:", e, flush=True)
        partner_state = {"configured": False, "pending_total": 0.0, "pending_n": 0, "friends": []}
    return {
        "accounts": rows("SELECT * FROM accounts ORDER BY sort, holder, id"),
        "upi_owners": rows("SELECT * FROM upi_owners"),
        # fix #29: the core push feature must never fail INVISIBLY — the
        # dashboard shows a line when news is muted or no phone is registered
        "push_prefs": push_prefs(),
        "push_devices": rows("SELECT COUNT(*) c FROM push_subs")[0]["c"],
        "gmp_age_s": min((_ist_age_seconds(i.get("mkt_at") or "") for i in ipos if i.get("mkt_at")), default=None),
        "ipos": ipos,
        "applications": rows("SELECT * FROM applications"),
        "charges": charges_store(),
        "partner": partner_state,
        "today": today_str(),
        "mobile": mobile_info(),
        "backup_at": _bak_last_ok,  # visible save pulse ("" until first write of this boot)
    }


# ----------------------------------------------------------------------------
# profit-share partner (fix #13). Model (confirmed by the user):
#  • partner supplies HIS UPI IDs; applications are filed with them, ASBA money
#    blocks/unblocks in HIS banks — no capital ever passes through the user
#  • per-IPO profit share % (default 50, editable anytime, whole-IPO basis)
#  • everything is sold on listing day; losses share at the same %
#  • settlement: ONE direction (user → partner), after the listing-day sale:
#        due = partner_invested + pct% × partner_booked_pnl
#    computed with the SAME per-application math as the app's own P&L views
#    (cost/share = amount/allotted_qty; booked = (sell_price−cost)×sell_qty)
#  • pre-listing, the share shows as "accruing" at CMP — payable triggers on
#    the first sell entry (partner's capital is his until the refund unblocks
#    back in HIS bank, so non-allotments need no tracking at all)
# ----------------------------------------------------------------------------
DEFAULT_PARTNER_PCT = 50.0


def _partner_maps():
    frs = rows("SELECT * FROM friends WHERE active=1 ORDER BY name, id")
    vpa_map = {}          # lowercased vpa -> friend_id (auto-detects partner funding)
    for v in rows("SELECT fv.friend_id, fv.vpa FROM friend_vpas fv JOIN friends f ON f.id=fv.friend_id"):
        vpa_map[(v["vpa"] or "").strip().lower()] = v["friend_id"]
    alias_map = {}        # lowercased shorthand label -> (friend_id, from_date)
    for a in rows("SELECT fa.friend_id, fa.label, fa.from_date FROM friend_aliases fa JOIN friends f ON f.id=fa.friend_id"):
        alias_map[(a["label"] or "").strip().lower()] = (a["friend_id"], a["from_date"] or "")
    pct_map = {(p["friend_id"], p["ipo_id"]): p["pct"]
               for p in rows("SELECT friend_id, ipo_id, pct FROM friend_ipo_pct")}
    return frs, vpa_map, alias_map, pct_map


def _partner_fid(vpa_map, alias_map, upi, ipo):
    """Resolve an application's UPI text to a partner friend_id. Full VPAs
    match exactly (always on, no date gate — nobody types 20 chars by habit).
    Shorthand aliases match too, but only from the partnership start date
    onwards (from_date): the same label may predate the partnership (fix #17).
    A blank open_date on the IPO passes the gate conservatively (undated ⇒ new)."""
    key = (upi or "").strip().lower()
    fid = vpa_map.get(key)
    if fid:
        return fid
    hit = alias_map.get(key)
    if hit and (hit[1] or "") <= (ipo.get("open_date") or "9999"):
        return hit[0]
    return None


def _a_pnl_split(a: dict, cmp_: float):
    """Mirror the frontend's bookedPnl/unrealPnl for one application."""
    qty = a["allotted_qty"] or 0
    base = qty if qty > 0 else (a["sell_qty"] or 0)
    cost = (a["amount"] or 0) / base if base > 0 else 0.0
    sold = (a["sell_qty"] or 0) if a["allotment"] == "allotted" else 0
    booked = ((a["sell_price"] or 0) - cost) * sold if sold > 0 else 0.0
    open_q = max(0, qty - (a["sell_qty"] or 0))
    accr = ((cmp_ or 0) - cost) * open_q if (a["allotment"] == "allotted" and cmp_ and open_q > 0) else 0.0
    return booked, accr


def partner_summary(ipo_id: int = None) -> dict:
    frs, vpa_map, alias_map, pct_map = _partner_maps()
    friends_out = []
    for f in frs:
        friends_out.append({**f,
                            "vpas": rows("SELECT id, vpa FROM friend_vpas WHERE friend_id=? ORDER BY id",
                                         (f["id"],)),
                            "aliases": rows("SELECT id, label, from_date FROM friend_aliases WHERE friend_id=? ORDER BY id",
                                            (f["id"],))})
    base = {"friends": friends_out, "default_pct": DEFAULT_PARTNER_PCT,
            "ipos": [], "pending_total": 0.0, "pending_n": 0,
            "cash": [], "khata": []}
    if not frs:
        return base
    fids = {f["id"] for f in frs}
    ipos = rows("SELECT * FROM ipos" + (" WHERE id=?" if ipo_id else ""),
                (ipo_id,) if ipo_id else ())
    ptot, pn = 0.0, 0
    for i in ipos:
        apps = rows("SELECT * FROM applications WHERE ipo_id=? AND applied=1", (i["id"],))
        inv_by, book_by, acr_by, sold_by = {}, {}, {}, {}
        for a in apps:
            fid = _partner_fid(vpa_map, alias_map, a.get("upi"), i)
            if not fid or fid not in fids:
                continue
            if a["allotment"] != "allotted":
                continue  # partner money simply unblocks back in HIS bank
            b, ar = _a_pnl_split(a, i.get("cmp"))
            inv_by[fid] = inv_by.get(fid, 0.0) + (a["amount"] or 0)
            book_by[fid] = book_by.get(fid, 0.0) + b
            acr_by[fid] = acr_by.get(fid, 0.0) + ar
            if (a["sell_qty"] or 0) > 0:
                sold_by[fid] = True
        for f in frs:
            override = pct_map.get((f["id"], i["id"]))
            involved = f["id"] in inv_by or (f["id"] in acr_by and acr_by[f["id"]] != 0) or f["id"] in book_by
            if not involved and override is None:
                continue
            pct = float(override) if override is not None else DEFAULT_PARTNER_PCT
            inv = inv_by.get(f["id"], 0.0)
            book = book_by.get(f["id"], 0.0)
            acr = acr_by.get(f["id"], 0.0)
            due = round(inv + pct / 100.0 * book)
            paid = rows("""SELECT COALESCE(SUM(amount),0) s FROM friend_settlements
                            WHERE friend_id=? AND ipo_id=?""", (f["id"], i["id"]))[0]["s"] or 0.0
            pend = round(due - paid, 2)
            sold_any = bool(sold_by.get(f["id"]))
            # payable nags begin only once something is actually sold (that's
            # when proceeds hit the user's banks). Before that: "accruing".
            counts = sold_any
            base["ipos"].append({
                "ipo_id": i["id"], "name": i["name"], "listing_date": i.get("listing_date") or "",
                "status": ipo_status(i), "friend_id": f["id"], "friend": f["name"],
                "pct": pct, "override": override is not None,
                "invested": round(inv, 2), "booked": round(book, 2),
                "friend_share": round(pct / 100.0 * book, 2),
                "my_share": round((100.0 - pct) / 100.0 * book, 2),
                "est_accr_friend": round(pct / 100.0 * acr, 2),
                "due": due, "paid": round(paid, 2),
                "pending": max(0.0, pend) if counts else 0.0,
                "state": ("settled" if (due > 0 and pend <= 0.5 and counts)
                          else ("payable" if counts else "accruing"))})
            if counts and pend > 0.5:
                ptot += pend
                pn += 1
    base["ipos"].sort(key=lambda r: (0 if r["state"] == "payable" else (1 if r["state"] == "accruing" else 2),
                                     r["listing_date"] or "9999", r["ipo_id"]), reverse=False)
    base["pending_total"] = round(ptot, 2)
    base["pending_n"] = pn
    # ---- fix #18: khata ---- running balance per friend: IPO dues still open
    # (payable state only — pre-sale there's no cash obligation yet) MINUS
    # manual cash already sent (advances/adjustments ride as credit).
    base["cash"] = rows("""SELECT c.*, f.name friend FROM friend_cash c
                            JOIN friends f ON f.id=c.friend_id
                            ORDER BY c.id DESC LIMIT 40""")
    pend_by = {}
    for r in base["ipos"]:
        if r["pending"] > 0.5:
            pend_by[r["friend_id"]] = pend_by.get(r["friend_id"], 0.0) + r["pending"]
    credit_by = {c["friend_id"]: 0.0 for c in base["cash"]}
    for c in base["cash"]:
        credit_by[c["friend_id"]] = credit_by.get(c["friend_id"], 0.0) + (c["amount"] or 0)
    for f in frs:
        pend = round(pend_by.get(f["id"], 0.0), 2)
        cred = round(credit_by.get(f["id"], 0.0), 2)
        base["khata"].append({"friend_id": f["id"], "friend": f["name"],
                              "payable": pend, "cash_credit": cred,
                              "balance": round(pend - cred, 2)})
    return base


@app.get("/api/partner")
def api_partner():
    return partner_summary()


@app.post("/api/partner/friends")
def api_friend_add(b: dict = Body(...)):
    name = (b.get("name") or "").strip()
    if not name:
        raise HTTPException(400, "Name required")
    run("INSERT INTO friends(name, note) VALUES(?,?)", (name, (b.get("note") or "").strip()))
    backup_now()
    return partner_summary()


@app.put("/api/partner/friends/{fid}")
def api_friend_update(fid: int, b: dict = Body(...)):
    f = rows("SELECT * FROM friends WHERE id=?", (fid,))
    if not f:
        raise HTTPException(404, "friend not found")
    f = f[0]
    run("UPDATE friends SET name=?, note=?, active=? WHERE id=?",
        ((b.get("name") or f["name"]).strip(), b.get("note", f["note"]),
         1 if b.get("active", f["active"]) else 0, fid))
    backup_now()
    return partner_summary()


@app.post("/api/partner/friends/{fid}/vpas")
def api_vpa_add(fid: int, b: dict = Body(...)):
    if not rows("SELECT 1 x FROM friends WHERE id=?", (fid,)):
        raise HTTPException(404, "friend not found")
    vpa = (b.get("vpa") or "").strip().lower()
    if not vpa or "@" not in vpa:
        raise HTTPException(400, "Enter a full UPI ID like name@okhdfc")
    if rows("SELECT 1 x FROM friend_vpas WHERE vpa=?", (vpa,)):
        raise HTTPException(400, "This UPI ID is already saved")
    run("INSERT INTO friend_vpas(friend_id, vpa) VALUES(?,?)", (fid, vpa))
    backup_now()
    return partner_summary()


@app.delete("/api/partner/friends/{fid}/vpas/{vid}")
def api_vpa_del(fid: int, vid: int):
    run("DELETE FROM friend_vpas WHERE id=? AND friend_id=?", (vid, fid))
    backup_now()
    return partner_summary()


_ALIAS_OK = re.compile(r"^[a-z0-9][a-z0-9 ._+\-]{0,39}$")


@app.post("/api/partner/friends/{fid}/aliases")
def api_alias_add(fid: int, b: dict = Body(...)):
    """Save a shorthand label the user types on applications that means
    partner money ("n sbi"). Normalized lowercase; optionally date-gated so
    pre-partnership uses of the same label stay out (fix #17)."""
    if not rows("SELECT 1 x FROM friends WHERE id=?", (fid,)):
        raise HTTPException(404, "friend not found")
    label = re.sub(r"\s+", " ", (b.get("label") or "").strip().lower())
    if "@" in label:
        raise HTTPException(400, "That's a full UPI ID — use + UPI instead")
    if not _ALIAS_OK.match(label):
        raise HTTPException(400, "Label: 1–40 chars, letters/numbers/spaces only")
    from_date = (b.get("from_date") or "").strip()
    if from_date and not re.fullmatch(r"\d{4}-\d{2}-\d{2}", from_date):
        raise HTTPException(400, "from_date must be YYYY-MM-DD")
    if rows("SELECT 1 x FROM friend_aliases WHERE label=?", (label,)):
        raise HTTPException(400, "This label is already saved")
    if rows("SELECT 1 x FROM friend_vpas WHERE vpa=?", (label,)):
        raise HTTPException(400, "Already saved as a UPI ID")
    run("INSERT INTO friend_aliases(friend_id, label, from_date) VALUES(?,?,?)",
        (fid, label, from_date))
    backup_now()
    return partner_summary()


@app.delete("/api/partner/friends/{fid}/aliases/{aid}")
def api_alias_del(fid: int, aid: int):
    run("DELETE FROM friend_aliases WHERE id=? AND friend_id=?", (aid, fid))
    backup_now()
    return partner_summary()


@app.post("/api/partner/cash")
def api_cash_add(b: dict = Body(...)):
    """Khata manual entry: money sent to the partner NOT tied to any IPO
    (advance / adjustment). Reduces the running khata balance (fix #18)."""
    fid = int(b.get("friend_id") or 0)
    if not rows("SELECT 1 x FROM friends WHERE id=?", (fid,)):
        raise HTTPException(404, "friend not found")
    amount = float(b.get("amount") or 0)
    if amount <= 0:
        raise HTTPException(400, "Amount must be positive")
    run("""INSERT INTO friend_cash(friend_id, amount, note, paid_on)
           VALUES(?,?,?,?)""",
        (fid, round(amount, 2), (b.get("note") or "").strip()[:120],
         (b.get("paid_on") or today_str())))
    backup_now()
    return partner_summary()


@app.delete("/api/partner/cash/{cid}")
def api_cash_del(cid: int):
    run("DELETE FROM friend_cash WHERE id=?", (cid,))
    backup_now()
    return partner_summary()


@app.post("/api/partner/net_proceeds")
def api_net_proceeds(b: dict = Body(...)):
    """He enters ONE number — the TOTAL after-tax proceeds that actually hit
    the banks for an IPO (per his rule: no tax math in the app, no ambiguity).
    Every won lot gets the same per-share net price, so booked P&L, the
    partner split AND the rest of the app (P&L tab, KPIs) all update in one
    shot. Mixed funding stays exactly proportional: the partner's share rides
    on his lots only. Already-priced lots need confirm=true (overwrite).
    Model: everything sells on listing day — sell_qty = allotted_qty."""
    iid = int(b.get("ipo_id") or 0)
    amount = float(b.get("amount") or 0)
    if amount <= 0:
        raise HTTPException(400, "Amount must be positive")
    if not rows("SELECT 1 x FROM ipos WHERE id=?", (iid,)):
        raise HTTPException(404, "ipo not found")
    won = rows("""SELECT * FROM applications WHERE ipo_id=? AND applied=1
                   AND allotment='allotted' AND allotted_qty>0""", (iid,))
    if not won:
        raise HTTPException(400, "No winning lots recorded for this IPO yet")
    qty = sum(a["allotted_qty"] or 0 for a in won)
    already = [a for a in won if (a["sell_qty"] or 0) > 0]
    if already and not b.get("confirm"):
        return {"needs_confirm": True, "already_rows": len(already), "qty": qty,
                "detail": f"{len(already)} won lot(s) already have a sale price — applying replaces them"}
    ps = round(amount / qty, 4)
    sold_on = (b.get("sold_on") or "").strip() or today_str()
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", sold_on):
        raise HTTPException(400, "sold_on must be YYYY-MM-DD")
    with LOCK, get_db() as con:
        for a in won:
            con.execute("""UPDATE applications SET sell_price=?, sell_qty=allotted_qty,
                            sold_on=? WHERE id=?""", (ps, sold_on, a["id"]))
        con.commit()
    backup_now()
    return {"ok": True, "qty": qty, "per_share": ps, "rows_updated": len(won),
            "sold_on": sold_on, "partner": partner_summary(iid)}


@app.post("/api/partner/pct")
def api_pct_set(b: dict = Body(...)):
    fid, iid = int(b.get("friend_id") or 0), int(b.get("ipo_id") or 0)
    if not rows("SELECT 1 x FROM friends WHERE id=?", (fid,)):
        raise HTTPException(404, "friend not found")
    if not rows("SELECT 1 x FROM ipos WHERE id=?", (iid,)):
        raise HTTPException(404, "ipo not found")
    pct = b.get("pct")
    if pct is None:   # clear the IPO-specific override → back to the default
        run("DELETE FROM friend_ipo_pct WHERE friend_id=? AND ipo_id=?", (fid, iid))
    else:
        pct = float(pct)
        if not (0.0 <= pct <= 100.0):
            raise HTTPException(400, "Share % must be between 0 and 100")
        run("""INSERT INTO friend_ipo_pct(friend_id, ipo_id, pct, updated_at)
               VALUES(?,?,?, datetime('now','localtime'))
               ON CONFLICT(friend_id, ipo_id) DO UPDATE SET pct=excluded.pct,
               updated_at=excluded.updated_at""", (fid, iid, pct))
    backup_now()
    return partner_summary()


@app.post("/api/partner/settle")
def api_settle(b: dict = Body(...)):
    fid, iid = int(b.get("friend_id") or 0), int(b.get("ipo_id") or 0)
    amount = float(b.get("amount") or 0)
    if amount <= 0:
        raise HTTPException(400, "Amount must be positive")
    cur = next((r for r in partner_summary(iid)["ipos"] if r["friend_id"] == fid), None)
    if not cur:
        raise HTTPException(400, "No partner share found for this IPO")
    open_due = cur["due"] - cur["paid"]
    if amount > open_due + 0.5:
        raise HTTPException(400, f"Only ₹{open_due:,.0f} is pending for this IPO — can't over-settle")
    run("""INSERT INTO friend_settlements(friend_id, ipo_id, amount, paid_on, note)
           VALUES(?,?,?,?,?)""",
        (fid, iid, amount, (b.get("paid_on") or today_str()), (b.get("note") or "").strip()[:120]))
    backup_now()
    return partner_summary()


@app.delete("/api/partner/settle/{sid}")
def api_settle_del(sid: int):
    run("DELETE FROM friend_settlements WHERE id=?", (sid,))
    backup_now()
    return partner_summary()


@app.get("/api/partner/settlements")
def api_settle_list():
    return rows("""SELECT s.*, f.name friend, i.name ipo_name FROM friend_settlements s
                    JOIN friends f ON f.id=s.friend_id JOIN ipos i ON i.id=s.ipo_id
                    ORDER BY s.id DESC LIMIT 40""")


# ---- accounts ----
@app.post("/api/accounts/{aid}/move")
def move_account(aid: int, b: dict = Body(...)):
    """Move one account up/down in the custom Applicants order (Accounts tab)."""
    direction = -1 if str(b.get("dir")) in ("-1", "up") else 1
    accts = rows("SELECT id, sort FROM accounts ORDER BY sort, holder, id")
    idx = next((i for i, a in enumerate(accts) if a["id"] == aid), None)
    if idx is None:
        raise HTTPException(404, "account not found")
    j = idx + direction
    if 0 <= j < len(accts):
        a, o = accts[idx], accts[j]
        with LOCK, get_db() as con:  # normalize then swap
            for n, x in enumerate(accts):
                con.execute("UPDATE accounts SET sort=? WHERE id=?", ((n + 1) * 10, x["id"]))
            con.execute("UPDATE accounts SET sort=? WHERE id=?", ((j + 1) * 10, a["id"]))
            con.execute("UPDATE accounts SET sort=? WHERE id=?", ((idx + 1) * 10, o["id"]))
            con.commit()
    return {"ok": True}


@app.post("/api/accounts")
def create_account(b: dict = Body(...)):
    holder = (b.get("holder") or "").strip()[:60]
    if not holder:
        raise HTTPException(400, "holder name required")
    pan = (b.get("pan") or "").strip().upper()
    if pan and not re.fullmatch(r"[A-Z]{5}\d{4}[A-Z]", pan):
        raise HTTPException(400, "PAN format looks wrong (ABCDE1234F)")
    cdsl = (b.get("cdsl") or "").strip()
    if cdsl and not re.fullmatch(r"\d{16}", cdsl):
        raise HTTPException(400, "CDSL BO ID must be 16 digits")
    nxt = (rows("SELECT COALESCE(MAX(sort),0) m FROM accounts")[0]["m"] or 0) + 10
    aid = run("INSERT INTO accounts(holder,pan,cdsl,broker,bank,upi,auth_mode,notes,active,sort) VALUES(?,?,?,?,?,?,?,?,?,?)",
              (holder, pan, cdsl, str(b.get("broker", ""))[:60], str(b.get("bank", ""))[:60],
               str(b.get("upi", ""))[:80],
               str(b.get("auth_mode", ""))[:10], str(b.get("notes", ""))[:300],
               1 if b.get("active", True) else 0, nxt))
    return {"ok": True, "id": aid}


@app.put("/api/accounts/{aid}")
def update_account(aid: int, b: dict = Body(...)):
    pan = (b.get("pan") or "").strip().upper()
    cdsl = (b.get("cdsl") or "").strip()
    if pan and not re.fullmatch(r"[A-Z]{5}\d{4}[A-Z]", pan):
        raise HTTPException(400, "PAN format looks wrong")
    if cdsl and not re.fullmatch(r"\d{16}", cdsl):
        raise HTTPException(400, "CDSL BO ID must be 16 digits")
    run("""UPDATE accounts SET holder=?,pan=?,cdsl=?,broker=?,bank=?,upi=?,auth_mode=?,notes=?,active=? WHERE id=?""",
        (b.get("holder", "").strip()[:60], pan, cdsl, str(b.get("broker", ""))[:60],
         str(b.get("bank", ""))[:60], str(b.get("upi", ""))[:80],
         str(b.get("auth_mode", ""))[:10], str(b.get("notes", ""))[:300],
         1 if b.get("active", True) else 0, aid))
    return {"ok": True}


@app.delete("/api/accounts/{aid}")
def delete_account(aid: int):
    # FK CASCADE removes this account's application rows too — report how much
    # history went with it so the UI confirm can say the real cost.
    n = rows("SELECT COUNT(*) c FROM applications WHERE account_id=?", (aid,))[0]["c"]
    run("DELETE FROM accounts WHERE id=?", (aid,))
    return {"ok": True, "removed_applications": n}


# ---- ipos ----
@app.post("/api/ipos")
def create_ipo(b: dict = Body(...)):
    name = (b.get("name") or "").strip()
    if not name:
        raise HTTPException(400, "IPO name required")
    iid = run("""INSERT INTO ipos(name,registrar,registrar_ref,open_date,close_date,price_min,price_max,
                 lot_size,allotment_date,listing_date,board,symbol,cmp,gmp,source,notes)
                 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,'manual',?)""",
              (name, b.get("registrar", "Other"), b.get("registrar_ref", ""), _dt(b.get("open_date"), "open date"),
               _dt(b.get("close_date"), "close date"), _f(b.get("price_min") or 0, "price min", 0, 1e6),
               _f(b.get("price_max") or 0, "price max", 0, 1e6),
               _i(b.get("lot_size") or 0, "lot size", 0, 1e8), _dt(b.get("allotment_date"), "allotment date"),
               _dt(b.get("listing_date"), "listing date"),
               b.get("board", "Mainboard"), b.get("symbol", ""), _f(b.get("cmp") or 0, "CMP", 0, 1e7),
               _f(b.get("gmp") or 0, "GMP", -1e5, 1e6), b.get("notes", "")))
    return {"ok": True, "id": iid}


@app.put("/api/ipos/{iid}")
def update_ipo(iid: int, b: dict = Body(...)):
    # partial-friendly: only keys actually sent are written — a partial update
    # can never blank the rest of the row.
    cur_l = rows("SELECT * FROM ipos WHERE id=?", (iid,))
    if not cur_l:
        raise HTTPException(404, "ipo not found")
    cur = cur_l[0]

    def g(k):
        return b[k] if k in b and b[k] is not None else cur.get(k)

    def gf(k, field, lo=None, hi=None):   # validate only when the caller sent it
        return _f(g(k) or 0, field, lo, hi) if k in b else (cur.get(k) or 0)

    def gi(k, field, lo=None, hi=None):
        return _i(g(k) or 0, field, lo, hi) if k in b else (cur.get(k) or 0)

    def gd(k, field):
        return _dt(g(k), field) if k in b else (cur.get(k) or "")

    run("""UPDATE ipos SET name=?,registrar=?,registrar_ref=?,open_date=?,close_date=?,price_min=?,price_max=?,
           lot_size=?,allotment_date=?,listing_date=?,board=?,symbol=?,cmp=?,gmp=?,notes=? WHERE id=?""",
        (str(g("name") or "").strip(), str(g("registrar") or "Other"), str(g("registrar_ref") or ""),
         gd("open_date", "open date"), gd("close_date", "close date"), gf("price_min", "price min", 0, 1e6),
         gf("price_max", "price max", 0, 1e6), gi("lot_size", "lot size", 0, 1e8),
         gd("allotment_date", "allotment date"),
         gd("listing_date", "listing date"), g("board") or "Mainboard", g("symbol") or "",
         gf("cmp", "CMP", 0, 1e7), gf("gmp", "GMP", -1e5, 1e6), g("notes") or "", iid))
    return {"ok": True}


@app.delete("/api/ipos/{iid}")
def delete_ipo(iid: int):
    run("DELETE FROM ipos WHERE id=?", (iid,))
    return {"ok": True}


@app.post("/api/ipos/sync_live")
def api_sync_live():
    try:
        out = {"ok": True, **sync_live_ipos()}
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, 500)
    threading.Thread(target=arthan.refresh_market, daemon=True).start()
    return out


# ---- applications ----
def upsert_app(ipo_id, acc_id, fields: dict, auto_amount=True):
    ex = rows("SELECT * FROM applications WHERE ipo_id=? AND account_id=?", (ipo_id, acc_id))
    acct = rows("SELECT * FROM accounts WHERE id=?", (acc_id,))
    ipo = rows("SELECT * FROM ipos WHERE id=?", (ipo_id,))
    if not ipo:
        raise HTTPException(404, "ipo not found")
    ipo = ipo[0]
    base = ex[0] if ex else {}
    merged = {**base, **{k: v for k, v in fields.items() if v is not None}}

    # auto-fill UPI from account default
    if not merged.get("upi") and acct:
        merged["upi"] = acct[0].get("upi", "")
    # auto amount from lots * lot_size * upper band
    if auto_amount and merged.get("lots") and ipo.get("lot_size") and ipo.get("price_max"):
        merged["amount"] = round(int(merged["lots"]) * ipo["lot_size"] * ipo["price_max"], 2)
    # sensible refund defaults
    if merged.get("allotment") == "allotted":
        merged["refund"] = "na"
    elif merged.get("allotment") == "not_allotted" and merged.get("refund") in ("na", "", None):
        merged["refund"] = "pending"
    # stamp the sale date when a sale is first recorded on a row that has none —
    # month-to-month profit reports depend on this (fallback: listing month)
    if (merged.get("sell_qty") or 0) > 0 and not merged.get("sold_on"):
        merged["sold_on"] = today_str()

    if ex:
        sets = ",".join(f"{k}=?" for k in merged if k != "id")
        vals = [merged[k] for k in merged if k != "id"]
        run(f"UPDATE applications SET {sets}, updated_at=datetime('now','localtime') WHERE id=?", (*vals, ex[0]["id"]))
        return ex[0]["id"]
    cols = ["ipo_id", "account_id"] + [k for k in merged if k not in ("id", "ipo_id", "account_id", "updated_at")]
    vals = [ipo_id, acc_id] + [merged[k] for k in cols[2:]]
    # atomic upsert: a second writer racing the same (ipo, account) pair lands
    # as an UPDATE instead of a UNIQUE-constraint 500 on the user's screen
    sets = ", ".join(f"{k}=excluded.{k}" for k in cols[2:])
    return run(f"""INSERT INTO applications({','.join(cols)})
                   VALUES({','.join('?' * len(cols))})
                   ON CONFLICT(ipo_id, account_id) DO UPDATE SET {sets},
                   updated_at=datetime('now','localtime')""", vals)


@app.post("/api/applications")
def save_application(b: dict = Body(...)):
    ipo_id = _i(b.get("ipo_id"), "ipo_id"); acc_id = _i(b.get("account_id"), "account_id")
    fields = {}
    if "applied" in b:
        fields["applied"] = _i(b["applied"], "applied", 0, 1)
    if "lots" in b:
        fields["lots"] = _i(b["lots"], "lots", 0, 10000)
    if "amount" in b:
        fields["amount"] = _f(b["amount"], "amount", 0, 1e9)
    if "allotted_qty" in b:
        fields["allotted_qty"] = _i(b["allotted_qty"], "allotted qty", 0, 1e8)
    if "sell_qty" in b:
        fields["sell_qty"] = _i(b["sell_qty"], "sold qty", 0, 1e8)
    if "sell_price" in b:
        fields["sell_price"] = _f(b["sell_price"], "sell price", 0, 1e7)
    if "sold_on" in b:
        fields["sold_on"] = _dt(b["sold_on"], "sold-on date")
    for k in ("mandate_status",):
        if k in b:
            if b[k] not in ("pending", "approved", "rejected", "expired"):
                raise HTTPException(400, f"bad mandate status '{b[k]}'")
            fields[k] = b[k]
    for k in ("allotment",):
        if k in b:
            if b[k] not in ("pending", "allotted", "not_allotted"):
                raise HTTPException(400, f"bad allotment status '{b[k]}'")
            fields[k] = b[k]
    for k in ("refund",):
        if k in b:
            if b[k] not in ("na", "pending", "received"):
                raise HTTPException(400, f"bad refund status '{b[k]}'")
            fields[k] = b[k]
    for k in ("app_no", "category", "upi", "checked_note"):
        if k in b and b[k] is not None:
            fields[k] = str(b[k])[:120]
    # Cross-field invariants — the Allotment and Refund dropdowns must never
    # drift apart (they used to: marking not_allotted left refund at n/a so the
    # money stayed "blocked" forever; marking allotted left refund pending so
    # shares AND money counted at once). a 'received' refund is never rewound.
    if fields.get("allotment") == "allotted":
        fields["refund"] = "na"          # money became shares — no refund to track
    elif fields.get("allotment") == "not_allotted" and fields.get("refund") in (None, "na"):
        fields["refund"] = "pending"     # money must come back — start tracking
    aid = upsert_app(ipo_id, acc_id, fields, auto_amount=("amount" not in b))
    # UPI rotation: the per-application ("used") UPI is stored on this row only.
    # The account's DEFAULT UPI never changes from here — edit it in Accounts.
    return {"ok": True, "id": aid}


# --- UPI ownership (fix #26) --------------------------------------------------
# Every UPI string/label on an application can be mapped to its owner. The
# dashboard renders one tap-to-expand row per UPI ("who got which allotment via
# this UPI"); the frontend asks this question the first time it sees a new one.
def _upi_key(u: str) -> str:
    return re.sub(r"\s+", " ", (u or "").strip()).lower()


@app.post("/api/upi/owner")
def upi_owner_set(b: dict = Body(...)):
    upi = re.sub(r"\s+", " ", str(b.get("upi") or "").strip())
    if not upi:
        raise HTTPException(400, "upi required")
    owner = str(b.get("owner") or "").strip()[:80]
    fid = b.get("friend_id")
    if fid is not None:
        fid = _i(fid, "friend_id")
        fr = rows("SELECT id, name FROM friends WHERE id=?", (fid,))
        if not fr:
            raise HTTPException(404, "friend not found")
        if not owner:                      # default the label to the friend's name
            owner = fr[0]["name"]
        if "@" in upi:
            # a full VPA owned by the partner belongs in the money map too —
            # partner detection then works for every future application
            run("INSERT OR IGNORE INTO friend_vpas(friend_id, vpa) VALUES (?,?)", (fid, upi))
    if not owner and fid is None:
        raise HTTPException(400, "give an owner name or pick the partner")
    key = _upi_key(upi)
    run("""INSERT INTO upi_owners(key, upi, owner, friend_id) VALUES (?,?,?,?)
           ON CONFLICT(key) DO UPDATE SET upi=excluded.upi, owner=excluded.owner,
                                          friend_id=excluded.friend_id""",
        (key, upi, owner, fid))
    schedule_backup()
    return {"ok": True, "key": key, "owner": owner}


@app.delete("/api/upi/owner")
def upi_owner_del(b: dict = Body(...)):
    key = _upi_key(str(b.get("upi") or ""))
    if not key:
        raise HTTPException(400, "upi required")
    # NOTE: we deliberately do NOT remove any friend_vpas row — partner money
    # math must never silently lose a VPA; unlink it in the Partner tab instead.
    run("DELETE FROM upi_owners WHERE key=?", (key,))
    schedule_backup()
    return {"ok": True}


@app.post("/api/ipos/{iid}/mandates")
def set_all_mandates(iid: int, b: dict = Body(...)):
    status = b.get("status", "approved")
    if status not in ("pending", "approved", "rejected", "expired"):
        raise HTTPException(400, "bad status")
    with LOCK, get_db() as con:
        cur = con.execute("UPDATE applications SET mandate_status=?, updated_at=datetime('now','localtime') WHERE ipo_id=? AND applied=1", (status, iid))
        con.commit()
        n = cur.rowcount
    if n:
        backup_now()  # instant push — one-tap bulk writes must survive a free-host hard kill
    return {"ok": True, "updated": n}


@app.post("/api/ipos/{iid}/funds_unblocked")
def unblock_all_funds(iid: int):
    """One tap: every pending refund for this IPO -> received (funds unblocked).
       Only rows already waiting on a refund flip — allotted rows (money
       debited) and undecided rows are never touched."""
    with LOCK, get_db() as con:
        cur = con.execute(
            "UPDATE applications SET refund='received', "
            "updated_at=datetime('now','localtime') "
            "WHERE ipo_id=? AND applied=1 AND refund='pending'", (iid,))
        con.commit()
        n = cur.rowcount
    if n:
        # Instant push, not the 25 s debounce — a hard-kill inside that window
        # once rolled a successful "All funds unblocked" tap back (toast said
        # done, table/dashboard reverted to the older backup on restart).
        backup_now()
    return {"ok": True, "unblocked": n}


@app.post("/api/ipos/{iid}/resolve_pending_allotments")
def resolve_pending_allotments(iid: int):
    """IPO decided (listed or allotment done) but some rows still say
    'pending'? Each stale row keeps its amount counted as blocked forever and
    the table never looks finished. One tap marks every undecided applied row
    NOT allotted and queues its refund — only rows that genuinely got no
    shares should be swept (the button tells the user so)."""
    ipo_l = rows("SELECT * FROM ipos WHERE id=?", (iid,))
    if not ipo_l:
        raise HTTPException(404, "ipo not found")
    st = ipo_status(ipo_l[0])
    if st not in ("listed", "allotment_done"):
        raise HTTPException(400, f"still in '{st}' — clean pending rows only after the result/listing is out")
    with LOCK, get_db() as con:
        cur = con.execute(
            """UPDATE applications SET allotment='not_allotted', allotted_qty=0,
               refund=CASE WHEN refund='na' THEN 'pending' ELSE refund END,
               checked_note='pending cleared: marked not allotted after result (cleanup)',
               updated_at=datetime('now','localtime')
               WHERE ipo_id=? AND applied=1 AND allotment='pending'""", (iid,))
        con.commit()
        n = cur.rowcount
    if n:
        backup_now()  # verdict-class write — never let a hard-kill roll it back
    return {"ok": True, "updated": n, "ipo_status": st}


@app.post("/api/ipos/{iid}/sold_all")
def sold_all(iid: int, b: dict = Body(default={})):
    """One tap: book every allotted, not-fully-sold share of this IPO at one
       price (defaults to the IPO's CMP). Rows already fully sold are skipped."""
    price = b.get("price")
    ipo_l = rows("SELECT * FROM ipos WHERE id=?", (iid,))
    if not ipo_l:
        raise HTTPException(404, "ipo not found")
    if price is None:
        price = ipo_l[0].get("cmp") or 0
    try:
        price = float(price or 0)
    except (TypeError, ValueError):
        raise HTTPException(400, "bad price")
    if price <= 0:
        raise HTTPException(400, "no price given and CMP not set for this IPO")
    with LOCK, get_db() as con:
        cur = con.execute(
            "UPDATE applications SET sell_qty=allotted_qty, sell_price=?, "
            "sold_on=?, updated_at=datetime('now','localtime') "
            "WHERE ipo_id=? AND allotment='allotted' AND allotted_qty>COALESCE(sell_qty,0)",
            (price, today_str(), iid))  # IST calendar day — Render hosts run UTC,
                                        # so SQL 'localtime' stamped midnight sales a day early
        con.commit()
        n = cur.rowcount
    if n:
        backup_now()  # instant push — same hard-kill rollback class as funds_unblocked
    return {"ok": True, "sold_rows": n, "price": price}


@app.get("/api/export/pnl.csv")
def export_pnl_csv():
    """Full book as CSV — one tap, opens in Excel/Sheets on the phone."""
    import csv
    import io

    def _csafe(v):
        # spreadsheet formula-injection guard: a free-text cell opening with
        # = + - @ would EXECUTE as a formula when the user opens the CSV in
        # Excel/Sheets. Prefix with ' so it stays plain text.
        if isinstance(v, str) and v[:1] in ("=", "+", "-", "@", "\t"):
            return "'" + v
        return v

    ipos_ = {i["id"]: i for i in rows("SELECT * FROM ipos")}
    accs_ = {a["id"]: a for a in rows("SELECT * FROM accounts")}
    apps_ = rows("SELECT * FROM applications WHERE applied=1")
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["IPO", "Listing date", "Account", "Allotment", "Lots",
                "Blocked (Rs)", "Allotted qty", "Cost per share (Rs)",
                "Refund", "CMP (Rs)", "Sold qty", "Sold avg (Rs)",
                "Sold on", "Booked P&L (Rs)", "Open qty", "Unrealized P&L (Rs)",
                "Total P&L (Rs)"])
    for a in apps_:
        i = ipos_.get(a["ipo_id"], {})
        ac = accs_.get(a["account_id"], {})
        qty = a.get("allotted_qty") or 0
        sq, sp = a.get("sell_qty") or 0, a.get("sell_price") or 0
        basis = qty or sq                     # sold shares' cost basis (see summaries)
        cost = round(a["amount"] / basis, 2) if basis else 0
        booked = round((sp - cost) * sq, 2) if a.get("allotment") == "allotted" and sq else 0
        openq = max(0, qty - sq)
        cmp_ = i.get("cmp") or 0
        unreal = round((cmp_ - cost) * openq, 2) if a.get("allotment") == "allotted" else 0
        w.writerow([_csafe(i.get("name", "?")), i.get("listing_date", ""), _csafe(ac.get("holder", "?")),
                    a.get("allotment", ""), a.get("lots", ""), a.get("amount", ""),
                    qty or "", cost or "", a.get("refund", ""), cmp_ or "",
                    sq or "", sp or "", a.get("sold_on", ""),
                    booked or "", openq or "", unreal or "",
                    round(booked + unreal, 2) if (booked or unreal) else ""])
    # ---- report sections: charges + month / FY / calendar-year profits ----
    months, fys, cys = _pnl_period_summaries()
    w.writerow([])
    w.writerow(["CARD & OTHER CHARGES (they eat into profit)"])
    w.writerow(["Month", "Note", "Amount (Rs)"])
    for x in sorted(charges_store()["items"], key=lambda z: z.get("date") or ""):
        w.writerow([(x.get("date") or "")[:7], _csafe(x.get("note", "")), x.get("amount", "")])
    for title, pool, label in (("PROFITS MONTH TO MONTH (booked minus charges)", months, "Month"),
                               ("PROFITS YEAR TO YEAR — FINANCIAL YEAR (Apr-Mar)", fys, "FY"),
                               ("PROFITS YEAR TO YEAR — CALENDAR YEAR", cys, "Year")):
        w.writerow([])
        w.writerow([title])
        w.writerow([label, "Booked P&L (Rs)", "Charges (Rs)", "Net (Rs)"])
        tot = [0.0, 0.0]
        for k in sorted(pool.keys(), reverse=True):
            b2, c2 = pool[k]
            tot[0] += b2
            tot[1] += c2
            w.writerow([k, round(b2, 2), round(c2, 2), round(b2 - c2, 2)])
        w.writerow(["TOTAL", round(tot[0], 2), round(tot[1], 2), round(tot[0] - tot[1], 2)])
    w.writerow([])
    w.writerow(["(sales without a date are counted in their IPO's listing month)"])
    return Response(buf.getvalue(), media_type="text/csv",
                    headers={"Content-Disposition":
                             f'attachment; filename="ipo-pnl-{today_str()}.csv"'})


# ---- monthly charges (credit-card fees & other recurring costs) -------------
# Stored in kv: {"items":[{id,date,amount,note,tpl?}], "templates":[{id,amount,note,since}],
#                "skipped":["<tpl>:<YYYY-MM>", ...]}  -> month entries the user deleted

def charges_store():
    try:
        j = json.loads(kv_get("charges", "{}") or "{}")
    except (TypeError, ValueError):
        j = {}
    if not isinstance(j, dict):
        j = {}
    j.setdefault("items", [])
    j.setdefault("templates", [])
    j.setdefault("skipped", [])
    return j


def _charges_save(j):
    kv_set("charges", json.dumps(j))


def _month_iter(since: str, upto: str):
    y, m = int(since[:4]), int(since[5:7])
    for _ in range(24):  # safety cap: at most 24 months of backfill
        yield f"{y:04d}-{m:02d}"
        if f"{y:04d}-{m:02d}" >= upto:
            return
        m += 1
        if m == 13:
            y, m = y + 1, 1


def _charges_month_roll():
    """Materialize recurring templates into one entry per month (filling gaps —
    a month the app was never opened still owes the card charge)."""
    j = charges_store()
    cur = today_str()[:7]
    changed = False
    skipped = set(j["skipped"])
    have = {(x.get("tpl"), (x.get("date") or "")[:7]) for x in j["items"]}
    for t in j["templates"]:
        since = (t.get("since") or cur)
        for m in _month_iter(since, cur):
            if (t["id"], m) in have or f"{t['id']}:{m}" in skipped:
                continue
            j["items"].append({"id": f"{t['id']}-{m}", "date": m + "-01",
                               "amount": t["amount"], "note": t.get("note", ""),
                               "tpl": t["id"]})
            have.add((t["id"], m))
            changed = True
    if changed:
        j["items"].sort(key=lambda x: x.get("date") or "")
        _charges_save(j)
        try:
            schedule_backup()  # auto-added charges are real data — back them up
        except Exception:
            pass


@app.get("/api/charges")
def list_charges():
    _charges_month_roll()
    return charges_store()


@app.post("/api/charges")
def add_charge(b: dict = Body(...)):
    try:
        amount = round(float(b.get("amount")), 2)
    except (TypeError, ValueError):
        raise HTTPException(400, "amount required")
    if not amount or amount <= 0:
        raise HTTPException(400, "amount must be positive")
    if amount > 5_000_000:
        raise HTTPException(400, "amount looks wrong — monthly charges shouldn't exceed ₹50,00,000")
    note = str(b.get("note") or "").strip()[:80]
    month = str(b.get("month") or "").strip()
    if not re.fullmatch(r"\d{4}-\d{2}", month):
        month = today_str()[:7]
    j = charges_store()
    if b.get("repeat"):
        tid = "tpl-" + secrets.token_hex(3)
        j["templates"].append({"id": tid, "amount": amount, "note": note, "since": month})
        _charges_save(j)
        _charges_month_roll()
    else:
        j["items"].append({"id": "chg-" + secrets.token_hex(3), "date": month + "-01",
                           "amount": amount, "note": note})
        j["items"].sort(key=lambda x: x.get("date") or "")
        _charges_save(j)
    schedule_backup()
    return charges_store()


@app.delete("/api/charges/item/{cid}")
def delete_charge_item(cid: str):
    j = charges_store()
    victim = next((x for x in j["items"] if x.get("id") == cid), None)
    if victim and victim.get("tpl"):
        # remember the deletion so the month roller doesn't recreate it
        key = f"{victim['tpl']}:{(victim.get('date') or '')[:7]}"
        if key not in j["skipped"]:
            j["skipped"].append(key)
    j["items"] = [x for x in j["items"] if x.get("id") != cid]
    _charges_save(j)
    schedule_backup()
    return charges_store()


@app.delete("/api/charges/tpl/{tid}")
def delete_charge_template(tid: str):
    """Stop a recurring monthly charge — past month entries stay as history."""
    j = charges_store()
    j["templates"] = [t for t in j["templates"] if t.get("id") != tid]
    _charges_save(j)
    schedule_backup()
    return charges_store()


def _pnl_period_summaries():
    """Booked P&L and charges grouped by month / financial year (Apr-Mar,
    Indian) / calendar year. Used by the CSV export; the UI runs the same
    math client-side."""
    ipos_ = {i["id"]: i for i in rows("SELECT * FROM ipos")}
    apps_ = rows("""SELECT * FROM applications
                    WHERE applied=1 AND allotment='allotted' AND sell_qty>0""")
    months = {}
    for a in apps_:
        ipo = ipos_.get(a["ipo_id"], {})
        m = (a.get("sold_on") or ipo.get("listing_date") or "")[:7]
        if not m:
            continue
        sq = a.get("sell_qty") or 0
        # cost basis per SOLD share: when a row is partially sold the stored
        # amount covers all shares, so divide by allotted_qty; if the qty was
        # never recorded the amount maps to the sold shares directly.
        basis = (a.get("allotted_qty") or 0) or sq
        cost = a["amount"] / basis if basis else 0
        booked = round(((a.get("sell_price") or 0) - cost) * sq, 2)
        months.setdefault(m, [0.0, 0.0])[0] += booked
    for x in charges_store()["items"]:
        m = (x.get("date") or "")[:7]
        if m:
            months.setdefault(m, [0.0, 0.0])[1] += float(x.get("amount") or 0)

    def fy(m):
        y, mm = int(m[:4]), int(m[5:7])
        s = y if mm >= 4 else y - 1
        return f"FY {s}-{(s + 1) % 100:02d}"

    fys, cys = {}, {}
    for m, (b, c) in months.items():
        for pool, key in ((fys, fy(m)), (cys, m[:4])):
            o = pool.setdefault(key, [0.0, 0.0])
            o[0] += b
            o[1] += c
    return months, fys, cys


@app.post("/api/ipos/{iid}/apply")
def apply_bulk(iid: int, b: dict = Body(...)):
    accs = rows("SELECT * FROM accounts WHERE active=1")
    ids = b.get("account_ids") or [a["id"] for a in accs]
    lots = _i(b.get("lots") or 1, "lots", 1, 10000)
    n = 0
    for a in accs:
        if a["id"] not in ids:
            continue
        upsert_app(iid, a["id"], {"applied": 1, "lots": lots,
                                  "category": b.get("category", "Retail"),
                                  "upi": a.get("upi", "")})
        n += 1
    if n:
        backup_now()  # instant push — bulk apply marks are one-tap, high-value writes
    return {"ok": True, "applied": n}


def run_allotment_checks(ipo: dict, force: bool = False) -> list:
    """Sweep every applied account through the registrar engine, commit verdicts,
       and return per-account result dicts.
       force=True (human tap) bypasses the 30-min company-list cache: on allotment
       day the registrar page updates instantly, and a cached "not published yet"
       list must never block a manual check. Background sweeps keep the cache."""
    engine = ENGINES.get(ipo["registrar"])
    apps = rows("""SELECT a.*, ac.holder, ac.pan, ac.cdsl FROM applications a
                   JOIN accounts ac ON ac.id=a.account_id
                   WHERE a.ipo_id=? AND a.applied=1""", (ipo["id"],))
    results = []
    for a in apps:
        was_pending = a["allotment"] not in ("allotted", "not_allotted")
        # fix #41 (data integrity): a background sweep must not re-litigate a
        # settled verdict. It used to call the engine for already-decided rows
        # too, so a transient "not in list"/"no record" answer could OVERWRITE a
        # real win (proved: 100 allotted shares -> not_allotted in one sweep when
        # listing_date was blank). Decided rows are settled: skip them unless a
        # human explicitly presses re-check (force=True). Also saves registrar
        # calls — the sweep only ever needs the unanswered ones.
        if not was_pending and not force:
            continue
        if engine is None:
            res = {"status": "manual", "note": "Unknown registrar — check manually", "link": REGISTRAR_LINKS.get(ipo["registrar"], "")}
        else:
            try:
                res = engine(ipo, a, force=force)
            except Exception as e:
                res = {"status": "error", "note": str(e), "link": REGISTRAR_LINKS.get(ipo["registrar"], "")}
        # commit definitive outcomes
        if res.get("status") == "ok":
            run("""UPDATE applications SET allotment='allotted', allotted_qty=?, refund='na',
                   checked_note=?, updated_at=datetime('now','localtime') WHERE id=?""",
                (int(res.get("allotted_qty") or 0), res.get("note", ""), a["id"]))
        elif res.get("status") == "not_found":
            run("""UPDATE applications SET allotment='not_allotted', allotted_qty=0,
                   refund=CASE WHEN refund='na' THEN 'pending' ELSE refund END,
                   checked_note=?, updated_at=datetime('now','localtime') WHERE id=?""",
                (res.get("note", ""), a["id"]))
        else:
            # fix #41: 'manual'/'error' means we did NOT get an answer — it must
            # never wipe the note that proves an earlier real verdict ("ALLOTTED
            # 225 shares"), which is his only audit trail for the push he got.
            note = res.get("note", "")
            if not was_pending and a.get("checked_note"):
                note = (str(a["checked_note"]) +
                        f" | re-check {ist_now().strftime('%d %b %H:%M')}: {note}")[:400]
            run("UPDATE applications SET checked_note=?, updated_at=datetime('now','localtime') WHERE id=?",
                (note, a["id"]))
        results.append({"application_id": a["id"], "account_id": a["account_id"],
                        "holder": a["holder"],
                        # fix #12: a verdict counts as push-worthy exactly once —
                        # the sweep re-checks decided rows every cycle, and without
                        # this flag the phone re-rings with news it already told
                        "newly": bool(res.get("status") in ("ok", "not_found") and was_pending),
                        **{k: res.get(k) for k in
                        ("status", "allotted_qty", "note", "link", "matched_company") if res.get(k) is not None}})
    return results


def notify_alotment_result(ipo: dict, results: list):
    """The app's core promise: tell him the moment a verdict lands.

    fix #29 — a WIN is never negotiable: it pushes even with the `allotment`
    pref OFF. The pref only silences the noisy "nobody got shares" message.

    fix #41 — four holes closed here, all of which could swallow real news:
      a) a WIN whose push failed was never retried (the verdict was already
         committed, so `newly` was False on the next sweep) → kv `verdict_unsent`
         remembers it and the next sweep re-pushes.
      b) a WIN that landed during quiet hours was held and then announced by the
         07:00 brief as "N other overnight note" — NEVER named as a win. → when
         the gate holds a win, a 🏆 entry is recorded for the brief explicitly.
      c) misses produced silence whenever the pref was off, with no re-attempt.
      d) `newly` was the only re-notify trigger, so any transient delivery
         failure lost the news permanently.
    """
    decided = [r for r in results if r.get("status") in ("ok", "not_found") and r.get("newly")]
    if not decided:
        return False
    wins = [r for r in decided if r.get("status") == "ok"]
    if wins:
        names = ", ".join(f"{r['holder']} {r.get('allotted_qty') or ''}sh" for r in wins)
        title = f"🏆 {ipo['name'][:26]} — YOU GOT ALLOTMENT!"
        body = f"✅ {names}  ({len(wins)}/{len(decided)} accounts allotted)"
        sent = bool(deliver(title, body, kind="urgent"))
        if sent:
            _verdict_unsent_clear(ipo["id"])
        else:
            # (a) delivery failed or it was held for the 07:00 brief — either way
            # the news has NOT reached him yet, so keep it pending
            _verdict_unsent_add(ipo["id"], "win", title, body)
        return sent
    if not push_prefs().get("allotment", True):
        return False
    title = f"📢 {ipo['name'][:28]} — allotment out!"
    body = ("No allotments this time — refunds will unblock in 1–2 days."
            f"  (0/{len(decided)} allotted)")
    sent = bool(deliver(title, body, kind="urgent"))
    if sent:
        _verdict_unsent_clear(ipo["id"])
    else:
        _verdict_unsent_add(ipo["id"], "miss", title, body)
    return sent


def _verdict_unsent_add(ipo_id, kind, title, body):
    """A verdict we could not deliver yet. Retried by the scheduler until he has
    actually been told (fix #41)."""
    try:
        pend = json.loads(kv_get("verdict_unsent", "{}") or "{}")
    except Exception:
        pend = {}
    pend[str(ipo_id)] = {"kind": kind, "title": title[:70], "body": body[:160],
                         "at": ist_now().strftime("%Y-%m-%d %H:%M")}
    kv_set("verdict_unsent", json.dumps(pend))


def _verdict_unsent_clear(ipo_id):
    try:
        pend = json.loads(kv_get("verdict_unsent", "{}") or "{}")
    except Exception:
        pend = {}
    if pend.pop(str(ipo_id), None) is not None:
        kv_set("verdict_unsent", json.dumps(pend))


def flush_undelivered_verdicts() -> list:
    """fix #41 — retry every verdict the phone never acknowledged. Quiet hours are
    respected through the normal gate (a win held overnight is recorded as a 🏆
    note so the 07:00 brief leads with it by name)."""
    try:
        pend = json.loads(kv_get("verdict_unsent", "{}") or "{}")
    except Exception:
        pend = {}
    done = []
    kept = dict(pend)
    for ipo_id, p in list(pend.items()):
        # fix #42c: the retry queue must obey the same rules as the live path.
        # A queued MISS must not be re-pushed after he switches allotment news
        # off (a WIN is never negotiable and still goes).
        if p.get("kind") == "miss" and not push_prefs().get("allotment", True):
            kept.pop(ipo_id, None)
            continue
        if _quiet_now() and push_prefs().get("quiet", True) and p.get("kind") == "win":
            # do NOT retry loop overnight: leave it for the brief, which names it
            _win_note_for_brief(p.get("title", ""))
            continue
        if deliver(p.get("title", ""), p.get("body", ""), kind="urgent"):
            kept.pop(ipo_id, None)
            done.append(ipo_id)
    # fix #42c: write the MUTATED queue once. The old code rebuilt each write
    # from the original snapshot, so an entry cleared a moment earlier came back.
    if kept != pend:
        kv_set("verdict_unsent", json.dumps(kept))
    if done:
        kv_set("push_last_delivery", json.dumps({"at": ist_now().strftime("%Y-%m-%d %H:%M"),
                                                 "retried": done}))
        try:
            schedule_backup()      # fix #42b: kv queue changes must survive a restart
        except Exception:
            pass
    return done


def _win_note_for_brief(title: str):
    """Make sure a held/failed WIN is announced AS a win by the morning brief."""
    held = json.loads(kv_get("push_held", "[]") or "[]")
    if not any(str(h.get("t", "")).startswith("\U0001F3C6") for h in held):
        held.append({"t": title if title.startswith("\U0001F3C6") else "\U0001F3C6 " + title,
                     "k": "urgent"})
        kv_set("push_held", json.dumps(held[-20:]))


@app.post("/api/ipos/{iid}/notify_result")
def replay_result(iid: int):
    """fix #29: re-fire the result notification from what's already recorded.
    A missed push must never be unrecoverable — this rebuilds the verdict list
    from the DB (no registrar call) and pushes it again."""
    ipo_l = rows("SELECT * FROM ipos WHERE id=?", (iid,))
    if not ipo_l:
        raise HTTPException(404, "ipo not found")
    apps = rows("""SELECT a.allotment, a.allotted_qty, ac.holder FROM applications a
                   JOIN accounts ac ON ac.id=a.account_id WHERE a.ipo_id=? AND a.applied=1""", (iid,))
    decided = [{"status": "ok" if a["allotment"] == "allotted" else "not_found",
                "holder": a["holder"], "allotted_qty": a.get("allotted_qty") or 0,
                "newly": True}
               for a in apps if a["allotment"] in ("allotted", "not_allotted")]
    if not decided:
        raise HTTPException(400, "no allotment verdicts recorded for this IPO yet")
    wins = [r for r in decided if r["status"] == "ok"]
    sent = notify_alotment_result(ipo_l[0], decided)
    return {"ok": True, "verdicts": len(decided), "wins": len(wins), "pushed": bool(sent)}


@app.post("/api/ipos/{iid}/check_allotment")
def check_allotment(iid: int):
    ipo = rows("SELECT * FROM ipos WHERE id=?", (iid,))
    if not ipo:
        raise HTTPException(404, "ipo not found")
    ipo = ipo[0]
    apps = rows("SELECT 1 x FROM applications WHERE ipo_id=? AND applied=1 LIMIT 1", (iid,))
    if not apps:
        raise HTTPException(400, "No applications recorded for this IPO yet")
    results = run_allotment_checks(ipo, force=True)  # human tap — never serve a stale "not out yet"
    if results:
        backup_now()  # verdicts drive push alerts — never let a restart re-notify or roll them back
    try:
        notify_alotment_result(ipo, results)
    except Exception as e:
        print("[push] allotment notify failed:", e, flush=True)
    return {"ok": True, "results": results}


@app.get("/api/alerts")
def api_alerts():
    try:
        return {"ok": True, "alerts": compute_alerts(), "ts": ist_now().strftime("%d %b %Y, %I:%M %p IST")}
    except Exception as e:
        return {"ok": False, "alerts": [], "error": str(e)}


@app.get("/api/market")
def api_market():
    return arthan.market_payload()


@app.get("/api/market/ipo/{iid}")
def api_market_ipo(iid: int):
    return arthan.ipo_snapshot(iid)


@app.post("/api/market/refresh")
def api_market_refresh():
    # one tap refreshes EVERYTHING the user sees: the ARTHAN boards +
    # per-IPO GMP, then the legacy feeds that fill the IPO section's
    # subscription numbers and the cross-check GMP column.
    out = arthan.refresh_market(force=True, gap=6)  # manual tap: quicker gate, stays under host time limit
    def _legacy():  # slow multi-page feeds — catch up in the background
        try:
            print("[refresh tap] subs:", refresh_subscriptions(), flush=True)
            print("[refresh tap] gmp :", refresh_gmp(), flush=True)
        except Exception as e:  # noqa: BLE001
            print("[refresh tap] legacy error:", e, flush=True)
    threading.Thread(target=_legacy, daemon=True).start()
    out["ipo_subs"] = "refreshing in background"
    out["ipo_gmp"] = "refreshing in background"
    return out


_VERIFY_BUSY = {"on": False}


@app.get("/api/market/verify")
def api_market_verify():
    # Deep verification needs ~40s (two source samples + a gate pause),
    # longer than the hosting request limit — so run it in the background.
    # The stored report (shown on the Verification tab) updates when done.
    stored = json.loads(kv_get("arthan_verify", "{}") or "{}")
    queued = False
    if not _VERIFY_BUSY["on"]:
        _VERIFY_BUSY["on"] = True
        queued = True

        def _bg():
            try:
                for attempt in (1, 2):  # retry once — boot-time refreshes can briefly lock the DB
                    try:
                        rep = arthan.daily_verification(gap=6)
                        print("[verify] done:", rep, flush=True)
                        break
                    except Exception as e:  # noqa: BLE001
                        print(f"[verify] attempt {attempt} failed:", e, flush=True)
                        time.sleep(20)
            finally:
                _VERIFY_BUSY["on"] = False
        threading.Thread(target=_bg, daemon=True).start()
    return {"ok": True, "queued": queued,
            "note": "verification running in background (~45s) — the Verification tab updates automatically",
            "last_report": stored}


@app.post("/api/gmp/refresh")
def api_gmp_refresh():
    """IPO-section 💹 button (batch #11): refresh BOTH GMP columns in one tap —
    the ARTHAN engine (owns the displayed value) AND the IPO Ji cross-check
    feed. ARTHAN double-samples with gap=6 like the Market-tab button, so the
    request stays under the host time limit."""
    mkt = {}
    try:
        mkt = arthan.refresh_market(force=True, gap=6)
    except Exception as e:
        mkt = {"ok": False, "matched": 0, "verified": 0, "errors": [f"market engine: {e}"]}
    out = refresh_gmp()
    out["market"] = {"ok": bool(mkt.get("ok")), "matched": mkt.get("matched", 0),
                     "verified": mkt.get("verified", 0), "errors": mkt.get("errors", [])[:3]}
    return out


@app.post("/api/ipos/{iid}/fetch_cmp")
def api_fetch_cmp(iid: int):
    ipo = rows("SELECT * FROM ipos WHERE id=?", (iid,))
    if not ipo:
        raise HTTPException(404, "ipo not found")
    cmp_, sym, err = fetch_cmp_for(ipo[0])
    if not cmp_:
        raise HTTPException(400, f"price unavailable ({err or 'no quote yet'})")
    ipo = rows("SELECT * FROM ipos WHERE id=?", (iid,))[0]
    issue = ipo.get("price_max") or 0
    pct = (cmp_ - issue) / issue * 100 if issue else 0
    return {"ok": True, "cmp": cmp_, "symbol": sym, "chg_pct": round(pct, 2)}


# quiet common probes
@app.get("/favicon.ico")
def favicon():
    return FileResponse(BASE / "static" / "icons" / "icon-512.png")


# ----------------------------------------------------------------------------
# background scheduler: GMP (15 min), subscription (15 min), IPO list sync
# (daily), listing-day CMP (15 min), auto-allotment sweep (30 min),
# alert push notifications (15 min)
# ----------------------------------------------------------------------------

def kv_get(k, default=None):
    r = rows("SELECT v FROM kv WHERE k=?", (k,))
    return r[0]["v"] if r else default


def kv_set(k, v):
    run("INSERT INTO kv(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", (k, v))


def _alert_key(a: dict) -> str:
    """Push dedupe key. fix #12: allotment-due and TPIN alerts key on the IPO
    only — their detail carries a live pending-count / holder list, and every
    change used to mint a brand-new key → a fresh push every 15 min while the
    user was actively working through 15 accounts. One reminder per IPO ever;
    the live count stays visible in the in-app alert drawer."""
    # fix #34: mandates join the per-IPO keys — 17 accounts used to mint 17
    # distinct keys, so one IPO could burn the whole daily cap by itself.
    if a.get("kind") in ("allotment", "tpin", "mandate"):
        return f"{a['kind']}|{a.get('ipo_id')}"
    return f"{a['kind']}|{a['title']}|{a['detail']}"


def push_new_alerts():
    """Push high-severity alerts to subscribed phones (diffed against seen set)."""
    if not telegram_ok_count():
        return
    alerts = compute_alerts()
    prev = kv_get("seen_alerts")
    seen = set(json.loads(prev)) if prev else set()
    if prev is None:
        kv_set("seen_alerts", json.dumps(sorted({_alert_key(a) for a in alerts})))
        return  # first run: seed without spamming
    fresh = []
    allow_push = push_prefs().get("high_alert", True)
    for a in alerts:
        key = _alert_key(a)
        if key not in seen:
            if (allow_push and a.get("sev") == "high"
                    and a.get("kind") not in PUSH_NO_PUSH_KINDS):
                fresh.append(a)
            else:
                seen.add(key)      # drawer-only kind: nothing to deliver, mark seen
    kv_set("seen_alerts", json.dumps(sorted(seen)[-400:]))
    if not fresh:
        return
    # fix #41: a device that never accepted the message must not have its alert
    # marked as seen — otherwise it is lost forever. Delivered ones are kept seen.
    if len(fresh) == 1:
        ok = send_push(fresh[0]["title"], fresh[0]["detail"])
    else:
        ok = send_push(f"🔔 {len(fresh)} new IPO alerts",
                       " • ".join(a["title"] for a in fresh[:3]) + ("…" if len(fresh) > 3 else ""))
    if ok:
        seen.update(_alert_key(a) for a in fresh)
    kv_set("seen_alerts", json.dumps(sorted(seen)[-400:]))


# fix #36 defaults = his list. gmp_swing defaults OFF (not on his list; the
# switch is still there if he ever wants grey-market moves back).
PUSH_PREF_DEFAULT = {"new_ipo": True, "allotment": True, "close_today": True,
                     "mandate": True, "listing": True, "gmp_swing": False,
                     "high_alert": True, "quiet": True}


def push_prefs():
    try:
        d = json.loads(kv_get("push_prefs", "{}") or "{}")
    except (TypeError, ValueError):
        d = {}
    return {**PUSH_PREF_DEFAULT,
            **{k: bool(v) for k, v in d.items() if k in PUSH_PREF_DEFAULT}}


@app.get("/api/notifications/prefs")
def api_get_push_prefs():
    return push_prefs()


@app.post("/api/notifications/prefs")
def api_set_push_prefs(b: dict = Body(...)):
    cur = push_prefs()
    for k in PUSH_PREF_DEFAULT:
        if k in b:
            cur[k] = bool(b[k])
    kv_set("push_prefs", json.dumps(cur))
    return cur


def smart_alerts():
    """fix #34 — the daily push rhythm, built around his actual day (IST):
         07:00 morning_brief()      overnight results (wins first) + today's to-dos
         09:00-11:30 opens today    apply in Groww (only while nothing is applied)
         09:15-10:00 LISTS today    the money moment — sell the allotted shares
         09:00-11:30 closes today   apply before the ~1 PM broker cut-off
         14:00-15:30 last call      second nudge if accounts are still unapplied
         15:00+     verdicts        🏆 wins / 📢 misses, as the registrar publishes
         17:00-18:30 mandates       approve collect requests before the issue closes
         18:00-20:00 lists tomorrow prep: shares held + expected listing price
         any time   GMP swing       only on IPOs he applied in
         22:00-07:00 SILENCE        everything folds into the 07:00 brief
       Each item fires at most once per day (push_log)."""
    if not telegram_ok_count():
        return
    pref = push_prefs()
    now = ist_now()
    hm = now.hour * 60 + now.minute
    today = now.date().isoformat()
    tomorrow = (now.date() + timedelta(days=1)).isoformat()
    log = json.loads(kv_get("push_log", "{}") or "{}")
    changed_log = False

    def once(key):
        return log.get(key) != today

    ipos_ = rows("SELECT * FROM ipos")
    # fix #45: carry the holder — the TPIN reminder now names the accounts
    # holding unsold shares, and applications has no holder column of its own.
    apps_ = rows("""SELECT a.*, ac.holder, ac.auth_mode FROM applications a
                    LEFT JOIN accounts ac ON ac.id=a.account_id
                    WHERE a.applied=1""")
    accs_active = len(rows("SELECT 1 x FROM accounts WHERE active=1"))

    def fire(key, title, body, kind="auto"):
        """fix #41 — only record the alert as SENT if a device accepted it.
        The old code logged first and asked questions never, so an alert blocked
        by the daily cap or held overnight was marked done and never repeated.

        fix #46c — DEADLINE reminders ride the urgent lane. The 45-minute pacing
        gap meant a 09:30 closing-day push could silently eat his 09:55 SELL
        reminder (that window is only 20 minutes wide). Anything with a clock on
        it — TPIN before 09:55, sell at 09:55, apply before ~1 PM, last call at
        14:30 — is now never paced away, while genuine chatter (new-IPO batch,
        GMP swings) keeps the manners.
        """
        nonlocal changed_log
        ok = deliver(title, body, kind=kind)
        if ok:
            log[key] = today
            changed_log = True
        else:
            print(f"[push] not marked sent (blocked/held): {title[:50]}", flush=True)
        return ok

    # 0) fix #35 — NEW IPO announced. Fires once per IPO, ever (not once a day),
    #    batched into a single push so the 45-minute pacing gate cannot swallow
    #    the second and third names while they are already marked as seen.
    # fix #36: "as and when the update came" — no time window. If it is discovered
    # overnight the push gate holds it and the 07:00 brief carries it.
    if pref.get("new_ipo", True):
        seen_new = json.loads(kv_get("newipo_seen", "[]") or "[]")
        if not kv_get("newipo_seeded"):
            # first run after shipping: everything already in the list is old
            # news — mark it seen, otherwise he gets 78 pushes in one morning
            kv_set("newipo_seen", json.dumps([i["id"] for i in ipos_]))
            kv_set("newipo_seeded", "1")
        else:
            fresh = [i for i in ipos_ if i["id"] not in seen_new]
            if fresh:
                names = ", ".join(
                    f"{i['name'][:22]} (₹{(i.get('price_min') or 0):.0f}-{(i.get('price_max') or 0):.0f}"
                    f"{', lot ' + str(i['lot_size']) if i.get('lot_size') else ''}"
                    f"{', opens ' + str(i.get('open_date'))[:10] if i.get('open_date') else ''})"
                    for i in fresh[:3])
                # fix #46d — only mark them seen if the announcement ACTUALLY
                # went out. This path was still doing the fix-#41 sin: marking
                # news as delivered before delivery, so a batch blocked by the
                # daily cap was never announced again.
                if fire("newipo:batch", f"🆕 {len(fresh)} new IPO{'s' if len(fresh) > 1 else ''} announced",
                        names + ("…" if len(fresh) > 3 else ""), kind="auto"):
                    kv_set("newipo_seen", json.dumps(seen_new + [i["id"] for i in fresh]))
    # 1) LAST DAY TO APPLY — closes today (09:00-11:30). fix #36: this is the
    #    single closing-day push, and it carries the pending-mandate count so a
    #    separate evening mandate nag is no longer needed.
    if pref["close_today"] and 540 <= hm <= 690:
        for i in ipos_:
            if ipo_status(i) == "open" and i.get("close_date") == today and once(f"close:{i['id']}"):
                applied = sum(1 for a in apps_ if a["ipo_id"] == i["id"])
                mand = sum(1 for a in apps_ if a["ipo_id"] == i["id"]
                           and a.get("mandate_status") == "pending")
                fire(f"close:{i['id']}", f"⏰ Last day to apply — {i['name'][:24]}",
                     f"applied {applied}/{accs_active} • lot {i.get('lot_size') or '?'}"
                     + (f" • ⚠ {mand} mandate{'s' if mand > 1 else ''} still unapproved" if mand else "")
                     + " — apply before ~1 PM", kind="urgent")
    # 1c) SELL DAY — listing day at 09:55 (his exact ask), unsold shares only
    if pref["listing"] and 595 <= hm <= 615:
        for i in ipos_:
            if i.get("listing_date") == today and once(f"sell:{i['id']}"):
                sh = sum((a.get("allotted_qty") or 0) for a in apps_
                         if a["ipo_id"] == i["id"] and a.get("allotment") == "allotted"
                         and (a.get("allotted_qty") or 0) > (a.get("sell_qty") or 0))
                if sh:
                    est = (f" • GMP ₹{(i.get('gmp') or 0):.0f} → est ₹{(i.get('price_max') or 0) + (i.get('gmp') or 0):.0f}"
                           if i.get("gmp") else "")
                    fire(f"sell:{i['id']}", f"🔔 {i['name'][:26]} LISTS today — SELL",
                         f"{sh} shares unsold • CMP ₹{(i.get('cmp') or 0):.0f}{est}", kind="urgent")
    # 1d) closes today, LAST CALL (14:00-15:30, only if accounts still unapplied)
    if pref["close_today"] and 840 <= hm <= 930:
        for i in ipos_:
            if ipo_status(i) == "open" and i.get("close_date") == today and once(f"close2:{i['id']}"):
                applied = sum(1 for a in apps_ if a["ipo_id"] == i["id"])
                if applied < accs_active:
                    fire(f"close2:{i['id']}", f"⏰ Last call — {i['name'][:24]} closes today",
                         f"only {applied}/{accs_active} accounts applied", kind="urgent")
    # 1e) TPIN authorisation — listing-day morning at ~08:00 (his ask). Without it
    #     the shares cannot be sold, so this is the one reminder that must not slip.
    if pref["listing"] and 475 <= hm <= 500:
        # fix #45 — this alert used to require accounts.auth_mode == "TPIN", so
        # with all 17 accounts untagged (his live state) it had NOBODY to name
        # and stayed silent: dead code for the whole portfolio. The gate was
        # wrong on the concept too — CDSL TPIN is needed to sell ANY allotted
        # share regardless of how an account is tagged. It now names every
        # account holding unsold shares on listing day, and still marks whoever
        # is tagged TPIN. An account with no shares to sell is deliberately
        # NOT named (no noise about accounts with nothing at stake).
        tpin_tagged = {r["id"] for r in rows("SELECT id, auth_mode FROM accounts WHERE active=1")
                       if (r.get("auth_mode") or "").upper() == "TPIN"}
        for i in ipos_:
            if i.get("listing_date") == today and once(f"tpin:{i['id']}"):
                holders = sorted({a["holder"] for a in apps_
                                  if a["ipo_id"] == i["id"] and a.get("allotment") == "allotted"
                                  and (a.get("allotted_qty") or 0) > (a.get("sell_qty") or 0)})
                if holders:
                    extra = (f" ({len(tpin_tagged)} tagged TPIN)" if tpin_tagged else "")
                    fire(f"tpin:{i['id']}", f"🔑 TPIN needed to sell today — {i['name'][:20]}",
                         f"{', '.join(holders[:6])}{'…' if len(holders) > 6 else ''} — authorise before 09:55{extra}", kind="urgent")

    # 2) REMOVED (fix #36): the 17:00 mandate nag and the 18:00 lists-tomorrow
    #    heads-up. Mandates ride the closing-day push; the listing-day push is
    #    the 08:00 TPIN + 09:55 SELL pair. Both are still visible in the 🔔 drawer.
    # 4) sharp GMP swing (≥20% & ≥₹5) on IPOs you applied in — any cycle
    snap = json.loads(kv_get("gmp_snap", "{}") or "{}")
    snap_changed = False
    for i in ipos_:
        g = i.get("gmp") or 0
        key = str(i["id"])
        old = snap.get(key)
        if g > 0:
            snap[key] = g
            snap_changed = True
            if (pref["gmp_swing"] and old and abs(g - old) >= max(5, 0.2 * old) and once(f"gmp:{i['id']}")
                    and ipo_status(i) in ("open", "upcoming", "result_pending", "allotment_done")
                    and any(a["ipo_id"] == i["id"] for a in apps_)):
                arrow = "📈" if g > old else "📉"
                fire(f"gmp:{i['id']}", f"{arrow} {i['name'][:28]} GMP ₹{old:.0f} → ₹{g:.0f}",
                     "You have applications here — grey market moved sharply.", kind="auto")
    if snap_changed:
        kv_set("gmp_snap", json.dumps(snap))
    if changed_log:
        kv_set("push_log", json.dumps(dict(list(log.items())[-40:])))


# fix #40 — "as and when they publish" was not true in two ways:
#   1. the sweep only looked at IPOs whose chip still said `result_pending`, but
#      ipo_status() flips to allotment_done the moment allotment_date passes.
#      A registrar publishing even a DAY late was then never checked again —
#      he had 10 IPOs / 185 rows sitting in that blind spot.
#   2. two holes could swallow a verdict for good: a failed (not automatic)
#      result no longer had a pending row, so it was never retried, and an IPO
#      with no tracked applications at all (a missed entry, or rows deleted by
#      cleanup) was never swept either.
# Now: any applied row still unanswered is swept for SWEEP_DAYS after the
# result was due, whether or not another row already has a verdict.
SWEEP_DAYS = 10          # keep retrying this long after the result was due
# fix #45 — how long an unanswered verdict stays "fresh" enough to be a HIGH
# "allotment check due" item. Beyond this it is data hygiene, not news.
STALE_VERDICT_DAYS = 30


def _within_days(date_str: str, days: int) -> bool:
    """True if date_str is at most `days` old (blank/unparseable -> False)."""
    if not date_str:
        return False
    try:
        return (datetime.strptime(today_str(), "%Y-%m-%d")
                - datetime.strptime(str(date_str)[:10], "%Y-%m-%d")).days <= days
    except Exception:
        return False
SWEEP_MAX_DAILY = 40     # per-run safety cap: registrar calls are slow/rate-limited


# fix #41 — the company-list caches are per-registrar and last 30 minutes. A
# sweep runs every 30 min, so it used to be able to ask a list that did NOT yet
# contain an IPO the registrar had just published ("not in MUFG live list yet")
# and slip a full cycle. Rather than forcing a fresh call per IPO (which would
# hammer the portal N times a run), refresh each needed list exactly ONCE per
# sweep, then let the per-IPO checks read the warmed cache.
_COMPANY_LIST_REFRESH = {
    "MUFG / Link Intime": mufg_companies,
    "Bigshare": bigshare_companies,
    "KFin": kfin_companies,
    "Cameo": cameo_companies,
}


def _warm_company_lists(registrars) -> None:
    """Refresh the company list for each registrar this sweep is about to use."""
    for reg in sorted(set(registrars)):
        key = {"Link Intime": "MUFG / Link Intime"}.get(reg, reg)
        fn = _COMPANY_LIST_REFRESH.get(key)
        if not fn:
            continue
        try:
            fn(force=True)
        except Exception as e:
            print(f"[sched] company-list refresh failed ({reg}): {str(e)[:60]}", flush=True)


def _sweep_anchor(p: dict) -> str:
    """The date the result was DUE for this IPO (drives how long we keep trying)."""
    return (p.get("allotment_date") or p.get("listing_date") or p.get("close_date") or "")


def _sweep_due(p: dict) -> bool:
    a = _sweep_anchor(p)
    if not a or a > today_str():
        return False                      # not due yet — nothing can be published
    try:
        age = (datetime.strptime(today_str(), "%Y-%m-%d")
               - datetime.strptime(a, "%Y-%m-%d")).days
    except Exception:
        return False
    return age <= SWEEP_DAYS


def auto_allotment_sweep() -> list:
    """Every IPO that could still have an unpublished verdict for him. Runs on
    the scheduler's 30-min timer. Returns [(ipo name, accounts checked)]."""
    todo = []
    for p in rows("SELECT * FROM ipos"):
        if p["registrar"] not in ENGINES:
            continue                      # no engine = nothing to ask
        if not _sweep_due(p):
            continue
        # ANY applied row still without a verdict means the registrar has not
        # answered for that application — regardless of what other rows on the
        # same IPO already say. This is the fix: it no longer depends on the
        # IPO's chip being 'result_pending'.
        open_rows = rows("""SELECT 1 x FROM applications
                            WHERE ipo_id=? AND applied=1 AND allotment='pending' LIMIT 1""",
                         (p["id"],))
        if not open_rows:
            continue                      # every row answered — stay quiet
        todo.append(p)
    # fix #41: one fresh company list per registrar per sweep (see above)
    _warm_company_lists([p["registrar"] for p in todo])
    done = []
    for p in todo:
        rs = run_allotment_checks(p)
        notify_alotment_result(p, rs)
        done.append((p["name"][:24], len(rs)))
        if len(done) >= SWEEP_MAX_DAILY:
            print("[sched] sweep hit the per-run cap", SWEEP_MAX_DAILY, flush=True)
            break
    if done:
        kv_set("sweep_log", json.dumps({"at": ist_now().strftime("%Y-%m-%d %H:%M"),
                                        "ipos": len(done)}))
        # fix #42b (durability): verdicts are written by the SCHEDULER, which
        # never returns an HTTP response — and schedule_backup() is triggered
        # from the HTTP middleware. So a verdict committed by a sweep could sit
        # unbacked-up until the next UI write, and a free-host restart would
        # restore the older backup and ROLL IT BACK (seen live: app-only pushes
        # and no verdict). Any sweep that touched the DB schedules a push now.
        try:
            schedule_backup()
        except Exception as e:
            print("[sched] backup schedule failed:", e, flush=True)
    return done


@app.post("/api/allotments/sweep_now")
def sweep_now():
    """His 'check everything now' button — the same sweep the scheduler runs."""
    return {"ok": True, "swept": auto_allotment_sweep()}


@app.on_event("startup")
def _catch_up_sweep():
    """fix #40 — the free host sleeps. A verdict published while the host was
    asleep used to wait up to 30 min for the first timer tick. Sweep right after
    boot instead, in the background so the UI is never blocked."""
    def _bg():
        time.sleep(20)                    # let boot_restore settle first
        try:
            got = auto_allotment_sweep()
            if got:
                print("[startup] catch-up allotment sweep:", got, flush=True)
        except Exception as e:
            print("[startup] catch-up sweep error:", e, flush=True)
    threading.Thread(target=_bg, daemon=True).start()


def scheduler():
    last = {"gmp": 0.0, "sync": "", "sub": 0.0, "auto": 0.0, "push": 0.0,
            "market": 0.0, "verify": "", "smart": 0.0, "flush": 0.0}
    while True:
        try:
            time.sleep(45)  # let the web server boot first
            now = time.time()
            # convenience push pack (closes/mandates/listings/GMP swings)
            if now - last["smart"] > 15 * 60:
                try:
                    smart_alerts()
                except Exception as e:
                    print("[sched] smart_alerts error:", e, flush=True)
                last["smart"] = now
            # ARTHAN market-intelligence refresh every ~30 min
            if now - last["market"] > 30 * 60:
                try:
                    res = arthan.refresh_market()
                    print("[sched] ARTHAN market refresh:", res, flush=True)
                except Exception as e:
                    print("[sched] ARTHAN error:", e, flush=True)
                last["market"] = now
            # daily deep verification after 18:15 IST
            if last["verify"] != today_str() and ist_now().hour >= 18:
                try:
                    res = arthan.daily_verification()
                    print("[sched] ARTHAN daily verification:", res, flush=True)
                except Exception as e:
                    print("[sched] ARTHAN verify error:", e, flush=True)
                last["verify"] = today_str()
            # GMP refreshed every 15 min during market activity
            if now - last["gmp"] > 15 * 60:
                res = refresh_gmp()
                print("[sched] GMP refresh:", res, flush=True)
                last["gmp"] = now
            # live subscription status (QIB/sHNI/bHNI/Retail) every ~15 min
            if now - last["sub"] > 15 * 60:
                res = refresh_subscriptions()
                print("[sched] subscription refresh:", res, flush=True)
                last["sub"] = now
            # full IPO list sync once a day (IST date)
            if last["sync"] != today_str():
                res = sync_live_ipos()
                print("[sched] IPO sync:", res, flush=True)
                last["sync"] = today_str()
            # auto allotment sweep: closed IPOs whose results aren't in yet (~30 min)
            # fix #41: any verdict the phone never acknowledged is retried first
            # (a silent loss is worse than a late push). Cheap: kv read only.
            if now - last.get("flush", 0.0) > 10 * 60:
                try:
                    got = flush_undelivered_verdicts()
                    if got:
                        print("[sched] re-pushed undelivered verdicts:", got, flush=True)
                except Exception as e:
                    print("[sched] flush error:", e, flush=True)
                last["flush"] = now
            if now - last["auto"] > 30 * 60:
                try:
                    swept = auto_allotment_sweep()
                    if swept:
                        print("[sched] auto-allotment swept:", swept, flush=True)
                except Exception as e:
                    print("[sched] auto-allotment error:", e, flush=True)
                last["auto"] = now
            # push new high-severity alerts to phones (+ flush anything held
            # overnight now that quiet hours have ended)
            if now - last["push"] > 15 * 60:
                try:
                    morning_brief()
                    push_new_alerts()
                except Exception as e:
                    print("[sched] push-alerts error:", e, flush=True)
                last["push"] = now
            # listing-day prices every 15 min
            updated = refresh_listing_cmps()
            if updated:
                print("[sched] CMP updates:", updated, flush=True)
            time.sleep(15 * 60)
        except Exception as e:
            print("[sched] error:", e, flush=True)
            time.sleep(300)


arthan.ensure_default_watch()  # safe here: kv helpers are defined by now
threading.Thread(target=scheduler, daemon=True).start()


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", 8000)),
                log_level="warning")
