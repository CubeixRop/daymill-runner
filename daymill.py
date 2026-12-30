"""Daymill: daily, resumable batches of HTTP or browser work. Python 3.10+."""
import argparse
import asyncio
import csv
import datetime as dt
import hashlib
import io
import json
import os
from pathlib import Path
import secrets
import sqlite3
import threading
import time
import urllib.parse
import urllib.request
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from diagnostics import (AdviceResponseError, VERIFY_WRITE, brief_json, builtin_advice,
                         diagnostic_context, diagnostic_key, model_advice, token_allowance)
from workflows import Engines, Problem, is_read, render, require, rows, validate


ROOT = Path(__file__).resolve().parent
SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA foreign_keys=ON;
CREATE TABLE IF NOT EXISTS flows(
 id INTEGER PRIMARY KEY, name TEXT NOT NULL, clock TEXT NOT NULL, first_day TEXT NOT NULL,
 gap REAL, attempts INTEGER, plan TEXT, items TEXT, total INTEGER,
 active INTEGER DEFAULT 1, next_start REAL DEFAULT 0);
CREATE TABLE IF NOT EXISTS runs(
 id INTEGER PRIMARY KEY, flow INTEGER REFERENCES flows, day TEXT, name TEXT, plan TEXT,
 total INTEGER, attempts INTEGER, readonly INTEGER, started REAL, UNIQUE(flow,day));
CREATE TABLE IF NOT EXISTS jobs(
 id INTEGER PRIMARY KEY, run INTEGER REFERENCES runs, num INTEGER, payload TEXT,
 state TEXT DEFAULT 'queued', tries INTEGER DEFAULT 0, due REAL DEFAULT 0,
 error TEXT DEFAULT '', result TEXT DEFAULT '', finished REAL, UNIQUE(run,num));
CREATE INDEX IF NOT EXISTS ready ON jobs(state, due, id);
CREATE INDEX IF NOT EXISTS by_run ON jobs(run, state, id);
CREATE TABLE IF NOT EXISTS advice(
 signature TEXT PRIMARY KEY, day TEXT, example INTEGER, message TEXT, tokens INTEGER);
CREATE TABLE IF NOT EXISTS advice_jobs(
 job INTEGER PRIMARY KEY REFERENCES jobs, tries INTEGER NOT NULL,
 signature TEXT NOT NULL REFERENCES advice ON DELETE CASCADE);
CREATE INDEX IF NOT EXISTS by_advice ON advice_jobs(signature, job);
CREATE VIEW IF NOT EXISTS active_advice AS
 SELECT a.job,a.signature,j.error FROM advice_jobs a JOIN jobs j ON a.job=j.id
 WHERE j.tries=a.tries AND j.state IN ('failed','review');
CREATE TABLE IF NOT EXISTS settings(name TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS failures(
 flow INTEGER PRIMARY KEY REFERENCES flows, category TEXT, consecutive INTEGER, halted INTEGER);
CREATE TABLE IF NOT EXISTS notifications(
 run INTEGER PRIMARY KEY REFERENCES runs, content TEXT, attempts INTEGER DEFAULT 0,
 due REAL DEFAULT 0, sent INTEGER DEFAULT 0);
"""


def today():
    return dt.date.today().isoformat()


class Store:
    def __init__(self, path):
        self.mutex = threading.RLock()
        self.db = sqlite3.connect(path, timeout=15, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.executescript(SCHEMA)
        advice_columns = {row[1] for row in self.db.execute("PRAGMA table_info(advice)")}
        for name, definition in (
            ("source", "TEXT NOT NULL DEFAULT 'model'"),
            ("status", "TEXT NOT NULL DEFAULT 'done'"),
            ("cache_key", "TEXT"),
            ("completed", "REAL"),
            ("input_tokens", "INTEGER"),
            ("output_tokens", "INTEGER"),
        ):
            if name not in advice_columns:
                self.db.execute(f"ALTER TABLE advice ADD COLUMN {name} {definition}")
        self.db.execute("CREATE INDEX IF NOT EXISTS advice_day_source ON advice(day, source)")
        self.db.execute("CREATE INDEX IF NOT EXISTS advice_key ON advice(cache_key, day)")
        self.db.execute("CREATE INDEX IF NOT EXISTS advice_queued ON advice(status) WHERE status='queued'")
        self.cache_days = max(0, int(os.getenv("DAYMILL_AI_CACHE_DAYS", "30")))
        self.share_advice = os.getenv("DAYMILL_AI_SHARE") != "0"
        self.token_budget = max(0, int(os.getenv("DAYMILL_AI_TOKENS", "0")))
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO settings VALUES ('instance',?)", (secrets.token_hex(8),))
        self.instance = self.db.execute("SELECT value FROM settings WHERE name='instance'").fetchone()[0]
        self.halt_after = max(0, int(os.getenv("DAYMILL_STOP_AFTER", "10")))

    def recover(self):
        with self.mutex, self.db as db:
            # The in-memory queue is gone. A request already sent could have cost tokens.
            db.execute("DELETE FROM advice WHERE status='queued'")
            db.execute("""UPDATE advice SET status='failed',message='AI request interrupted; usage unknown.'
                          WHERE status='sending'""")
            db.execute("""UPDATE jobs SET state=CASE
                WHEN (SELECT readonly FROM runs WHERE id=jobs.run)=0 THEN 'review'
                WHEN tries >= (SELECT attempts FROM runs WHERE id=jobs.run) THEN 'failed'
                ELSE 'queued' END, error='interrupted before result was saved'
                WHERE state='running'""")

    def flow(self, ident):
        with self.mutex:
            row = self.db.execute("SELECT * FROM flows WHERE id=?", (ident,)).fetchone()
            require(row, "Workflow not found")
            return dict(row)

    def save(self, raw, now=None):
        d = validate(raw)
        now = now or dt.datetime.now()
        first = now.date() + dt.timedelta(days=int(bool(d["time"]) and d["time"] < now.strftime("%H:%M")))
        values = (d["name"], d["time"], first.isoformat(), d["gap"], d["attempts"],
                  brief_json(d["plan"]), d["items"], d["count"])
        with self.mutex, self.db as db:
            ident = raw.get("id")
            if ident:
                current = self.flow(ident)
                if d["time"] == current["clock"]:
                    values = (*values[:2], current["first_day"], *values[3:])
                db.execute("""UPDATE flows SET name=?,clock=?,first_day=?,gap=?,attempts=?,plan=?,items=?,total=?
                              WHERE id=?""", (*values, ident))
                return ident
            return db.execute("""INSERT INTO flows(name,clock,first_day,gap,attempts,plan,items,total)
                                 VALUES(?,?,?,?,?,?,?,?)""", values).lastrowid

    def start(self, ident, day=None):
        day = day or today()
        with self.mutex, self.db as db:
            f = self.flow(ident)
            require(f["active"], "Resume this workflow first")
            old = db.execute("SELECT id FROM runs WHERE flow=? AND day=?", (ident, day)).fetchone()
            if old:
                return old[0], False
            rid = db.execute("""INSERT INTO runs(flow,day,name,plan,total,attempts,readonly,started)
                VALUES(?,?,?,?,?,?,?,?)""", (ident, day, f["name"], f["plan"], f["total"], f["attempts"],
                is_read(json.loads(f["plan"])), time.time())).lastrowid
            db.executemany("INSERT INTO jobs(run,num,payload) VALUES(?,?,?)",
                           ((rid, n, brief_json(row)) for n, row in enumerate(rows(f["items"]), 1)))
            return rid, True

    def schedule(self, now=None):
        now = now or dt.datetime.now()
        day = now.date().isoformat()
        with self.mutex:
            due = self.db.execute("""SELECT id FROM flows f WHERE active=1 AND clock!=''
                AND first_day<=? AND clock<=? AND NOT EXISTS
                (SELECT 1 FROM runs WHERE flow=f.id AND day=?)""",
                (day, now.strftime("%H:%M"), day)).fetchall()
            started = []
            for f in due:
                try:
                    started.append(self.start(f[0], day)[0])
                except (ValueError, RecursionError):
                    # Old saved input can be invalid. start() has rolled back the
                    # entire batch; isolate it so other daily flows still start.
                    with self.db as db:
                        db.execute("UPDATE flows SET active=0 WHERE id=?", (f[0],))
                        db.execute("INSERT OR REPLACE INTO failures VALUES (?,?,1,1)",
                                   (f[0], "Invalid saved inputs; edit and resume",))
            return started

    def toggle(self, ident):
        with self.mutex, self.db as db:
            self.flow(ident)
            db.execute("UPDATE flows SET active=1-active WHERE id=?", (ident,))
            db.execute("DELETE FROM failures WHERE flow=?", (ident,))

    def _invalidate_report(self, rid):
        # Called in the same transaction that changes the settled batch.
        self.db.execute("DELETE FROM settings WHERE name=?", (f"report-{rid}",))
        self.db.execute("DELETE FROM notifications WHERE run=?", (rid,))

    def repair(self, rid):
        """Replace the recipe for incomplete reads only, while no workers own them."""
        with self.mutex, self.db as db:
            run = db.execute("SELECT * FROM runs WHERE id=?", (rid,)).fetchone()
            require(run and run["readonly"], "Only read-only batches can be repaired in bulk")
            f = self.flow(run["flow"])
            require(not f["active"], "Pause this workflow first")
            require(is_read(json.loads(f["plan"])), "The edited workflow must also be read-only")
            require(not db.execute("SELECT 1 FROM jobs WHERE run=? AND state='running'", (rid,)).fetchone(),
                    "Wait for in-flight jobs to finish")
            original = db.execute("SELECT payload FROM jobs WHERE run=? ORDER BY num", (rid,))
            require(f["total"] == run["total"] and all(json.loads(a[0]) == b for a,b in zip(original,rows(f["items"]))),
                    "Keep the original inputs and order when repairing a batch")
            db.execute("UPDATE runs SET plan=?,attempts=? WHERE id=?", (f["plan"], f["attempts"], rid))
            db.execute("""UPDATE jobs SET state='queued',error='',finished=NULL,due=0
                          WHERE run=? AND state='failed'""", (rid,))
            self._cancel_obsolete()
            self._invalidate_report(rid)

    def claim(self, now=None):
        now = time.time() if now is None else now
        with self.mutex, self.db as db:
            # Seek the next queued row per run, even when a large earlier batch is paused.
            record = db.execute("""SELECT j.id,j.run,j.num,j.payload,j.tries,r.day,r.flow,r.plan,r.attempts,
                r.readonly,f.gap FROM flows f JOIN runs r ON r.flow=f.id JOIN jobs j ON j.id=(
                  SELECT id FROM jobs WHERE run=r.id AND state='queued' AND due<=? ORDER BY id LIMIT 1)
                WHERE f.active=1 AND f.next_start<=? ORDER BY f.next_start,r.id LIMIT 1""", (now, now)).fetchone()
            if not record:
                return None
            j = dict(record)
            db.execute("UPDATE jobs SET state='running',tries=tries+1 WHERE id=?", (j["id"],))
            db.execute("UPDATE flows SET next_start=? WHERE id=?", (now+j["gap"], j["flow"]))
            j["tries"] += 1
            j["key"] = f'daymill-{self.instance}-{j["id"]}'
            return j

    def finish(self, job, output=None, problem=None):
        now = time.time()
        error, result, state, delay = "", "", "done", 0
        if not problem:
            try:
                result = brief_json(output)
                if len(result.encode("utf-8")) > 16384:
                    problem = Problem("result over 16 KiB; narrow the extraction")
                    result = ""
            except (TypeError, ValueError, RecursionError):
                result = ""
                problem = Problem("result is not valid UTF-8 JSON")
        if problem:
            error = problem.code
            if not job["readonly"]:
                state = "review"
            elif problem.retry and job["tries"] < job["attempts"]:
                state = "queued"
                delay = max(problem.delay, 2 ** job["tries"])
            else:
                state = "failed"
        with self.mutex, self.db as db:
            db.execute("""UPDATE jobs SET state=?,error=?,result=?,due=?,finished=?
                          WHERE id=? AND state='running'""",
                       (state, error, result, now+delay, None if state=="queued" else now, job["id"]))
            if problem and problem.delay:
                db.execute("UPDATE flows SET next_start=max(next_start,?) WHERE id=?",
                           (now+problem.delay, job["flow"]))
            if state == "done":
                db.execute("DELETE FROM failures WHERE flow=? AND halted=0", (job["flow"],))
            elif self.halt_after and state in ("review", "failed"):
                db.execute("""INSERT INTO failures VALUES (?,?,1,0) ON CONFLICT(flow) DO UPDATE SET
                    consecutive=CASE WHEN category=excluded.category THEN consecutive+1 ELSE 1 END,
                    category=excluded.category WHERE halted=0""",(job["flow"],error))
                stopped = db.execute("""UPDATE failures SET halted=1 WHERE flow=? AND halted=0
                    AND consecutive>=?""", (job["flow"], self.halt_after)).rowcount
                if stopped:
                    db.execute("UPDATE flows SET active=0 WHERE id=?", (job["flow"],))
        return state

    def resolve(self, ident, action):
        require(action in ("confirmed", "not_applied", "skip"), "Invalid resolution")
        with self.mutex, self.db as db:
            j = db.execute("SELECT state,run FROM jobs WHERE id=?", (ident,)).fetchone()
            require(j and j[0] in ("failed", "review"), "Job is no longer pending review")
            self._invalidate_report(j["run"])
            if action == "not_applied":
                db.execute("UPDATE jobs SET state='queued',due=0,error='',finished=NULL WHERE id=?", (ident,))
            elif action == "confirmed":
                db.execute("""UPDATE jobs SET state='done',error='',result='{"manually_verified":true}',
                             finished=? WHERE id=?""", (time.time(), ident))
            else:
                db.execute("UPDATE jobs SET state='skipped',finished=? WHERE id=?", (time.time(), ident))
            self._cancel_obsolete()

    def _cancel_obsolete(self):
        # Only unsent reservations can be refunded. Keep dispatched calls in the ledger.
        self.db.execute("""DELETE FROM advice WHERE status='queued' AND NOT EXISTS
                           (SELECT 1 FROM active_advice x WHERE x.signature=advice.signature)""")

    def diagnose(self, job, limit):
        with self.mutex:
            row = self.db.execute("""SELECT error FROM jobs WHERE id=? AND tries=?
                                     AND state IN ('failed','review')""", (job["id"], job["tries"])).fetchone()
            if row:
                local = builtin_advice(row["error"], job["readonly"]) if os.getenv("DAYMILL_AI_LOCAL") != "0" else None
                if local or limit:
                    return self.reserve(job, row["error"], limit, local=local)

    def reserve(self, job, code, limit, *, local=None):
        """Share a daily diagnostic even while the first request is queued or in flight."""
        context = diagnostic_context(job, code)
        day = today()
        # Optional scope stays local. Only the sanitized context can reach the model.
        scope = None if self.share_advice else (job["flow"], job["plan"])
        key = diagnostic_key(context, local, scope)
        cutoff = time.time() - 86400 * self.cache_days
        with self.mutex, self.db as db:
            existing = db.execute("""SELECT signature FROM advice WHERE cache_key=?
                AND (status IN ('queued','sending') OR
                    (day=? AND (source!='cache' OR completed>?))) LIMIT 1""", (key, day, cutoff)).fetchone()
            reservation = None
            if existing:
                sig = existing[0]
            else:
                sig = secrets.token_hex(16)
                source, status, message, completed = "local", "done", local, None
                if not local:
                    cached = self.cache_days and db.execute("""SELECT message,completed FROM advice
                        WHERE cache_key=? AND source='model' AND status='done' AND completed>?
                        ORDER BY completed DESC LIMIT 1""", (key, cutoff)).fetchone()
                    if cached:
                        source, message, completed = "cache", cached["message"], cached["completed"]
                    else:
                        used = db.execute("""SELECT count(*) FROM advice WHERE day=?
                            AND source='model' AND status!='blocked'""", (day,)).fetchone()[0]
                        if used >= limit:
                            return None
                        source, status = "model", "queued"
                        reservation = sig, context
                db.execute("""INSERT INTO advice(signature,day,example,message,source,status,cache_key,completed)
                              VALUES(?,?,?,?,?,?,?,?)""", (sig, day, job["id"], message, source, status, key, completed))
            db.execute("INSERT OR REPLACE INTO advice_jobs(job,tries,signature) VALUES(?,?,?)",
                       (job["id"], job["tries"], sig))
            return reservation

    def _usage(self, day):
        # Python sums avoid SQLite integer overflow on large provider counts.
        rows = self.db.execute("""SELECT tokens,input_tokens,output_tokens,status FROM advice
            WHERE day=? AND source='model' AND status IN ('sending','done','failed')""", (day,)).fetchall()
        return dict(calls=len(rows), tokens=sum(r["tokens"] or 0 for r in rows),
                    input_tokens=sum(r["input_tokens"] or 0 for r in rows),
                    output_tokens=sum(r["output_tokens"] or 0 for r in rows),
                    missing_input=sum(r["input_tokens"] is None for r in rows),
                    missing_output=sum(r["output_tokens"] is None for r in rows),
                    unknown=sum(r["tokens"] is None for r in rows),
                    failed=sum(r["status"] == "failed" for r in rows), budget=self.token_budget)

    def begin_advice(self, sig, context, limit):
        """Recheck outstanding jobs and both limits immediately before sending."""
        with self.mutex, self.db as db:
            example = db.execute("SELECT job FROM active_advice WHERE signature=? LIMIT 1", (sig,)).fetchone()
            if not example:
                db.execute("DELETE FROM advice WHERE signature=? AND status='queued'", (sig,))
                return False
            day = today()
            usage = self._usage(day)
            reason = None
            if usage["calls"] >= limit:
                reason = "Daily AI call limit reached."
            elif self.token_budget and usage["unknown"]:
                reason = "AI paused: earlier token usage is unknown."
            elif self.token_budget and usage["tokens"] + token_allowance(context) > self.token_budget:
                reason = "Insufficient daily AI token budget for this request."
            status = "blocked" if reason else "sending"
            changed = db.execute("""UPDATE advice SET status=?,day=?,example=?,message=?
                WHERE signature=? AND status='queued'""", (status, day, example[0], reason, sig)).rowcount
            return bool(changed and not reason)

    def advise(self, sig, message, usage, failed):
        with self.mutex, self.db as db:
            db.execute("""UPDATE advice SET message=?,tokens=?,input_tokens=?,output_tokens=?,status=?,completed=?
                WHERE signature=? AND status='sending'""",
                       (message, *usage, "failed" if failed else "done", time.time(), sig))

    def summary(self):
        with self.mutex:
            data = {}
            def query(sql, args=()):
                return [dict(row) for row in self.db.execute(sql, args)]
            data["flows"] = query("""SELECT f.id,f.name,f.clock,f.active,f.total,f.gap,f.first_day,
               (SELECT category FROM failures WHERE flow=f.id AND halted=1) AS halt_reason,
               (SELECT id FROM runs WHERE flow=f.id AND day=?) AS run_today FROM flows f ORDER BY id DESC""", (today(),))
            data["runs"] = query("""SELECT r.id,r.name,r.day,r.total,r.started,r.flow,r.readonly,
                    sum(j.state='done') done,sum(j.state='queued') queued,sum(j.state='running') running,
                    sum(j.state='failed') failed,sum(j.state='review') review,sum(j.state='skipped') skipped,
                    sum(max(j.tries-1,0)) retries FROM
                    (SELECT * FROM runs ORDER BY id DESC LIMIT 40) r JOIN jobs j ON j.run=r.id
                    GROUP BY r.id ORDER BY r.id DESC""")
            data["stats"] = query("""SELECT count(*) total,coalesce(sum(j.state='done'),0) done,
                    coalesce(sum(j.state IN ('review','failed')),0) issues FROM jobs j
                    JOIN runs r ON j.run=r.id WHERE r.day=?""", (today(),))[0]
            day = today()
            data["ai"] = self._usage(day)
            data["ai"].update(query("""SELECT
                coalesce(sum(status='queued'),0) queued,
                coalesce(sum(status='blocked'),0) blocked,
                coalesce(sum(source='cache'),0) cached,
                coalesce(sum(source='local'),0) local
                FROM advice WHERE day=?""", (day,))[0])
            data["tips"] = query("""SELECT min(x.job) example, count(*) affected, x.error, a.message,
                a.source,a.status FROM advice a JOIN active_advice x ON x.signature=a.signature
                WHERE a.day=? GROUP BY a.signature ORDER BY a.rowid DESC LIMIT 8""", (day,))
            data["undelivered"] = self.db.execute("SELECT count(*) FROM notifications WHERE sent=0 AND attempts>=5").fetchone()[0]
            return data

    def details(self, ident, issues=False):
        where = " AND j.state IN ('review','failed')" if issues else ""
        with self.mutex:
            return [dict(row) for row in self.db.execute(
                """SELECT j.id,j.num,j.state,j.tries,j.error,j.result,a.message advice,a.source
                FROM jobs j LEFT JOIN advice_jobs x ON x.job=j.id AND x.tries=j.tries
                AND j.state IN ('review','failed') LEFT JOIN advice a ON a.signature=x.signature
                WHERE j.run=?"""+where+" ORDER BY j.id DESC LIMIT 60",
                (ident,))]

    def export(self, ident):
        f = io.StringIO(newline="")
        writer = csv.writer(f)
        writer.writerow(["job_key","row","input_json","state","attempts","error","result_json"])
        with self.mutex:
            for row in self.db.execute("""SELECT id,num,payload,state,tries,error,result
                                          FROM jobs WHERE run=? ORDER BY num""", (ident,)):
                writer.writerow([f"daymill-{self.instance}-{row[0]}", *row[1:]])
        return f.getvalue().encode("utf-8-sig")


def deliver(url, content):
    digest = hashlib.sha256(content.encode()).hexdigest()
    req = urllib.request.Request(url, data=content.encode(),
          headers={"Content-Type":"application/json", "Idempotency-Key":digest})
    with urllib.request.urlopen(req,timeout=15):
        pass


class Service:
    def __init__(self, store, workers, reports):
        self.store, self.workers, self.reports = store, workers, reports
        self.engines = Engines()
        self.limit = max(0, min(100, int(os.getenv("DAYMILL_AI_CALLS", "0")))) if os.getenv("DAYMILL_AI_MODEL") else 0
        self.loop = asyncio.get_running_loop()
        self.suggestions = asyncio.Queue()
        self.last_error = ""
        self.webhook = os.getenv("DAYMILL_REPORT_URL")

    async def one(self, job):
        try:
            values = dict(json.loads(job["payload"]), day=job["day"], index=job["num"], job_key=job["key"])
            plan = render(json.loads(job["plan"]), values)
            output = await self.engines.execute(plan, job["key"])
        except Exception as e:
            if isinstance(e, Problem):
                problem = e
            elif isinstance(e, asyncio.TimeoutError):
                problem = Problem("job timeout", True)
            else:
                problem = Problem("execution error: " + type(e).__name__)
            state = self.store.finish(job, problem=problem)
        else:
            state = self.store.finish(job, output)
        if state in ("failed", "review"):
            reservation = self.store.diagnose(job, self.limit)
            if reservation:
                self.suggestions.put_nowait(reservation)

    async def worker(self):
        while True:
            job = self.store.claim()
            if job:
                await self.one(job)
            else:
                await asyncio.sleep(.3)

    def send_advice(self, sig, context):
        if not self.store.begin_advice(sig, context, self.limit):
            return
        failed = True
        try:
            message, usage = model_advice(context, breakdown=True)
            failed = False
        except AdviceResponseError as e:
            message, usage = str(e), e.usage
        except Exception:
            message, usage = "AI request unavailable. Check endpoint and model settings.", (None, None, None)
        if not context["read_only"]:
            message = VERIFY_WRITE + message
        self.store.advise(sig, message, usage, failed)

    async def advisor(self):
        while True:
            sig, context = await self.suggestions.get()
            try:
                await asyncio.to_thread(self.send_advice, sig, context)
            finally:
                self.suggestions.task_done()

    def report(self):
        # Keep completed daily summaries current, including manual resolutions and old backlogs.
        with self.store.mutex:
            db = self.store.db
            pending = db.execute("""SELECT r.id,r.day FROM runs r WHERE
                NOT EXISTS(SELECT 1 FROM jobs j2 WHERE j2.run=r.id AND j2.state IN ('queued','running'))
                AND NOT EXISTS(SELECT 1 FROM settings s WHERE s.name='report-'||r.id)""").fetchall()
            for rid, day in pending:
                result = db.execute("""SELECT r.name,r.day,r.total,r.id, sum(j.state='done') done,
                    sum(j.state='failed') failed,sum(j.state='review') review,sum(j.state='skipped') skipped,
                    sum(max(j.tries-1,0)) retries FROM runs r JOIN jobs j ON j.run=r.id WHERE r.id=?""", (rid,)).fetchone()
                self.reports.mkdir(parents=True, exist_ok=True)
                filename = self.reports / f"{day}-batch-{rid}.json"
                tmp = filename.with_suffix(".tmp")
                tmp.write_text(json.dumps(dict(result), indent=2), encoding="utf-8")
                tmp.replace(filename)
                with db:
                    db.execute("INSERT OR REPLACE INTO settings VALUES (?,?)", (f"report-{rid}", day))
                    if self.webhook:
                        db.execute("INSERT OR REPLACE INTO notifications(run,content) VALUES(?,?)",
                                   (rid,brief_json(dict(result))))

    def notify(self):
        if not self.webhook:
            return
        with self.store.mutex:
            row = self.store.db.execute("""SELECT * FROM notifications WHERE sent=0
                AND due<=? AND attempts<5 ORDER BY due LIMIT 1""", (time.time(),)).fetchone()
        if not row:
            return
        try:
            deliver(self.webhook, row["content"])
            sent = 1
        except (OSError, ValueError):
            sent = 0
        with self.store.mutex, self.store.db as db:
            db.execute("""UPDATE notifications SET sent=?,attempts=attempts+1,due=?
                          WHERE run=? AND content=?""",
                       (sent, time.time()+30*2**row["attempts"], row["run"], row["content"]))

    async def clock(self):
        while True:
            try:
                await asyncio.to_thread(self.store.schedule)
                await asyncio.to_thread(self.report)
                await asyncio.to_thread(self.notify)
                self.last_error = ""
            except Exception as e:
                self.last_error = "Scheduler/report: " + str(e)
            await asyncio.sleep(10)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def send(self, value, kind="application/json", status=200):
        raw = value if isinstance(value, bytes) else brief_json(value).encode()
        self.send_response(status)
        self.send_header("Content-Type", kind+"; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control","no-store")
        self.send_header("X-Frame-Options","DENY")
        self.send_header("X-Content-Type-Options","nosniff")
        self.send_header("Cross-Origin-Resource-Policy","same-origin")
        if kind == "text/csv":
            self.send_header("Content-Disposition",'attachment; filename="daymill-results.csv"')
        self.end_headers()
        self.wfile.write(raw)

    def handle_request(self, post):
        port = self.server.server_port
        host = self.headers.get("Host")
        if host not in (f"127.0.0.1:{port}", f"localhost:{port}") or (
                post and (self.headers.get("X-Daymill") != "1" or
                          self.headers.get("Origin", "http://"+host) != "http://"+host)):
            return self.send({"error":"Local console only"},status=403)
        url = urllib.parse.urlsplit(self.path)
        svc = self.server.service
        store = svc.store
        params = dict(urllib.parse.parse_qsl(url.query))
        try:
            if not post:
                if url.path == "/":
                    return self.send((ROOT/"console.html").read_bytes(),"text/html")
                if url.path == "/api/status":
                    return self.send(dict(store.summary(), workers=svc.workers, limit=svc.limit, warning=svc.last_error,
                                          now=dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
                ident = int(params.get("id", "0"))
                if url.path == "/api/flow":
                    return self.send(store.flow(ident))
                if url.path == "/api/jobs":
                    return self.send(store.details(ident, params.get("issues")=="1"))
                if url.path == "/api/export":
                    return self.send(store.export(ident),"text/csv")
            else:
                length = int(self.headers.get("Content-Length", 0))
                require(0 < length <= 8*1024*1024, "Request must fit in 8 MiB")
                body = json.loads(self.rfile.read(length))
                require(isinstance(body, dict), "Expected an object")
                ident = int(body.get("id") or 0)
                if url.path == "/api/save":
                    return self.send({"id":store.save(body)})
                if url.path == "/api/start":
                    rid, created = store.start(ident)
                    return self.send({"id":rid,"created":created})
                if url.path == "/api/toggle":
                    store.toggle(ident)
                    return self.send({"ok":True})
                if url.path == "/api/resolve":
                    store.resolve(ident, body["action"])
                    return self.send({"ok":True})
                if url.path == "/api/repair":
                    store.repair(ident)
                    return self.send({"ok":True})
                if url.path in ("/api/record", "/api/finish"):
                    op = svc.engines.record_start(body["url"]) if url.path=="/api/record" else svc.engines.record_stop()
                    return self.send(asyncio.run_coroutine_threadsafe(op,svc.loop).result(65))
            self.send({"error":"Unknown endpoint"},status=404)
        except (KeyError, ValueError, TypeError, Problem, RecursionError) as e:
            self.send({"error":str(e)},status=400)
        except Exception as e:
            self.send({"error":type(e).__name__},status=500)

    def do_GET(self):
        self.handle_request(False)

    def do_POST(self):
        self.handle_request(True)


def single_process(directory):
    handle = (directory / "process.lock").open("a+b")
    try:
        if os.name == "nt":
            import msvcrt
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        raise SystemExit("Daymill is already using this data folder") from None
    return handle


async def main(args):
    args.data.mkdir(parents=True,exist_ok=True)
    with single_process(args.data), ThreadingHTTPServer(("127.0.0.1",args.port),Handler) as server:
        store = Store(args.data/"daymill.sqlite3")
        store.recover()
        service = server.service = Service(store,args.workers,args.data/"reports")
        threading.Thread(target=server.serve_forever,daemon=True).start()
        origin = f"http://127.0.0.1:{server.server_port}/"
        print(f"Daymill running at {origin}  |  {args.workers} workers  |  Ctrl+C to stop",flush=True)
        if args.open:
            webbrowser.open(origin)
        try:
            await asyncio.gather(service.clock(), service.advisor(), *(service.worker() for _ in range(args.workers)))
        finally:
            server.shutdown()
            await service.engines.close()
            store.db.close()


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port",type=int,default=8741)
    parser.add_argument("--workers",type=int,choices=range(1,33),default=4)
    parser.add_argument("--data",type=Path,default=ROOT/"data")
    parser.add_argument("--open",action="store_true")
    try:
        asyncio.run(main(parser.parse_args()))
    except KeyboardInterrupt:
        pass
