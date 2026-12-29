import asyncio
import datetime as dt
from email.utils import formatdate
import json
import os
from pathlib import Path
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

from daymill import Store, Service, model_advice
from workflows import Problem, retry_delay, validate


def flow(items="A\nB", **overrides):
    data = dict(name="Daily", time="09:00", gap=0, items=items,
                plan={"type":"http","url":"https://example.com/{{item}}"})
    data.update(overrides)
    return data


class QueueTests(unittest.TestCase):
    def setUp(self):
        self.s = Store(":memory:")
        self.addCleanup(self.s.db.close)

    def test_daily_bulk(self):
        before = dt.datetime(2026,1,1,8,59)
        fid = self.s.save(flow("\n".join(map(str,range(10000)))),before)
        self.assertEqual(self.s.schedule(before), [])
        self.assertEqual(self.s.schedule(before+dt.timedelta(minutes=1)), [1])
        self.assertEqual(self.s.start(fid,"2026-01-01"),(1,False))
        self.assertEqual(self.s.schedule(before+dt.timedelta(hours=2)),[])
        seen=set()
        while (j:=self.s.claim()):
            self.assertNotIn(j["key"],seen)
            seen.add(j["key"])
            self.s.finish(j,{"ok":True})
        self.assertEqual(len(seen),10000)
        self.assertEqual(self.s.schedule(before+dt.timedelta(days=1,hours=1)),[2])
        self.assertEqual(self.s.summary()["runs"][1]["done"],10000)

    def test_pacing_pause_and_backoff(self):
        fid = self.s.save(flow(gap=2))
        self.s.start(fid)
        j = self.s.claim(10)
        self.assertIsNone(self.s.claim(11))
        self.s.toggle(fid)
        self.assertIsNone(self.s.claim(15))
        self.s.toggle(fid)
        self.assertEqual(self.s.claim(15)["num"],2)
        self.assertEqual(self.s.finish(j,problem=Problem("HTTP 429",True,30)),"queued")
        self.assertIsNone(self.s.claim())
        self.assertEqual(self.s.claim(9999999999)["key"],j["key"])

    def test_auto_pause_repair_does_not_replay_success(self):
        self.s.halt_after=2
        fid=self.s.save(flow("A\nB\nC\nD"))
        rid,_=self.s.start(fid)
        self.s.finish(self.s.claim(),{"ok":True})
        for _ in range(2):
            self.s.finish(self.s.claim(),problem=Problem("missing JSON field"))
        self.assertIsNone(self.s.claim())
        self.assertEqual(self.s.summary()["flows"][0]["halt_reason"],"missing JSON field")
        self.s.save(dict(flow("A\nB\nC\nother"),id=fid))
        with self.assertRaises(ValueError):
            self.s.repair(rid)
        self.s.save(dict(flow("A\nB\nC\nD",plan={"type":"http","url":"https://example.com/new/{{item}}"}),id=fid))
        self.s.repair(rid)
        self.s.toggle(fid)
        js=[self.s.claim() for _ in range(3)]
        self.assertEqual([j["num"] for j in js],[2,3,4])
        self.assertTrue(all("/new/" in j["plan"] for j in js))

    def test_crash_reopens_disk_without_repeating_writes(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)/"store.db"
            s = Store(path)
            s.start(s.save(flow("A")))
            read = s.claim()
            s.start(s.save(flow("B",plan={"type":"http","url":"https://example.com","method":"POST",
                         "body":{"id":"{{job_key}}"},"expect":"ok"})))
            write = s.claim()
            s.db.close()
            s=Store(path)
            try:
                s.recover()
                self.assertEqual(s.claim()["key"],read["key"])
                self.assertIsNone(s.claim())
                self.assertEqual(s.details(write["run"])[0]["state"],"review")
                s.resolve(write["id"],"not_applied")
                self.assertEqual(s.claim()["key"],write["key"])
            finally:
                s.db.close()

    def test_ai_cap_coalesces_and_does_not_send_data(self):
        self.s.start(self.s.save(flow("private-value\nsecond")))
        a,b=self.s.claim(),self.s.claim()
        _,context=self.s.reserve(a,"HTTP 500",2)
        self.assertNotIn("private-value",json.dumps(context))
        self.assertNotIn("example.com",json.dumps(context))
        self.assertIsNone(self.s.reserve(b,"HTTP 500",2))
        self.assertTrue(self.s.reserve(b,"HTTP 404",2))
        self.assertIsNone(self.s.reserve(b,"network error",2))

    def test_invalid_batch_and_unverified_write(self):
        with self.assertRaises(ValueError):
            validate(flow('{"missing":"x"}'))
        with self.assertRaises(ValueError):
            validate(flow(plan={"type":"browser","steps":[["open","https://example.com"],["click","button"]]}))

    def test_bad_saved_input_cannot_starve_other_schedules(self):
        now = dt.datetime(2026, 1, 2, 9, 0)
        bad = self.s.save(flow(), now)
        good = self.s.save(flow(), now)
        # Simulate an older database that accepted a non-finite input row.
        with self.s.db as db:
            db.execute("UPDATE flows SET items=? WHERE id=?", ('A\n{"item":1e999}', bad))
        self.assertEqual(len(self.s.schedule(now)), 1)
        self.assertFalse(self.s.flow(bad)["active"])
        self.assertEqual(self.s.claim()["flow"], good)
        self.assertEqual(self.s.summary()["stats"]["total"], 0 if now.date() != dt.date.today() else 2)
        self.assertEqual(len(self.s.summary()["runs"]), 1)

    def test_reject_unstorable_rows_and_empty_rendered_checks(self):
        for line in ('{"item":1e999}', '{"item":NaN}', r'{"item":"\ud800"}'):
            with self.subTest(line=line), self.assertRaisesRegex(ValueError, "Input line 2"):
                self.s.save(flow("first\n"+line))
        steps = [["open","https://example.com"], ["click","button"], ["check","#receipt","{{item}}"]]
        with self.assertRaisesRegex(ValueError, "Item 2: Step 3"):
            self.s.save(flow('ok\n{"item":" "}', plan={"type":"browser","steps":steps}))
        steps = [steps[0], ["read", "#name", "name"], ["read", "#other", "{{item}}"]]
        with self.assertRaisesRegex(ValueError, "output name"):
            self.s.save(flow("name", plan={"type":"browser","read_only":True,"steps":steps}))

    def test_retry_date_and_invalid_header(self):
        with patch("workflows.time.time", return_value=1700000000):
            self.assertEqual(retry_delay(503,formatdate(1700000120, usegmt=True)),120)
        self.assertEqual(retry_delay(429, "invalid"), 60)
        self.assertEqual(retry_delay(429, "45"), 45)

    def test_result_size_is_bytes_not_characters(self):
        self.s.start(self.s.save(flow()))
        first = self.s.claim()
        self.assertEqual(self.s.finish(first, {"copy":"界"*6000}), "failed")
        self.assertEqual(self.s.finish(self.s.claim(), {"copy":"A"*6000}), "done")


class Site(BaseHTTPRequestHandler):
    def log_message(self,*args):
        pass

    def reply(self, content):
        self.send_response(200)
        self.send_header("Content-Type","text/html; charset=utf-8")
        self.end_headers()
        self.wfile.write(content.encode())

    def do_GET(self):
        if self.path == "/short":
            self.send_response(200)
            self.send_header("Content-Length","2048")
            self.end_headers()
            self.wfile.write(b"success")
            return
        if self.path == "/limited":
            self.send_response(429)
            self.end_headers()
            return
        if self.path == "/bad-json":
            return self.reply(r'{"data":[{"id":"\ud800"}]}')
        if self.path == "/long":
            return self.reply("<p>"+"x"*6000+"END</p>")
        if self.path == "/form":
            return self.reply("""<input id=x onchange="localStorage.setItem('v',this.value)">
               <button onclick="document.querySelector('h1').textContent=document.querySelector('input').value">Go</button>
               <h1></h1>""")
        self.reply(json.dumps({"data":[{"id":self.path}]}))

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        if self.path == "/model":
            return self.reply(json.dumps({"choices":[{"message":{"content":"Check outcome."}}],
                                          "usage":{"total_tokens":[1]}}))
        self.server.keys.append(self.headers["Idempotency-Key"])
        if self.path == "/short":
            return self.do_GET()
        self.reply("pending")


class IntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.site=ThreadingHTTPServer(("127.0.0.1",0),Site)
        self.site.keys=[]
        threading.Thread(target=self.site.serve_forever,daemon=True).start()
        self.url=f"http://127.0.0.1:{self.site.server_port}"
        self.s=Store(":memory:")
        self.temp=tempfile.TemporaryDirectory()
        self.app=Service(self.s,4,Path(self.temp.name))
        self.app.limit=0
        self.app.webhook=None

    async def asyncTearDown(self):
        await self.app.engines.close()
        self.s.db.close()
        await asyncio.to_thread(self.site.shutdown)
        self.site.server_close()
        self.temp.cleanup()

    async def test_http_results_and_uncertain_submission(self):
        self.app.webhook=self.url+"/report"
        rid,_=self.s.start(self.s.save(flow(plan={"type":"http","url":self.url+"/{{item}}","fields":["data.0.id"]})))
        await asyncio.gather(self.app.one(self.s.claim()),self.app.one(self.s.claim()))
        self.assertEqual(json.loads(self.s.details(rid)[0]["result"])["fields"]["data.0.id"],"/B")
        self.assertIn(b"/A",self.s.export(rid))
        self.app.report()
        self.assertEqual(json.loads(next(Path(self.temp.name).glob("*.json")).read_text())["done"],2)
        await asyncio.to_thread(self.app.notify)
        await asyncio.to_thread(self.app.notify)
        self.assertEqual(len(self.site.keys),1)
        self.site.keys.clear()
        self.s.start(self.s.save(flow("one",plan={"type":"http","url":self.url,"method":"POST",
                     "body":{"name":"{{item}}"},"expect":"created"})))
        j=self.s.claim()
        await self.app.one(j)
        self.assertEqual(self.site.keys,[j["key"]])
        self.assertIsNone(self.s.claim())
        self.assertEqual(self.s.details(j["run"])[0]["state"],"review")
        self.assertEqual(self.s.summary()["ai"]["calls"],0)

    async def test_short_body_never_confirms_a_write_or_read(self):
        plan = {"type":"http", "url":self.url+"/short", "expect":"success"}
        rid,_ = self.s.start(self.s.save(flow("A",plan=plan)))
        await self.app.one(self.s.claim())
        self.assertEqual(self.s.details(rid)[0]["state"], "queued")
        self.assertIn("incomplete", self.s.details(rid)[0]["error"])
        plan.update(method="POST", body={"id":"{{job_key}}"})
        rid,_ = self.s.start(self.s.save(flow("B",plan=plan)))
        await self.app.one(self.s.claim())
        self.assertEqual(self.s.details(rid)[0]["state"], "review")
        self.assertEqual(len(self.site.keys), 1)

    async def test_rate_limit_pauses_only_the_affected_workflow(self):
        fid = self.s.save(flow(plan={"type":"http", "url":self.url+"/limited"}))
        self.s.start(fid)
        start = time.time()
        await self.app.one(self.s.claim())
        self.assertIsNone(self.s.claim(start+30))
        other = self.s.save(flow("C"))
        self.s.start(other)
        self.assertEqual(self.s.claim()["flow"], other)
        self.assertEqual(self.s.claim(time.time()+61)["flow"], fid)

    async def test_malformed_result_does_not_strand_the_queue(self):
        plan = {"type":"http", "url":self.url+"/{{item}}", "fields":["data.0.id"]}
        rid,_ = self.s.start(self.s.save(flow("bad-json\nok",plan=plan)))
        await self.app.one(self.s.claim())
        await self.app.one(self.s.claim())
        good, bad = self.s.details(rid)
        self.assertEqual(good["state"],"done")
        self.assertEqual((bad["state"],bad["result"]), ("failed",""))
        self.assertIn("UTF-8",bad["error"])

    async def test_reopened_batch_replaces_pending_webhook(self):
        self.app.webhook = self.url + "/report"
        for repair in (False, True):
            fid = self.s.save(flow("A"))
            rid,_ = self.s.start(fid)
            job = self.s.claim()
            self.s.finish(job,problem=Problem("missing field"))
            self.app.report()
            if repair:
                self.s.toggle(fid)
                self.s.repair(rid)
                self.s.toggle(fid)
            else:
                self.s.resolve(job["id"],"not_applied")
            await asyncio.to_thread(self.app.notify)
            self.assertEqual(self.site.keys, [])
            self.s.finish(self.s.claim(), {"ok":True})
            self.app.report()
            await asyncio.to_thread(self.app.notify)
            self.assertEqual(len(self.site.keys),1)
            self.site.keys.clear()

    async def test_bad_model_usage_does_not_break_advisor(self):
        with patch.dict(os.environ, {"DAYMILL_AI_URL":self.url+"/model",
                                     "DAYMILL_AI_KEY":"", "DAYMILL_AI_MODEL":"test"}):
            self.assertEqual(await asyncio.to_thread(model_advice, {}), ("Check outcome.",None))

    @unittest.skipUnless(os.getenv("DAYMILL_BROWSER_TEST"),"enable with DAYMILL_BROWSER_TEST=1")
    async def test_long_browser_read_keeps_the_tail(self):
        plan = {"type":"browser","read_only":True,
                "steps":[["open",self.url+"/long"],["read","p","copy"]]}
        rid,_ = self.s.start(self.s.save(flow("A",plan=plan)))
        await self.app.one(self.s.claim())
        result = self.s.details(rid)[0]
        self.assertEqual(result["state"],"done",result)
        self.assertEqual(json.loads(result["result"])["copy"],"x"*6000+"END")

    @unittest.skipUnless(os.getenv("DAYMILL_BROWSER_TEST"),"enable with DAYMILL_BROWSER_TEST=1")
    async def test_browser_replay(self):
        plan={"type":"browser","read_only":True,"steps":[["open",self.url+"/form"],
             ["fill","#x","{{item}}"],["click","button"],["read","h1","result"],["check","h1","{{item}}"]]}
        rid,_=self.s.start(self.s.save(flow(plan=plan)))
        await asyncio.gather(self.app.one(self.s.claim()),self.app.one(self.s.claim()))
        actual=self.s.details(rid)
        self.assertTrue(all(j["state"]=="done" for j in actual),actual)
        self.assertEqual([json.loads(j["result"])["result"] for j in actual],["B","A"])
