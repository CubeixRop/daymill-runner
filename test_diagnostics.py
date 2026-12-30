import asyncio
import io
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import AsyncMock, patch
import urllib.error

from daymill import Service, Store, today
from diagnostics import (VERIFY_WRITE, brief_json, builtin_advice, diagnostic_context,
                         diagnostic_key, reported_usage, token_allowance)
from test_daymill import flow
from workflows import Problem


def reply(text="Check the response.", usage=None, finish="stop"):
    if usage is None:
        usage = {"prompt_tokens": 43, "completion_tokens": 10, "total_tokens": 53}
    return io.BytesIO(brief_json({"choices": [{"message": {"content": text}, "finish_reason": finish}],
                                  "usage": usage}).encode())


class DiagnosticTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        settings = patch.dict(os.environ, {
            "DAYMILL_AI_MODEL": "mock", "DAYMILL_AI_KEY": "", "DAYMILL_AI_CALLS": "10",
            "DAYMILL_AI_URL": "https://example.invalid/model", "DAYMILL_AI_CACHE_DAYS": "30",
            "DAYMILL_AI_LOCAL": "1", "DAYMILL_AI_FULL_STEPS": "0", "DAYMILL_AI_TOKENS": "0",
            "DAYMILL_AI_SHARE": "1",
        })
        settings.start()
        self.addCleanup(settings.stop)
        provider = patch("diagnostics.urllib.request.urlopen", side_effect=lambda *a, **kw: reply())
        self.post = provider.start()
        self.addCleanup(provider.stop)
        self.s = Store(":memory:")
        self.addCleanup(self.s.db.close)

    async def asyncSetUp(self):
        self.app = Service(self.s, 4, Path("."))

    async def fail(self, code="HTTP 502", *, plan=None, day=None):
        if plan is None:
            plan = {"type": "http", "url": f"https://example.org/{self.s.db.total_changes}"}
        self.s.start(self.s.save(flow("private-input", plan=plan, attempts=1)), day)
        job = self.s.claim()
        self.app.engines.execute = AsyncMock(side_effect=Problem(code, True))
        await self.app.one(job)
        return job

    async def drain(self):
        task = asyncio.create_task(self.app.advisor())
        try:
            await asyncio.wait_for(self.app.suggestions.join(), 5)
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

    async def test_ten_workflows_share_one_request_and_next_day_hit(self):
        self.app.limit = 1
        with patch("daymill.today", return_value="2026-04-01"):
            jobs = [await self.fail() for _ in range(10)]
            self.assertEqual(self.app.suggestions.qsize(), 1)
            self.assertEqual(self.s.summary()["ai"]["calls"], 0)
            await self.drain()
            self.assertEqual(self.post.call_count, 1)
            request = json.loads(self.post.call_args.args[0].data)
            self.assertEqual(request["max_completion_tokens"], 160)
            self.assertNotIn("example.org", str(request))
            self.assertNotIn("private-input", str(request))
            data = self.s.summary()
            self.assertEqual(data["tips"][0]["affected"], 10)
            self.assertEqual(data["ai"]["tokens"], 53)
            self.assertTrue(all(self.s.details(j["run"])[0]["advice"] == "Check the response." for j in jobs))
        with patch("daymill.today", return_value="2026-04-02"):
            await self.fail("HTTP 503")
            await self.fail()
            await self.drain()
            ai = self.s.summary()["ai"]
            self.assertEqual((ai["calls"], ai["cached"], ai["tokens"]), (1, 1, 53))
            self.assertEqual(self.post.call_count, 2)

    async def test_expiry_is_based_on_original_answer_and_model_changes_invalidate(self):
        with patch("daymill.today", return_value="2026-01-01"):
            await self.fail()
            await self.drain()
        with patch("daymill.today", return_value="2026-01-02"):
            await self.fail()
            self.assertEqual(self.s.summary()["ai"]["cached"], 1)
            with patch.dict(os.environ, {"DAYMILL_AI_MODEL": "another"}):
                await self.fail()
                await self.drain()
                self.assertEqual(self.post.call_count, 2)
        self.s.db.execute("UPDATE advice SET completed=0 WHERE source='model'")
        with patch("daymill.today", return_value="2026-02-02"):
            await self.fail()
            await self.drain()
            self.assertEqual(self.post.call_count, 3)

    async def test_local_rules_work_offline_and_do_not_consume_a_call(self):
        self.app.limit = 0
        plan = {"type": "http", "url": "https://example.org", "method": "POST", "body": {}, "expect": "ok"}
        job = await self.fail("HTTP 429", plan=plan)
        result = self.s.details(job["run"])[0]
        self.assertEqual(result["state"], "review")
        self.assertTrue(result["advice"].startswith(VERIFY_WRITE))
        self.assertIn("Retry-After", result["advice"])
        await self.fail("HTTP 500")
        self.app.limit = 1
        await self.fail("HTTP 401")
        await self.fail("HTTP 404")
        await self.fail("step 2 click: ambiguous selector")
        self.assertTrue(self.app.suggestions.empty())
        ai = self.s.summary()["ai"]
        self.assertEqual((ai["local"], ai["calls"], ai["tokens"]), (4, 0, 0))
        await self.fail()
        await self.drain()
        self.post.assert_called_once()

    async def test_isolation_and_local_override_keep_workflow_data_private(self):
        self.s.share_advice = False
        with patch.dict(os.environ, {"DAYMILL_AI_LOCAL": "0"}):
            await self.fail("HTTP 404")
            await self.fail("HTTP 404")
            await self.drain()
        self.assertEqual(self.post.call_count, 2)
        bodies = [call.args[0].data for call in self.post.call_args_list]
        self.assertEqual(bodies[0], bodies[1])
        self.assertNotIn(b"example.org", bodies[0])

    async def test_same_day_cached_copy_does_not_renew_expiry(self):
        with patch("daymill.today", return_value="2026-04-01"):
            await self.fail()
            await self.drain()
        with patch("daymill.today", return_value="2026-04-02"):
            await self.fail()
            self.assertEqual(self.s.summary()["ai"]["cached"], 1)
            with patch("daymill.time.time", return_value=9000000000):
                await self.fail()
                await self.drain()
            self.assertEqual(self.post.call_count, 2)

    async def test_resolution_refunds_only_last_waiter_and_old_queue_item_is_harmless(self):
        self.app.limit = 1
        a, b = await self.fail(), await self.fail()
        self.s.resolve(a["id"], "confirmed")
        self.assertEqual(self.s.summary()["tips"][0]["example"], b["id"])
        self.s.resolve(b["id"], "skip")
        self.assertEqual(self.s.summary()["ai"]["queued"], 0)
        await self.drain()
        self.post.assert_not_called()
        await self.fail()
        await self.drain()
        self.post.assert_called_once()

    async def test_backlog_and_partial_resolution(self):
        a = await self.fail()
        b = await self.fail(day="2000-01-01")
        self.s.resolve(a["id"], "not_applied")
        await self.drain()
        self.post.assert_called_once()
        self.assertEqual(self.s.summary()["tips"][0]["example"], b["id"])
        self.assertIsNone(self.s.details(a["run"])[0]["advice"])

    async def test_repair_cancels_even_after_recipe_change(self):
        job = await self.fail()
        self.s.toggle(job["flow"])
        self.s.save(flow("private-input", id=job["flow"]))
        self.s.repair(job["run"])
        await self.drain()
        self.post.assert_not_called()
        self.assertEqual(self.s.summary()["tips"], [])

    async def test_inflight_resolution_retains_billing_and_hides_tip(self):
        job = await self.fail()

        def finish(*args, **kwargs):
            self.s.resolve(job["id"], "confirmed")
            return reply()

        self.post.side_effect = finish
        await self.drain()
        data = self.s.summary()
        self.assertFalse(data["tips"])
        self.assertEqual((data["ai"]["calls"], data["ai"]["tokens"]), (1, 53))

    async def test_billed_empty_or_truncated_answers_never_enter_cache(self):
        self.post.side_effect = [reply("", {"total_tokens": 123}), reply("incomplete", finish="length"), reply()]
        with patch("daymill.today", return_value="2026-03-01"):
            await self.fail()
            await self.drain()
            ai = self.s.summary()["ai"]
            self.assertEqual((ai["tokens"], ai["failed"], ai["unknown"]), (123, 1, 0))
            await self.fail("HTTP 503")
            await self.drain()
            ai = self.s.summary()["ai"]
            self.assertEqual((ai["failed"], ai["tokens"], ai["input_tokens"], ai["output_tokens"]),
                             (2, 176, 43, 10))
        with patch("daymill.today", return_value="2026-03-02"):
            await self.fail()
            await self.drain()
            self.assertEqual(self.post.call_count, 3)

    async def test_budget_counts_failed_http_responses_and_stops_on_unknown_usage(self):
        self.s.token_budget = 1000
        self.post.side_effect = [
            urllib.error.HTTPError("https://example.invalid", 400, "invalid", {},
                                   io.BytesIO(b'{"usage":{"input_tokens":50,"output_tokens":0}}')),
            reply(usage={"total_tokens": True}),
        ]
        for code in ("HTTP 500", "HTTP 502", "HTTP 503"):
            await self.fail(code)
        await self.drain()
        ai = self.s.summary()["ai"]
        self.assertEqual((ai["calls"], ai["failed"], ai["tokens"], ai["unknown"], ai["blocked"]),
                         (2, 1, 50, 1, 1))
        self.assertEqual(self.post.call_count, 2)

    async def test_dispatch_checks_budget_and_midnight_call_limit(self):
        self.app.limit = 1
        with patch("daymill.today", return_value="2026-01-01"):
            await self.fail()
        with patch("daymill.today", return_value="2026-01-02"):
            await self.fail("HTTP 503")
            await self.drain()
            self.assertEqual(self.s.summary()["ai"]["blocked"], 1)
        self.s.token_budget = 1
        with patch("daymill.today", return_value="2026-01-03"):
            await self.fail("HTTP 504")
            await self.drain()
            self.assertEqual(self.s.summary()["ai"]["blocked"], 1)
        self.post.assert_called_once()


class DiagnosticFormatTests(unittest.TestCase):
    def test_eighty_steps_bounded_and_private_with_full_context_override(self):
        steps = [["open", "https://private.invalid"], ["fill", "#private", "hidden"]]
        steps += [["click", "#private"]] * 77 + [["check", "#private"]]
        job = dict(plan=brief_json(dict(type="browser", steps=steps)), readonly=False, tries=1)
        with patch.dict(os.environ, {"DAYMILL_AI_FULL_STEPS": "0"}):
            near = diagnostic_context(job, "step 2 fill: TimeoutError")
            late = diagnostic_context(job, "step 79 click: TimeoutError")
            unknown = diagnostic_context(job, "job timeout")
        with patch.dict(os.environ, {"DAYMILL_AI_FULL_STEPS": "1"}):
            full = diagnostic_context(job, "step 2 fill: TimeoutError")
        self.assertEqual((near["step_count"], near["steps"]), (80, ["open", "fill", "click"]))
        self.assertLess(token_allowance(near), token_allowance(full))
        self.assertEqual(len(full["steps"]), 80)
        self.assertEqual(late["first_step"], 78)
        self.assertIn("fill", late["earlier_ops"])
        self.assertLessEqual(len(unknown["steps"]), 8)
        self.assertNotRegex(str([near, late, unknown, full]), "private|hidden")
        self.assertNotEqual(diagnostic_key(near, None), diagnostic_key(full, None))
        self.assertNotEqual(diagnostic_key(near, None), diagnostic_key(dict(near, read_only=True), None))
        self.assertIsNone(builtin_advice("step 2 fill: TimeoutError", False))

    def test_provider_usage_validation(self):
        for bad in (-1, 2**63, True, 2.5, "10", {"a": 1}):
            self.assertEqual(reported_usage({"usage": {"total_tokens": bad}}), (None, None, None))
        self.assertEqual(reported_usage({"usage": {"prompt_tokens": 11, "completion_tokens": 2}}), (13, 11, 2))
        self.assertEqual(reported_usage({"usage": {"input_tokens": 7}}), (None, 7, None))

    def test_existing_database_upgrade_is_repeatable_and_keeps_history(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "old.db"
            db = sqlite3.connect(path)
            db.execute("CREATE TABLE advice(signature TEXT PRIMARY KEY,day TEXT,example INTEGER,message TEXT,tokens INTEGER)")
            db.execute("INSERT INTO advice VALUES('legacy',?,1,'old message',75)", (today(),))
            db.commit()
            db.close()
            for _ in range(2):
                store = Store(path)
                try:
                    store.recover()
                    ai = store.summary()["ai"]
                    self.assertEqual((ai["calls"], ai["tokens"], ai["missing_input"]), (1, 75, 1))
                    self.assertEqual(store.db.execute("PRAGMA integrity_check").fetchone()[0], "ok")
                finally:
                    store.db.close()
