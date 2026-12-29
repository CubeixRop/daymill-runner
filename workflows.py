"""Data-only recipes. No generated code or expressions are evaluated."""
import asyncio
from email.utils import parsedate_to_datetime
from http.client import HTTPException
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request


TOKEN = re.compile(r"{{([A-Za-z_][A-Za-z_0-9]*)}}")
OPS = {"open": (2,), "fill": (3,), "select": (3,), "press": (3,),
       "click": (2,), "check": (2, 3), "read": (3,)}
LIMIT = 2 * 1024 * 1024


def require(condition, message):
    if not condition:
        raise ValueError(message)


def checked_json(value, label):
    """Check the representation that will actually be stored in SQLite."""
    try:
        text = json.dumps(value, ensure_ascii=False, allow_nan=False)
        text.encode("utf-8")
        return text
    except (ValueError, RecursionError):
        raise ValueError(f"{label}: use valid Unicode and finite JSON numbers") from None


def web_url(url):
    require(isinstance(url, str), "URL required")
    parts = urllib.parse.urlsplit(url)
    require(parts.scheme in ("http", "https") and parts.hostname and
            parts.username is None and parts.password is None, "Use an HTTP(S) URL without credentials")
    return url


def render(value, row):
    if isinstance(value, str):
        return TOKEN.sub(lambda m: str(row[m[1]]), value)
    if isinstance(value, list):
        return [render(v, row) for v in value]
    if isinstance(value, dict):
        return {k: render(v, row) for k, v in value.items()}
    return value


def rows(text):
    require(isinstance(text, str), "Inputs must be text")
    for n, line in enumerate(text.splitlines(), 1):
        line = line.strip()
        if not line:
            continue
        try:
            row = json.loads(line) if line.startswith("{") else {"item": line}
        except (ValueError, RecursionError):
            raise ValueError(f"Input line {n}: invalid JSON object") from None
        require(isinstance(row, dict) and row and all(isinstance(v, (str, int, float))
                for v in row.values()), f"Input line {n}: use a flat object with text or numbers")
        require(not set(row).intersection({"day", "index", "job_key"}),
                f"Input line {n}: day, index and job_key are reserved")
        checked_json(row, f"Input line {n}")
        yield row


def is_read(plan):
    return (plan.get("method", "GET") == "GET" if plan["type"] == "http"
            else plan.get("read_only", False) is True)


def check_targets(steps):
    """Validate after substitution: an empty text filter matches every element."""
    outputs = set()
    for n, (op, target, *args) in enumerate(steps, 1):
        require(target.strip(), f"Step {n}: empty target")
        if op == "check" and args:
            require(args[0].strip(), f"Step {n}: confirmation text is empty")
        if op == "read":
            name = args[0]
            require(name.strip() and name not in outputs, f"Step {n}: use a unique, nonempty output name")
            outputs.add(name)


def validate(data):
    require(isinstance(data, dict), "Expected a workflow")
    name = data.get("name", "")
    require(isinstance(name, str) and 0 < len(name.strip()) <= 80, "Name required (max 80 characters)")
    checked_json(name, "Workflow name")
    clock = data.get("time", "")
    require(isinstance(clock, str) and (clock == "" or re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", clock)),
            "Time must be HH:MM, or empty for manual use")
    gap, attempts = data.get("gap", 1), data.get("attempts", 3)
    require(type(gap) in (int, float) and 0 <= gap <= 86400, "Start interval must be 0–86400 seconds")
    require(type(attempts) is int and 1 <= attempts <= 5, "Choose 1–5 attempts")
    plan = data.get("plan")
    require(isinstance(plan, dict) and plan.get("type") in ("http", "browser"), "Choose http or browser")
    if plan["type"] == "http":
        require(not set(plan) - {"type", "method", "url", "body", "expect", "fields"}, "Unknown HTTP option")
        require(isinstance(plan.get("url"), str), "URL required")
        require(plan.get("method", "GET") in ("GET", "POST"), "Supported methods: GET, POST")
        require(isinstance(plan.get("expect", ""), str), "expect must be text")
        if not is_read(plan):
            require(isinstance(plan.get("body"), dict) and plan.get("expect", "").strip(),
                    "POST requires a JSON body object and a success marker in expect")
        else:
            require("body" not in plan, "GET does not use a body")
        fields = plan.get("fields", [])
        require(isinstance(fields, list) and len(fields) <= 30 and
                all(isinstance(f, str) and 0 < len(f) <= 128 for f in fields), "fields must list JSON paths")
        urls = [plan["url"]]
    else:
        require(not set(plan) - {"type", "read_only", "steps"}, "Unknown browser option")
        require(type(plan.get("read_only", False)) is bool, "read_only must be true or false")
        steps = plan.get("steps")
        require(isinstance(steps, list) and 1 <= len(steps) <= 80, "Choose 1–80 steps")
        for i, step in enumerate(steps, 1):
            require(isinstance(step, list) and step and all(isinstance(x, str) for x in step)
                    and len(step) in OPS.get(step[0], ()) and step[1].strip(),
                    f"Invalid browser step {i}: use open, click, fill, press, select, check or read")
        require(steps[0][0] == "open", "First step must open a URL")
        require(steps[-1][0] in (("check", "read") if is_read(plan) else ("check",)),
                "End with a check of the completed result (read-only jobs can also end with read)")
        urls = [step[1] for step in steps if step[0] == "open"]
    serialized = checked_json(plan, "Recipe")
    require(len(serialized) <= 65536, "Recipe too large")
    needed = set(TOKEN.findall(serialized)) - {"index", "day", "job_key"}
    count = 0
    for count, row in enumerate(rows(data.get("items")), 1):
        require(count <= 50000, "Maximum 50,000 items per workflow")
        missing = needed - row.keys()
        require(not missing, f"Item {count} missing: {', '.join(sorted(missing))}")
        fake = dict(row, index=count, day="2026-01-01", job_key="example")
        for url in urls:
            web_url(render(url, fake))
        if plan["type"] == "browser":
            try:
                check_targets(render(steps, fake))
            except ValueError as e:
                raise ValueError(f"Item {count}: {e}") from None
        if plan["type"] == "http" and not is_read(plan):
            require(render(plan["expect"], fake).strip(), "Success marker cannot be empty")
    require(count, "Enter at least one input")
    return dict(name=name.strip(), time=clock, gap=gap, attempts=attempts,
                plan=plan, items=data["items"], count=count)


class Problem(Exception):
    def __init__(self, code, retry=False, delay=0):
        self.code, self.retry, self.delay = code, retry, delay
        super().__init__(code)


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def retry_delay(status, value):
    """Use the server's HTTP date or delta seconds, or cool down on a bare 429."""
    value = (value or "").strip()
    if value.isascii() and value.isdigit() and len(value) <= 10:
        return int(value)
    if value:
        try:
            return max(0, parsedate_to_datetime(value).timestamp() - time.time())
        except (TypeError, ValueError, OverflowError, OSError):
            pass
    return 60 if status == 429 else 0


def http_job(plan, key):
    method = plan.get("method", "GET")
    headers = {"User-Agent": "Daymill/1.0", "Accept": "application/json, text/*"}
    # Optional bearer token scoped to one configured HTTPS origin. Never forward it
    # to a redirect target or include it in the saved recipe.
    url = web_url(plan["url"])
    origin = os.getenv("DAYMILL_API_ORIGIN", "").rstrip("/")
    target = urllib.parse.urlsplit(url)
    if origin and target.scheme == "https" and origin == "https://" + target.netloc and os.getenv("DAYMILL_API_TOKEN"):
        headers["Authorization"] = "Bearer " + os.environ["DAYMILL_API_TOKEN"]
    body = None
    if method == "POST":
        body = json.dumps(plan["body"]).encode()
        headers.update({"Content-Type": "application/json", "Idempotency-Key": key})
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    client = urllib.request.build_opener(NoRedirect()) if body is not None or "Authorization" in headers else urllib.request.build_opener()
    try:
        deadline = time.monotonic() + 45
        with client.open(req, timeout=20) as res:
            # read1() returns EOF, rather than raising, on a short fixed-length body.
            # HTTPResponse.length already accounts for no-content and chunked replies.
            expected = res.length
            if expected is not None and expected > LIMIT:
                raise Problem("response over 2 MiB; request fewer fields")
            raw = bytearray()
            while len(raw) <= LIMIT:
                if time.monotonic() > deadline:
                    raise Problem("response timeout", True)
                block = res.read1(65536)
                if not block:
                    break
                raw.extend(block)
            if len(raw) > LIMIT:
                raise Problem("response over 2 MiB; request fewer fields")
            if expected is not None and len(raw) != expected:
                raise Problem("incomplete HTTP response", True)
            text = raw.decode("utf-8", errors="replace")
            result = {"status": res.status, "bytes": len(raw)}
    except urllib.error.HTTPError as e:
        delay = retry_delay(e.code, e.headers.get("Retry-After"))
        e.close()
        raise Problem(f"HTTP {e.code}", e.code in (408, 425, 429) or 500 <= e.code < 600, delay) from None
    except (OSError, HTTPException):
        raise Problem("network error", True) from None
    if plan.get("expect", "") not in text:
        raise Problem("response missing success marker")
    if plan.get("fields"):
        try:
            doc = json.loads(text)
            fields = {}
            for path in plan["fields"]:
                value = doc
                for field in path.split("."):
                    value = value[int(field)] if isinstance(value, list) else value[field]
                fields[path] = value
            result["fields"] = fields
        except (KeyError, ValueError, TypeError, IndexError, RecursionError):
            raise Problem("missing JSON field or invalid JSON") from None
    return result


class Engines:
    """One warm browser shared by concurrent tasks; each gets fresh storage and tabs."""
    def __init__(self):
        self.lock = asyncio.Lock()
        self.pw = self.browser = self.capture = None
        self.recorded = []
        self.fields = {}

    async def launch(self, visible=False):
        async with self.lock:
            if not visible and self.browser and self.browser.is_connected():
                return self.browser
            try:
                if self.pw is None:
                    from playwright.async_api import async_playwright
                    self.pw = await async_playwright().start()
                opts = {"headless": not visible}
                if os.getenv("DAYMILL_CHANNEL"):
                    opts["channel"] = os.environ["DAYMILL_CHANNEL"]
                elif os.name == "nt":
                    for channel, path in [
                        ("chrome", r"%ProgramFiles%\Google\Chrome\Application\chrome.exe"),
                        ("msedge", r"%ProgramFiles(x86)%\Microsoft\Edge\Application\msedge.exe"),
                        ("chrome", r"%LOCALAPPDATA%\Google\Chrome\Application\chrome.exe")
                    ]:
                        if os.path.isfile(os.path.expandvars(path)):
                            opts["channel"] = channel
                            break
                instance = await self.pw.chromium.launch(**opts)
            except Exception:
                raise Problem("browser unavailable; install Playwright and Chromium (see README)") from None
            if not visible:
                self.browser = instance
            return instance

    async def execute(self, plan, key):
        if plan["type"] == "http":
            return await asyncio.to_thread(http_job, plan, key)
        # A batch saved by an earlier version might never have passed this check.
        try:
            check_targets(plan["steps"])
        except ValueError:
            raise Problem("invalid browser target or output name") from None
        return await asyncio.wait_for(self.browse(plan), timeout=120)

    async def browse(self, plan):
        browser = await self.launch()
        state = os.getenv("DAYMILL_BROWSER_STATE")
        context = await browser.new_context(storage_state=state) if state else await browser.new_context()
        try:
            page = await context.new_page()
            page.set_default_timeout(12000)
            output = {}
            for i, (op, target, *args) in enumerate(plan["steps"], 1):
                try:
                    if op == "open":
                        response = await page.goto(web_url(target), wait_until="domcontentloaded", timeout=30000)
                        if response and response.status >= 400:
                            wait = retry_delay(response.status, response.headers.get("retry-after"))
                            raise Problem(f"HTTP {response.status}", response.status == 429 or response.status >= 500, wait)
                        continue
                    loc = page.locator(target)
                    if op == "click":
                        await loc.click()
                    elif op == "fill":
                        await loc.fill(args[0])
                    elif op == "select":
                        await loc.select_option(args[0])
                    elif op == "press":
                        await loc.press(args[0])
                    elif op == "check":
                        if args:
                            loc = loc.filter(has_text=re.compile(re.escape(args[0])))
                        await loc.wait_for(state="visible")
                    elif op == "read":
                        await loc.wait_for(state="visible")
                        # Store.finish enforces a single limit on the complete result.
                        output[args[0]] = await loc.inner_text()
                except Problem:
                    raise
                except Exception as exc:
                    kind = type(exc).__name__
                    if "strict mode violation" in str(exc):
                        kind = "ambiguous selector"
                    raise Problem(f"step {i} {op}: {kind}", kind == "TimeoutError") from None
            return output or {"verified": True}
        finally:
            try:
                await context.close()
            except Exception:
                pass

    async def record_start(self, url):
        web_url(url)
        require(self.capture is None, "Finish the current recording first")
        self.capture = await self.launch(visible=True)
        self.recorded, self.fields = [["open", url]], {}
        try:
            page = await self.capture.new_page()
            def add(source, op, selector, key=""):
                if source["frame"] != page.main_frame or len(self.recorded) >= 80:
                    return
                if not isinstance(selector, str) or not 0 < len(selector) <= 512:
                    return
                if op in ("fill", "select"):
                    label = self.fields.setdefault(selector, f"field{len(self.fields)+1}")
                    self.recorded.append([op, selector, "{{" + label + "}}"])
                elif op in ("click", "check"):
                    self.recorded.append([op, selector])
                elif op == "press" and key == "Enter":
                    self.recorded.append([op, selector, key])
            await page.expose_binding("daymillEvent", add)
            await page.add_init_script(script=RECORDER)
            await page.goto(url, wait_until="domcontentloaded", timeout=25000)
            return {"started": True}
        except Exception:
            await self.record_stop()
            raise ValueError("Could not open that page") from None

    async def record_stop(self):
        require(self.capture is not None, "No recording in progress")
        try:
            if self.capture.is_connected():
                await self.capture.close()
        finally:
            self.capture = None
        return {"plan": {"type": "browser", "read_only": False, "steps": self.recorded},
                "example": {field: "replace me" for field in self.fields.values()}}

    async def close(self):
        if self.capture:
            await self.record_stop()
        if self.browser and self.browser.is_connected():
            await self.browser.close()
        if self.pw:
            await self.pw.stop()


RECORDER = r"""
(() => {
  if (window.top !== window) return;
  function css(el) {
    const path = [];
    while (el && el.nodeType === 1) {
      let part = el.localName;
      if (el.id) part = '#' + CSS.escape(el.id);
      else if (el.hasAttribute('data-testid')) part += '[data-testid="' + CSS.escape(el.getAttribute('data-testid')) + '"]';
      else if (el.name) part += '[name="' + CSS.escape(el.name) + '"]';
      path.unshift(part);
      if (document.querySelectorAll(path.join(' > ')).length === 1) break;
      if (el.parentElement) path[0] += ':nth-child(' + (1 + [...el.parentElement.children].indexOf(el)) + ')';
      el = el.parentElement;
    }
    return path.join(' > ');
  }
  const editable = el => el.matches('textarea,select,input:not([type=button],[type=submit],[type=checkbox],[type=radio],[type=reset])');
  const changed = new WeakSet();
  function field(el) {
    if (el.matches('input[type=password],input[type=file],input[type=hidden]') || !editable(el)) return;
    window.daymillEvent(el.matches('select') ? 'select' : 'fill', css(el));
  }
  document.addEventListener('change', e => {
    if (e.isTrusted && !changed.has(e.target)) field(e.target);
    changed.delete(e.target);
  }, true);
  document.addEventListener('keydown', e => {
    if (e.isTrusted && e.key === 'Enter' && e.target.matches('input:not([type=password])')) {
      field(e.target); changed.add(e.target);
      window.daymillEvent('press', css(e.target), 'Enter');
    }
  }, true);
  document.addEventListener('click', e => {
    if (!e.isTrusted) return;
    if (e.altKey) {
      e.preventDefault(); e.stopImmediatePropagation();
      window.daymillEvent('check', css(e.target)); return;
    }
    const el = e.target.closest('button,a,[role=button],input,label,summary') || e.target;
    if (e.detail && !editable(el) && !el.matches('option,label:has(input)')) window.daymillEvent('click', css(el));
  }, true);
})();
"""
