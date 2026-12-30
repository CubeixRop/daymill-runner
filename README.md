# Daymill

One local process runs the browser pool, HTTP client, daily scheduler, queue, and dashboard.
Requires Python 3.10+. The HTTP engine, dashboard, and queue use the standard library.

## Start on Windows

Double-click `start.cmd` or run `python daymill.py --open`. The console is at
http://127.0.0.1:8741. To enable recording and browser jobs, from this folder:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m playwright install chromium
.\.venv\Scripts\python.exe daymill.py --open
```

On Windows, installed Chrome or Edge is detected automatically, so you can skip
downloading Chromium if either is present. Use `$env:DAYMILL_CHANNEL="msedge"`
or `"chrome"` to select a channel explicitly. `start.cmd` prefers the venv.
On Linux use `python3 -m venv .venv`, `.venv/bin/python -m pip install -r requirements.txt`,
`.venv/bin/python -m playwright install --with-deps chromium` and `.venv/bin/python daymill.py`.
The interactive recorder needs a desktop; replay is headless.

## First batch

1. Open **New workflow**. Name the default example, leave the clock blank and save.
2. Click **Run today**, then **Results**. This GET checks for “Example Domain”.
3. Make a new workflow for your task. Prefer a supported HTTP API. For a UI-only task,
   choose **Record browser**, perform the steps in the opened window, then Alt-click
   a visible success indicator and choose **Finish recording** in the dashboard.
   This is a real interaction. Inspect the generated steps; add meaningful success text
   to the last check, for example `["check","#receipt","{{order_id}}"]`.
   The recorder supports common top-level forms, links and buttons in one tab. It
   substitutes placeholders for typed fields, skipping passwords and file inputs.
   Custom widgets, popups and embedded frames may require a different workflow.
4. Paste text values or import a UTF-8 `.txt` / `.jsonl` list. Each nonblank line
   becomes a distinct job, including duplicate lines. For example:

```jsonl
{"item":"blue","field1":"blue","order_id":"A011"}
{"item":"green","field1":"green","order_id":"A012"}
```

`{{field1}}` uses the corresponding input. Plain lines supply `{{item}}`. Built-ins:
`{{index}}` (one-based), `{{day}}` (batch date), `{{job_key}}` (stable across retries).
URL substitutions are literal; supply URL-encoded values where needed. The same input
list repeats each scheduled day. Each save accepts up to 50,000 rows and 8 MiB.
Use a small manual copy first. There is no automatic generation of new input lists.

## Daily operation

Enter a time to enable daily batches. A new schedule set after today's time starts
tomorrow. While running, the scheduler checks every 10 seconds. On restart it catches
up a due batch for today, without backfilling missed dates. **Run today** uses the
same daily slot as the timer. Pause prevents new starts; in-flight work finishes.
Resume also releases earlier queued jobs. Editing a workflow changes future batches;
the saved recipe and input rows of existing batches stay fixed unless repaired. Pacing is live.

Ten consecutive terminal failures of the same type pause that workflow (`DAYMILL_STOP_AFTER`;
0 disables). In-flight tasks still finish. To repair a read-only batch: pause it, edit
the recipe without changing the input list, wait for running jobs to finish, then use
**Results → Update pending reads and requeue failures** and **Resume**. This keeps
completed rows intact and does not reset the attempt counter. Writes require an
individual outcome check.

Keep the process and machine on. For unattended operation on Windows, create a Task
Scheduler entry triggered at startup, action `C:\path\to\daymill-runner\.venv\Scripts\python.exe`,
arguments `"C:\path\to\daymill-runner\daymill.py" --workers 4`. Use the same user
that installed Chromium, disable the task's execution time limit, and enable restart
on failure. For an always-on host use a service manager and a persistent local disk.
The dashboard listens on loopback. Use a single instance per data directory.

SQLite persists to `data/daymill.sqlite3`. The process lock guards recovery. Batch
summaries are saved under `data/reports/` once all jobs settle. The dashboard shows
40 recent batches. Download all results for a batch with **Results → Export all rows**
or `/api/export?id=1` (replace 1 with the batch ID). Data is retained on disk;
plan backups and disk capacity accordingly. This is a trusted single-user application.
Recipes, inputs, and results are stored as plain data, so keep credentials out.

Optional environment settings (set before launch):

* `DAYMILL_REPORT_URL`: HTTP(S) webhook to receive JSON summaries after a batch
  settles. It gets workflow name, date, ID and counts only. Delivery retries up
  to five attempts; use the supplied `Idempotency-Key` for deduplication. Manual
  resolutions generate updated summaries.
* `DAYMILL_API_ORIGIN` (e.g. `https://api.example.org`) and `DAYMILL_API_TOKEN`:
  send a bearer token only to that exact HTTPS origin; do not follow redirects there.
* `DAYMILL_BROWSER_STATE`: absolute path to a Playwright storage-state JSON file
  for a signed-in session. This seeds every headless browser job in this instance.
  Use separate instances on different ports and data folders for separate identities.
  Keep storage-state files outside this project. The recorder always uses a fresh profile.

## Performance and retries

`--workers 4` permits four simultaneous jobs across workflows (1–32). Browser jobs
reuse one Chromium instance with a clean context per job. HTTP jobs don't launch
a browser. Set a per-workflow minimum delay between job starts to match the service's
limits. Run a representative sample and measure actual end-to-end time. For example,
10,000 jobs at 20 seconds/job need at least 2.32 worker-equivalents over 24 hours,
before overhead. At a 10-second start interval even 32 workers cannot start 10,000
jobs in a day. Batches can overlap if they take more than a day.

Only GET or explicitly `read_only` browser flows automatically retry transient
errors. Backoff doubles. HTTP requests and browser navigation respect `Retry-After`
in seconds or as an HTTP date. A 429 without a usable header delays further starts
for that workflow by 60 seconds. A retry replays the
whole job. Use read-only only for work safe to repeat. GET requires final 2xx and
any configured text and JSON paths. Short HTTP bodies that end before their declared
length cannot confirm success. POST sends a stable `Idempotency-Key` and checks
a required marker, without following redirects. The receiving service must support
that key for it to prevent duplicate effects. For browser writes make the final check
specific to the new result. Interrupted or unverified writes go to **review**. Verify
the outcome at the destination before using **Verified done**, **Retry** or **Skip**.
This is not an exactly-once guarantee for external sites.

The HTTP body limit is 2 MiB. The complete result, including JSON field names and
formatting, must fit in 16 KiB of UTF-8. Browser reads preserve full text within
that budget. Use a distinct output name per read. A check with optional text
requires nonblank text after substitution; omit the text to check visibility alone.

## Failure diagnostics

Daymill gives built-in tips for common errors such as HTTP 401, 403, 404 and 429,
ambiguous selectors, browser installation problems and result size limits. These
work offline. A job must reach **failed** or **review** before it gets a tip.
Successful jobs and intermediate retries never call a model. Advice cannot edit or
run a recipe. Always check the destination before retrying an uncertain write.

AI is off by default. To enable it for other failures, set `DAYMILL_AI_MODEL`,
`DAYMILL_AI_CALLS` (daily maximum, default 0, max 100) and `DAYMILL_AI_KEY` if
your provider requires one. `DAYMILL_AI_URL` defaults to
`https://api.openai.com/v1/chat/completions`. Compatible endpoints must accept
`max_completion_tokens` (160 per request). Restart after changing settings.

Matching prompts share one request across workflows, including while queued.
Resolving, retrying or repairing the last affected job releases the unsent
reservation. A request already dispatched still counts, even if it fails or the
job is resolved while waiting. The local calendar day of dispatch determines usage.
The dashboard shows up to eight groups of open issues from today. **Results**
shows the matching diagnostic for each unresolved job, including older batches.

The prompt contains the engine, error category, attempt count, read-only flag
and browser operation names. It excludes inputs, targets, URLs, page text and
screenshots. For long recipes, Daymill sends the failing step and its neighbors,
plus the earlier operation types and total length. Without a step number it
samples the beginning and end. Cache entries depend on the prompt, model,
endpoint and prompt version. Only complete, successful answers are reused
across days. A cache hit never resets the original expiration.

| Environment variable | Default | Effect |
| --- | --- | --- |
| `DAYMILL_AI_CACHE_DAYS` | `30` | Days to reuse a successful answer. `0` limits sharing to the same day. |
| `DAYMILL_AI_SHARE` | `1` | Set to `0` to separate AI advice by workflow and recipe when identical symptoms have different causes. |
| `DAYMILL_AI_FULL_STEPS` | `0` | Set to `1` for all operation names when the surrounding steps give too little context. |
| `DAYMILL_AI_LOCAL` | `1` | Set to `0` to bypass built-in rules. With AI enabled, those errors can then use the model. |
| `DAYMILL_AI_TOKENS` | `0` | Optional daily token budget. `0` disables this extra check. The call limit still applies. |

The dashboard counts provider-reported input, output and total tokens, including
usage returned with unusable replies. It flags missing counts. Local and cached
diagnostics consume no call allowance. With a token budget enabled, Daymill
checks reported usage plus a conservative estimate for the next prompt and
full reply. It pauses further calls for the day if a previous total is unknown.
Provider tokenization and overhead vary, so use provider-side billing limits
for a hard spending cap. Existing SQLite databases upgrade automatically and
retain earlier usage totals.

## Checks

Run `python -m unittest -v`. Set `$env:DAYMILL_BROWSER_TEST="1"` to include
the local Chromium form fixture. Tests use temporary databases and local servers.
