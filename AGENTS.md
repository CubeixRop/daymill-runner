# Daymill Runner

Daymill runs daily HTTP and browser jobs in one Python 3.10+ process. Keep the
HTTP engine, scheduler, SQLite queue and dashboard usable with the standard
library. Playwright is optional. See `README.md` for setup and environment variables.

## graphify

Run Graphify from the repository root. Install it separately with
`uv tool install graphifyy` if needed. When asked for `/graphify`, use the
installed Graphify skill first.

- If `graphify-out/graph.json` exists, run `graphify query "<question>"` before
  the first search or source read for a codebase question. Include this rule in
  any code exploration delegated to another agent. Read the lines located by the
  graph or an earlier read. Verify inferred relationships in source before editing.
- Try `graphify explain "Store"` for a symbol or `graphify path "Service" "Engines"`
  for a relationship. For broad navigation use `graphify-out/wiki/index.md` if
  present. Reserve `graphify-out/GRAPH_REPORT.md` for architecture reviews or
  gaps in focused queries. Open `graphify-out/graph.html` for the interactive view.
- After code changes run `graphify update .` (local, AST only).
  Use `/graphify --update` for document changes. Check a query that exercises the change.
  Graphify rewrites `graph.json` in full; large generated diffs are expected.
  Keep the JSON, HTML and report together. Caches and local settings stay ignored.

## Where to work

- `daymill.py`: `Store` owns SQLite transactions, scheduling and recovery;
  `Service` runs workers, reports and diagnostics; `Handler` serves the loopback API.
- `workflows.py`: recipe validation, input substitution, retry rules, HTTP
  execution and Playwright recording and replay.
- `diagnostics.py`: built-in advice, redacted model prompts, cache keys and
  provider usage parsing. `Store` tracks reservations and daily limits.
- `console.html`: dashboard markup, styles and JavaScript. Check API changes
  against the corresponding rendering code. Escape all external text.

## Behavior to preserve

- Keep one batch per workflow and local date. Preserve job keys across retries,
  completed rows across repairs, and existing databases across schema changes.
- Retry transient failures automatically only for GET and explicitly read-only
  browser jobs. Interrupted or unverified writes require `review`. Never replay
  a write to see whether the first attempt succeeded.
- Keep AI opt-in and advice display-only. Exclude inputs, selectors, URLs,
  screenshots, credentials and page text from prompts. Count dispatched calls
  even if their replies are unusable. Mock providers in tests.
- Use temporary data for experiments. Running against `data/` can start real
  scheduled work. Keep databases, reports, browser state and secrets out of Git.

## Checks

Run `python -B -m unittest -v` from the root. Add regression tests in
`test_daymill.py` for queue, HTTP and browser behavior or `test_diagnostics.py`
for advice, caching and token accounting. To include the browser fixtures after
installing Playwright and a supported browser, use PowerShell:

```powershell
$env:DAYMILL_BROWSER_TEST = "1"
.\.venv\Scripts\python.exe -B -m unittest -v
```

For a dashboard smoke test, use a fresh directory and an available port:

```powershell
python daymill.py --data "$env:TEMP/daymill-$([guid]::NewGuid())" --port 0 --open
```

Check the affected workflow with local fixtures and stop the test instance afterward.
Run `git diff --check` and report any checks skipped.
