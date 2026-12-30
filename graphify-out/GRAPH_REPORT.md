# Graph Report - daymill-runner  (2026-12-30)

## Corpus Check
- Corpus is ~9,625 words - fits in a single context window. You may not need a graph.

## Summary
- 200 nodes · 596 edges · 13 communities (9 shown, 4 thin omitted)
- Extraction: 79% EXTRACTED · 21% INFERRED · 0% AMBIGUOUS · INFERRED: 128 edges (avg confidence: 0.86)
- Token cost: 10,750 input · 1,800 output

## Community Hubs (Navigation)
- Batch processing and tests
- HTTP and browser execution
- SQLite state and recovery
- Dashboard API routes
- Diagnostic queue tests
- Startup and report delivery
- Failure advice and budgeting
- Recipe validation and rendering
- Setup and project guidance
- Scheduler and workers
- Test infrastructure
- HTTP test server
- Provider response errors

## God Nodes (most connected - your core abstractions)
1. `Store` - 36 edges
2. `Problem` - 22 edges
3. `DiagnosticTests` - 20 edges
4. `Handler` - 20 edges
5. `Service` - 20 edges
6. `flow()` - 20 edges
7. `IntegrationTests` - 14 edges
8. `QueueTests` - 14 edges
9. `brief_json()` - 14 edges
10. `require()` - 13 edges

## Surprising Connections (you probably didn't know these)
- `Where to work` --references--> `Store`  [INFERRED]
  AGENTS.md → daymill.py
- `Where to work` --references--> `Service`  [INFERRED]
  AGENTS.md → daymill.py
- `Where to work` --references--> `Handler`  [INFERRED]
  AGENTS.md → daymill.py
- `Service` --uses--> `Engines`  [INFERRED]
  daymill.py → workflows.py
- `Handler` --uses--> `Problem`  [INFERRED]
  daymill.py → workflows.py

## Import Cycles
- None detected.

## Hyperedges (group relationships)
- **Daymill Core Logic** — daymill, workflows, diagnostics [EXTRACTED 1.00]

## Communities (13 total, 4 thin omitted)

### Community 0 - "Batch processing and tests"
Cohesion: 0.23
Nodes (3): flow(), IntegrationTests, QueueTests

### Community 1 - "HTTP and browser execution"
Cohesion: 0.14
Nodes (8): check_targets(), Engines, http_job(), NoRedirect, Problem, require(), retry_delay(), web_url()

### Community 2 - "SQLite state and recovery"
Cohesion: 0.14
Nodes (3): Store, today(), DiagnosticFormatTests

### Community 3 - "Dashboard API routes"
Cohesion: 0.17
Nodes (13): Where to work, GET /api/export, POST /api/finish, GET /api/flow, GET /api/jobs, POST /api/record, POST /api/repair, POST /api/resolve (+5 more)

### Community 4 - "Diagnostic queue tests"
Cohesion: 0.29
Nodes (3): DiagnosticTests, finish(), reply()

### Community 5 - "Startup and report delivery"
Cohesion: 0.17
Nodes (3): deliver(), main(), single_process()

### Community 6 - "Failure advice and budgeting"
Cohesion: 0.29
Nodes (7): brief_json(), builtin_advice(), diagnostic_context(), diagnostic_key(), model_advice(), reported_usage(), token_allowance()

### Community 7 - "Recipe validation and rendering"
Cohesion: 0.20
Nodes (5): checked_json(), is_read(), render(), rows(), validate()

### Community 8 - "Setup and project guidance"
Cohesion: 0.17
Nodes (11): Behavior to preserve, Daymill Runner, graphify, Playwright, Checks, Daily operation, Daymill, Failure diagnostics (+3 more)

## Knowledge Gaps
- **4 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `Store` connect `SQLite state and recovery` to `Batch processing and tests`, `HTTP and browser execution`, `Dashboard API routes`, `Diagnostic queue tests`, `Startup and report delivery`, `Scheduler and workers`, `Test infrastructure`?**
  _High betweenness centrality (0.196) - this node is a cross-community bridge._
- **Are the 6 inferred relationships involving `Store` (e.g. with `Where to work` and `Problem`) actually correct?**
  _`Store` has 6 INFERRED edges - model-reasoned connections that need verification._
- **Should `HTTP and browser execution` be split into smaller, more focused modules?**
  _Cohesion score 0.13768115942028986 - nodes in this community are weakly interconnected._
- **Why does `Problem` connect `HTTP and browser execution` to `Batch processing and tests`, `SQLite state and recovery`, `Dashboard API routes`, `Diagnostic queue tests`, `Startup and report delivery`, `Recipe validation and rendering`, `Scheduler and workers`, `Test infrastructure`?**
  _High betweenness centrality (0.113) - this node is a cross-community bridge._
- **Are the 6 inferred relationships involving `Problem` (e.g. with `Handler` and `Service`) actually correct?**
  _`Problem` has 6 INFERRED edges - model-reasoned connections that need verification._
- **Should `SQLite state and recovery` be split into smaller, more focused modules?**
  _Cohesion score 0.14285714285714285 - nodes in this community are weakly interconnected._
- **Why does `Handler` connect `Dashboard API routes` to `HTTP and browser execution`, `Startup and report delivery`?**
  _High betweenness centrality (0.106) - this node is a cross-community bridge._