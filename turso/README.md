# turso/ — applied migrations (kept in place, do not re-run)

These SQL files are **already applied** to the production Turso
database (epoch `gori-2026-12-23-1`). They stay at these exact paths
— not archived away — because tests reference them
(`tests/test_workflow_and_workers.py` reads `turso/migration.sql` for
the `dispatch_lock` schema) and rollback must stay one step away.

| File | What it was | Rollback |
|---|---|---|
| `prechecks.sql` | SELECT-only pre-migration checks | — (read-only) |
| `migration.sql` | dispatch_lock, meta/epoch, indexes, sibling-collapse prep | `rollback.sql` |
| `rollback.sql` | undo migration.sql structure (sibling-collapse reversal needs the approved pre-migration export) | — |
| `lane_c_migration.sql` | topic_stats / FTS5 / triggers / indexes | `lane_c_rollback.sql` |
| `lane_c_rollback.sql` | drops triggers/FTS/stats/index only | — |

Rules:

- **Never re-run** a migration against production to "make sure".
  Verify with SELECTs (`prechecks.sql` style) instead.
- Rollback order: freeze automation first (disable `discovery.yml`,
  cron schedules `[]`, disable `migrate.yml` — see
  `../README-DEPLOY.md`), snapshot/export, then rollback SQL.
  Delete no data until a ledger join identifies the keep-copy
  (site-linked wins).
- New schema changes get a new dated SQL file here plus its rollback,
  applied only in an approved window, with the epoch decision made
  explicitly (new generation stamp vs same epoch).
- Future appends/discovery must repeat the box catalog supplement
  (topic_stats/FTS/signed-URL topic binding) or new files stream-404.
