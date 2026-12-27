# docs/reference — retired simulation modules

Moved here 2026-12-27 from `src/gori_fixed/` after verifying **zero
imports** in `src/`, `tests/` and `.github/workflows/`:

- `panel.py` — panel/cron control-plane validation simulation.
- `site.py` — site read-path dedupe/cache discipline simulation.
- `repair.py` — tail/middle repair planning simulation.

These are design references (the real enforcement lives in
`cloudflare/panel.js` + `cron.js`, the ssccourses site/box, and the
engine/ledger). They are **not** imported, not on `PYTHONPATH`, and
must not be wired into a production path without fresh tests. If a
future change needs one, move it back deliberately and add tests in
the same change.
