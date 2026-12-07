# data-pipeline

NYC TLC trips + Open-Meteo weather → DuckDB → dbt → citywide hourly rides vs weather mart.

Read `docs/plan.md` first. It holds every design decision; change it in the same PR as the code.

## Rules

- **Public repo.** Never commit secrets, `.env`, downloaded data, `*.duckdb`, or employer/client details.
- **Idempotent.** Every step must be safe to rerun after a partial failure. Ledger drives what runs.
- **Observable.** New steps log structured events and write to `ops.stage_metrics`.
- **TDD.** Write the failing test first. No network in tests.
- **Slices.** One branch + PR per slice (see `docs/plan.md`). Never push to `main` directly.
- Ask before every commit and push.
- Agent guidance docs go in `docs/`.
