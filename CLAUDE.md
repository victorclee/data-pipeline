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

## Agent skills

### Issue tracker

GitHub Issues in victorclee/data-pipeline via `gh`. See `docs/agents/issue-tracker.md`.

### Triage labels

Default five: needs-triage, needs-info, ready-for-agent, ready-for-human, wontfix. See `docs/agents/triage-labels.md`.

### Domain docs

Single-context: root `GLOSSARY.md` + `docs/adr/` (created lazily). Decisions still go in `docs/plan.md`; an ADR only adds rationale and links back. See `docs/agents/domain.md`.
