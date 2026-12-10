# TLC + Weather Pipeline: Plan

Ingest NYC TLC taxi trip records (monthly Parquet) and Open-Meteo historical weather (API), then model a citywide hourly "rides vs weather" mart.

Decisions below came out of a grilling session on 2026-12-07. Change them by editing this file in the same PR as the code change.

## Goal

Portfolio / learning project. How the pipeline is built is the point: idempotent loads, a file ledger, schema drift handling, data quality flags, observability, tests. Runs on a laptop at $0. The repo is public.

## Decisions

| # | Topic | Decision |
|---|---|---|
| 1 | Goal | Portfolio / learning |
| 2 | Run location | Local now, cloud later. Downloads write through `fsspec` (`file://` now, `s3://` later). Validate/load still read local paths (DuckDB, `pathlib`); going to S3 also needs DuckDB `httpfs` + credentials there |
| 3 | Stack | Python 3.12 + `uv` + DuckDB. Python owns ingestion, dbt-duckdb owns transforms |
| 4 | TLC feeds | Yellow + green. Feeds are config, so FHVHV later is a one-PR demo (plus a column mapping in `stg_trips_unioned`, see "Data quality") |
| 5 | History | 2019-01 onward via `pipeline backfill --from --to`. TLC lags ~2 months: a 403/404 inside the publish window means "not out yet", outside it a failure |
| 6 | Mart | Trip volume + economics (avg fare, tip %, duration, speed), citywide hourly + daily rollup. Zone lookup as a dbt seed (pickup borough dim), no zone-level weather claims. Tip % is card-only |
| 7 | Weather | Open-Meteo historical archive (ERA5), Central Park (40.78, -73.97), hourly `temperature_2m`, `precipitation`, `rain`, `snowfall`, `wind_speed_10m`, `weather_code`. Fetched per month in UTC (`timezone=GMT`); NYC local time + DST handled in dbt staging. Raw JSON saved before parsing. No ETag: a month is published once month end + 5 days (archive lag) has passed. A loaded month is not refetched, though recent archive data is preliminary (ERA5T) and Open-Meteo revises it slightly over the following months; a forced refetch is a later option. Validate checks variables, hour count, hourly sequence, units and timezone; nulls become a ledger note. API snaps to the ERA5 grid cell (≈40.81, -74.02), stored as `grid_latitude/longitude` |
| 8 | Ledger | DuckDB table, one row per (feed, month). See "Ledger" below |
| 9 | Orchestrator | `typer` CLI first. Dagster later as a thin wrapper over the same core functions |
| 10 | Storage layout | Medallion. See "Layout" below |
| 11 | Schema drift | Per-feed contract `contracts/<feed>.yaml`. See "Schema contracts" below |
| 12 | Bad rows | Flag, don't drop. Quarantine table later |
| 13 | Observability | `structlog` JSON lines + `ops.*` tables in DuckDB + `pipeline status` |
| 14 | Alerts | Exit codes + scheduled GitHub Action (latest month only). `notify()` seam for webhook / Dagster later |
| 15 | Testing | Unit + integration (real DuckDB, tiny fixtures, faked HTTP) + dbt tests. TDD |
| 16 | Build order | Thin vertical slices, one branch + PR each |
| 17 | Dashboard | Evidence.dev static site on GitHub Pages, built from mart aggregates only. See "Dashboard" below |

## Layout

```
data/                                   # gitignored
  raw/yellow/month=2024-01/yellow_2024-01.parquet
  raw/weather/month=2024-01/open_meteo.json
warehouse.duckdb                        # gitignored
  raw.*       loaded as-is + _source_file, _loaded_at, _run_id
  staging.*   dbt: renamed, typed, yellow+green conformed, DQ flags
  marts.*     dbt: rides_weather_hourly, rides_weather_daily, dq_summary, freshness (slice 5)
  ops.*       ledger, runs, stage_metrics, schema_migrations
logs/run_<id>.jsonl                     # gitignored
contracts/yellow.yaml, contracts/green.yaml
```

## Ledger

One row per source unit `(feed, month)`; weather is feed `weather`.

Columns: `feed`, `month`, `status`, `source_url`, `etag`, `run_id`, `sha256`, `row_count`, `error`, `note` (e.g. `schema_drift: <cols>`), `attempts`. Not stored: `updated_at` (`run_id` → `ops.runs.started_at` gives it), local path (derived by `raw_path`), `last_modified` (etag covers change detection), `content_length` (checked at download, see below).

Status flow: `pending → downloaded → validated → loaded`, any step `→ failed`. Allowed transitions live in one map and are unit tested.

Rerun rules:
- `loaded` and remote etag unchanged → skip.
- `loaded` and remote etag changed → redo.
- `failed` → retry.

Idempotency:
- Download to a temp path, then atomic rename. No partial files.
- Downloaded size must equal the HEAD `Content-Length`; a mismatch means the file changed upstream mid-run, so the month fails and retries next run. The check runs before the rename, so a previous good file is kept. Accepted risk: it compares decoded bytes with HEAD's on-the-wire size, so a gzip-encoded response would always mismatch; the TLC CDN serves parquet uncompressed even when asked for gzip.
- A crash after `downloaded` (before `loaded`) re-downloads on the next run: correct, just wasteful.
- Not published vs blocked: the TLC CDN answers 403 both for a month that is not out yet and when CloudFront blocks a client (seen after ~300 fast requests: every file 403 with a `text/html` CloudFront error page; a genuinely unpublished month answers 403 `application/xml`). So 403/404 means "not published" only while `today` < month start + 4 months (`tlc_source.PUBLISH_WINDOW_MONTHS`); for an older month it raises, the unit is reported as an error and the run exits 1. No ledger row is written then (the HEAD failed before register), so the next run simply retries.
- An HTML 403 (`text/html`) is a block even inside the window, so the scheduled latest-month run cannot mistake a block for "not out yet".
- HTTP goes through `polite.PoliteTransport`: at least 0.5 s between requests (`--request-interval`, >= 0), and 429 / 5xx / connection failures before the response headers arrive (connect error or timeout, read error, dropped connection) get up to 4 attempts in total (3 retries) with exponential backoff or the server's `Retry-After` (clamped to 0–60 s; junk, NaN or infinite falls back to backoff). Read timeouts are not retried: the client already waited its full 120 s. Each retry logs `http.retry` (url, attempt, reason, wait). 403/404 are not retried; the source decides what they mean. A drop mid-body (downloads stream after the transport returns) is not retried: the unit fails and the next run retries it via the ledger.
- Accepted risk: passing our own transport to httpx turns off its `HTTP(S)_PROXY` environment handling, so the pipeline connects directly. Fine on a laptop and GitHub-hosted runners; a proxied network needs the inner transport built with that proxy.
- Any network/IO error after the ledger row is registered marks it `failed` with the error and counts the attempt, never leaves it silently `pending`.
- Weather load re-runs `check_weather` before inserting (the file may have changed since validate), so other errors there are bugs and crash.
- Load transactions roll back on any error, not only DuckDB ones, so one bad month never leaves the shared connection stuck in an open transaction.
- The ledger shows the latest attempt, not what is in raw: if v1 is loaded and the v2 download fails, the ledger says `failed` / etag v2 while raw still holds v1.
- Load = `DELETE WHERE month=?` + `INSERT` + ledger `loaded` in one transaction (one `raw.<feed>_trips` table per feed). Rerunning any month gives the same result; a failed insert leaves the previous load intact.

## Warehouse migrations

`db.connect(path)` opens `warehouse.duckdb` and applies pending steps from `db.MIGRATIONS` (append-only list; version N = item N). Each step runs in its own transaction with its row in `ops.schema_migrations`, so a failed step leaves the previous version. Never edit a released step; add a new one. Modules assume the schema exists and never create tables themselves.

## Schema contracts

`contracts/<feed>.yaml`: column → type, required/optional, known aliases (e.g. `Airport_fee` → `airport_fee`).

Types are families, not exact DuckDB types: `int`, `float`, `number` (int or float), `timestamp` (naive only: a tz-aware column would be cast using the session TimeZone and load machine-dependent values, so it fails validation), `string`. TLC drifts physical types across years (e.g. `passenger_count` DOUBLE vs BIGINT). Names match case-insensitively, then aliases. Schema is read from the parquet footer with `hive_partitioning = false` (else the `month=` folder shows up as a column).

- Known drift (alias, castable type): normalize + cast, load.
- Unknown new column: load it into raw's `_extra` JSON column, log a `schema_drift` warning, note it in the ledger. Promote it to a real column via contract + migration.
- Raw column types: `int` → BIGINT, `float`/`number` → DOUBLE, `timestamp` → TIMESTAMP, `string` → VARCHAR. Absent optional columns load as NULL.
- Required column missing or uncastable: file → `failed` with reason. Other months continue.
- Footer survey (2026-12-09, all published months from 2019-01): yellow 2019-01..2026-10 (94 months, ~346M trips) all pass the contract; green passes 2019-01..2023-08 (later months not reached: the CDN blocked the survey). Drift seen: int ↔ double flips each year (type families cover them), all-null `airport_fee` / `ehail_fee`, new `cbd_congestion_fee` in yellow and green (2025-01+, Manhattan congestion pricing: promoted to a real column in both, migrations 6 + 7; migration 8 moves the fee out of `_extra` for months loaded before, since the ledger never reloads them) and yellow `request_source` (2026-06+, left in `_extra`). Green 2023-09+ was not surveyed in full (the CDN blocked the survey); green 2025-06 checked by hand passes.
- A column with no values at all has DuckDB type `"NULL"` (green `ehail_fee` 2020–2022). Accepted for optional columns (loads NULL), an error for required ones.

## Transforms (dbt)

`transform/` is a dbt-duckdb project; `TLC_WAREHOUSE` points it at the warehouse file. Anonymous usage stats are off (tests and CI run offline).

- `staging.stg_trips`: every TLC feed in the dbt var `tlc_feeds` unioned on the shared canonical columns (ephemeral `stg_trips_unioned`), plus `feed`, `duration_min`, `is_card`, one boolean per DQ rule, `is_valid` (counts as a ride) and `is_fare_valid` (its fare can be averaged) (see "Data quality"). Flags, never drops.
- `staging.stg_weather_hourly`: UTC → NYC local hour (TLC timestamps are naive local). DST fall-back merges two UTC hours into one local hour (avg levels, sum amounts, worst `weather_code`, `utc_hours = 2`); spring-forward's missing hour has no row. Source test: `raw.weather_hourly.observed_at_utc` unique, else a duplicate would be double-counted here.
- `marts.rides_weather_hourly`: citywide valid trips (`is_valid`, all feeds), one row per local hour (`avg_fare` and `tip_pct_card` over `is_fare_valid` trips only) with weather, only for months whose trips are loaded (any row counts, valid or not) (weather lands ~2 months before TLC; without the filter those hours read as 0 rides). Hours with no rides show `rides = 0`.
- Month edge: the last 5 local hours of a month (19:00–23:00 EST) come from the next month's UTC weather file, so a run for month M also fetches weather M+1 when published. dbt test `assert_trip_months_have_every_hour` fails the build if any local hour of a loaded trip month has no mart row (e.g. M+1 weather not out yet), so a short month never passes silently. Expected hours come from the UTC range, so DST months expect 743 / 720.

## CLI (`pipeline run`, `pipeline status`)

`cli.py` (typer) is a thin shell over `core.py` (plain functions: `run_month`, `transform` / `run_transform` (+ its metric row), `status`).

- `pipeline run --month M`: rejects anything but `YYYY-MM` as a usage error before touching the warehouse; ingest → validate → load each TLC feed M (`core.TLC_FEEDS`: yellow, green) and weather M **and M+1** (the last 5 local hours of M come from M+1's UTC file); then `dbt build` (`--skip-transform` to stop at raw). Each feed/month is an independent unit: network/IO/DB errors (`httpx.HTTPError`, `OSError`, `duckdb.Error`) are logged and reported for that unit and the others still run; anything else is a bug and crashes loudly. A crashing stage still writes an `error` row to `ops.stage_metrics`. One `ops.runs` row per invocation (`running` → `ok` / `failed` / `error`, git SHA, error summary). Any exception, including Ctrl-C during `dbt build`, marks the run `error` before it propagates.
- `pipeline backfill --from A --to B`: every month A..B through the same per-month steps as `run`, then **one** `dbt build` (its `transform` metric row has month `A..B`). One `ops.runs` row. Resumable: loaded months are skipped by the ledger (a HEAD each), weather M+1 of one month is the next month's M and loads once. Reversed or malformed range is a usage error (exit 2) before touching the warehouse.
- `pipeline status`: ledger per feed/month with raw row counts read from the raw tables (explicit feed → table map; a ledger feed with no raw table shows blank rows instead of crashing) (the truth; the ledger reflects the latest attempt), attempts, error/note, latest loaded month per feed, recent runs. Offline: it does not probe upstream, so "lag vs upstream" is left to the scheduled Action (slice 4).
- Paths default to the current directory (`data/`, `warehouse.duckdb`, `logs/`, `contracts/`, `transform/`), all overridable.

## Data quality

Rules are defined once in `transform/macros/dq_rules.sql` (name, SQL condition, `invalidates`); the table below is their documentation. `stg_trips` adds one boolean per rule plus `is_valid`; `dq_summary` counts each. A NULL in a rule's column counts as flagged, so flags are never NULL.

| Rule | Condition | Invalidates |
|---|---|---|
| `reversal` | negative fare with a twin (see below) | yes |
| `negative_fare` | `fare_amount < 0`, no twin | **no**, reported only |
| `zero_distance` | `trip_distance <= 0` | yes |
| `dropoff_before_pickup` | `dropoff_at < pickup_at` | yes |
| `outside_file_month` | pickup month ≠ file month | yes |
| `over_10h` | trip longer than 10 h | yes |
| `no_passengers` | `passenger_count` 0 or NULL | **no**, reported only |

Reversal pair: a fare, then the same trip (feed, month, vendor, pickup, dropoff, both zones) with the fare negated, e.g. a disputed (`payment_type` 4) or no-charge (3) trip refunded. The negative row is `reversal` (not a trip); its positive twin still counts as one ride but, refunded, is left out of fare stats (`is_fare_valid` false). Pairs are found once per build by a self-join into the table `staging.stg_reversals` (~1.2M keys over 2019–2026); `stg_trips` stays a view and left-joins it. Self-joining inside the view re-ran on every read (~6 per build) and took the full-history build from 16 s to 7 min; with the table, ~25 s for the pairs plus ~5 s per read. The union of feeds is the ephemeral model `stg_trips_unioned`, inlined into both.

`negative_fare` without a twin is reported only. Yellow Jan–Nov 2025 has ~85k–347k such rows a month, nearly all `payment_type` 0 (flex fare): real trips (real distance and duration) with a broken fare, gone from 2025-12 on (~30 a month). Invalidating them dropped up to 9% of yellow rides and failed the 10% gate on 2025-11 (11.4%). They count as rides; `is_fare_valid` (fare ≥ 0, not a twin, not NULL) keeps them out of `avg_fare` and `tip_pct_card`. A NULL fare is flagged `negative_fare` too (NULL counts as flagged): a ride with no fare stats (none in 2019–2026 data).

`no_passengers` is reported but does not invalidate: the count is driver-entered, often missing, and no mart uses it. Profiled on 2024-01 it alone is 5.8% of yellow and 6.9% of green, which would push green to 12.3% invalid and fail the 10% gate on real data. Without it: yellow 3.0%, green 5.6% (with the reversal rule).

Marts use `is_valid` rows only. `marts.dq_summary`: one row per (feed, month) with `rows`, `invalid_rows`, `invalid_pct` (0-1) and `<rule>_rows` per rule. dbt threshold tests on `invalid_pct` (generic `at_most` test): `invalid_pct_warn` > 2% warns, `invalid_pct_error` > 10% fails the build. Real 2024-01 data warns for both feeds. Warnings live in dbt's `run_results.json` only until slice 4 surfaces them (exit code 3, step summary).

`assert_trip_months_have_every_feed` warns when a loaded trip month lacks a feed (e.g. green failed): citywide totals would silently shrink. Warn, not error, because the failed load already exits 1.

Accepted risks:
- Reversal keys with a NULL (vendor, times, zones) never pair (`=` on NULL), so such a pair would count as 2 rides with the refunded fare in fare stats. None of the 2019–2026 negative fares has a NULL key.
- DST fall-back: TLC times are naive local, so a trip spanning the repeated 01:00 hour (e.g. 01:50 EDT → 01:10 EST) reads as `dropoff_before_pickup` and drops out of the mart. One hour a year, a handful of trips.
- `invalid_pct_error` checks every loaded month, so one month over 10% fails every later `dbt build` (and run) until it is fixed: correct the rule, or delete the month from raw + ledger. Full backfill 2019-01..2026-10: before the reversal fix yellow 2025 reached 11.4% (the flex-fare negative fares above); after it green is 2.3–7.4%, yellow 1.1–4.8%, so every month passes and most warn (>2%).

Adding a TLC feed: `contracts/<feed>.yaml`, a `raw.<feed>_trips` migration, `core.TLC_FEEDS`, and the dbt var `tlc_feeds` (a test fails if the two lists differ). `stg_trips_unioned` selects the shared yellow/green columns (`vendor_id`, `passenger_count`, `fare_amount`, `tip_amount`, `total_amount`, `payment_type`, …) from every feed, so a feed without them (FHVHV: `base_passenger_fare`, no `payment_type`) also needs a per-feed column mapping there.

## Observability

- Logs: `structlog` to stderr (readable) + `logs/run_<id>.jsonl` (JSON). Every line has `run_id`, `level`, `timestamp`; `stage.done` lines also carry `feed`, `month`, `stage`, `duration_ms` and row/byte counts.
- `ops.runs`: run_id, command, status, git SHA, error, started_at, finished_at. A run stays `running` only if the process was killed, or another process holds the warehouse lock when it ends (logged as `run.not_finished`; the original exception still propagates).
- `configure_logging(run_id, log_dir)` sends every structlog event (with `run_id`, `level`, UTC `timestamp`) to `logs/run_<id>.jsonl` and readable to stderr.
- Every `ops.stage_metrics` row is also logged as a `stage.done` structlog event (level `error` if failed). Written in one call, so they cannot drift apart.
- `ops.stage_metrics`: run_id, feed, month, stage, rows_in, rows_out, size_bytes, duration_ms, status, recorded_at. One row per step call, including skips (ingest statuses: `unpublished`, `skipped`, `downloaded`, `failed`). `dbt build` writes one `transform` row (feed `dbt`, status `ok` / `failed` / `error`) after dbt releases the warehouse. Best effort: if the warehouse is locked it logs `transform.metric_not_written` and dbt's result stands.
- Freshness: `pipeline status` shows the latest loaded month per feed (a query, not a stored view). Slice 5 adds `marts.freshness`, a redacted view of the same for the public dashboard. Comparing against latest available upstream needs network, so it lives in the slice 4 scheduled Action.
- `pipeline status`: ledger summary, recent runs, failures, lag.

## Alerts

Exit codes: `0` ok, `1` failures, `2` usage error (click/typer convention, e.g. bad `--month`). `3` = warnings only, behind a flag, added in slice 4 with the scheduled Action.

Scheduled GitHub Action runs the latest month only (small); full backfill stays local. Warnings go to `$GITHUB_STEP_SUMMARY`. A failed workflow emails the owner.

`notify(event)` is the single seam. It only logs by default. A webhook or Dagster sensor plugs in later without touching callers.

## Testing

- Unit (`pytest`): ledger transitions, contract parsing, alias/cast rules, month discovery, exit-code logic. No network.
- Integration: real DuckDB in `tmp_path` via the `fsspec` seam. Tiny Parquet fixtures (~20 rows) per drift case and per bad-row rule. HTTP faked (`respx`). Run-twice tests prove idempotency.
- dbt: schema tests + unit tests for flag logic, on fixtures.
- PR CI (`.github/workflows/ci.yml`, on PRs and pushes to `main`): `uv sync --locked`, `ruff check`, `ruff format --check`, `mypy`, `pytest`. `tests/test_dbt.py` runs `dbt build` in-process on a tiny fixture warehouse, so CI covers dbt models + tests without a separate step. No network, under 2 minutes. From slice 5 a second job builds the dashboard (`npm ci`, fixture warehouse, `npm run build:strict`); no network for data.
- Live smoke: the scheduled latest-month Action.

## Slices

| Slice | Branch | Scope |
|---|---|---|
| 1 | `slice-1-yellow-e2e` | Yellow 2024-01 + weather 2024-01: download → ledger → contract → raw load → staging → hourly mart → `pipeline status`. PR CI (pulled forward from slice 4 so every later PR is checked) |
| 2 | `slice-2-green-dq` | Green, union + conform, DQ flags, `dq_summary` |
| 3 | `slice-3-backfill` | Full 2019+ backfill, drift cases, failure / retry / etag-redo paths |
| 4 | `slice-4-polish` | Daily rollup, zone seed, scheduled Action, README with charts. Pin GitHub Actions to commit SHAs + Dependabot for action updates (before the workflow gains schedules or secrets) |
| 5 | `slice-5-dashboard` | Evidence.dev site on GitHub Pages over the marts. See "Dashboard" |
| Later | | Dagster wrapper, quarantine table, webhook notify, FHVHV feed, forecast-accuracy scoring |

## Dashboard

Slice 5, after the backfill and daily rollup exist. Evidence.dev: pages are markdown + SQL, built into a static site, $0 on GitHub Pages.

- Project in `dashboard/`. Its DuckDB source reads **`marts.*` only**: `rides_weather_hourly`, `rides_weather_daily`, `dq_summary`, `freshness`. Raw, staging and `ops.*` stay private; the public site shows aggregates, never row-level trips. Evidence writes every source query result into the static build as downloadable parquet, so anything a source selects is public.
- `marts.freshness` (dbt view over `ops.ledger` + `ops.runs`): latest loaded month per feed, last run status and finish time. Exposes no `error`, note, path, command or git SHA: error text can hold local paths and usernames.
- Pages: overview (rides and weather over time), weather effects (rides / fare / tip % / speed vs temperature, rain, snow; rain vs dry same-hour comparison), data quality (`dq_summary` per feed per month), freshness. Every page shows "data as of <build time>", since a static build is frozen until the next deploy.
- Toolchain: Node is new to the repo. Pin Node and Evidence versions, commit `package-lock.json`, `npm ci` only. Gitignore `dashboard/node_modules/`, `dashboard/.evidence/`, `dashboard/build/` (the build holds extracted data).
- GitHub Pages serves the site under `/<repo>/`: set Evidence `deployment.basePath`, else assets 404 and the page renders blank. The deploy workflow needs `pages: write` + `id-token: write` on that job only, and SHA-pinned actions like the rest (slice 4).
- Tests: a fixture script writes the tiny test warehouse (same seed data as `tests/test_dbt.py`, after `dbt build`) to a known path; CI then runs `npm run build:strict` against it, so a broken query or renamed column fails the PR. No network for data (`npm ci` still fetches packages).
- Open question for the slice-start grilling: where the published build gets its data. CI only holds the latest month, not full history. Options:
  - (a) Build locally from the full warehouse and deploy the static output to Pages. Freshness is as of that build.
  - (b) Publish a small mart extract (parquet of aggregates, partitioned by month) as a release asset that the scheduled Action updates and builds from. Updates **replace** month partitions (delete M, write M), never append, so reruns are idempotent; when weather M+1 lands, M is recomputed too (its last 5 local hours come from M+1's file).
  - Leaning (a) first, (b) if the site should refresh on its own.

## Design patterns

Reviewed against the GoF catalog. Most variation here is small, so plain Python idioms win over class hierarchies.

- **Strategy (as a `Protocol`)**: `sources.Source` with `filename(month)`, `remote_meta(month)` (None = not published) and `fetch(month, dest, fs, expected_size)` (size checked before the rename). `TlcSource` and `OpenMeteoSource` differ in how they find and fetch a month; `ingest_month`, the ledger, `atomic_download` and `run_stage` metrics are shared. Validate/load differ per format (parquet contract vs JSON checks) and are separate functions, not a second strategy. Adding FHVHV is a new `TlcSource(feed=...)` + contract (paired in a `core.TlcFeed`, which rejects a mismatch), not a new class. DQ rules are a data list in a dbt macro, looped over by staging and `dq_summary`: table-driven, no pattern.
- **Facade, light**: `tlc_weather.core` is a few plain functions (`run_month`, `transform` / `run_transform`, `status`), no class. The CLI and later Dagster assets both call only these. Keep it thin so it doesn't become a god object.
- **Not State**: the ledger has 5 statuses and simple transitions. An allowed-transitions dict plus one `advance()` function is clearer than a class per state.
- **Not Chain of Responsibility**: contract checks are plain functions (`check_schema`, `check_weather`) that collect every error into a list, so one failure report shows all problems.
- **Not Observer (yet)**: `notify()` is one function. It becomes a list of sinks only when a second sink (webhook) actually arrives.
- **Adapter already exists**: `fsspec` is the storage adapter. No wrapper class of our own.
- **Decorator**: `PoliteTransport` wraps httpx's transport with the same interface and adds spacing + retries, so `TlcSource` / `OpenMeteoSource` stay unaware of throttling.
