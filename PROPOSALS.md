# Engineering proposals

Changes that go beyond a safe refactor, recorded during the December 2026 CI and
dependency audit. Each item states the problem, the evidence and a suggested direction;
none of them is implemented yet.

## 1. Roll back database transactions explicitly on error paths

**Problem.** Most `agenthub-db` functions open a transaction with `begin(pool)`, lock
rows with `FOR UPDATE` and return early with `Err(..)` without calling `rollback()`.
sqlx then only *queues* the rollback for the connection's next use, so the row lock
outlives the error. Callers that use `FOR UPDATE SKIP LOCKED` can observe the stale
lock and get `DbError::LeaseConflict` instead of the real outcome.

**Done in this branch.** The two lease acquisition paths that walk candidates
(`acquire_job_and_account_lease`, `acquire_account_lease`) now go through
`settle()` in `lib.rs`, which commits on `Ok` and awaits `rollback()` on `Err`.
`routing_scenarios::postgres::acquire_rejections_try_remaining_cli_before_paid_http`
failed in 2 of 25 runs before (spurious `PoolBusy`, or the paid HTTP route instead of
the ready CLI account) and passed 50 of 50 runs after.

**Direction.** Move the remaining ~34 `begin(pool)` call sites to the same pattern, one
module at a time, or wrap it as `in_tx(pool, async |tx| ..)` once async closures over a
borrowed transaction are convenient. The remaining sites do not feed a `SKIP LOCKED`
retry loop, so the effect there is lock hold time, not wrong answers.

## 2. Replace chrono

RUSTSEC-2026-0543 marks chrono as unmaintained and there is no patched release.
`deny.toml` ignores it with a pointer here. chrono also arrives through sqlx and
calamine, so the switch (to `jiff` or `time`) only pays off once those crates offer
it; until then keep the ignore and re-check on each sqlx upgrade.

## 3. Pin container images by digest

`deploy/Dockerfile` (`rust:1.99.1-bookworm`, `debian:bookworm-slim`),
`deploy/docling-ocr/Dockerfile` (`python:3.12-slim`), both Compose files
(`postgres:17`, `nginx:1.27-alpine`) and the CI service container use tags only.
Pinning `image:tag@sha256:...` makes builds reproducible and turns base image updates
into reviewed, manual commits, which matches the "no automated update bots" policy.

## 4. Share one image build across CI jobs

The `docker-smoke` job and the Compose drain test in `integration-tests` both build
`deploy/Dockerfile` from scratch (a release build of the whole workspace each time).
A buildx job that builds once with the GitHub Actions cache backend and hands the image
to both jobs (artifact or registry) would cut 10+ runner minutes per run.

## 5. Keep calamine's error detail for operators

`workbook_normalizer::excel_error` maps every calamine error to
"invalid Excel workbook data". That is right for API clients, but while upgrading to
calamine 0.40 the real causes ("Unrecognized sheet type", "Relationship not found")
were only visible after patching the code. Log the underlying error at `debug` level
with the job id before mapping it.

## 6. On-demand deep checks

The workspace parses untrusted ZIP, XLSX/XLS/XLSB, XML and PDF input. A
`workflow_dispatch`-only workflow could add:

- `cargo fuzz` targets for `verify_zip`, `normalize_xml` and the XLSX preflight;
- `cargo mutants` on `agenthub-db::lease` and `agenthub-core::eligibility`;
- repeated runs of the PostgreSQL suite to catch flaky tests such as the one in item 1.
