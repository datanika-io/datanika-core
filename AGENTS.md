# AGENTS.md

Instructions for coding agents and other automated helpers using this repository.

Human install notes stay in [README.md](README.md). This file is the followable setup: Compose self-host, first pipeline, first dbt model, schedule, then how to contribute.

## Self-host with Docker Compose

You need Docker Engine 24+ with Compose v2.

The clone directory must be named `datanika`. Compose builds from the parent directory and the Dockerfile copies from that name.

```bash
git clone https://github.com/datanika-io/datanika-core.git datanika
cd datanika
cp .env.example .env
```

Edit `.env`. At minimum set `POSTGRES_PASSWORD`, `REDIS_PASSWORD` and `SECRET_KEY`, and keep the matching values inside `DATABASE_URL` and `REDIS_URL`.

```bash
docker compose up -d --build
```

The app is at http://localhost:3000. Create a local account there. This is not `app.datanika.io`.

A pinned image pull, when you use one, is documented in the README Releases section. Do not invent a different Compose file or image tag.

## First dlt pipeline

Use the synthetic fixture in this repository. No warehouse credentials are required.

1. Sign up at http://localhost:3000.
2. Open Connections. Create a DuckDB destination. Point it at a file path the worker can write, under the DuckDB volume Compose mounts.
3. Create a CSV source. Use **Upload File** and attach [`docs/fixtures/first-run/orders.csv`](docs/fixtures/first-run/orders.csv).
4. Open Uploads. Create an upload named `First Run Orders`. Source: the CSV connection. Destination: the DuckDB connection.
5. Leave write disposition alone. The CSV form hides that control. The loader replaces.
6. Run the upload. Open Runs and wait until the run is terminal.
7. Open Models. Open the landed table and load the first 100 rows.

Expect 8 rows. Predicted landing names: schema `first_run_orders`, table `orders`. If Models shows different names, keep those names for the dbt model.

A green run row is not the proof. The destination preview is.

## First dbt model

1. Open Transformations. Create a model named `paid_sales`.
2. Paste [`docs/fixtures/first-run/paid_sales.sql`](docs/fixtures/first-run/paid_sales.sql). If Models showed a different schema or table, edit the `source()` arguments to those names.
3. Compile. Compile resolves Jinja. It does not execute the query.
4. Preview. Preview executes.
5. Run the transformation.

The model result shows `paid_order_rows = 6` and `paid_sales_total = 90.00`.

Run the same upload again without changing the file. Rows stay 8. Paid rows stay 6. Paid sales stay 90.00.

## Schedule

Open Schedules. Schedule the upload, then the transformation. Confirm a later run still shows 8 rows, 6 paid rows, and 90.00.

## Contribute

1. Open an issue, or comment on an existing one, before a large change.
2. Branch from the default branch.
3. Install with `uv venv && uv pip install -e ".[dev]"`.
4. Run `uv run ruff check datanika tests` and `uv run pytest` for the area you touched.
5. Open a pull request. Keep public text neutral.

Security reports go through [SECURITY.md](SECURITY.md), not a public issue.

The first-run walk is specified in [`docs/specs/SPEC_FIRST_RUN.md`](docs/specs/SPEC_FIRST_RUN.md).
