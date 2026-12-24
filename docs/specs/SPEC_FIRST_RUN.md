# SPEC — First-run path on synthetic orders

**Author:** Product · **Date:** 2026-12-23 · **Status:** contract for the walk. This pull request does not implement a new onboarding flow.
**Tracking:** [cloud#772](https://github.com/datanika-io/datanika-cloud/issues/772)
**Verified against:** core `origin/dev` `a3326e932b9dc7eff83269617565de7b142112d7`. The clean-host image walk is Blocked by: [core#1785](https://github.com/datanika-io/datanika-core/issues/1785). This session did not start Docker, did not deploy a sandbox, and did not time a run.

The no-signup sandbox architecture, isolation risks, resource limits, and cost live on the private issue. They are not in this public spec.

---

## 1. What this walk proves

A stranger can open the project, install it, load a synthetic orders file into DuckDB, run an in-product dbt model, and see the expected rows and paid-sales total. A second run of the same load leaves those totals unchanged.

A green run row is not the proof. The proof is the destination preview and the model result.

Clone-and-build stays a supported install path. A later image path waits for an anonymously pullable Core package.

The hosted CSV → DuckDB template still requires a Datanika account. This walk is the self-host path. It is not a no-signup demo.

## 2. Fixture contract

Files, in this repository:

| File | Role |
|---|---|
| [`docs/fixtures/first-run/orders.csv`](../fixtures/first-run/orders.csv) | The synthetic source. Eight data rows, header included as row 0. |
| [`docs/fixtures/first-run/paid_sales.sql`](../fixtures/first-run/paid_sales.sql) | The in-product dbt model. |
| [`docs/fixtures/first-run/orders_schema_change.csv`](../fixtures/first-run/orders_schema_change.csv) | Same rows, column `amount` renamed to `order_amount`. Used by the MCP walk on cloud#773, not by the happy-path first run. |

`orders.csv` columns: `order_id`, `customer_id`, `status`, `amount`, `ordered_at`.

Statuses in the file: `paid`, `refunded`, `cancelled`. No customer names, emails, or addresses.

### Expected totals

These figures are computed from the fixture rows, not from a product run.

| Measure | Value | How it is derived |
|---|---|---|
| Loaded rows | 8 | Count of data rows in `orders.csv` |
| Paid rows | 6 | `status = 'paid'` |
| Paid sales total | 90.00 | Sum of `amount` where `status = 'paid'`: 19.99 + 5.50 + 42.00 + 8.25 + 11.10 + 3.16 |
| All-status amount sum | 124.99 | Paid 90.00 + refunded 19.99 + cancelled 15.00 |

The visible result is **6** and **90.00** from the dbt model, and **8** rows in the loaded `orders` table.

A control that can fail: if the second load used `append`, the loaded table would hold 16 rows and paid sales would read 180.00. Seeing 8 and 90.00 after the repeat is the check. Seeing 16 or 180.00 is a failed check, not a rounding difference.

### Predicted landing names

On this revision a CSV upload hides the Write Disposition control. The loader uses `replace` for that full-fetch source (`FULL_FETCH_WRITE_DISPOSITION` in `datanika/services/write_disposition.py`). The CSV → DuckDB template also stores `"write_disposition": "replace"`.

DuckDB is not in `_DESTINATION_DATASET_KEYS`, so the destination schema is `to_dataset_name(upload.name)`: spaces become underscores, the string is lower-cased. An upload named `First Run Orders` lands in schema `first_run_orders`. An uploaded file named `orders.csv` lands in table `orders`.

The walker reads the names from Models after the first successful load. If the names differ, the walker uses the names on screen and keeps the totals above. The totals are the contract. The predicted names are the expected landing, not a second success criterion.

The dbt source name written after a successful upload is that dataset name. The model SQL uses `{{ source('first_run_orders', 'orders') }}` until Models shows otherwise.

Replacing the uploaded CSV keeps that same destination table, even when the new file has a different name. Columns the new file no longer has are dropped from the table, so a model that still reads the old column fails instead of returning a null total. A green upload row is not that check.

## 3. The walk

Record, for the later clean-host check: required steps, elapsed time, first error, visible result. One timed run is a record, not a speed claim.

This session did not execute the walk. Local Docker stayed off. The image path is blocked.

### 3.1 Open the project

1. Start from a fresh machine, or from a checkout that is not a development worktree.
2. Open [datanika-core](https://github.com/datanika-io/datanika-core). Read the README install section that matches the path under test.
3. Clone-and-build: pin a release tag, or use the commit the later check names. Do not treat `master` as a pin.

### 3.2 Install

**Clone-and-build (supported now):**

```bash
git clone https://github.com/datanika-io/datanika-core.git datanika
cd datanika
git checkout <pinned-tag-or-sha>
cp .env.example .env
docker compose up -d --build
```

The app is at `http://localhost:3000`. The API is at port `8000`.

**Pinned Core image (Blocked by: core#1785):** after that package is anonymously pullable, Infra supplies the one-command Compose start. This spec does not invent that command, and the README must not tell a reader to `docker pull` until the package is public.

Prerequisites the later check records: Docker Engine and Compose. No private registry login on the image path. No external warehouse account. DuckDB is the destination.

Sign up on the local instance. Create the organisation if asked. This is a local account, not `app.datanika.io`.

### 3.3 Load synthetic data

1. Open Connections. Create a DuckDB destination. Point it at a file path the worker can write, under the DuckDB volume the compose file mounts. Do not reuse a production DuckDB file.
2. Create a CSV source. Use **Upload File** and attach `orders.csv`. Do not type a file path into the directory field.
3. Open Uploads. Create an upload named `First Run Orders`. Source: the CSV connection. Destination: the DuckDB connection.
4. Leave write disposition alone. The CSV form does not show that control. The loader replaces.

### 3.4 First load into DuckDB

1. Run the upload.
2. Open Runs. Wait until the run is terminal.
3. Open Models. Open the landed table. Load the first 100 rows.
4. Assert 8 rows. Assert the six paid amounts are present. A `success` status with a table of file names is a failed walk.

### 3.5 dbt transformation

1. Open Transformations. Create a model named `paid_sales`.
2. Paste `paid_sales.sql`. If Models showed a different schema or table, edit the `source()` arguments to those names.
3. Compile. Compile resolves Jinja. It does not execute the query.
4. Preview. Preview executes. It is not compile.
5. Run the transformation.

### 3.6 Visible result

The model result shows `paid_order_rows = 6` and `paid_sales_total = 90.00`.

Optional schedule, for the positioning path on landing#836: schedule the upload, then the transformation, and confirm a later run still shows 8 / 6 / 90.00. A schedule is not required to pass the first-run totals.

## 4. Repeat-run check

1. Run the same upload again. Do not change the file.
2. Read the destination table again. Rows stay 8. They do not become 16.
3. Run `paid_sales` again. Paid rows stay 6. Paid sales stay 90.00. They do not become 180.00.

If the second load doubles either figure, the walk fails, even if both runs are green.

## 5. What the later clean-host check records

Owned with Infra and QA, after core#1785 for the image path:

| Field | What to write |
|---|---|
| Path | clone-and-build, or pinned image |
| Commit or image digest | the pin |
| Required steps | the numbered steps actually needed |
| Elapsed time | wall clock from install start to visible 6 / 90.00. One run. No speed claim. |
| First error | the first failure text, or `none` |
| Visible result | the preview rows and the model totals |
| Repeat-run | 8 / 6 / 90.00 after the second load and model run |

QA reproduces the walk outside the development checkout. Product does not treat this spec as that reproduction.

## 6. Out of scope

- Deploying a sandbox.
- Editing `/privacy`, `/trust`, `/dpa`, or `/pricing`.
- Marketing S3.
- Claiming a client can import a dbt project.
- A public homepage headline.
