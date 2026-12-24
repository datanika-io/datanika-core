import fs from "node:fs";
import path from "node:path";
import { execFileSync } from "node:child_process";
import { chromium } from "playwright";

const BASE = process.env.DATANIKA_WALK_BASE || "http://127.0.0.1:3000";
const API = process.env.DATANIKA_WALK_API || "http://127.0.0.1:8000";
const OUT = process.env.DATANIKA_WALK_OUT || "walk-artifacts";
const FIXTURE = path.resolve("docs/fixtures/first-run/orders.csv");
const SQL = fs.readFileSync("docs/fixtures/first-run/paid_sales.sql", "utf8");
fs.mkdirSync(OUT, { recursive: true });

const notes = {
  started: new Date().toISOString(),
  base: BASE,
  api: API,
  first_error: "none",
};

function save() {
  fs.writeFileSync(path.join(OUT, "walk-notes.json"), JSON.stringify(notes, null, 2));
}

function queryDuck(label) {
  const code = [
    "import json, duckdb",
    "con = duckdb.connect('/var/datanika/duckdb/first_run.duckdb', read_only=True)",
    "count = con.execute('select count(*) from first_run_orders.orders').fetchone()[0]",
    "typeof_amount = con.execute('select typeof(amount) from first_run_orders.orders limit 1').fetchone()[0]",
    "paid = con.execute(\"select count(*), sum(amount) from first_run_orders.orders where status = 'paid'\").fetchone()",
    "rows = con.execute('select order_id, status, amount from first_run_orders.orders order by order_id').fetchall()",
    "print(json.dumps({'count': int(count), 'typeof_amount': str(typeof_amount), 'paid_rows': int(paid[0]), 'paid_sum': str(paid[1]), 'order_ids': [int(r[0]) for r in rows], 'amounts': [str(r[2]) for r in rows]}))",
  ].join("\n");
  const out = execFileSync(
    "docker",
    ["exec", "datanika-app", "/app/.venv/bin/python", "-c", code],
    { encoding: "utf8" },
  );
  const parsed = JSON.parse(out.trim().split("\n").pop());
  notes[label] = parsed;
  fs.writeFileSync(path.join(OUT, label + ".json"), JSON.stringify(parsed, null, 2));
  return parsed;
}

async function shot(page, name) {
  await page.screenshot({ path: path.join(OUT, name), fullPage: true }).catch(() => {});
}

async function waitReady(page, selector, timeout = 30000) {
  await page.waitForSelector(selector, { timeout });
}

async function gotoApp(page, route) {
  await page.goto(BASE + route + "?cb=" + Date.now(), { waitUntil: "domcontentloaded" });
  await page.waitForTimeout(1500);
}

async function pickType(page, optionText) {
  const trigger = page.getByRole("button", {
    name: /^(Connection type|postgres|csv|duckdb|s3|json|parquet)$/i,
  });
  await trigger.first().click();
  const popover = page.locator("[data-radix-popper-content-wrapper]").last();
  await popover.waitFor({ timeout: 15000 });
  const search = popover.getByPlaceholder("Search...");
  if (await search.count()) await search.fill(optionText);
  const option = popover.getByText(optionText, { exact: true });
  await option.waitFor({ timeout: 15000 });
  await option.click();
}

async function pickNamed(page, placeholder, suffix) {
  const trigger = page.getByRole("button", { name: placeholder });
  await trigger.first().click();
  const popover = page.locator("[data-radix-popper-content-wrapper]").last();
  await popover.waitFor({ timeout: 15000 });
  const option = popover.getByText(new RegExp(suffix.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")));
  await option.first().waitFor({ timeout: 15000 });
  await option.first().click();
}

async function signup(page) {
  const stamp = Date.now();
  const email = `qa-firstrun-${stamp}@datanika.test`;
  const password = `QaFirstRun-${stamp}-x`;
  notes.email = email;
  for (let attempt = 1; attempt <= 3; attempt++) {
    await gotoApp(page, "/signup");
    await waitReady(page, "input");
    await page.getByLabel(/full name/i).fill("QA First Run");
    await page.getByLabel(/email/i).fill(email);
    await page.getByLabel(/password/i).fill(password);
    await page.getByRole("button", { name: /sign up|create account/i }).click();
    try {
      await page.getByRole("link", { name: "Connections" }).first().waitFor({ timeout: 15000 });
      notes.afterSignup = page.url();
      notes.password_len = password.length;
      fs.writeFileSync(path.join(OUT, "walk-user.json"), JSON.stringify({ email, password }, null, 2));
      return { email, password };
    } catch {
      notes["signup_attempt_" + attempt] = page.url();
    }
  }
  throw new Error("signup did not reach the app");
}

async function createDuck(page, name, dbPath) {
  await gotoApp(page, "/connections");
  await waitReady(page, "text=Connection");
  const nameField = page.getByPlaceholder("Connection name");
  if (await nameField.count()) await nameField.fill(name);
  else await page.getByLabel(/connection name/i).fill(name);
  await pickType(page, "duckdb");
  const pathField = page.getByPlaceholder("/data/warehouse.duckdb");
  if (await pathField.count()) await pathField.fill(dbPath);
  else await page.getByLabel(/database path|path/i).fill(dbPath);
  await page.getByRole("button", { name: "Create Connection" }).click();
  await page.getByRole("cell", { name, exact: true }).waitFor({ timeout: 20000 });
}

async function createCsv(page, name, csvPath) {
  await gotoApp(page, "/connections");
  await waitReady(page, "text=Connection");
  const nameField = page.getByPlaceholder("Connection name");
  if (await nameField.count()) await nameField.fill(name);
  else await page.getByLabel(/connection name/i).fill(name);
  await pickType(page, "csv");
  const fileInput = page.locator('input[type="file"]');
  await fileInput.first().setInputFiles(csvPath);
  await page.getByText("File uploaded").waitFor({ timeout: 30000 });
  await page.getByRole("button", { name: "Create Connection" }).click();
  await page.getByRole("cell", { name, exact: true }).waitFor({ timeout: 20000 });
}

async function createUpload(page, name, src, dest) {
  await gotoApp(page, "/uploads");
  await waitReady(page, "text=Upload");
  const nameField = page.getByPlaceholder("Upload name");
  if (await nameField.count()) await nameField.fill(name);
  else await page.getByLabel(/upload name/i).fill(name);
  await pickNamed(page, "Source connection", `${src} (csv)`);
  await pickNamed(page, "Destination connection", `${dest} (duckdb)`);
  await page.getByRole("button", { name: "Create Upload" }).click();
  await page.getByRole("cell", { name, exact: true }).waitFor({ timeout: 20000 });
}

async function runUpload(page, uploadName) {
  await gotoApp(page, "/uploads");
  const row = page.getByRole("row").filter({ hasText: uploadName });
  await row.getByRole("button", { name: "Run", exact: true }).click();
  await page.waitForTimeout(2000);
  const deadline = Date.now() + 180000;
  let last = null;
  while (Date.now() < deadline) {
    await gotoApp(page, "/runs");
    const runRow = page.getByRole("row").filter({ hasText: uploadName }).first();
    if (await runRow.isVisible().catch(() => false)) {
      const cells = runRow.getByRole("cell");
      const status = ((await cells.nth(2).textContent()) ?? "").trim();
      const rows = ((await cells.nth(5).textContent()) ?? "").trim();
      last = { status, rows, text: (await runRow.innerText()).replace(/\s+/g, " ") };
      if (status === "success" || status === "failed") return last;
    }
    await page.waitForTimeout(3000);
  }
  throw new Error("upload run did not finish: " + JSON.stringify(last));
}

async function previewOrders(page, label) {
  await gotoApp(page, "/models");
  await page.waitForTimeout(3000);
  notes[label + "_modelsText"] = (await page.locator("body").innerText()).slice(0, 4000);
  const ordersRow = page.getByRole("row").filter({ hasText: "orders" }).first();
  await ordersRow.waitFor({ timeout: 30000 });
  notes[label + "_ordersRow"] = (await ordersRow.innerText()).replace(/\s+/g, " ");
  const view = ordersRow.getByRole("link").first();
  await view.click();
  await page.waitForTimeout(2000);
  const loadBtn = page.getByRole("button", { name: /Load first 100 rows/i });
  await loadBtn.waitFor({ timeout: 20000 });
  await loadBtn.click();
  await page.getByText(/Rows:\s*\d+/).waitFor({ timeout: 30000 });
  const body = await page.locator("body").innerText();
  notes[label + "_modelDetailText"] = body.slice(0, 5000);
  const rowCountMatch = body.match(/Rows:\s*(\d+)/i);
  const table = page.getByRole("table").last();
  const dataRows = await table.locator("tbody tr").count();
  const amountCells = await table.locator("tbody tr td:nth-child(4)").allTextContents();
  notes[label] = {
    destinationPreviewRowCountUi: dataRows,
    destinationPreviewRowCountText: rowCountMatch ? rowCountMatch[0] : null,
    destinationPreviewRows: rowCountMatch ? Number(rowCountMatch[1]) : dataRows,
    printedAmounts: amountCells.map((c) => c.trim()),
  };
  await shot(page, label + ".png");
  return notes[label].destinationPreviewRows;
}

async function createPaidSales(page, destName) {
  await gotoApp(page, "/transformations");
  await waitReady(page, "text=Transformation");
  await page.getByPlaceholder("Model name (letters, digits, underscores, hyphens)").fill("paid_sales");
  await pickNamed(page, "Select connection...", `${destName} (duckdb)`);
  await page.locator("#sql-editor").fill(SQL);
  await page.getByRole("button", { name: "Create Transformation" }).click();
  await page.getByRole("row").filter({ hasText: "firstrunduck (duckdb)" }).filter({ hasText: "paid_sales" }).first().waitFor({ timeout: 20000 });
}

async function previewSql(page) {
  const row = page.getByRole("row").filter({ hasText: "firstrunduck (duckdb)" }).filter({ hasText: "paid_sales" }).first();
  await row.getByRole("button", { name: "Preview SQL" }).click();
  await page.waitForTimeout(8000);
  const body = await page.locator("body").innerText();
  notes.compileText = body.slice(0, 4000);
  notes.compileHasSelect = /select/i.test(body);
  await shot(page, "compile.png");
}

async function previewResult(page, label) {
  await gotoApp(page, "/transformations");
  const row = page.getByRole("row").filter({ hasText: "firstrunduck (duckdb)" }).filter({ hasText: "paid_sales" }).first();
  await row.waitFor({ timeout: 20000 });
  await row.getByRole("button", { name: "Preview Result" }).click();
  const table = page.getByRole("table").filter({
    has: page.getByRole("columnheader", { name: /paid_order_rows|paid_sales_total/i }),
  });
  const complaint = page.getByText(/Compile failed:|Cannot preview:/);
  const deadline = Date.now() + 180000;
  while (Date.now() < deadline) {
    if (await table.isVisible().catch(() => false)) break;
    if (await complaint.first().isVisible().catch(() => false)) {
      throw new Error("preview failed: " + ((await complaint.first().textContent()) ?? ""));
    }
    await page.waitForTimeout(1000);
  }
  await table.waitFor({ timeout: 5000 });
  await page.waitForTimeout(1500);
  const printed = (await table.innerText()).replace(/\s+/g, " ").trim();
  const cells = await table.locator("tbody tr").first().locator("td").allTextContents();
  notes[label] = {
    tableText: printed,
    cells: cells.map((c) => c.trim()),
    paid_order_rows: (cells[0] || "").trim(),
    paid_sales_total_printed: (cells[1] || "").trim(),
  };
  await shot(page, label + ".png");
  return notes[label];
}

async function checklist(page, label) {
  await gotoApp(page, "/");
  await page.getByText("Get started with Datanika").waitFor({ timeout: 30000 });
  const body = await page.locator("body").innerText();
  const badge = body.match(/(\d+)\s*\/\s*5/);
  const steps = [
    "Add your first connection",
    "Create an upload or a pipeline",
    "Complete a successful run",
    "Add a transformation",
    "Schedule a run",
  ];
  const state = {};
  for (const step of steps) {
    const loc = page.getByText(step, { exact: true }).first();
    const present = (await loc.count()) > 0;
    let decoration = null;
    if (present) {
      decoration = await loc.evaluate((el) => getComputedStyle(el).textDecorationLine);
    }
    state[step] = {
      present,
      done: decoration === "line-through",
      textDecorationLine: decoration,
    };
  }
  notes[label] = {
    badge: badge ? badge[0] : null,
    steps: state,
    excerpt: body.slice(0, 2500),
  };
  await shot(page, label + ".png");
}

async function mintKey(page) {
  await gotoApp(page, "/settings");
  await page.getByText("API Keys").first().waitFor({ timeout: 20000 });
  await page.getByRole("button", { name: /new api key/i }).click();
  await page.locator("#api-key-name").fill("qa-first-run");
  await page.getByRole("button", { name: /create key/i }).click();
  await page.locator("code").first().waitFor({ timeout: 15000 });
  const raw = (await page.locator("code").first().innerText()).trim();
  if (!raw.startsWith("etf_")) throw new Error("api key missing");
  notes.apiKeyLen = raw.length;
  return raw;
}

async function api(key, method, urlPath, body) {
  const res = await fetch(API + urlPath, {
    method,
    headers: {
      Authorization: "Bearer " + key,
      "Content-Type": "application/json",
    },
    body: body ? JSON.stringify(body) : undefined,
  });
  const text = await res.text();
  let json = null;
  try {
    json = JSON.parse(text);
  } catch {
    json = { raw: text };
  }
  return { status: res.status, json };
}

async function waitRun(key, runId) {
  const deadline = Date.now() + 180000;
  while (Date.now() < deadline) {
    const got = await api(key, "GET", "/api/v1/runs/" + runId);
    const status = got.json?.status || got.json?.data?.status;
    if (status === "success" || status === "failed") return got.json;
    await new Promise((r) => setTimeout(r, 3000));
  }
  throw new Error("api run " + runId + " did not finish");
}

const browser = await chromium.launch({ headless: true });
const context = await browser.newContext({ viewport: { width: 1400, height: 900 } });
const page = await context.newPage();
page.setDefaultTimeout(25000);

try {
  const t0 = Date.now();
  await signup(page);
  await checklist(page, "checklist_after_signup");

  const dest = "firstrunduck";
  const src = "firstruncsv";
  const upload = "First Run Orders";
  await createDuck(page, dest, "/var/datanika/duckdb/first_run.duckdb");
  await createCsv(page, src, FIXTURE);
  await createUpload(page, upload, src, dest);

  const firstLoad = await runUpload(page, upload);
  notes.firstLoad = firstLoad;
  if (firstLoad.status !== "success") throw new Error("first load status " + firstLoad.status);

  const destRows = await previewOrders(page, "destination_preview_first");
  notes.loaded_rows_ui = destRows;
  notes.duckdb_first = queryDuck("duckdb_first");

  await createPaidSales(page, dest);
  await previewSql(page);
  const firstPreview = await previewResult(page, "preview_first");
  notes.visible_total_printed = firstPreview.paid_sales_total_printed;
  notes.visible_paid_rows_printed = firstPreview.paid_order_rows;

  const key = await mintKey(page);
  const connections = await api(key, "GET", "/api/v1/connections");
  notes.apiConnections = connections;
  const list = connections.json?.items || connections.json?.data || connections.json || [];
  const duck = (Array.isArray(list) ? list : []).find((c) => c.connection_type === "duckdb" || c.type === "duckdb");
  const csv = (Array.isArray(list) ? list : []).find((c) => c.connection_type === "csv" || c.type === "csv");
  notes.duckId = duck?.id ?? null;
  notes.csvId = csv?.id ?? null;

  if (duck?.id) {
    notes.apiPreviewOrders = await api(key, "POST", `/api/v1/connections/${duck.id}/preview`, {
      schema: "first_run_orders",
      table: "orders",
      limit: 100,
    });
    notes.apiQueryCount = await api(key, "POST", `/api/v1/connections/${duck.id}/query`, {
      query: "select count(*) as n from first_run_orders.orders",
    });
    notes.apiQueryPaid = await api(key, "POST", `/api/v1/connections/${duck.id}/query`, {
      query:
        "select count(*) as paid_order_rows, sum(amount) as paid_sales_total from first_run_orders.orders where status = 'paid'",
    });
  }

  const xforms = await api(key, "GET", "/api/v1/transformations");
  notes.apiTransformations = xforms;
  const xlist = xforms.json?.items || xforms.json?.data || xforms.json || [];
  const paid = (Array.isArray(xlist) ? xlist : []).find((t) => t.name === "paid_sales");
  notes.transformationId = paid?.id ?? null;
  notes.transformationDestination = paid?.destination_connection_id ?? null;

  if (paid?.id) {
    notes.apiCompile = await api(key, "POST", `/api/v1/transformations/${paid.id}/compile`);
    notes.apiPreview = await api(key, "POST", `/api/v1/transformations/${paid.id}/preview`);
    const run = await api(key, "POST", `/api/v1/transformations/${paid.id}/run?wait=true`);
    notes.apiTransformationRun = run;
    const runId = run.json?.id || run.json?.run_id || run.json?.data?.id;
    if (runId && (run.json?.status === "pending" || run.json?.status === "running" || !run.json?.status)) {
      notes.apiTransformationRunWaited = await waitRun(key, runId);
    }
  }

  await checklist(page, "checklist_after_first_walk");

  const rerunLoad = await runUpload(page, upload);
  notes.rerunLoad = rerunLoad;
  const destRows2 = await previewOrders(page, "destination_preview_rerun");
  notes.rerun_loaded_rows_ui = destRows2;
  notes.duckdb_rerun = queryDuck("duckdb_rerun");
  const secondPreview = await previewResult(page, "preview_rerun");
  notes.rerun_visible_total_printed = secondPreview.paid_sales_total_printed;
  notes.rerun_visible_paid_rows_printed = secondPreview.paid_order_rows;

  if (duck?.id) {
    notes.apiQueryCountRerun = await api(key, "POST", `/api/v1/connections/${duck.id}/query`, {
      query: "select count(*) as n from first_run_orders.orders",
    });
    notes.apiQueryPaidRerun = await api(key, "POST", `/api/v1/connections/${duck.id}/query`, {
      query:
        "select count(*) as paid_order_rows, sum(amount) as paid_sales_total from first_run_orders.orders where status = 'paid'",
    });
  }
  if (paid?.id) {
    const run2 = await api(key, "POST", `/api/v1/transformations/${paid.id}/run?wait=true`);
    notes.apiTransformationRerun = run2;
    notes.apiPreviewRerun = await api(key, "POST", `/api/v1/transformations/${paid.id}/preview`);
  }

  await checklist(page, "checklist_after_rerun");
  notes.elapsed_ms = Date.now() - t0;
  notes.contract = {
    expected_loaded_rows: 8,
    expected_paid_rows: 6,
    expected_total: "90.00",
    first_loaded_rows: notes.loaded_rows_ui,
    first_paid_rows_printed: notes.visible_paid_rows_printed,
    first_total_printed: notes.visible_total_printed,
    rerun_loaded_rows: notes.rerun_loaded_rows_ui,
    rerun_paid_rows_printed: notes.rerun_visible_paid_rows_printed,
    rerun_total_printed: notes.rerun_visible_total_printed,
    first_duckdb_count: notes.duckdb_first?.count ?? null,
    first_duckdb_paid_rows: notes.duckdb_first?.paid_rows ?? null,
    first_duckdb_paid_sum: notes.duckdb_first?.paid_sum ?? null,
    rerun_duckdb_count: notes.duckdb_rerun?.count ?? null,
    rerun_duckdb_paid_rows: notes.duckdb_rerun?.paid_rows ?? null,
    rerun_duckdb_paid_sum: notes.duckdb_rerun?.paid_sum ?? null,
  };
  const destCount = notes.apiQueryCount?.json?.rows?.[0]?.[0] ?? notes.apiQueryCount?.json?.data?.rows?.[0]?.[0];
  const destCountRerun = notes.apiQueryCountRerun?.json?.rows?.[0]?.[0] ?? notes.apiQueryCountRerun?.json?.data?.rows?.[0]?.[0];
  notes.contract.api_query_count = destCount ?? null;
  notes.contract.api_query_count_rerun = destCountRerun ?? null;
  if (notes.loaded_rows_ui !== 8) throw new Error("destination preview rows " + notes.loaded_rows_ui);
  if (notes.rerun_loaded_rows_ui !== 8) throw new Error("rerun destination preview rows " + notes.rerun_loaded_rows_ui);
  if (notes.duckdb_first?.count !== 8) throw new Error("duckdb first count " + notes.duckdb_first?.count);
  if (notes.duckdb_rerun?.count !== 8) throw new Error("duckdb rerun count " + notes.duckdb_rerun?.count);
  if (notes.duckdb_first?.paid_rows !== 6) throw new Error("duckdb first paid rows " + notes.duckdb_first?.paid_rows);
  if (notes.duckdb_rerun?.paid_rows !== 6) throw new Error("duckdb rerun paid rows " + notes.duckdb_rerun?.paid_rows);
  if (String(notes.visible_paid_rows_printed) !== "6") throw new Error("printed paid rows " + notes.visible_paid_rows_printed);
  if (String(notes.rerun_visible_paid_rows_printed) !== "6") throw new Error("rerun printed paid rows " + notes.rerun_visible_paid_rows_printed);
  notes.ok = true;
} catch (err) {
  notes.ok = false;
  notes.first_error = String(err && err.message ? err.message : err);
  await shot(page, "walk-failure.png");
} finally {
  notes.finished = new Date().toISOString();
  save();
  await browser.close();
}

console.log(JSON.stringify({
  ok: notes.ok,
  first_error: notes.first_error,
  firstLoad: notes.firstLoad,
  loaded_rows_ui: notes.loaded_rows_ui,
  visible_paid_rows_printed: notes.visible_paid_rows_printed,
  visible_total_printed: notes.visible_total_printed,
  rerunLoad: notes.rerunLoad,
  rerun_loaded_rows_ui: notes.rerun_loaded_rows_ui,
  rerun_visible_paid_rows_printed: notes.rerun_visible_paid_rows_printed,
  rerun_visible_total_printed: notes.rerun_visible_total_printed,
  checklist_after_first_walk: notes.checklist_after_first_walk?.badge,
  elapsed_ms: notes.elapsed_ms,
}, null, 2));
if (!notes.ok) process.exit(1);
