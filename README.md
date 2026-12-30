# Datanika

[![License: AGPL-3.0](https://img.shields.io/badge/License-AGPL_3.0-blue.svg)](LICENSE)
[![Python 3.12+](https://img.shields.io/badge/Python-3.12+-blue.svg)](https://www.python.org)
[![Built with Reflex](https://img.shields.io/badge/Built_with-Reflex-purple.svg)](https://reflex.dev)
[![dlt](https://img.shields.io/badge/Extract%20%2B%20Load-dlt-orange.svg)](https://dlthub.com)
[![dbt-core](https://img.shields.io/badge/Transform-dbt--core-green.svg)](https://www.getdbt.com)

**Open-source data pipeline platform — Extract, Load, Transform, and Orchestrate from a single UI.**

Datanika combines [dlt](https://dlthub.com) (extract + load) with [dbt-core](https://www.getdbt.com) (transform) and adds visual pipeline management, scheduling, and monitoring — all in one Python-native platform.

> Think Airbyte + dbt Cloud + Airflow — in one tool, self-hostable with Docker Compose.

![Model detail for the synthetic q3_signups table after a CSV load, with fourteen fixture rows previewed](docs/images/csv-first-run.png)

The screenshot is a loaded model on fixture data. Company names and `example.com` addresses are synthetic.

---

## Quick Start

You need Docker Engine 24+ with Compose v2. This path clones the source and builds it. The clone directory must be named `datanika`: Compose builds from the parent directory and the Dockerfile copies from that name. A pinned pull of the public core-only image is under [Releases & versioning](#releases--versioning).

### Docker (recommended)

1. Clone the repository into `datanika`.
2. Copy `.env.example` to `.env` and edit the settings. At minimum set `POSTGRES_PASSWORD`, `REDIS_PASSWORD` and `SECRET_KEY`, and keep the matching values inside `DATABASE_URL` and `REDIS_URL`.
3. Start the stack. Compose builds the image from this checkout.
4. Open http://localhost:3000 and create an account. The CSV → DuckDB template is the first pipeline that needs no warehouse credentials.

```bash
git clone https://github.com/datanika-io/datanika-core.git datanika
cd datanika
cp .env.example .env
# Edit .env with your settings
docker compose up -d --build
```

App available at http://localhost:3000

If this saved you a glue repo, a star on this repository helps the next person find it.

Agents: follow [AGENTS.md](AGENTS.md) for Compose self-host, the first pipeline, the first dbt model, and a schedule.

### Development

```bash
uv venv && source .venv/bin/activate
uv pip install -e ".[dev]"
docker compose up -d postgres redis  # infrastructure only
uv run reflex run                     # starts on :3000 + :8000
```

---

## Features

🔌 **39 Connectors** — PostgreSQL, MySQL, Oracle, MongoDB, BigQuery, Snowflake, Stripe, HubSpot, Salesforce, Kafka, ClickHouse, S3, and more
🔄 **dbt Transformations** — SQL models, tests, snapshots, packages, and source freshness built in
📊 **Visual Pipeline Builder** — DAG editor with dependency management
⏰ **Scheduling** — Cron-based with APScheduler, persistent across restarts
📈 **Monitoring** — Run history, streaming logs, and dashboard stats
🔐 **Enterprise Security** — RBAC, SSO (SAML/OIDC), audit logging, encrypted credentials
🌍 **9 Languages** — English, German, French, Spanish, Russian, Greek, Chinese, Arabic, Serbian
🔌 **REST API** — Full CRUD with OpenAPI/Swagger docs, rate limiting, and scoped API keys
🤖 **AI-Agent Ready** — hosted + local [MCP server](#ai-agent-integration) (26 tools), `/llms.txt`, agent-guide.md, 5-tier capability API, compile+preview validation, typed error codes, `?wait=true`, `Idempotency-Key`, run cancellation
🚀 **Pipeline Templates** — One-click starter templates (Stripe→Postgres, Postgres→BigQuery, CSV→DuckDB) with prefilled connection configs
🔔 **Notifications** — Slack, Telegram, email, and webhook alerts on run completion, plus an in-app notification center
📦 **Self-Hostable** — Single `docker compose up` — no Kubernetes required

---

## Releases & versioning

Datanika uses **`0.x` SemVer** with tagged releases (`v0.1.0`, …). While pre-1.0, breaking
changes bump the **minor**. There is no `1.0` yet — that will mean a committed, stable
public API contract.

**Self-hosting? Pin a release instead of tracking `master`.** `master` is continuously
deployed to our hosted app and moves several times a day.

```bash
git checkout v0.3.1            # source
docker compose up -d --build   # build the image from that source
```

The public core-only image is `ghcr.io/datanika-io/datanika`. Pin the immutable
tag below. Do not pin `dev` or `latest`.

```bash
docker pull ghcr.io/datanika-io/datanika:dev-bb151ad
cp .env.example .env
# Edit .env with your settings
docker compose -f docker-compose.core.yml up -d
```

Clone-and-build stays supported: `docker compose up -d --build` from a checkout
named `datanika`.

> `ghcr.io/datanika-io/datanika-core` stays **private**. It is the cloud edition,
> and an anonymous `docker pull` of that package still answers `denied`. Do not
> pull it.
>
> **Building it yourself gives you the same artifact we would publish.** Since
> 2026-09-04 the Dockerfile carries a `DATANIKA_IMAGE_EDITION` build arg, and the
> core-only variant is built and asserted on every PR (`core-only-image` in CI) from a
> context that does not contain the cloud tree at all — which is the context you have.
>
> ⚠️ **The Dockerfile expects a monorepo-shaped context**: it does
> `COPY datanika/pyproject.toml`, so the build context is the **parent** directory and
> this checkout has to be the `datanika/` inside it. Clone it under that name and build
> from one level up:
>
> ```bash
> git clone https://github.com/datanika-io/datanika-core.git datanika
> docker build --build-arg DATANIKA_IMAGE_EDITION=core -f datanika/Dockerfile .
> ```
>
> The resulting image carries no `/cloud` tree and cannot import `datanika_cloud`.
> Leave `DATANIKA_EDITION` unset — its default is `core`. Setting it to `cloud` on this
> image fails immediately and loudly (`ModuleNotFoundError: No module named
> 'datanika_cloud'`), which is deliberate: the alternative is a service that looks
> healthy and enforces nothing.

Every version's notes are on the [Releases page](https://github.com/datanika-io/datanika-core/releases).
Security advisories cite the first patched release (e.g. `Patched: v0.1.0`), so a pinned
tag tells you immediately whether you're affected.

> The `datanika-mcp` sub-package is versioned and released independently (`mcp-v*` tags,
> published to PyPI).

---

## Why Datanika?

| | Datanika | Airbyte | Fivetran | dbt Cloud |
|---|---|---|---|---|
| Extract + Load | ✅ 39 connectors | ✅ 600+ [^1] | ✅ 700+ [^1] | ❌ |
| Transformations | ✅ dbt built-in | ❌ | ❌ (add-on) | ✅ |
| Scheduling | ✅ Cron + DAG | ✅ Basic | ✅ Basic | ✅ |
| Pipeline DAG | ✅ Visual | ❌ | ❌ | ❌ |
| Self-host | ✅ Docker | ⚠️ Needs K8s | ❌ SaaS only | ❌ SaaS only |
| Open source | ✅ AGPL-3.0 | ⚠️ ELv2 | ❌ | ❌ |
| Notifications | ✅ Slack/Telegram/Email/Webhook | ✅ | ✅ | ✅ |
| Pricing | Free forever | Free tier limited | ~$250+/mo | ~$100+/mo |

[^1]: Competitor connector counts as published by each vendor's own connector
directory, **checked 2026-08-30**. Ours is derived from `ConnectionType` in code,
not written by hand. We do not track other vendors' catalogues continuously — if
this footnote's date looks old, check the source rather than trusting the number.

---

## Tech Stack

| Component | Technology |
|-----------|-----------|
| Frontend | [Reflex](https://reflex.dev) (Python → React) |
| Backend | Starlette (via Reflex) |
| Extract + Load | [dlt](https://dlthub.com) |
| Transform | [dbt-core](https://www.getdbt.com) |
| Database | PostgreSQL 16 |
| Task Queue | Celery + Redis |
| Scheduling | APScheduler |

---

## Roadmap

Shipped work is listed under Features. The suite currently has at least 7,000 `def test_` lines under `tests/` and `datanika-mcp/` (unit, security, and E2E; SQLite in-memory for speed). Open work:

- [ ] A second, anonymously pullable core-only image, while `ghcr.io/datanika-io/datanika-core` stays private ([#1785](https://github.com/datanika-io/datanika-core/issues/1785))
- [ ] Publish the nightly connector smoke result as a public per-connector status ([#1777](https://github.com/datanika-io/datanika-core/issues/1777))
- [ ] Fail a pending run that the queue never starts, without failing a run that is still queued ([#1772](https://github.com/datanika-io/datanika-core/issues/1772))

---

## AI Agent Integration

Datanika speaks [MCP](https://modelcontextprotocol.io/), so AI agents (Claude Desktop, Claude Code, Cursor, …) can browse connections, preview data, compile transformations, and monitor runs natively. **26 tools — 17 read-only, 9 write.** There are two ways in.

**Hosted — nothing to install.** Paste this wherever your client accepts a remote MCP server and authorize in the browser:

```
https://app.datanika.io/mcp
```

OAuth 2.1, no API key to handle. **Read-only unless you grant write at consent** — a client that asks for nothing gets read-only, and a pasted API key stays read-only here even if its own scopes allow writes.

**Local — stdio.** Published on PyPI as [`datanika-mcp`](https://pypi.org/project/datanika-mcp/) and listed on the [official MCP registry](https://registry.modelcontextprotocol.io) as `io.datanika/datanika-mcp`:

```bash
# read-only by default; add --allow-write to enable the 9 write tools
uvx datanika-mcp --url https://app.datanika.io --api-key YOUR_KEY
```

See [`datanika-mcp/README.md`](datanika-mcp/README.md) for per-client config snippets and the full tool list, or [datanika.io/docs/mcp-server](https://datanika.io/docs/mcp-server) for the hosted walkthrough.

Additional agent resources:
- [`/llms.txt`](https://app.datanika.io/llms.txt) — discovery document
- [`/api/v1/openapi.json`](https://app.datanika.io/api/v1/openapi.json) — OpenAPI spec with typed inline schemas
- [`/api/v1/meta/agent-tiers`](https://app.datanika.io/api/v1/meta/agent-tiers) — 5-tier capability stack (JSON)
- [`docs/api_versioning.md`](docs/api_versioning.md) — stability tiers and deprecation policy

---

## Open-Core Strategy

Core platform is open-source (AGPL-3.0).
Cloud version adds billing, quotas, and usage metering via the `datanika-cloud` plugin.

---

## Links

- 🌐 **Website**: [datanika.io](https://datanika.io)
- 🚀 **Cloud Platform**: [app.datanika.io](https://app.datanika.io)
- 📖 **Documentation**: [datanika.io/docs](https://datanika.io/docs)
- 🔌 **Connectors**: [datanika.io/connectors](https://datanika.io/connectors)
- 📡 **API Reference**: [datanika.io/docs/api](https://datanika.io/docs/api)

---

## Security

Found a vulnerability? See [SECURITY.md](SECURITY.md) for our disclosure
policy, supported versions, and reporting instructions.

---

## Contributing

We welcome contributors and design partners. Open an issue or contact info@datanika.io.

Agents and automated helpers should start from [AGENTS.md](AGENTS.md).

---

## License

[AGPL-3.0](LICENSE)
