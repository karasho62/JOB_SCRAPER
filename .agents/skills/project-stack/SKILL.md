---
name: project-stack
description: >-
  Project-specific tech stack, verified commands, service ports, and architecture
  guardrails for JOB_SCRAPER (Python 3.12 / FastAPI / SQLAlchemy 2 + Alembic /
  Postgres+pgvector / Meilisearch / Prefect 3 backend + React 19 / TypeScript /
  Vite / TanStack / Tailwind v4 / Vitest / Playwright frontend). Load automatically
  when working on code, tests, migrations, APIs, or infrastructure in JOB_SCRAPER.
---

# JOB_SCRAPER Project Stack & Conventions

## Stack & Key Versions

- **Backend (`backend/`)**: Python `>=3.12,<3.14` managed by **`uv`** (`backend/uv.lock`), FastAPI `>=0.115`, SQLAlchemy `2.0.x`, Alembic `>=1.14`, Pydantic `>=2.10`, Prefect `>=3.2`, Meilisearch `>=0.34`, `pgvector`, `pydantic-ai` / `litellm` / `google-genai` / `anthropic`, Playwright `1.58.0` (`crawler` group), optional ONNX embeddings (`onnx` group).
- **Frontend (`frontend/`)**: Node 22 managed by **`npm`** (`frontend/package-lock.json` — not pnpm/yarn), React 19, TypeScript, Vite, Tailwind CSS v4 (`@tailwindcss/vite`), TanStack Router + Query + Table + Virtual, Radix UI, `openapi-fetch` + `openapi-react-query`, Vitest, Playwright `1.58.0`.
- **Docker Services (`docker-compose.yml`)**:
  - `postgres-db` (`pgvector/pgvector:pg15`): host `127.0.0.1:5433` → container `postgres-db:5432` (DB `jobsdb`; Prefect DB `prefect`)
  - `meilisearch` (`v1.13`): host `127.0.0.1:7700` → container `meilisearch:7700`
  - `prefect-server` (`prefect:3-latest`): host `127.0.0.1:4200`
  - `backend-api`: host `127.0.0.1:8000` (debugpy `5678`)
  - `prefect-worker-default` & `prefect-worker-crawler`: background/crawl workers
  - `frontend-ui`: host `127.0.0.1:3000` → container `5173`

## Repository Map & Source-of-Truth Docs

- `AGENTS.md`: Active GitHub Issue planning rule and living-doc pointers.
- **GitHub Issues (`gh` CLI)**: Authoritative tracking for active feature specs, implementation checklists, and manual QA handoffs.
- `CONTEXT.md`: Canonical domain glossary (strict distinctions such as `Source`, `Source Taxonomy`, `Source Classification`, `Source Classification Registry`, `Canonical Employer`). Read before introducing or renaming domain concepts.
- `docs/adr/0001..0018`: Binding Architecture Decision Records (notably ADR-0006 Meilisearch bilingual search, ADR-0010 dispatch plans authoritative over Prefect, ADR-0014 FastAPI + Vite React SPA, ADR-0015/0016 isolated browser workers & elastic worker budget, ADR-0017 declarative 30-source registry & generic connectors, ADR-0018 isolated CDP LinkedIn social capture).
- `backend/app/`, `backend/tests/`, `backend/alembic/versions/`: FastAPI app, pytest suites, and Alembic migrations.
- `frontend/src/{api,components,features,lib,styles,workspaces,test}`: React SPA and typed OpenAPI client.

## Verified Commands

### Backend (run from `backend/`)
- Install/sync deps: `uv sync --all-groups`
- Lint (Ruff, line-length 100, rules `E4,E7,E9,F`, excludes `alembic/versions`):
  `.venv/bin/python -m ruff check app tests scripts`
- Typecheck (CI gate):
  `.venv/bin/python -m mypy app scripts`
  (Strict `--check-untyped-defs --warn-return-any` also passes on hardened packages: `app/utils`, `app/schemas`, `app/sources`, `app/scraper`, `app/ai`, `app/search`, `app/api`, `app/leads`, `app/job_intelligence`, `app/repositories`, `app/crawl_control`, `app/workers`, `app/manual_actions`)
- Unit tests (`asyncio_mode = "auto"`, zero silent skips):
  `JOB_SCRAPER_ENV_FILE="" .venv/bin/python -m pytest -q -m "not integration and not e2e" -rs tests`
- OpenAPI contract guard: `.venv/bin/python -m pytest -q tests/test_issue385_openapi_contract_guard.py`
- DB migrations: `.venv/bin/python -m alembic upgrade head`

### Frontend (run from `frontend/`)
- Install deps: `npm ci`
- Typecheck: `npm run typecheck` (`tsc --noEmit`)
- Lint: `npm run lint` (`eslint .`)
- Unit tests: `npm test` (`vitest run`)
- E2E tests: `npm run e2e` (`playwright test`, enforced by `frontend/e2e/runtimeGuards.js` against uncaught `pageerror`, unexpected `console.error`, and unmocked `/api/*` fallthroughs)
- Production build: `npm run build` (`vite build` with `manualChunks` splitting `vendor-charts`, `vendor-tanstack`, `vendor-ui`, `vendor-react`)
- Regenerate typed API client after backend OpenAPI schema changes: `npm run generate:api`

### GitHub Issues (Specs & Planning)
- View/create/comment on active task specs: `gh issue view <num>`, `gh issue create`, `gh issue comment <num>`

## Project Conventions & Pitfalls

1. **Container vs. Host URLs**: Inside `docker-compose.yml`, service-to-service URLs MUST use container hostnames (`postgres-db:5432`, `meilisearch:7700`, `prefect-server:4200`), never `127.0.0.1`. Host-side tools (including the optional `postgres-jobsdb` MCP plugin) connect to Postgres on `127.0.0.1:5433`.
2. **Backend ↔ Frontend API Contract**: Whenever FastAPI request/response schemas or routes change, re-run `npm run generate:api` in `frontend/` and verify with `npm run typecheck`, `npm run build`, and `backend/tests/test_issue385_openapi_contract_guard.py`.
3. **Domain Terminology Discipline**: Do not collapse Source-owned classifications into a global taxonomy or substitute banned aliases listed under `_Avoid_` in `CONTEXT.md`.
4. **Crawler & Worker Isolation**: Follow ADR-0015/0016 (isolated browser workers rather than shared tabs) and ADR-0010 (dispatch plans remain authoritative over Prefect execution state).
5. **Alembic Safety**: Generate additive migrations under `backend/alembic/versions/`; avoid mutating already-applied migration files.
