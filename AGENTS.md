# Spending Dashboard — AGENTS.md

## Efficient Start

- Use supplied context once. Before code edits, inspect `git status --short --branch`,
  `git diff --stat`, and `git diff --cached --stat`, then relevant hunks. Preserve
  unrelated work and stage only the requested scope when committing.
- Start with the paths below and narrow `rg` searches. Batch independent reads;
  reuse installed dependencies and build caches unless a change invalidates them.
- Make routine reversible decisions and complete the authorized outcome. Avoid
  speculative cleanup, repeated permission questions, and unrelated work.
- Run meaningful checks for the changed surface once after edits settle, including
  the repository's required gates. Repeat only when new evidence invalidates them.
  Documentation-only edits need diff, link/path, and whitespace review.
- For requested releases, follow the current workflow and verify the final pushed
  SHA and applicable live results. Keep build, deployment, TestFlight upload, and
  physical-device evidence distinct. Report the outcome and actual verification.

## Local Pointers

- API, SQL, auth, imports, and migrations: `webapp/app.py`; browser UI:
  `webapp/index.html`; dependencies: `webapp/requirements.txt`.
- Read only the relevant contract or pattern below; avoid loading statement
  samples or private financial records unless the task needs that evidence.
- Match validation to the edit: Python syntax/import checks plus the affected API
  or browser journey. The frontend is served directly and has no bundler.
- Publication: every merge to `main` deploys to production after `verify.yml`
  passes (`.github/workflows/release.yml` calls the pinned `jimgreco/release-tools`
  server engine with `.github/release/server.json`; see `docs/deploy.md`). The Elastic Beanstalk notes below are legacy.


## Project Overview

A full-stack personal finance tracker. Import bank statements (PDF/CSV), auto-tag transactions with AI, tag transactions with free-form global tags, view spending by tag/month, and share read/edit access with other users.

---

## Directory Structure

```
spending/
├── .env                    # Secrets (DATABASE_URL, API keys, OAuth creds) — not committed
├── samples/                # Sample statement files for testing
└── webapp/
    ├── app.py              # FastAPI backend (~3,800 lines, single file)
    ├── index.html          # Single-page frontend — all HTML/CSS/JS inline (~4,600 lines)
    ├── requirements.txt
    ├── runtime.txt         # python-3.11.9 (used by EBS)
    ├── run.sh              # Local dev start script (not deployed)
    ├── Procfile            # Deployment: web: uvicorn app:app --host 0.0.0.0 --port $PORT --workers 4
    └── .elasticbeanstalk/  # EBS CLI config (`config.yml` is committed) — deploy from webapp/ dir
```

---

## iPhone App

`ios/` is a SwiftUI app over the same API; `ios/README.md` covers sign-in, demo mode and
TestFlight. `get_current_user` accepts its bearer token (`/auth/app/token`) or the web
session cookie. Changing the shape of `/auth/me`, `/api/stats`, `/api/transactions`,
`/api/tags`, `/api/uploads`, `/api/upload/jobs` or `/api/plaid/status` can break installed
apps: add fields, don't rename or remove them.

---

## Running Locally

```bash
# Postgres is already running in Docker as 'spending-postgres' on port 5434
# (separate from macro_tracker_db which uses 5432)

# .env (at project root)
LOCAL_DEV=true
DATABASE_URL=postgresql://spending:spending@localhost:5434/spending
ANTHROPIC_API_KEY=sk-ant-...   # Required for statement extraction and categorization
ANTHROPIC_MODEL=claude-opus-5-5

# Run
cd webapp && pip install -r requirements.txt
python app.py           # or: uvicorn app:app --reload --port 8000
```

`LOCAL_DEV=true` bypasses Google OAuth and creates a local test user. Open `http://localhost:8000`.

**Codex launch config** (`.Codex/launch.json`):
```json
{
  "configurations": [{
    "name": "spending-webapp",
    "runtimeExecutable": "/bin/bash",
    "runtimeArgs": ["-c", "cd /Users/jgreco/code/spending/webapp && python3 -m uvicorn app:app --reload --port 8000"],
    "port": 8000
  }]
}
```

---

## Deployment

The current runtime is EC2/Docker Compose. `.github/workflows/release.yml` (the
standard release-tools template) runs on pull requests, pushes to `main` and manual
dispatch. It always calls `.github/workflows/verify.yml` (synthetic PostgreSQL
tests, ARM64 image build, iPhone app simulator tests on pull requests only, no secrets referenced); pull requests stop there. On
`main` it then calls the shared `jimgreco/release-tools` server-release workflow (pinned by
commit, environment `production`). It publishes an exact-commit ARM64 image to GHCR
and replaces only the `spending` Compose service while keeping its live
configuration and DB URL exactly (manifest: `.github/release/server.json`). See
`docs/deploy.md` for guards, rollback and required secrets. Do not run ad hoc
`docker-compose` commands against production.

The Elastic Beanstalk instructions below are historical recovery context; use
that platform only if the user explicitly requests restoring it.

### GitHub
```bash
git add webapp/app.py webapp/index.html AGENTS.md   # (etc.)
git commit -m "message"
git push origin main   # remote: git@github.com:jimgreco/spending_analyzer.git
```

### Elastic Beanstalk (legacy recovery reference)
Deployed from the `webapp/` subdirectory using the EB CLI.

- **App:** `spending-analyzer`
- **Environment:** `spending-analyzer-prod`
- **Region:** `us-east-2`
- **Platform:** Python 3.11 on Amazon Linux 2023
- **URL:** `spending-analyzer-prod.eba-6xkawn4m.us-east-2.elasticbeanstalk.com`

```bash
cd webapp
eb deploy                   # deploy current code to spending-analyzer-prod
eb status                   # check environment health
eb logs                     # tail logs
```

Environment variables (set via EBS console or `eb setenv`):
- `DATABASE_URL` — RDS PostgreSQL connection string
- `ANTHROPIC_API_KEY`
- `ANTHROPIC_MODEL` — extraction and categorization; defaults to `claude-opus-5-5`
- `GOOGLE_CLIENT_ID`, `GOOGLE_CLIENT_SECRET`, `GOOGLE_CALLBACK_URL`
- `OWNER_EMAIL` — the single account owner; invited users share this owner's data
- `SECRET_KEY` — itsdangerous session signing key
- `WEEKLY_SUMMARY_TOKEN_SHA256` — lowercase hex SHA-256 of the weekly-review bearer token (the plaintext token is never stored in the app). Optional: while it or `WEEKLY_SUMMARY_EMAIL` is unset or empty, `/api/weekly-summary` returns 404.
- `WEEKLY_SUMMARY_EMAIL` — whose ledger `/api/weekly-summary` reports (case-insensitive). An invited user's email reports the `OWNER_EMAIL` ledger, as in the app.
- `PLAID_CLIENT_ID`, `PLAID_SECRET`, `PLAID_TOKEN_KEY` (Fernet key encrypting stored bank access tokens), optional `PLAID_ENV` (`production`/`sandbox`) and `PLAID_REDIRECT_URI` — bank sync is off unless the first three are set. See `webapp/README.md` "Bank sync (Plaid)".

---

## Tech Stack

| Layer | Tech |
|-------|------|
| Backend | FastAPI + Uvicorn |
| Database | PostgreSQL via psycopg2 (connection pool) |
| Auth | Google OAuth 2.0 (or local dev bypass) |
| Sessions | itsdangerous signed cookies (30-day) |
| PDF/CSV parsing | Claude only (pdfplumber for text extraction, no hand-coded parsers) |
| AI (extraction + tag assignment) | Claude via `webapp/ai_client.py` (`ANTHROPIC_MODEL`, default `claude-opus-5-5`) |
| Frontend | Vanilla JS + inline CSS, no frameworks |
| Charts | Chart.js 4.4.1 |

---

## Database Schema

| Table | Key Columns |
|-------|-------------|
| `users` | `id`, `google_id` UNIQUE, `email`, `name` |
| `transactions` | `id`, `user_id`, `date`, `description`, `amount`, `source`, `status` ('active'/'deleted'/'deduped'), `dedup_key`, `import_file` |
| `tags` | `id`, `user_id`, `name`, `excluded_from_spending`, `default_type` — UNIQUE(user_id, name) |
| `transaction_tags` | `transaction_id`, `tag_id` — PK(transaction_id, tag_id) |
| `uploaded_files` | `id`, `user_id`, `filename`, `file_hash`, `source`, `card_last4`, `tx_new`, `tx_dupes` |
| `invited_users` | `id`, `email` UNIQUE, `role` ('read'/'edit') |
| `plaid_items` | `id`, `user_id`, `item_id` UNIQUE, `access_token` (encrypted), `institution_name`, `sync_cursor`, `status` ('ok'/'login_required'/'error'), `last_result` |
| `plaid_accounts` | `id`, `item_id` → `plaid_items`, `account_id` UNIQUE, `source`, `sync_from`, `enabled` |

**Schema upgrades** for the adopted production database are the versioned `SCHEMA_UPGRADES` in `app.py`, applied only by `migrate.py`; each one bumps `schema-contract.json` (`version` plus the new catalog objects). The older list below is the frozen v1 initializer.

**Legacy migrations** are a list of `(name, sql)` tuples inside `_initialize_legacy_schema_and_data()` in `app.py`. `migrate.py` runs them only when initializing an empty database; startup never runs them and only checks the schema contract (`assert_schema_compatible`).

**Tags** are global per user. A transaction can have zero or more tags (many-to-many via `transaction_tags`). Tag names are unique per user. Tags have an `excluded_from_spending` boolean — transactions are excluded from spending totals when their primary tag or any ancestor group tag is marked excluded (see Tag Exclusion); excluded tags are also hidden from the "By Tag" chips.

**Multi-user model:** `OWNER_EMAIL` identifies the owner. Invited users (`invited_users`) always query the owner's `user_id` — they see and edit the same dataset.

---

## API Endpoints

### Transactions
| Method | Path | Notes |
|--------|------|-------|
| GET | `/api/transactions` | Paginated. Params: `page`, `per_page`, `source`, `tag`, `tag_match` ('any'/'all'), `search`, `date_from`, `date_to`, `card_last4`, `import_file`, `sort_by`, `sort_dir`, `status`. Returns `tags` array per transaction. |
| GET | `/api/transactions/{id}` | One row, same shape as the list |
| PATCH | `/api/transactions/{id}` | Update `source` on a single tx |
| DELETE | `/api/transactions/{id}` | Soft-delete (status → 'deleted') |
| POST | `/api/transactions/bulk-delete` | Bulk soft-delete |
| POST | `/api/transactions/{id}/restore` | Restore soft-deleted |
| POST | `/api/transactions/bulk-restore` | Bulk restore |
| PUT | `/api/transactions/{id}/tags` | Replace secondary tags (a human decision; review state unchanged) — body: `{tags: [name, ...]}` |
| POST | `/api/transactions/{id}/review` | Resolve a review item — body: `{primary_tag, tags}` (reject = `null`, `[]`) |
| POST | `/api/review/accept` | Accept proposals as they stand — body: `{ids}` |
| DELETE | `/api/transactions/{id}/tags` | Remove all tags from a transaction, including primary and secondary tags |
| POST | `/api/transactions/bulk-tag` | Add or remove a tag from many transactions — body: `{ids, tag, action: "add"\|"remove"}` |

### Stats
| Method | Path | Notes |
|--------|------|-------|
| GET | `/api/stats` | Returns `total`, `count`, `by_month`, `by_source`, `by_tag`. Same filter params as transactions. Transactions whose primary tag (or an ancestor) is excluded are omitted from totals. `by_tag` only includes non-excluded tags. |

### Weekly summary
| Method | Path | Notes |
|--------|------|-------|
| GET | `/api/weekly-summary?week=YYYY-MM-DD` | Read-only, for the weekly-review routine. `Authorization: Bearer <token>` checked against `WEEKLY_SUMMARY_TOKEN_SHA256` (constant-time); session cookies and `LOCAL_DEV` are not honoured. Unset config or a missing/wrong token → 404; non-Monday → 400. `data` mirrors weekly-review `src/sources/spending.js` (`round_half_up` ports JS `Math.round`). Runs in one `READ ONLY` transaction; `Cache-Control: no-store`. |

### Tags
| Method | Path | Notes |
|--------|------|-------|
| GET | `/api/tags` | Returns `{tags: [{name, excluded_from_spending}]}` |
| POST | `/api/tags` | Create — body: `{name}` |
| PATCH | `/api/tags` | Rename — body: `{old_name, new_name}` |
| PATCH | `/api/tags/exclusion` | Toggle excluded_from_spending — body: `{name, excluded}` |
| PATCH | `/api/tags/default-type` | Set a tag's default type — body: `{name, default_type}` (`expense`/`refund`/`income`/`transfer`/null); re-types the user's rows at once |
| DELETE | `/api/tags?name=` | Delete tag (cascades — removed from all transactions) |

### Uploads
| Method | Path | Notes |
|--------|------|-------|
| POST | `/api/upload` | Multipart — starts a background job per file (parse PDF/CSV, dedupe, assign tags) and returns `{jobs: [{job_id, filename}]}`; progress and the new/duplicate counts come from `/api/upload/status/{job_id}` and `/api/upload/jobs` |
| GET | `/api/uploads` | List uploaded files |
| DELETE | `/api/uploads?filename=` | Remove upload record and delete that file's transactions |
| PATCH | `/api/uploads/rename` | Rename an upload — body: `{old_name, new_name}` |
| PATCH | `/api/uploads/display-name` | Name a just-completed import — body: `{job_id, new_name}` |
| PATCH | `/api/uploads/source` | Change source label |
| PATCH | `/api/uploads/card-last4` | Set card last 4 digits |

### Bank sync (Plaid)
All in `app.py` under "Bank sync (Plaid)"; HTTP client and row mapping in `plaid_client.py`. Bank-synced rows have `dedup_key = 'plaid:<transaction_id>'` and `import_file = 'Bank sync: <institution>'`.

Statement and bank copies of one charge are paired by `plaid_client.match_rows` (same source, same amount, dates within 3 days, and same date or a shared description word; one-to-one) against `_match_candidates`, in both `_run_plaid_sync` and `_process_upload_job`. The copy that arrives second is inserted `status='deduped'` with `dedup_of` = the first copy's `dedup_key`; weaker candidates are imported with `needs_review`.

| Method | Path | Notes |
|--------|------|-------|
| GET | `/api/plaid/status` | `{enabled, items[], statement_latest}`; `{enabled:false}` when unconfigured |
| POST | `/api/plaid/link-token` | Owner. Body `{item_id?}` — with an id, update mode to repair a connection |
| POST | `/api/plaid/exchange` | Owner. Body `{public_token, institution_name}`; accounts start disabled |
| PUT | `/api/plaid/accounts/{id}` | Owner. Body `{source, sync_from, enabled}`; resets the sync cursor |
| POST | `/api/plaid/items/{id}/sync` | Edit. Starts `_run_plaid_sync` in a thread; `{started}` |
| DELETE | `/api/plaid/items/{id}` | Owner. Revokes at Plaid, keeps transactions |

### Misc
| Method | Path | Notes |
|--------|------|-------|
| GET | `/api/version` | Returns `{sha, timestamp, version}` — from `version.json` when the release baked one in, else from git at startup; `version` is `webapp/VERSION` |

---

## Frontend Architecture

**Single-file SPA** (`index.html`). No build step. All state is global.

### Key State Variables
```js
let tags         = [];          // [{name, excluded_from_spending}] — global tag list
let allSources   = [];          // sorted alphabetically; drives sourceColor()
let currentTxs   = [];          // transactions currently rendered in table
let selectedIds  = new Set();   // bulk-selected transaction IDs
let tagFilters   = new Set();   // active tag filters (multi-select)
let tagMatchMode = 'any';       // 'any' (OR) or 'all' (AND)
let monthFilter  = '';          // set by monthly bar chart click
let viewStatus   = 'active';    // 'active' | 'deleted' | 'deduped'
let barChart     = null;        // Chart.js instance (destroyed/recreated on each render)
```

### Data Flow
```
checkAuth() → loadTags() + loadStats() + loadTransactions()
                   ↓                           ↓
          renderCharts(stats)           renderTable(txs)
```

Any filter change calls `applyFilters()` → `loadStats()` + `loadTransactions()`.

`buildFilterParams()` assembles all active filters into URL params. It merges `tagFilters` (Set), `tagMatchMode`, and `monthFilter` with form dropdown values.

### Tabs
The header nav switches pages by hash: `#analyze` (Transactions: KPIs, flows, charts, filters, table), `#review`, `#import` (upload zone, jobs, upload history) and `#banks` (connected banks; its nav button shows only when `/api/plaid/status` is enabled). `applyPageFromHash()` / `setViewStatus()` set `body[data-page]`; elements carry `data-show="analyze review"` etc. and CSS hides the rest.

### Charts (left → right)
1. **Monthly Spending** — vertical bar chart; click bar → sets `monthFilter` + fills date range inputs. Shows "(filtered – click to clear)" when active.
2. **By Tag** — ranked bars (`makeTagChip`, width relative to `tagBarMax`); clicking toggles that tag in `tagFilters`. Shows a "(filtered – click to clear)" link when any tag filter is active.

`updateFilterBadges()` syncs both filter indicators, the removable active-tag chips in the filter bar and the ANY/ALL toggle in one call.

### Inline Editing
- **Tags cell** — shows tag chips with `×` to remove. `+` button → `startTagAdd()` → inline text input with custom autocomplete dropdown (`attachTagAutocomplete()`). Existing tags on the transaction are excluded from suggestions.

### Tag Autocomplete
`attachTagAutocomplete(inp, { onPick, exclude })` — shared helper that attaches a custom `position:fixed` styled dropdown to any input. Uses `tags[].name` from the global `tags` array. Suppresses browser autocomplete via `autocomplete="off"` + randomized `name` attribute. Supports keyboard navigation (↑↓ arrows, Enter, Escape). Used on:
- Inline `+` tag inputs on transaction rows
- `#bulk-tag-input` in the bulk action bar

### Bulk Action Bar
Fixed to bottom of viewport, visible when `selectedIds.size > 0`. Contains:
- **Tag input + `+ Tag` / `− Tag` buttons** → `applyBulkTag('add'|'remove')` — calls `POST /api/transactions/bulk-tag`
- **Delete / Restore / Clear** buttons

### Modals
- **⚙ Tags** — `openTagModal()` — add, rename, delete, toggle `excluded_from_spending` per tag

### Version Footer
`GET /api/version` is fetched on boot; populates `#version-footer` with `v<version> · <sha> — <timestamp>`.

---

## Key Patterns & Conventions

### Auth / Permissions
Three dependency levels in `app.py`:
- `get_current_user` — any authenticated user
- `require_edit` — must have role 'edit' (or be owner)
- `require_owner` — must be the OWNER_EMAIL account

### Description Cleaning
`clean_description(desc)` is applied to every parsed row before storing. Strips payment-method prefixes that add no useful information:
- `AplPay` (Apple Pay) — anywhere in the description
- `SP ` (Square) — leading prefix
- `*TST*` / `TST*` / `*TST` (Toast POS) — leading prefix

Historical cleanup logic is retained in the explicit legacy initializer. Runtime startup and existing-schema adoption never run it.

### File Parsing Pipeline
`parse_file_bytes(content, filename)` — AI-only, no hand-coded parsers:
1. PDF: extract text with pdfplumber page by page
2. CSV: decode as UTF-8
3. If text > 30,000 chars: chunk by pages (PDF) or rows (CSV, repeating header); each chunk sent separately
4. `parse_with_ai()` sends each chunk to Claude (`PARSE_PROMPT`, `PARSE_SCHEMA`, medium effort, 64,000-token streamed budget)
5. Returns `{date, description, amount}` rows; source detected via `detect_source(text)` regex
6. `clean_description()` applied to all rows before AI tag assignment and DB insert

### Tag Assignment Pipeline (on upload and bank sync)
1. `load_categorization_context(user_id)` loads the guide and up to 5,000 active
   human decisions (`manually_corrected`, not pending review) with their primary
   category and secondary tags. Unreviewed automatic proposals are never history.
2. `categorization.prepare_context` attaches up to eight similar past decisions per
   row (description, amount, sign, source, recency), keeping every distinct close
   decision so conflicts stay visible.
3. `assign_tags_with_ai(rows, tag_list, guide, history)` sends rows in batches of
   20 to Claude (`SYSTEM_PROMPT`, `RESULTS_SCHEMA`, low effort); each result is a
   primary tag, secondary tags, confidence, reason and cited history ids.
4. `_apply_decision` stores the proposal on the new row (primary + `transaction_tags`).
   `needs_review` stays FALSE only for a high-confidence exact repeat of a cited
   near-identical decision; conflicts, broad merchants, possible duplicates and
   anything else are flagged with a reason. Failed results import uncategorized.
5. Review: `POST /api/transactions/{id}/review` `{primary_tag, tags}` (accept /
   reject / modify) and `POST /api/review/accept` `{ids}`. Every human edit sets
   `manually_corrected` (`REVIEWED_SET` also clears review state), which makes it history.

The guide and selected history are sent to Anthropic (Claude) during new imports; existing labels
are not automatically rewritten. See `webapp/README.md` for the API contract and
synthetic unit/integration checks. The integration suite requires a disposable
local `_test` database and must never run against real financial data.

### Tag Exclusion
A transaction is excluded from spending totals when its **primary tag**, or any ancestor reached through `tags.group_tag_id`, has `excluded_from_spending = TRUE`. Secondary tags in `transaction_tags` never exclude. The rule is the shared `SPENDING_EXCLUDED_SQL` / `SPENDING_INCLUDED_SQL` constants in `app.py`, used by `/api/stats`, `/api/analytics` (`_financial_ledger_rows`) and `/api/weekly-summary`; `SPENDING_ROOT_TAG_SQL` rolls a primary tag up to its top-level ancestor (or `Untagged`). `/api/transactions` and the CSV export still list excluded rows. Excluded tags are also filtered out of the `by_tag` stats results.

### Default Type per Tag
`transactions.type_source` is `manual` (a person chose the type, via `PUT /api/transactions/{id}/type` or any write of `transaction_type` without a source), `tag` (from the primary tag's `default_type`) or NULL. Trigger `trg_transaction_tag_default_type` re-types non-manual rows on insert and whenever `primary_tag_id`, `amount`, `transaction_type` or `type_source` changes; an Expense default types credits as Refund. Tag-level changes call `_apply_tag_default_types(cur, uid)`. Clearing a type by hand hands the row back to its tag. Schema upgrade 3 seeded defaults from tag names and exclusion (`SEED_TAG_DEFAULT_TYPES_SQL`) and backfilled.

### Deduplication
`dedup_key = MD5(date|source|amount|normalized_description|seq)`. On upload, any transaction whose key already exists in the DB is inserted with `status='deduped'` rather than 'active'.

### Tag Full-Replace Pattern
`PUT /api/transactions/{id}/tags` uses a full-replace: delete all existing `transaction_tags` for the tx, then re-insert. Tag names are upserted into `tags` with `ON CONFLICT DO NOTHING` to get their IDs.

### Source (Card) Chip Colors
Card/issuer chips are color-coded dynamically — no hard-coded color map. `allSources` is populated (sorted alphabetically) in `renderUploadHistory()`. `sourceColor(src)` returns a color from `CAT_PALETTE` by alphabetical index. `contrastText(hex)` auto-picks black or white text for readability.

### Filtered CSV export

`GET /api/transactions/export.csv` shares `_transaction_filters` and stable sort
ordering with the transaction list. Preserve all list filters, including status,
review/type, hierarchical tags, import and card. Excluded-from-total rows remain
in the list/export. A single server cursor supplies the snapshot; the CSV encoder
fails above 50,000 rows or 10 MiB instead of truncating. Keep exact signed decimals
numeric and neutralize formula prefixes only in text. Expected actor/dataset IDs,
the client's post-response auth check and cancellation guards prevent stale
account/filter downloads. Export requires existing read access, not edit access.

### CSS Variables (dark theme)
`--bg`, `--surface`, `--surface-2`, `--border`, `--text`, `--muted`, `--accent` (#6d70f0 indigo), `--accent2` (#22d3ee cyan), `--red`, `--green`, `--amber`

## Database runtime and migration boundary

- Normal startup only checks the reviewed schema contract; it never creates or repairs tables.
- Run `python webapp/migrate.py` as a separate process with `MIGRATION_DATABASE_URL` supplied by the owner. It never falls back to runtime `DATABASE_URL`.
- Existing databases require reviewed `--adopt-existing` (with `--` before that flag for npm). Adoption validates structure and adds only compatibility metadata; it does not replay historical data repairs. Fresh initialization requires an empty public schema.
- See `docs/database-runtime-access.md` for the owner/runtime split, rollout ordering and rollback limits. Do not deploy this startup change before schema adoption is approved and completed.
- Runtime must not receive migration credentials or membership in its object-owner role. Schema changes require an updated contract, an explicit migration, reviewed grants and a compatible rollback floor.
