---
name: verify
description: How to check a change to Spending Analyzer end to end. Use after any code change and before reporting work as done.
---

# Verify Spending Analyzer

The app is one FastAPI file (`webapp/app.py`), one page (`webapp/index.html`) and a SwiftUI iPhone app (`ios/`) over the same API. Most bugs show up only on screen, so do not stop at the unit tests.

## 1. Fast checks

```bash
pip install -r webapp/requirements.txt
python -m unittest discover -s tests -v
SPENDING_TEST_DATABASE_URL=postgresql://localhost/spending_test \
  python -m unittest discover -s webapp -p 'test_*.py' -v
```
Without `SPENDING_TEST_DATABASE_URL` (a disposable local database whose name ends in `_test`) most API tests are skipped; a run that skipped them does not count.

`verify.yml` requires both, plus, on pull requests that change a file that can affect the app, the iPhone app's tests (needs Xcode):
```bash
cd ios && xcodebuild -project Spending.xcodeproj -scheme Spending -destination 'platform=iOS Simulator,name=iPhone 17' test
```


## 2. Run it

```bash
# .env at the repo root: LOCAL_DEV=true and DATABASE_URL for the local Postgres (see CLAUDE.md)
# Once, for an empty local database (the server never creates its own tables):
MIGRATION_DATABASE_URL=postgresql://localhost/spending python webapp/migrate.py
cd webapp && python -m uvicorn app:app --reload --port 8000
```
`LOCAL_DEV=true` skips Google sign-in and creates a local test user. Open `http://localhost:8000`. Never point a local run at the production database.

iPhone app: launch a debug build in the simulator with `-demo` for made-up data and no sign-in; `-tab review` picks the first screen (`overview`, `transactions`, `review`, `import`). For a local server, set the `API_BASE_URL` build setting. The `Screenshots` workflow, run by hand, saves a picture of every screen, light and dark, as its `ios-screens` artifact.


## 3. Exercise the change

Open the page in a browser (the Claude Chrome extension or the built-in browser) and walk the flow you changed, plus:

- `#analyze`: KPIs and both charts render; clicking a month bar and a tag bar filters the table, and "click to clear" resets it.
- `#review`: accept, modify and reject a proposal; the row leaves the queue.
- `#import`: upload a small synthetic CSV statement (`samples/` is ignored by Git, so none is committed; never use a real statement in a shared session); the result reports new and duplicate counts, and a second upload of the same file imports nothing new.
- Totals: a transaction whose primary tag is excluded from spending is missing from `/api/stats` totals but still listed in the table.
- Read the browser console; there should be no errors.

In the iPhone app, for a change to its screens or to a reply it reads: Overview totals match the website for the same period, a category row opens its transactions, and in Review a right swipe accepts and a left swipe rejects. In a build signed in without `-demo`, leaving the app locks it, and the app switcher shows the cover, also with a sheet open.


## 4. Before you report done

- Every test run above passes.
- Installed phones keep old builds: you renamed or removed no field in `/auth/me`, `/api/stats`, `/api/transactions`, `/api/tags`, `/api/uploads`, `/api/upload/jobs` or `/api/plaid/status`.
- You loaded the changed screen and saw the change work, at desktop width and at a phone width.
- If you touched SQL for totals, you compared `/api/stats`, `/api/analytics` and `/api/weekly-summary` on the same data; they share the exclusion rule and must agree.
- Say what you ran and what you only read.

If the session has no Xcode or simulator (a Linux cloud session), run every check above that does not need one and say plainly in your report that the native check was not run.
