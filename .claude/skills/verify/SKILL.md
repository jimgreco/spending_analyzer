---
name: verify
description: How to check a change to Spending Analyzer end to end. Use after any code change and before reporting work as done.
---

# Verify Spending Analyzer

The app is one FastAPI file (`webapp/app.py`) and one page (`webapp/index.html`). Most bugs show up only in the browser, so do not stop at the unit tests.

## 1. Fast checks

```bash
pip install -r webapp/requirements.txt
python -m unittest discover -s tests -v
python -m unittest discover -s webapp -p 'test_*.py' -v
```
These are the same two test runs `verify.yml` requires.


## 2. Run it

```bash
# .env at the repo root: LOCAL_DEV=true and DATABASE_URL for the local Postgres (see CLAUDE.md)
cd webapp && python -m uvicorn app:app --reload --port 8000
```
`LOCAL_DEV=true` skips Google sign-in and creates a local test user. Open `http://localhost:8000`. Never point a local run at the production database.


## 3. Exercise the change

Open the page in a browser (the Claude Chrome extension or the built-in browser) and walk the flow you changed, plus:

- `#analyze`: KPIs and both charts render; clicking a month bar and a tag bar filters the table, and "click to clear" resets it.
- `#review`: accept, modify and reject a proposal; the row leaves the queue.
- `#import`: upload a small synthetic CSV statement (`samples/` is ignored by Git, so none is committed; never use a real statement in a shared session); the result reports new and duplicate counts, and a second upload of the same file imports nothing new.
- Totals: a transaction whose primary tag is excluded from spending is missing from `/api/stats` totals but still listed in the table.
- Read the browser console; there should be no errors.


## 4. Before you report done

- Both test runs pass.
- You loaded the changed screen and saw the change work, at desktop width and at a phone width.
- If you touched SQL for totals, you compared `/api/stats`, `/api/analytics` and `/api/weekly-summary` on the same data; they share the exclusion rule and must agree.
- Say what you ran and what you only read.

