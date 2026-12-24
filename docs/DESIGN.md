# Design principles: Spending Analyzer

Draft from `webapp/index.html`. Correct anything that is wrong.

## Visual system

- The website is dark only. Colors are CSS variables on `:root`: `--bg #0c0e13`, `--surface #14171f`, `--surface-2 #191d27`, `--border #252a36`, `--text #e6e8ef`, `--muted #8a8fa3`, `--accent #6d70f0` (indigo), `--accent2 #22d3ee` (cyan), `--green`, `--red`, `--amber`. Use the variables; do not add raw hex values.
- System font stack (`-apple-system, BlinkMacSystemFont, 'Inter', 'Segoe UI', sans-serif`). Corner radius is `--radius` (10px).
- Card and issuer chips get their color from `sourceColor()` by alphabetical index, with `contrastText()` choosing black or white text. Do not hard-code a color per bank.

## Patterns

- One page, switched by hash: `#analyze`, `#review`, `#import`, `#banks`. Elements declare where they appear with `data-show`.
- Every filter is visible and removable: chart clicks set a filter and show "(filtered - click to clear)"; active tags appear as chips with an ANY/ALL toggle. `updateFilterBadges()` keeps these in step.
- Edit in place. Tags are chips with `x` and a `+` that opens the shared autocomplete (`attachTagAutocomplete`). Reuse it for any new tag input.
- Bulk actions live in the bar fixed to the bottom, shown only while rows are selected.
- Charts are Chart.js for monthly history and plain ranked bars for tags. Destroy and recreate the chart instance on each render.

## iPhone app

- System components in light and dark, with four tabs: Overview, Transactions, Review and Import. The Review tab's badge is the number waiting.
- Swipe right to accept a proposal, left to reject it.
- The lock screen and app-switcher cover sit in a window above everything, open sheets included, so leaving the app never shows the ledger or loses your place.
- Filled buttons use `Color.buttonFill` in both appearances, because the dark accent is too light behind white text.
- Coming back after more than five minutes refreshes the data; a quick switch keeps your place in the list.

## Rules

- On the website, no frameworks and no build step. Markup, CSS and script stay in `index.html`.
- Money is right-aligned with two decimals; refunds and income must be distinguishable from spending without relying on color alone.
- New controls must work with the keyboard (the autocomplete supports arrows, Enter and Escape).
