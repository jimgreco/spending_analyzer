# Product principles: Spending Analyzer

Draft written from `CLAUDE.md` and the code. Jim owns this file; correct anything that is not how he thinks about the product.

## What it is

A household spending ledger for one owner and the people they invite. Statements (PDF or CSV) and bank sync bring transactions in, Claude proposes tags, a person reviews them, and the page answers "where did the money go" by tag and month.

## Principles

1. **One ledger per household.** Invited users see and edit the owner's data. There is no per-user copy.
2. **A person's decision outranks the model's.** Automatic tags are proposals. Only reviewed or hand-edited rows become history that later proposals learn from.
3. **Flag doubt.** A row skips review only when it is a high-confidence repeat of a near-identical past decision. Conflicts, broad merchants and possible duplicates go to review with a reason.
4. **Never lose a transaction, never count one twice.** Deletes are soft. Duplicates are kept with status `deduped` and a pointer to the first copy, so every import can be audited.
5. **No hand-written statement parsers.** Parsing is done by Claude with a schema. Fix prompts and schemas, do not add per-bank parsing code.
6. **Totals mean one thing.** Spending totals follow the primary tag's exclusion rule everywhere: stats, analytics and the weekly summary.
7. **Small on purpose.** One backend file, one page, no build step, no framework.

## Not goals

- Budgeting, forecasting or bill pay.
- Moving money. Bank sync is read-only.
- Multiple independent households in one deployment.
