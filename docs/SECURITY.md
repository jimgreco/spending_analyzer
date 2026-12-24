# Threat model: Spending Analyzer

Draft from `CLAUDE.md` and the code. Jim owns the "accepted" list; correct it.

## What is worth protecting

1. Plaid access tokens (read access to bank accounts). Stored encrypted with a Fernet key (`PLAID_TOKEN_KEY`).
2. The transaction ledger and uploaded statements: a detailed record of a household's spending.
3. Session signing key (`SECRET_KEY`), Google OAuth secret, Anthropic API key, database URL.
4. The weekly-summary bearer token (only its SHA-256 is stored).
5. The iPhone app's bearer token, which gives its user the same access as the website.

## Who can do what

- **Owner** (`OWNER_EMAIL`): everything, including bank connections and invitations (`require_owner`).
- **Invited users**: `read` or `edit` on the owner's ledger (`require_edit` for writes). They never get bank connection management.
- **Weekly-review routine**: one read-only endpoint, its own token, no session accepted there and the token accepted nowhere else. Unset config or a bad token returns 404.
- **Everyone else**: nothing. There is no public data.

## Threats we defend against

- An invited `read` user changing data, or any invited user reaching Plaid link, exchange or delete routes.
- A signed-in Google account that is neither the owner nor invited reading anything.
- Leaking a Plaid token or other secret through logs, error messages or API responses.
- Statement text steering the model. Uploaded files and bank descriptions are untrusted input: they are parsed to a fixed JSON schema and can only produce rows and tag proposals, never actions.
- `LOCAL_DEV=true` reaching production. It bypasses sign-in entirely.
- An intercepted iPhone sign-in: the app uses the website's own Google sign-in with PKCE. The code that returns to the app lasts two minutes and is useless without the verifier. The token is kept in the Keychain, on this device only, readable only while unlocked.
- Someone holding the phone: Face ID or the passcode locks the app whenever it is left, and the app switcher shows a cover instead of transactions. `-demo`, which skips the lock, is compiled into debug builds only and shows made-up data.
- Token guessing on `/api/weekly-summary` (constant-time compare, 404 on failure, read-only transaction, `Cache-Control: no-store`).

## Accepted, by decision

- Statement contents and transaction descriptions are sent to the Anthropic API for parsing and tagging.
- Invited `edit` users are fully trusted with the ledger's contents; there is no per-row audit of who changed what.
- Sessions last 30 days in a signed cookie.
- The repository is public. Nothing secret may be committed; `.env` and `samples/` with real data stay out of Git.

### Known limits, for Jim to accept or change

- On an iPhone with no passcode the app opens unlocked, since there is nothing to check against.
- App tokens last 90 days, renew while in use, and are signed rather than stored, so one phone cannot be signed out from the server. Removing an invited user blocks them at once; changing `SECRET_KEY` signs out every phone and browser.

## Rules for changes

- Every new route declares one of `get_current_user`, `require_edit` or `require_owner`. Pick the strictest that works.
- Every query is scoped to the owner's `user_id` resolved by the auth dependency, never to an id from the request.
- Never log or return `access_token`, `PLAID_*`, `SECRET_KEY` or the summary token.
- Do not add a second writable use for the weekly-summary token.
