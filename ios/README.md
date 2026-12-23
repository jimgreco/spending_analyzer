# Spending (iPhone)

A SwiftUI app (iOS 26) for the Spending website's data. No third-party packages.

- **Overview:** total for a month or longer period, compared with the period before;
  a 12-month chart (tap a bar to open that month); categories with subcategories;
  cards. Tap a row for its transactions.
- **Transactions:** search, filter, edit category, tags and type, delete, restore.
- **Review:** accept, change or reject what Claude wasn't sure about. Swipe right to
  accept, left to reject. The tab shows how many are waiting.
- **Import:** upload PDF or CSV statements, also by sharing one from another app;
  sync connected banks. Connecting a bank and managing tags or access stay on the website.

## How sign-in works

The app opens `/auth/login?app_challenge=<PKCE S256>` in the system sign-in sheet, so it
uses the website's own Google client; there is no iOS client id to configure. The
callback returns a two-minute code to `com.jimgreco.spending://signin`, which
`POST /auth/app/token` trades for a bearer token only with the matching verifier. The
token lasts 90 days, is renewed daily while the app is used (`/auth/app/renew`) and is kept
in the Keychain. Nothing is stored on the server, so one phone cannot be signed out
remotely: removing an invited user blocks them at once, and changing `SECRET_KEY` signs
out every phone and browser.

## Running it

Open `Spending.xcodeproj`. The folders are synchronized groups: a new file in `Spending/` or
`SpendingTests/` is picked up without editing the project. Launch a debug build with `-demo`
for made-up data and no sign-in (`-tab review` picks the first screen). For a local
server, set the `API_BASE_URL` build setting.

`verify.yml` runs the tests on a simulator and saves a picture of every screen as the
`ios-screens` artifact.

## Release (TestFlight)

As in the other apps, a push to `main` runs `verify`, then `testflight.yml` uploads a
build through `jimgreco/release-tools/ios`. Owner steps, once:

1. **Developer portal:** App ID `com.jimgreco.spending` (no extra capabilities) and an App
   Store provisioning profile for it named `Spending App Store`, using the existing
   distribution certificate.
2. **App Store Connect:** an app record for that bundle ID, and an internal TestFlight
   group with yourself in it. If the name "Spending" is taken, choose another there.
3. **`.github/scripts/release-policy.json`:** fill `appId`, `profiles.app.uuid` (lowercase)
   and `groups`. `discover-audience` in release-tools prints `appId` and `groups` (GET only).
4. **Secrets** (repository, or the `production` environment): `APP_STORE_CONNECT_KEY_ID`,
   `APP_STORE_CONNECT_ISSUER_ID`, `APP_STORE_CONNECT_API_KEY`, `IOS_DIST_CERT_P12`,
   `IOS_DIST_CERT_PASSWORD`, `KEYCHAIN_PASSWORD`, the same values as the other apps.
