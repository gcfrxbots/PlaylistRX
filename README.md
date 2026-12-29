# PlaylistRX (Android)

A native Android rebuild of `PlaylistRX.py` with a cozy **dark Spotify + Pharmacy "Rx" Red** theme, handcrafted illustrations, full per-playlist customizability, scheduled background refills, and a built-in GitHub self-updater.

> The original Python script (`PlaylistRX.py`, `config.json`, `README.txt`, `requirements.txt`) is kept intact in the repository root.

---

## Features

- **Spotify OAuth 2.0 PKCE Login** — Uses Chrome Custom Tabs with `playlistrx://callback` (no client secret needed on Android). Tokens are encrypted via Android KeyStore (AES-256-GCM).
- **Strict Write-Safety Guard (`ManagedPlaylistGuard`)** — Only edits `[RX] Master` and `[RX] Radio` tracks. `[RX] Songs I Hear Too Much` is **strictly read-only for tracks** (only curated by you inside Spotify), and NO other playlists are ever modified.
- **Programmatic Vector Artwork (Zero AI Art)** — Custom 3-tone Pharmacy Rx red **PRx** monogram app icon (`#DE5866` / `#C41E2E` / `#941623`) and matching vector-rendered cover art for `[RX] Master`, `[RX] Radio`, and `[RX] Songs I Hear Too Much`, automatically uploaded to Spotify (all under Spotify's 256 KB Base64 JPEG limit).
- **Global Rules + Per-Playlist Overrides** — Configure global settings (`Weight Modifier`, `Artist I Hear Too Much`, `Artist Blacklist`, `Manual Blacklist`, `Excluded Words`, `Source Playlists`, `Custom Weighting Rules`), then override any individual rule inside Master, Radio, or Too Much.
- **Dosage & Weighting Tab** — Full control over every penalty, rank cutoff, artist fatigue threshold, and clamp — plus a **Live Dosage Simulator** showing exact weight and inclusion probability.
- **Background Refill Schedule** — Powered by Android WorkManager (default **daily at 3:00 AM**), with foreground notification progress, boot rescheduling, and full refill history/log viewer.
- **GitHub Self-Updater** — Checks `release/version.json` on the `main` branch of `gcfrxbots/PlaylistRX` daily, verifies SHA-256 integrity, and installs updated APKs cleanly.
- **JSON Config Import/Export** — Import legacy Python `config.json` files directly or export/share your Android configuration.

---

## Spotify Developer Setup (BYOC — Bring Your Own Client ID)

Because Spotify limits personal/development apps to 5 allowlisted users, PlaylistRX uses **BYOC** with OAuth 2.0 PKCE (no Client Secret needed). The login screen includes an interactive 6-step setup guide **and** a top-right **Updates** button so you can check/install app updates from GitHub even before logging in (e.g., if Spotify changes its auth flow):

1. Open the [Spotify Developer Dashboard](https://developer.spotify.com/dashboard) (requires Spotify Premium) and click **Create app**.
2. Add this exact **Redirect URI** (and click **Add**):
   ```
   playlistrx://callback
   ```
3. Check **Web API** under APIs/SDKs and click **Save**.
4. Open **Settings** on your app page, copy your 32-character **Client ID** (leave Client Secret unused), paste it into PlaylistRX, and tap **Connect Spotify Account**.

---

## Building & Signing (GitHub Distribution)

### Local Build
1. Copy `keystore.properties.example` to `keystore.properties` (gitignored) and point it to your `.jks` release keystore.
2. Run:
   ```bash
   ./gradlew testDebugUnitTest assembleDebug assembleRelease
   ```
   If `keystore.properties` and environment signing variables are absent, Gradle automatically falls back to debug signing so contributors can still compile.

### GitHub Actions Release Signing
`.github/workflows/build-release.yml` reads these repository secrets:
- `KEYSTORE_BASE64` — base64-encoded contents of your `playlistrx-release.jks`
- `KEYSTORE_PASSWORD`
- `KEY_ALIAS` (`playlistrx`)
- `KEY_PASSWORD`

> **Important:** Back up your local `keystore/playlistrx-release.jks` and `keystore.properties` securely! Future updates must be signed with the same key so Android allows in-place upgrades via the self-updater.

---

## Self-Updater Format (`Releases/manifest.json`)

PlaylistRX uses the same self-updater pattern as `rxdev-core` — always pulling from `gcfrxbots/PlaylistRX` with simple **Main** / **Dev** channel buttons, cache-busted manifest fetches, and strict SHA-256 verification.

To publish an update on `main` or `dev`:
1. Bump `versionCode` and `versionName` in `app/build.gradle.kts`.
2. Build the signed APK and copy it to `Releases/PlaylistRX.apk`.
3. Update `Releases/manifest.json` with the new `versionCode`, `versionName`, `downloadUrl`, `sizeBytes`, `notes`, and exact SHA-256 hash.
