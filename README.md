# PlaylistRX

An Android app rebuild of `PlaylistRX.py` designed to make you less sick of your music and avoid Spotify's crappy shuffle algorithm. The original Python script is still available in the root repo and at PlaylistRX_Python.

## What It Does

PlaylistRX only ever touches playlists that start with `[RX]`. It never edits any of your other playlists — it only reads them.

- **`[RX] Master`** — A collection of all of the songs from the selected playlists, shuffled, with some songs you're sick of removed.
- **`[RX] Radio`** — A collection of new and familiar music from new and familiar artists.
- **`[RX] Songs I Hear Too Much`** — Your playlist of songs you're sick of. PlaylistRX never adds or removes songs here (you curate it in Spotify) — it just reads it to lower those songs' odds.

## How the Weights Work

Songs in your personal playlists start with a weight of **10** (songs not in any of your personal playlists — excluding Discover Weekly and Spotify's auto-playlists — start at **9**). A song with a weight of 6 has a 60% chance of making it into Master.

Points get subtracted for songs in your top listened-to tracks, songs you put in **Songs I Hear Too Much** (add a song 2× or 3× for a bigger hit), and artists that show up too often there. Pretty much every number can be tweaked globally in Settings or overridden per playlist, and it runs automatically in the background on a schedule (default daily at 3:00 AM).

## Spotify Setup (BYOC)

Spotify limits personal developer apps to 5 users, so you just plug in your own free Client ID (no Client Secret needed — the app walks you through this too):

1. Open the [Spotify Developer Dashboard](https://developer.spotify.com/dashboard) (needs Spotify Premium) and click **Create app**.
2. Add this exact Redirect URI and click **Add**: `playlistrx://callback`
3. Check **Web API**, save the app, copy your **Client ID** from its Settings, and paste it into PlaylistRX to log in.

## Download

Grab the latest signed APK from [GitHub Releases](https://github.com/gcfrxbots/PlaylistRX/releases).

*(Original Python script notes are still in `README.txt`.)*
