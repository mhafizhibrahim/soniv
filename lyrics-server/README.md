# soniv lyrics proxy

A caching Cloudflare Worker written in Rust with [workers-rs](https://github.com/cloudflare/workers-rs).
It answers `POST /v2/lyrics` from its own memory, the location's edge cache or a KV namespace, and
on a miss asks a chain of **keyless public lyric sources** directly. No partner key, no
`lyrics.api.dacubeking.com`, no `lyrics.aerimusic.app`. On a miss it builds the same
`text/event-stream` body (`metadata`, `provider`, `done`) the app's `from_stream` parses, so the
desktop client needs no change.

The app still calls Unison's own public API for translations and romanization, and calls LRCLib
itself as a broad baseline; those aren't part of this worker.

It runs on the Workers **Free** plan with a KV namespace: no credit card or paid subscription is
needed. KV is included in Workers Free (100,000 reads, 1,000 writes, 1,000 deletes and 1,000 list
requests per day, 1 GB stored; limits reset daily at 00:00 UTC). A write to KV fails open: the
worker only logs it and still answers from the providers, so a busy day costs extra provider calls
rather than breaking lyrics.

It is a separate worker from the Jam relay (`server/`), so the two deploy and fail on their own.

## Lyric sources

`ask_providers` in `src/providers.rs` asks these in priority order, skipping slots already filled by
a higher-priority source (`Stream::add` fills each slot once, so a lower-priority source can't
overwrite a better one):

1. **[lrc.red](https://lrc.red)** (`GET /api/v1?q=...&duration=...&limit=50`, then
   `GET /s/*.ttml`): the ISRC-indexed TTML collection behind Better Lyrics' TTML provider, including
   per-word timing on many tracks. Because lrc.red matches the whole `q` string rather than separate
   title and artist fields, the worker tries the full query first, then the cleaned title alone and
   cleaned title + artist, and only accepts a hit whose title, artist and duration match (so a
   title-only search can't serve a cover). A word-synced TTML fills both `golyrics` (`BLyricsRich`)
   and `binimum` (`BinimumRich`); a line-only TTML fills only `binimum` (`BinimumSynced`) and leaves
   `golyrics` open for the next source to supply word-level timing. Credit: `LRC.RED` /
   `https://lrc.red`.
2. **[lrcmux](https://api.lrcmux.dev)** (`GET /get?title=...&artist=...&level=word&format=json`):
   word- or line-level lyrics from any of its sources (Deezer, KuGou, YouTube Music), converted to
   TTML and filling any `golyrics` / `binimum` slot lrc.red left empty, so a line-only lrc.red
   release doesn't block word-level lyrics. Plain (`level=none`) answers
   have no timestamps and are left to the app's LRCLib and YouTube plain sources. Credit comes from
   `meta.source` (`Deezer`, `KuGou`, etc.). Its public limit is 60 requests per minute per IP with
   up to 10 concurrent requests; `Retry-After` on a 429 is passed on (capped at 3600 seconds).
3. **[api.betterlyrics.org](https://api.betterlyrics.org)** keyless cache hits (`getLyrics`,
   `qq/getLyrics`, `kugou/getLyrics`): the public instance only answers when it already has the
   track cached (`X-Auth-Mode: cache`, `X-Cache-Status: HIT`); misses are 404/401 and are ignored.
   Its cache key includes album and duration, so all four fields are sent when known. A cached
   word-synced TTML can also fill `binimum` when `golyrics` already holds line-level lyrics.
   Credit:
   `Better Lyrics` / `https://better-lyrics.boidu.dev/`, plus `QQ Music` or `KuGou` where the cached
   payload names them.
4. **KuGou's public search/download endpoints** (`msearchcdn.kugou.com`, `krcs.kugou.com`): LRC
   text for the `kugou` slot (`LegatoSynced`). Credit: `KuGou` / `https://www.kugou.com`.
5. **QQ Music's public endpoint** (`u.y.qq.com/cgi-bin/musics.fcg`, `zzc` SHA-1 signature): QRC
   text for the `qq` slot (`PortatoRich`). `src/qrc.rs` decrypts QMC + DES + zlib, ported from the
   MIT-licensed [jixunmoe-go/qrc](https://github.com/jixunmoe-go/qrc). Credit: `QQ Music` /
   `https://y.qq.com`.

Every provider event carries `results.creditSource` and `results.creditUrl`; the app turns those
into a link to the actual source next to the lyrics. Attribution is required by lrc.red, lrcmux and
the Better Lyrics docs (`https://docs.betterlyrics.org/` asks for a link to
`https://better-lyrics.boidu.dev/`).

**User-Agent.** lrc.red and lrcmux ask for an identifying `User-Agent` with an app name, a link,
a contact address and (for lrc.red) a link back to `lrc.red`. `IDENTIFYING_USER_AGENT` in
`src/providers.rs` is:

```
soniv/lyrics-proxy-<version> (+https://github.com/mhafizhibrahim/soniv; ibrahimhafiz840@gmail.com; +https://lrc.red)
```

A fork should replace the contact address with its own. KuGou and QQ Music's public endpoints get
an ordinary browser `User-Agent` (`BROWSER_USER_AGENT`).

## Endpoints

- `GET /` is a plain-text health line.
- `POST /v2/lyrics` takes a form body (`application/x-www-form-urlencoded`, at most 4 KB, with a
  `Content-Length`: 411 without one, 413 over the limit): `videoId` (required, `[A-Za-z0-9_-]`,
  1 to 32 characters, else 400), and optionally `song`, `artist`, `duration`, `album` and
  `alwaysFetchMetadata`. Any other field (`token`, `unison`, `unisonKeyId`) is ignored. If a field
  is repeated, only its first value is used. `song`, `artist` and `album` are canonicalized (see
  below), and an empty `album` is left out. The answer carries an `x-cache` header (the app only
  logs it):
  - `mem-hit`: served from the memory of the worker isolate that took the request. Neither the
    edge cache, KV nor the providers are called. See "Memory cache" below.
  - `edge-hit`: served from this Cloudflare location's edge cache. Neither KV nor the providers
    are called. See "Edge cache" below.
  - `hit`: served from KV. The providers aren't called.
  - `miss`: fetched from the providers and stored: found lyrics in KV, the memory cache and the
    edge cache, a clean "no lyrics" in the memory cache only (see below).
  - `bypass`: fetched from the providers (or failed trying) and **not** stored anywhere, so asking
    again reaches the providers again. See below.
  - `limited`: an IP over the all-requests limit, or a miss from an IP over the miss limit. This is
    a 429 with `Retry-After`.
- `POST /invalidate` removes cached lyrics. See below.

What a `bypass` answer is:

| The providers answered | The worker answers |
|---|---|
| 200 with a clean stream that isn't safe to share (see below), or an unclean stream | 200, the stream |
| Every source answered 429 and no lyrics were found | 429 with the shortest `Retry-After` in seconds, capped at 3600 (60 if none sent a usable number) |
| No source answered (network failure) | 502 |

### What is cached

The value is the stream, gzipped (`pack` in `src/lib.rs`): lyrics markup shrinks to about a
fifth. The app gets the same bytes either way. Entries stored as plain text by older builds are
still read (`unpack` tells the two apart by gzip's first two bytes).

One stored entry per video and set of song details, under the key `v1:{videoId}:{digest}`. The
stored answer is a function of exactly what the worker asked the providers for, so the key and the
request are built from the same canonical values (`Details` in `src/lib.rs`):

- `song`, `artist`, `album`: trimmed, every run of whitespace or control characters collapsed
  to one ASCII space. The case is kept, because providers may be case-sensitive (the app sends
  the same case for the same track). An album that is empty after this is left out of the request
  and is empty in the key;
- `duration`: only plain ASCII digits (`[0-9]+`) count, with leading zeros stripped (`0215` is
  `215`). Any other spelling (`215.0`, `215.`, `+215`, `2.15e2`, spaces inside) is still used as
  sent (trimmed) when looking up lyrics, but its answer is never stored, so it can't land under
  the key of the normal spelling.

The digest is the lowercase hex SHA-256 of those canonical song, artist, album and duration
strings, joined by U+001F (which canonical text never contains). Providers pick lyrics by those
fields, not by video id, so if our key were the video alone, one client's wrong details for a
video would be served to everybody else. A request is a hit only when its canonical details match
an entry (so `Song` and `song` are two entries). The video id stays a readable prefix so
`/invalidate` can find every entry of a video.

A clean answer with lyrics is kept in KV for `CACHE_TTL_SECS` (at least 60 seconds). A clean
answer with no lyrics at all (a provider event with empty `synced`, `plain` and `lyrics`, or none)
**never goes to KV**: the app already keeps a "no lyrics" for 3 days on its own
(`src/lyrics_cache.rs`), and a write is the costliest storage operation. It never goes to the edge
cache either: it isn't in KV, so `/invalidate` couldn't find its edge copy. It is kept only in
the memory cache (below), for at most 30 minutes (`EMPTY_MEM_TTL_SECS`, and never longer than
`MEM_TTL_SECS`), so a burst of requests for the same song without lyrics reaches the providers
once per isolate. It is returned with `x-cache: miss` and logged as "miss, empty (memory cache)".
With `MEM_TTL_SECS=0` it is stored nowhere, returned with `x-cache: bypass` and logged as "miss,
empty (not stored)". The Spicy and Unison rules below apply to every cache, empty answers
included.

**Spicy lyrics expire at `fetchedAt` + 30 days.** Spicy Lyrics' terms don't allow keeping its
lyrics longer than that. The worker doesn't generate Spicy events, but cached streams from older
builds may contain one, so `store_ttl` in `src/lib.rs` still checks `results.fetchedAt`:

- no Spicy lyrics: the normal TTL;
- Spicy lyrics with a `fetchedAt`: the TTL is the smaller of the normal TTL and
  `fetchedAt + 30 days - now` (a `fetchedAt` in the future counts as now);
- nothing is stored (`x-cache: bypass`) when that leaves under 60 seconds, or when the Spicy
  lyrics have no usable `fetchedAt` (missing, null, not a positive whole number). The age is
  unknown then, so the safe choice is not to keep them.

The TTL is passed to KV as `expiration_ttl`, so KV removes the entry on its own. On a hit the
stored stream is checked again: if its Spicy lyrics are past `fetchedAt + 30 days` (or can't be
dated), the entry is deleted and the request is treated as a miss.

**Unison.** The worker never emits `unison` provider events: the app gets Unison lyrics from
Unison's own public API, not through this proxy. As a guard, an answer that has a `unison`
provider event anyway is returned with `x-cache: bypass` and never stored, and a stored one is
dropped on a hit.

An answer is stored only if the request carried what the providers need to find the right song
(`storable` in `src/lib.rs`):

- a `duration` of plain digits from 1 to 7200 seconds (`215`, or `0215`; not `215.0`). Without
  the song's length, line-synced sources are much less accurate. This is the same rule as the
  app's own cache, plus the plain-digits form;
- a `song` and an `artist` that aren't blank once canonicalized.

Otherwise the answer is still returned, with `x-cache: bypass`, and nothing is stored. (The
`metadata` event repeats the song details the client sent, so it can't be used to check them;
there is no such check.)

### Storage

Found lyrics are entries in a KV namespace (`LYRICS` in `wrangler.jsonc`), one per cache key.
Each entry is written with `expiration_ttl` set to its `CACHE_TTL_SECS` (cut to any Spicy
lyrics' 30 days), so KV deletes it when it expires and no lifecycle rule is needed. An entry
that is unreadable or past its Spicy expiry is deleted on a read and treated as a miss.

KV is eventually consistent: a write or a delete shows up at the location that made it
immediately, and at other locations after their cached copy times out (about 60 seconds by
default). Concurrent misses for the same video aren't coalesced: each one calls the providers,
and the last write wins. KV also allows only about one write per second to the same key; a
refused write is logged and costs the next request another miss.

### Memory cache

In front of everything sits a small cache in the memory of each worker isolate (`MemCache` in
`src/lib.rs`). It is free, needs no binding, and works on `*.workers.dev`, where the edge
cache does nothing. Cloudflare runs many isolates and starts and stops them as they like, so each
one has its own copy, starting empty.

- A request looks there first. An entry is served (`x-cache: mem-hit`) only if it hasn't expired
  and passes the same check as a KV hit (Spicy lyrics within `fetchedAt` + 30 days, no Unison);
  otherwise it is dropped and the request goes on to the edge cache.
- After an edge hit, a KV hit with lyrics, or a miss that was stored, the answer is kept there for
  `MEM_TTL_SECS` (default 1800, at most 86400), cut to what is left of any Spicy lyrics' 30 days,
  and for a "no lyrics" answer to at most 30 minutes. A copy taken from the edge cache never
  outlives the edge copy (it carries its expiry in an `x-lyrics-expires-at` header). Answers KV
  wouldn't keep (Unison, undatable or nearly expired Spicy) never go there.
- A request that was still looking things up when an `/invalidate` ran in the same isolate doesn't
  keep what it found (in memory, the edge cache or KV), since it may be the invalidated answer.
- Entries are kept gzipped like in KV, with no spare buffer room, and the whole cache holds at most
  16 MiB of keys and answers per isolate (isolates have 128 MiB). Past that, the least recently
  used entries are dropped. `MEM_TTL_SECS=0` turns it off.

### Edge cache

Between the memory cache and KV sits Cloudflare's free Cache API (`caches.default`), which each
location keeps on its own. It holds only GET URLs, so each cache key `v1:{videoId}:{digest}` gets
a made-up URL, `https://lyrics-cache.internal/v1/{videoId}/{digest}` (`edge_url` in `src/lib.rs`;
`.internal` never resolves, so it can't clash with a real site).

- A request looks there after a memory miss. A copy is served (`x-cache: edge-hit`) only if it
  passes the same check as a KV hit (Spicy lyrics within `fetchedAt` + 30 days, no Unison);
  otherwise it is deleted and the request goes on to KV. An edge hit costs no KV read.
- After a KV hit or a stored miss with lyrics, the answer is copied into the edge cache in
  the background, once the answer has gone out. The copy lives `EDGE_TTL_SECS` (default 3600,
  at most 86400), cut to what is left of any Spicy lyrics' 30 days. A "no lyrics" never goes there
  (see "What is cached"), and neither do answers KV wouldn't keep (Unison, undatable or nearly
  expired Spicy).
- The edge cache fails open: if it is missing, errors or doesn't store anything, the request
  goes on to KV as before. `EDGE_TTL_SECS=0` turns it off.
- The body served from the edge is the same text as from KV, with the same headers.

The Cache API does nothing on `*.workers.dev`: puts are dropped and every read is a miss, so
`edge-hit` never shows up there and the memory cache above is the only free layer. Serving the
worker from a custom domain turns the edge cache on.

### Consistency

- The memory cache is per isolate: an `/invalidate` only clears the isolate it lands on, and
  other isolates (at that location and elsewhere) may serve an invalidated answer for up to
  `MEM_TTL_SECS` (30 minutes by default). A copy taken from an edge copy expires with it, so
  together the two caches still serve an invalidated answer for at most the longer of the two
  TTLs. Spicy expiry is exact here too.
- The edge cache is per location: each location fills its own on its first KV hit, and an
  `/invalidate` only deletes the copies in the location it lands on (the Cache API has no
  worldwide delete). Other locations may serve an invalidated answer for up to `EDGE_TTL_SECS`
  (1 hour by default). Spicy expiry is still exact everywhere, because every edge hit is checked
  against `fetchedAt` + 30 days.
- KV is eventually consistent: a delete may still be served for about a minute (or more) from a
  location whose cached copy hasn't timed out.
- The rate limiter is per Cloudflare location and approximate, not a global count. Without
  a `cf-connecting-ip` header (Cloudflare sets it in production) the limiter is skipped.

### Invalidation

`POST /invalidate` clears cached lyrics by video id. There is no upstream operator sending
callbacks anymore; call it yourself (with the bearer secret) after clearing a bad cache entry:

```
POST /invalidate
Authorization: Bearer <INVALIDATE_SECRET>
Content-Type: application/json

{"videoIds": ["dQw4w9WgXcQ", "..."]}
```

- Auth: `Authorization: Bearer <secret>`, compared in constant time. A wrong or missing
  secret is 403 `{"success": false, "error": "Unauthorized"}`. With `INVALIDATE_SECRET` unset
  the endpoint stays shut.
- Body: a JSON object whose `videoIds` is an array of at most 500 entries, else 400
  `{"success": false, "error": "videoIds must be an array of at most 500 ids"}`. Entries that
  aren't valid ids (`[A-Za-z0-9_-]{1,64}`) are skipped, not an error, and repeated ids count
  once. A missing `Content-Length` is 411 and a body over 64 KB is 413, both as JSON
  `{"success": false, "error": "..."}`.
- Answer: 200 `{"success": true, "invalidated": N}`, where N is the number of distinct valid
  ids in the request (it doesn't say whether anything was cached). A video with nothing cached
  counts as done. The answer is a 2xx only when every id was handled.
- Every entry of a video is deleted: for each id the worker lists KV's keys with the prefix
  `v1:{videoId}:` (following the list cursor to the end) and deletes them, 50 at a time. Every
  memory entry of the videos (keys starting `v1:{videoId}:`, "no lyrics" answers that never were
  in KV included) is dropped too, but only in the isolate the call landed on. Before the answer,
  the edge copies of all those keys are deleted, but only in the location the call landed on;
  only found lyrics are ever in the edge cache, and those are in KV, so every one there is found.
  The memory is cleared again after the stored copies and the edge copies are deleted, and requests
  that were already under way in this isolate don't store what they found, so they can't put an
  invalidated answer back. The edge deletes don't count against the operation budget below and
  never change the answer.
- If a list or delete fails, or the call runs out of storage operations (below), the answer is 502
  `{"success": false, "invalidated": <ids fully done>}`. Resend the whole batch: deletes are
  idempotent, and ids already done cost only one list call, so a retry gets further.

The worker stops at 1000 storage operations (every list page and every delete) per invocation.
That is KV's own cap, so `/invalidate` stops there and reports a partial result rather than
failing the whole call. A full 100-id batch costs 100 list calls plus one delete per cached
entry (typically 1 to 3 per video, so 200 to 400 operations), so it fits. A batch that needs
more answers 502 with the ids it finished, and a retry completes the rest. Batches of 500 ids
are accepted but only fit when videos have about one entry each.

## Limits and privacy

There are two per-IP limits (per location, approximately), both through the Workers
[Rate Limiting](https://developers.cloudflare.com/workers/runtime-apis/bindings/rate-limit/)
bindings in `wrangler.jsonc` (change the numbers there; each needs its own `namespace_id`, and
`period` must be 10 or 60):

- `ALL_LIMIT`: 300 per 60 seconds on every `POST /v2/lyrics`, hits included, so one machine
  can't flood cheap cache hits and run up Worker and storage usage. It is checked first,
  before the body is read and before any store, so a limited request costs no read.
- `MISS_LIMIT`: 60 per 60 seconds on cache misses, the only requests that call the public
  providers. lrcmux itself allows 60 requests per minute per IP, so keep this at or below 60
  unless you know what you're asking for.

If either limiter itself errors, the request is allowed and a fixed line is logged (never the
IP), so a limiter outage never turns into a 5xx the app would read as "proxy down".

Over either limit the answer is 429 with `Retry-After: 60` and `x-cache: limited`. A 429 from
all public providers is passed on with their shortest `Retry-After`. `GET /` and
`POST /invalidate` aren't limited: the first is a static string, the second needs the bearer
secret.

The worker never logs IPs, video ids or song names. It logs only the outcome of each request
(`mem hit`, `edge hit`, `hit`, `miss`, `bypass`, `limited`, `error`). `/invalidate` also logs
counts (never ids). `wrangler.jsonc` also turns off Cloudflare's automatic per-request
invocation logs (`observability.logs.invocation_logs`), which record request metadata; the
worker's own console logs stay on.

## Configuration

Variables (in `wrangler.jsonc`):

| Name | Default | Meaning |
|---|---|---|
| `CACHE_TTL_SECS` | `2592000` (30 days) | How long KV keeps found lyrics (`expiration_ttl`, minimum 60 seconds). |
| `MEM_TTL_SECS` | `1800` (30 minutes) | How long each isolate keeps an answer in its own memory, at most `86400`. `0` turns the memory cache off. It is also how long other isolates may still serve an invalidated answer. |
| `EDGE_TTL_SECS` | `3600` (1 hour) | How long each location's edge cache keeps a copy of found lyrics, at most `86400`. `0` turns the edge cache off. It is also how long other locations may still serve an invalidated answer. |

A `CACHE_TTL_SECS` under 60 is raised to 60. A confirmed "no
lyrics" is never stored in KV (`EMPTY_TTL_SECS` is gone) or the edge cache; the memory cache keeps
it for at most 30 minutes.

Secrets:

| Name | Meaning |
|---|---|
| `INVALIDATE_SECRET` | A random bearer secret for `POST /invalidate`. Optional: leave it unset to disable invalidation. |

No API key is needed. The sources in `src/providers.rs` are all public and keyless; do not add
`lyrics.api.dacubeking.com` or `lyrics.aerimusic.app` here.

## Deploy (going live)

You need Rust with the `wasm32-unknown-unknown` target (`rustup target add wasm32-unknown-unknown`)
and Node (for `npx`). Wrangler runs the build for you through `worker-build`.

```sh
cd lyrics-server
npx wrangler login                            # once
npx wrangler kv namespace create soniv-lyrics  # put the returned id in wrangler.jsonc
npx wrangler secret put INVALIDATE_SECRET      # optional: enables POST /invalidate
npx wrangler deploy
```

A fork deploying its own copy picks its own namespace name and id, changes `IDENTIFYING_USER_AGENT`
to its own contact address, and removes or changes the `routes` entry before deploying.

The worker (`soniv-lyrics`) comes up at `https://soniv-lyrics.<your-subdomain>.workers.dev`.

The production deploy also answers at the custom domain `lyrics.soniv.my.id` (the `routes`
entry in `wrangler.jsonc`), which is the address the app uses. Custom domains are required for
the edge cache to work; on `workers.dev` only the memory cache and KV answer.

## Develop and test

Unit tests cover the pure logic (cache key and canonical details, video ids, clean and empty
streams, which answers may be stored and that empty ones reach neither KV nor the edge cache, when
a stored object expires, packing and unpacking, Spicy expiry, Unison, the memory cache (hits,
expiry, byte accounting with no spare capacity, least-recently-used eviction, per-video
invalidation, and that a fill begun before an invalidation is ignored), the edge cache's URLs and
lifetimes, provider wrapping and credits, QQ Music's signing and QRC decryption, the invalidate
body, form re-encoding) and run natively. The edge cache and KV calls themselves only run in the
Workers runtime, so try those with `wrangler dev` below:

```sh
cargo test
cargo clippy --all-targets -- -D warnings
```

To try the whole worker locally, with no account, put an optional `INVALIDATE_SECRET` in
`.dev.vars` (it is gitignored) and start wrangler (the rate limit bindings work locally too):

```
INVALIDATE_SECRET=adminpw
```

```sh
npx wrangler dev --local --port 8799
curl -i -d "videoId=abc123&song=Blinding+Lights&artist=The+Weeknd&duration=200" http://127.0.0.1:8799/v2/lyrics
curl -i -d "videoId=abc123&song=++Blinding%20%20Lights&artist=The+Weeknd&duration=0200" http://127.0.0.1:8799/v2/lyrics  # x-cache: mem-hit (same canonical details)
curl -i -d "videoId=abc123&song=blinding+lights&artist=The+Weeknd&duration=200" http://127.0.0.1:8799/v2/lyrics  # x-cache: miss (case differs, so its own entry)
curl -i -d "videoId=abc123&song=Blinding+Lights&artist=The+Weeknd&duration=2.15e2" http://127.0.0.1:8799/v2/lyrics  # x-cache: bypass, never stored
curl -i -X POST -H "authorization: Bearer adminpw" -d '{"videoIds":["abc123"]}' http://127.0.0.1:8799/invalidate
# 200 {"success":true,"invalidated":1}; all the entries of the video are gone
curl -i -X POST -H "authorization: Bearer wrong" -d '{"videoIds":["abc123"]}' http://127.0.0.1:8799/invalidate   # 403
```

For the answer to be stored, the request needs a `song`, an `artist` and a plain-digits
`duration` from 1 to 7200, and the answer needs lyrics; otherwise the answer is `x-cache: bypass`.
With `MEM_TTL_SECS=0` in `.dev.vars` a repeat is an `edge-hit` instead of a `mem-hit`, and with
`EDGE_TTL_SECS=0` as well, a KV `hit`. A song the providers answer without lyrics is a `miss`
that leaves KV empty, and its repeat a `mem-hit`. The limits apply locally too (300 requests
and 60 misses per minute), so a script that sends hundreds of requests gets `x-cache: limited`.

The local KV namespace lives in `.wrangler/`, which is also gitignored.
