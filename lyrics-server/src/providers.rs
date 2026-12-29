//! Keyless public lyrics sources that stand in for the Better Lyrics API key.
//!
//! Each source is asked only for the provider slots not already filled by a higher-priority one,
//! and the answer is emitted as the same SSE stream (`metadata`, `provider`, `done`) that
//! `src/lib.rs` caches and the app's `from_stream` parses. Attribution is sent in
//! `results.creditSource` / `results.creditUrl` so the app can link to the real source.
//!
//! The chain: [lrc.red](https://lrc.red) (ISRC-indexed TTML, the same root source Better Lyrics
//! uses) -> [lrcmux](https://api.lrcmux.dev) (Deezer, KuGou and YouTube Music, word or line
//! timing) -> keyless cache hits on [api.betterlyrics.org](https://api.betterlyrics.org) -> direct
//! KuGou LRC and QQ Music QRC.

use crate::qrc::decode_qrc_hex;
use crate::Details;
use base64::Engine;
use serde_json::{json, Value};
use sha1::{Digest, Sha1};
use std::collections::HashSet;
use worker::*;

/// lrc.red and lrcmux ask for an identifying `User-Agent` with an app name, a link and a
/// contact address. lrc.red also asks for a link back to it.
const IDENTIFYING_USER_AGENT: &str = concat!(
    "soniv/lyrics-proxy-",
    env!("CARGO_PKG_VERSION"),
    " (+https://github.com/mhafizhibrahim/soniv; ibrahimhafiz840@gmail.com; +https://lrc.red)"
);
/// KuGou and QQ Music's own public endpoints expect an ordinary browser client.
const BROWSER_USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36";

const LRC_RED: &str = "https://lrc.red";
const LRCMUX: &str = "https://api.lrcmux.dev";
const BL_PUBLIC: &str = "https://api.betterlyrics.org";
const QQ_ORIGIN: &str = "https://y.qq.com";
const KUGOUSONG_ORIGIN: &str = "https://www.kugou.com";

/// What the providers answered.
pub enum Answer {
    /// A complete SSE stream, including a clean "no lyrics" (metadata + done).
    Stream(String),
    /// Every source that answered did so with 429, and no lyrics were found.
    RateLimited(Option<String>),
}

/// State shared across the adapters of one request.
struct State {
    /// Any provider answered with a 2xx (so the worker has a real "no lyrics" answer).
    answered: bool,
    /// The smallest `Retry-After` from a 429, if any.
    retry_after: Option<String>,
}

impl State {
    fn note(&mut self, result: &FetchResult) {
        if (200..300).contains(&result.status) {
            self.answered = true;
        }
        if result.status == 429 {
            let wait = result.retry_after.as_deref().and_then(|v| v.trim().parse::<u64>().ok());
            let keep = match (self.retry_after.as_deref().and_then(|v| v.parse::<u64>().ok()), wait) {
                (Some(old), Some(new)) => new < old,
                (None, Some(_)) => true,
                _ => false,
            };
            if keep {
                self.retry_after = result.retry_after.clone();
            }
        }
    }
}

/// One provider's HTTP answer.
struct FetchResult {
    status: u16,
    body: String,
    retry_after: Option<String>,
}

/// Asks the keyless sources for `details`, in priority order. A clean "no lyrics" stream means
/// at least one source answered and had nothing; `RateLimited` means every source that responded
/// did so with 429, including the shortest `Retry-After`.
pub async fn ask_providers(details: &Details) -> Answer {
    let mut stream = Stream::new(details);
    let mut state = State { answered: false, retry_after: None };

    ask_lrc_red(details, &mut stream, &mut state).await;
    if !stream.has("golyrics") || !stream.has("binimum") {
        ask_lrcmux(details, &mut stream, &mut state).await;
    }
    ask_bl_cache(details, &mut stream, &mut state).await;
    if !stream.has("kugou") {
        ask_kugou(details, &mut stream, &mut state).await;
    }
    if !stream.has("qq") {
        ask_qq(details, &mut stream, &mut state).await;
    }

    if state.answered {
        Answer::Stream(stream.finish())
    } else {
        Answer::RateLimited(state.retry_after)
    }
}

// ------------------------------------------------------------------------- SSE stream

/// Builds the SSE answer in the shape of the Better Lyrics `/v2/lyrics` stream.
struct Stream {
    slots: HashSet<&'static str>,
    body: String,
}

impl Stream {
    fn new(details: &Details) -> Stream {
        let mut meta = json!({});
        if let Some(song) = &details.song {
            meta["song"] = json!(song);
        }
        if let Some(artist) = &details.artist {
            meta["artist"] = json!(artist);
        }
        if let Some(duration) = &details.duration {
            meta["duration"] = json!(duration);
        }
        let mut body = String::new();
        event(&mut body, "metadata", &meta);
        Stream { slots: HashSet::new(), body }
    }

    /// Adds one provider event, unless a higher-priority source already filled that slot.
    /// `from_stream` keeps the last event per `Provider`, so filling a slot once avoids having a
    /// lower-priority source overwrite a better one.
    fn add(&mut self, slot: &'static str, provider: &str, results: Value) -> bool {
        if !self.slots.insert(slot) {
            return false;
        }
        event(&mut self.body, "provider", &json!({ "provider": provider, "results": results }));
        true
    }

    fn has(&self, slot: &str) -> bool {
        self.slots.contains(slot)
    }

    fn finish(mut self) -> String {
        event(&mut self.body, "done", &json!({}));
        self.body
    }
}

fn event(out: &mut String, name: &str, data: &Value) {
    use std::fmt::Write;
    let _ = writeln!(out, "event: {name}\ndata: {}\n", serde_json::to_string(data).unwrap_or_default());
}

fn credit(results: &mut Value, source: &str, url: &str) {
    results["creditSource"] = json!(source);
    results["creditUrl"] = json!(url);
}

/// The `results.lyrics` string the app expects for `qq` and `kugou`: a JSON string wrapping
/// the lyrics text.
fn wrapped_lyrics(text: &str) -> String {
    serde_json::to_string(&json!({ "lyrics": text })).unwrap_or_default()
}

// ------------------------------------------------------------------------- HTTP

async fn fetch(url: &str, method: Method, user_agent: &str, headers: &[(&str, &str)], body: Option<String>) -> Result<FetchResult> {
    let h = Headers::new();
    h.set("user-agent", user_agent)?;
    for &(name, value) in headers {
        h.set(name, value)?;
    }
    let mut init = RequestInit::new();
    init.with_method(method).with_headers(h);
    if let Some(body) = body {
        init.with_body(Some(body.into()));
    }
    let mut resp = Fetch::Request(Request::new_with_init(url, &init)?).send().await?;
    let status = resp.status_code();
    let retry_after = resp.headers().get("retry-after")?;
    let body = resp.text().await?;
    Ok(FetchResult { status, body, retry_after })
}

async fn get(url: &str, user_agent: &str) -> Result<FetchResult> {
    fetch(url, Method::Get, user_agent, &[], None).await
}

fn query(pairs: &[(&'static str, &str)]) -> String {
    worker::url::form_urlencoded::Serializer::new(String::new()).extend_pairs(pairs.iter().copied()).finish()
}

fn query_encoded(pairs: &[(&'static str, String)]) -> String {
    worker::url::form_urlencoded::Serializer::new(String::new()).extend_pairs(pairs.iter().map(|(k, v)| (*k, v.as_str()))).finish()
}

fn parse_json(body: &str) -> Option<Value> {
    serde_json::from_str(body).ok()
}

fn song_query(details: &Details) -> String {
    match (&details.song, &details.artist) {
        (Some(s), Some(a)) => format!("{s} {a}"),
        (Some(s), None) => s.clone(),
        (None, Some(a)) => a.clone(),
        (None, None) => String::new(),
    }
}

// ------------------------------------------------------------------------- lrc.red

/// lrc.red's ISRC-indexed TTML: the root source behind Better Lyrics' TTML provider.
/// One TTML release fills both `golyrics` (Better Lyrics rich/synced) and `binimum`
/// (BiniLyrics rich/synced), with a link back to lrc.red on each.
///
/// lrc.red matches the whole `q` string rather than treating it as separate title and artist
/// fields, so `"Gurenge LiSA"` can return nothing while `"Gurenge"` has the right release among
/// its hits. Try the full query first, then the cleaned title alone (and cleaned title + artist),
/// and only accept a hit that passes the artist/title/duration gate.
async fn ask_lrc_red(details: &Details, stream: &mut Stream, state: &mut State) {
    let duration = details.duration.as_deref().filter(|d| d.bytes().all(|b| b.is_ascii_digit()));
    for q in lrc_red_queries(details) {
        let mut pairs: Vec<(&'static str, &str)> = vec![("q", &q), ("limit", "50")];
        if let Some(d) = duration {
            pairs.push(("duration", d));
        }
        let Ok(answer) = get(&format!("{LRC_RED}/api/v1?{}", query(&pairs)), IDENTIFYING_USER_AGENT).await else { continue };
        state.note(&answer);
        if answer.status != 200 {
            continue;
        }
        let Some(results) = parse_json(&answer.body).and_then(|v| v["results"].as_array().cloned()) else { continue };
        let Some(best) = pick_lrc_red(&results, details) else { continue };
        let Some(url) = best["lyricsUrl"].as_str().filter(|u| u.starts_with("https://lrc.red/s/")).map(str::to_owned) else { continue };
        let Ok(ttml) = get(&url, IDENTIFYING_USER_AGENT).await else { continue };
        state.note(&ttml);
        if ttml.status != 200 || !valid_ttml(&ttml.body) {
            continue;
        }
        add_lrc_red_ttml(stream, &ttml.body);
        return;
    }
}

/// One lrc.red TTML release fills `binimum` and, when it carries word spans, `golyrics` too.
/// A line-only release leaves `golyrics` open so lrcmux can answer with word-level timing
/// instead of both slots being taken by line-synced lyrics.
fn add_lrc_red_ttml(stream: &mut Stream, ttml: &str) {
    let word = ttml_word_synced(ttml);
    let mut base = json!({ "lyrics": ttml });
    credit(&mut base, "LRC.RED", LRC_RED);
    if word {
        stream.add("golyrics", "golyrics", base.clone());
    }
    let mut bini = base;
    bini["timingType"] = json!(if word { "syllable" } else { "line" });
    stream.add("binimum", "binimum", bini);
}

/// Search strings to try, most specific first, without repeats.
fn lrc_red_queries(details: &Details) -> Vec<String> {
    let Some(song) = details.song.as_deref().filter(|s| !s.is_empty()) else { return Vec::new() };
    let artist = details.artist.as_deref().filter(|a| !a.is_empty());
    let clean = clean_title(song);
    let mut out = Vec::new();
    let mut push = |q: String| {
        if !q.is_empty() && !out.contains(&q) {
            out.push(q);
        }
    };
    match artist {
        Some(a) => {
            push(song_query(details));
            push(clean.clone());
            push(format!("{clean} {}", clean_artist(a)));
        }
        None => {
            push(song.to_owned());
            push(clean);
        }
    }
    out
}

/// A video title without the parts that only describe the upload ("(Official Video)", "[4K]",
/// "| Lyric Video", "Official Audio" at the end), and without a "(feat. …)" guest credit.
fn clean_title(title: &str) -> String {
    const VIDEO_WORDS: &[&str] = &[
        "official", "video", "music", "lyric", "lyrics", "lyrical", "audio", "visualizer", "visualiser",
        "hd", "4k", "hq", "mv", "clip", "videoclip", "officiel", "full", "song", "with",
    ];
    const TRAILING: &[&str] = &[
        "official music video", "official lyric video", "official video", "official audio",
        "official visualizer", "music video", "lyric video", "lyrical video", "video song", "full video", "topic",
    ];
    let words = |s: &str| s.to_lowercase().chars().filter(|c| c.is_alphanumeric()).collect::<String>();
    let mut t = title.split(" | ").next().unwrap_or(title).to_owned();
    // Bracketed parts only about the video or its featured guests ("(Live)" stays).
    let mut out = String::new();
    let mut rest = t.as_str();
    while let Some(open) = rest.find(['(', '[']) {
        let close = if rest[open..].starts_with('(') { ')' } else { ']' };
        let Some(len) = rest[open..].find(close) else { break };
        let inner = &rest[open + 1..open + len];
        out.push_str(&rest[..open]);
        let inner_words = inner.to_lowercase();
        let video_only = inner_words.split(|c: char| !c.is_alphanumeric()).filter(|w| !w.is_empty()).all(|w| VIDEO_WORDS.contains(&w));
        let inner_norm = words(inner);
        let guest = ["feat", "ft", "featuring", "with", "prod"].iter().any(|w| inner_norm.starts_with(w));
        if !(video_only || guest) {
            out.push_str(&rest[open..=open + len]);
        }
        rest = &rest[open + len + 1..];
    }
    out.push_str(rest);
    t = out.trim().to_owned();
    while let Some(end) = TRAILING.iter().find(|p| t.len() >= p.len() && t.is_char_boundary(t.len() - p.len()) && t[t.len() - p.len()..].eq_ignore_ascii_case(p)) {
        let cut = t[..t.len() - end.len()].trim_end();
        // Only cut a trailing phrase after a separator, so "Top of the World" isn't cut on "world".
        if !cut.is_empty() && (cut.ends_with(')') || cut.ends_with(']') || cut.ends_with('-') || cut.ends_with('|') || cut.chars().last().is_some_and(char::is_whitespace)) {
            t = cut.trim_end_matches(['-', '|']).trim().to_owned();
        } else {
            break;
        }
    }
    if t.is_empty() { title.trim().to_owned() } else { t }
}

/// "Artist - Topic" (a YouTube channel name) -> "Artist".
fn clean_artist(artist: &str) -> String {
    let cut = artist.trim();
    let without_topic = cut.rsplit_once(" - ").filter(|(_, tail)| tail.trim().eq_ignore_ascii_case("topic")).map_or(cut, |(head, _)| head);
    let trimmed = without_topic.trim();
    if trimmed.is_empty() { cut.to_owned() } else { trimmed.to_owned() }
}

fn norm_name(s: &str) -> String {
    s.chars().filter(|c| c.is_alphanumeric()).flat_map(char::to_lowercase).collect()
}

/// Whether two names may be the same release, ignoring punctuation, case and width.
/// Rejects short substrings ("a" in "Adele") so a title-only search can't grab a cover.
fn names_match(wanted: &str, found: &str) -> bool {
    let (w, f) = (norm_name(wanted), norm_name(found));
    if w.is_empty() || f.is_empty() {
        return false;
    }
    w == f || (w.len() >= 4 && f.len() >= 4 && (w.contains(&f) || f.contains(&w)))
}

fn artist_matches(wanted: &str, found: &str) -> bool {
    // lrc.red joins several artists as "A, B & C"; any one of them may be the wanted artist.
    let found_norm = norm_name(found);
    let separators = [",", "&", "/", ";", "|", " featuring ", " ft. ", " feat. "];
    let mut parts = vec![found.to_owned()];
    for sep in separators {
        parts = parts.into_iter().flat_map(|p| p.split(sep).map(str::to_owned).collect::<Vec<_>>()).collect();
    }
    let wanted_parts = wanted.split(',').map(str::trim).filter(|s| !s.is_empty());
    wanted_parts.into_iter().any(|w| {
        let w = norm_name(w);
        parts.iter().any(|p| names_match(&w, p)) || (!w.is_empty() && w.len() >= 4 && found_norm.contains(&w))
    })
}

/// Only accept an lrc.red hit that is really this song: same title and same artist, with a
/// duration in the same ballpark. Without this a title-only query could serve a cover or a
/// different song's lyrics. Duration is a loose sanity bound and a scoring signal, not a strict
/// cutoff: YouTube uploads and edits commonly differ by tens of seconds from the ISRC release.
fn lrc_red_acceptable(r: &Value, details: &Details) -> bool {
    if !r["lyricsUrl"].as_str().is_some_and(|u| u.starts_with("https://lrc.red/s/")) {
        return false;
    }
    let title = details.song.as_deref().map(clean_title);
    if !title.as_deref().zip(r["track_name"].as_str()).is_some_and(|(s, f)| names_match(s, f)) {
        return false;
    }
    if let Some(artist) = details.artist.as_deref().filter(|a| !a.is_empty()) {
        if !r["artist_name"].as_str().is_some_and(|f| artist_matches(&clean_artist(artist), f)) {
            return false;
        }
    }
    if let (Some(t), Some(d)) = (details.duration.as_deref().and_then(|d| d.parse::<i64>().ok()), r["duration"].as_i64()) {
        if (d - t).abs() > 90 {
            return false;
        }
    }
    true
}

/// Best acceptable lrc.red search hit: word-level first, then title/artist and duration match.
fn pick_lrc_red<'a>(results: &'a [Value], details: &Details) -> Option<&'a Value> {
    let target = details.duration.as_deref().and_then(|d| d.parse::<i64>().ok());
    let song = details.song.as_deref().map(|s| norm_name(&clean_title(s)));
    let artist = details.artist.as_deref().map(|a| norm_name(&clean_artist(a)));
    results
        .iter()
        .filter(|r| lrc_red_acceptable(r, details))
        .max_by_key(|r| {
            let mut score = if r["timing_type"].as_str() == Some("word") { 1000 } else { 0 };
            if let (Some(s), Some(name)) = (&song, r["track_name"].as_str()) {
                let name = norm_name(name);
                if &name == s { score += 40 } else if name.contains(s) || s.contains(&name) { score += 20 }
            }
            if let (Some(a), Some(name)) = (&artist, r["artist_name"].as_str()) {
                let name = norm_name(name);
                if &name == a { score += 30 } else if name.contains(a) || a.contains(&name) { score += 15 }
            }
            if let (Some(t), Some(d)) = (target, r["duration"].as_i64()) {
                score += 100 - (d - t).abs().min(100);
            }
            score
        })
}

fn valid_ttml(text: &str) -> bool {
    text.contains("<tt") && text.contains("<p ") && text.contains("begin=")
}

/// Whether a TTML release carries per-word spans (rather than line timestamps only).
fn ttml_word_synced(ttml: &str) -> bool {
    if ttml.contains("timing=\"Word\"") || ttml.contains("timing='Word'") {
        return true;
    }
    ttml.split("<p ").skip(1).any(|part| {
        let line = part.split("</p>").next().unwrap_or("");
        line.contains("<span") && line.contains("begin=")
    })
}

// ------------------------------------------------------------------------- lrcmux

/// lrcmux's Deezer / KuGou / YouTube Music lyrics, converted to TTML so the app reads them
/// as timed lines with individual word spans when available. `level=word` is the highest level
/// accepted, not strict, so lrcmux falls back to line timing on its own. A plain (`none`) answer
/// is left for the app's own LRCLib and YouTube plain sources rather than faking timestamps.
async fn ask_lrcmux(details: &Details, stream: &mut Stream, state: &mut State) {
    let (Some(title), Some(artist)) = (details.song.as_deref(), details.artist.as_deref()) else { return };
    let mut pairs: Vec<(&'static str, &str)> = vec![("title", title), ("artist", artist), ("level", "word"), ("format", "json")];
    if let Some(d) = details.duration.as_deref() {
        pairs.push(("duration", d));
    }
    let url = format!("{LRCMUX}/get?{}", query(&pairs));
    let Ok(answer) = get(&url, IDENTIFYING_USER_AGENT).await else { return };
    state.note(&answer);
    if answer.status != 200 {
        return;
    }
    let Some(root) = parse_json(&answer.body) else { return };
    if !matches!(root["meta"]["level"].as_str(), Some("word" | "line")) {
        return;
    }
    let (source, url) = lrcmux_source(&root);
    let Some(lines) = root["lines"].as_array() else { return };
    let Some(ttml) = lrcmux_ttml(lines) else { return };
    let mut base = json!({ "lyrics": ttml });
    credit(&mut base, source, &url);
    if !stream.add("golyrics", "golyrics", base.clone()) {
        base["timingType"] = json!(if root["meta"]["level"] == "word" { "syllable" } else { "line" });
        stream.add("binimum", "binimum", base);
    }
}

/// The real source lrcmux picked for this song, used for attribution.
fn lrcmux_source(root: &Value) -> (&str, String) {
    match root["meta"]["source"]["url"].as_str().filter(|u| u.starts_with("https://")) {
        Some(url) => (root["meta"]["source"]["name"].as_str().unwrap_or("lrcmux"), url.to_owned()),
        None => ("Deezer", "https://www.deezer.com".to_owned()),
    }
}

/// lrcmux millisecond `lines` -> Apple-style TTML with a `<span>` per word.
fn lrcmux_ttml(lines: &[Value]) -> Option<String> {
    let mut out = String::from("<tt xmlns=\"http://www.w3.org/ns/ttml\" xml:lang=\"und\"><body><div>");
    let mut count = 0;
    for line in lines {
        let Some(text) = line["text"].as_str().filter(|s| !s.trim().is_empty()) else { continue };
        // Plain answers have no timestamps at all: don't turn them into zero-time lines.
        let start = line["start"].as_i64()?;
        let end = line["end"].as_i64().unwrap_or(start).max(start);
        out.push_str(&format!("<p begin=\"{}\" end=\"{}\">", secs(start), secs(end)));
        if let Some(words) = line["words"].as_array().filter(|w| !w.is_empty()) {
            for word in words {
                let Some(t) = word["text"].as_str().filter(|s| !s.is_empty()) else { continue };
                let b = word["start"].as_i64().unwrap_or(start);
                let e = word["end"].as_i64().unwrap_or(end).max(b);
                out.push_str(&format!("<span begin=\"{}\" end=\"{}\">{}</span>", secs(b), secs(e), xml_escape(t)));
            }
        } else {
            out.push_str(&xml_escape(text));
        }
        out.push_str("</p>");
        count += 1;
        if count >= 300 {
            break;
        }
    }
    (count > 0).then(|| {
        out.push_str("</div></body></tt>");
        out
    })
}

fn secs(ms: i64) -> String {
    format!("{:.3}s", ms.max(0) as f64 / 1000.0)
}

fn xml_escape(text: &str) -> String {
    text.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;")
}

// ------------------------------------------------------------------------- betterlyrics.org cache

/// Keyless cache hits on `api.betterlyrics.org` (`X-Auth-Mode: cache`). Its cache key includes
/// album and duration, so send all four fields when known. A miss is 401 and simply leaves that
/// slot for the direct adapters below.
async fn ask_bl_cache(details: &Details, stream: &mut Stream, state: &mut State) {
    let (Some(song), Some(artist)) = (details.song.as_deref(), details.artist.as_deref()) else { return };
    let mut pairs = vec![("s", song.to_owned()), ("a", artist.to_owned())];
    if let Some(album) = &details.album {
        pairs.push(("al", album.clone()));
    }
    if let Some(duration) = details.duration.as_deref().filter(|d| d.bytes().all(|b| b.is_ascii_digit())) {
        pairs.push(("d", duration.to_owned()));
    }
    let qs = query_encoded(&pairs);
    if !stream.has("golyrics") || !stream.has("binimum") {
        if let Some(root) = bl_cache_get(&format!("{BL_PUBLIC}/getLyrics?{qs}"), state).await {
            if let Some(ttml) = root["ttml"].as_str() {
                add_bl_cache_ttml(stream, ttml);
            }
        }
    }
    if !stream.has("qq") {
        if let Some(root) = bl_cache_get(&format!("{BL_PUBLIC}/qq/getLyrics?{qs}"), state).await {
            if let Some(content) = root["lyrics"].as_str() {
                let mut results = json!({ "lyrics": wrapped_lyrics(content) });
                credit(&mut results, "QQ Music", QQ_ORIGIN);
                stream.add("qq", "qq", results);
            }
        }
    }
    if !stream.has("kugou") {
        if let Some(root) = bl_cache_get(&format!("{BL_PUBLIC}/kugou/getLyrics?{qs}"), state).await {
            if let Some(content) = root["lyrics"].as_str() {
                let mut results = json!({ "lyrics": wrapped_lyrics(content) });
                credit(&mut results, "KuGou", KUGOUSONG_ORIGIN);
                stream.add("kugou", "kugou", results);
            }
        }
    }
}

/// Puts a cached TTML into `golyrics` when it's still open; if lrcmux filled that slot with
/// line-level lyrics, a word-synced cached release can still supply `binimum` with word timing.
fn add_bl_cache_ttml(stream: &mut Stream, ttml: &str) {
    let mut results = json!({ "lyrics": ttml });
    credit(&mut results, "Better Lyrics", "https://better-lyrics.boidu.dev/");
    if stream.has("golyrics") {
        results["timingType"] = json!(if ttml_word_synced(ttml) { "syllable" } else { "line" });
        stream.add("binimum", "binimum", results);
    } else {
        stream.add("golyrics", "golyrics", results);
    }
}

async fn bl_cache_get(url: &str, state: &mut State) -> Option<Value> {
    let answer = get(url, IDENTIFYING_USER_AGENT).await.ok()?;
    state.note(&answer);
    (answer.status == 200).then(|| parse_json(&answer.body)).flatten()
}

// ------------------------------------------------------------------------- direct KuGou

/// KuGou's public search -> lyrics candidate -> base64 LRC chain.
async fn ask_kugou(details: &Details, stream: &mut Stream, state: &mut State) {
    if details.song.as_deref().is_none_or(|s| s.is_empty()) { return }
    let keyword = song_query(details);
    let songs = query_encoded(&[("keyword", keyword.clone()), ("pagesize", "10".into()), ("page", "1".into()), ("plat", "0".into()), ("version", "9108".into())]);
    let Ok(found) = get(&format!("http://msearchcdn.kugou.com/api/v3/search/song?{songs}"), BROWSER_USER_AGENT).await else { return };
    state.note(&found);
    if found.status != 200 {
        return;
    }
    let Some(hash) = parse_json(&found.body).and_then(|v| v["data"]["info"].as_array().and_then(|info| {
        pick_kugou_song(info, details).and_then(|s| s["hash"].as_str().map(str::to_owned))
    })) else { return };

    let mut pairs = vec![("ver", "1".to_owned()), ("man", "yes".into()), ("client", "mobi".into()), ("keyword", keyword), ("hash", hash)];
    if let Some(d) = details.duration.as_deref().and_then(|d| d.parse::<u32>().ok()) {
        pairs.push(("duration", (d.saturating_mul(1000)).to_string()));
    }
    let Ok(candidates) = get(&format!("https://krcs.kugou.com/search?{}", query_encoded(&pairs)), BROWSER_USER_AGENT).await else { return };
    state.note(&candidates);
    if candidates.status != 200 {
        return;
    }
    let Some((id, key)) = parse_json(&candidates.body).and_then(|v| v["candidates"].as_array().and_then(|list| {
        pick_kugou_candidate(list, details).and_then(|c| Some((c["id"].as_str()?.to_owned(), c["accesskey"].as_str()?.to_owned())))
    })) else { return };

    let dl = query_encoded(&[("ver", "1".into()), ("client", "pc".into()), ("id", id), ("accesskey", key), ("fmt", "lrc".into())]);
    let Ok(content) = get(&format!("https://krcs.kugou.com/download?{dl}"), BROWSER_USER_AGENT).await else { return };
    state.note(&content);
    if content.status != 200 {
        return;
    }
    let Some(lrc) = parse_json(&content.body).and_then(|v| v["content"].as_str().and_then(|c| base64::engine::general_purpose::STANDARD.decode(c).ok()).and_then(|b| String::from_utf8(b).ok())) else { return };
    if !lrc.contains("[") {
        return;
    }
    let mut results = json!({ "lyrics": wrapped_lyrics(&lrc) });
    credit(&mut results, "KuGou", KUGOUSONG_ORIGIN);
    stream.add("kugou", "kugou", results);
}

fn pick_kugou_song<'a>(songs: &'a [Value], details: &Details) -> Option<&'a Value> {
    let target = details.duration.as_deref().and_then(|d| d.parse::<i64>().ok());
    songs.iter().filter(|s| s["hash"].as_str().is_some()).max_by_key(|s| {
        let mut score = name_score(s["songname"].as_str(), details.song.as_deref()) + name_score(s["singername"].as_str(), details.artist.as_deref());
        if let (Some(t), Some(d)) = (target, s["duration"].as_i64()) {
            score += 100 - (d - t).abs().min(100);
        }
        score
    })
}

fn pick_kugou_candidate<'a>(candidates: &'a [Value], details: &Details) -> Option<&'a Value> {
    let target = details.duration.as_deref().and_then(|d| d.parse::<i64>().ok());
    candidates.iter().filter(|c| c["id"].as_str().is_some() && c["accesskey"].as_str().is_some()).max_by_key(|c| {
        let mut score = c["score"].as_i64().unwrap_or(0) + if c["krctype"] == 1 { 20 } else { 0 };
        score += name_score(c["song"].as_str(), details.song.as_deref()) + name_score(c["singer"].as_str(), details.artist.as_deref());
        if let (Some(t), Some(d)) = (target, c["duration"].as_i64()) {
            score += 100 - ((d - t).abs() / 1000).min(100);
        }
        score
    })
}

fn name_score(found: Option<&str>, wanted: Option<&str>) -> i64 {
    let (Some(f), Some(w)) = (found, wanted) else { return 0 };
    let (f, w) = (f.to_lowercase(), w.to_lowercase());
    if f == w { 40 } else if f.contains(&w) || w.contains(&f) { 20 } else { 0 }
}

// ------------------------------------------------------------------------- direct QQ Music

/// QQ Music's public `musics.fcg` API with its `zzc` SHA-1 signature, then QRC decryption.
async fn ask_qq(details: &Details, stream: &mut Stream, state: &mut State) {
    if details.song.as_deref().is_none_or(|s| s.is_empty()) { return }
    let query = song_query(details);
    let search = qq_body(
        "music.search.SearchCgiService",
        "DoSearchForQQMusicMobile",
        &json!({ "searchid": "1234567890", "query": query, "search_type": 0, "num_per_page": 10, "page_num": 1, "highlight": 1, "grp": 1 }),
    );
    let Ok(found) = qq_request(&search).await else { return };
    state.note(&found);
    if found.status != 200 {
        return;
    }
    let Some(mid) = parse_json(&found.body).and_then(|v| {
        let list = v["music.search.SearchCgiService.DoSearchForQQMusicMobile"]["data"]["body"]["item_song"].as_array()
            .or_else(|| v["music.search.SearchCgiService.DoSearchForQQMusicMobile"]["data"]["body"]["song"]["list"].as_array());
        list.and_then(|songs| pick_qq_song(songs, details)).and_then(|s| s["mid"].as_str().map(str::to_owned))
    }) else { return };

    let lyrics_req = qq_body(
        "music.musichallSong.PlayLyricInfo",
        "GetPlayLyricInfo",
        &json!({ "crypt": 1, "ct": 11, "cv": 13_020_508, "lrc_t": 0, "qrc": 1, "qrc_t": 0, "roma": 0, "roma_t": 0, "trans": 0, "trans_t": 0, "type": 1, "songMid": mid }),
    );
    let Ok(answer) = qq_request(&lyrics_req).await else { return };
    state.note(&answer);
    if answer.status != 200 {
        return;
    }
    let Some(root) = parse_json(&answer.body) else { return };
    let data = &root["music.musichallSong.PlayLyricInfo.GetPlayLyricInfo"]["data"];
    let raw = data["qrc"].as_str().or_else(|| data["lyric"].as_str());
    let Some(raw) = raw.filter(|s| !s.is_empty()) else { return };
    let qrc = if raw.starts_with('[') {
        Some(raw.to_owned())
    } else {
        decode_qrc_hex(raw)
    };
    let Some(qrc) = qrc.as_deref().filter(|s| s.contains('[')) else { return };
    let mut results = json!({ "lyrics": wrapped_lyrics(qrc) });
    credit(&mut results, "QQ Music", QQ_ORIGIN);
    stream.add("qq", "qq", results);
}

async fn qq_request(body: &str) -> Result<FetchResult> {
    let url = format!("https://u.y.qq.com/cgi-bin/musics.fcg?sign={}", qq_sign(body));
    fetch(&url, Method::Post, BROWSER_USER_AGENT, &[("content-type", "application/json"), ("referer", QQ_ORIGIN), ("origin", QQ_ORIGIN)], Some(body.to_owned())).await
}

/// `comm` + the dynamic `module.method` key, as QQ Music's unified API expects.
fn qq_body(module: &str, method: &str, param: &Value) -> String {
    let key = format!("{module}.{method}");
    json!({
        "comm": {
            "wid": "0123456789ABCDEF0123456789ABCDEF",
            "cv": 13_020_508,
            "v": 13_020_508,
            "QIMEI36": "8888888888888888",
            "ct": "11",
            "tmeAppID": "qqmusic",
            "format": "json",
            "inCharset": "utf-8",
            "outCharset": "utf-8",
            "uid": "3931641530"
        },
        key: { "module": module, "method": method, "param": param }
    })
    .to_string()
}

/// `zzc` signature: selected hex digits of SHA-1, 20 scrambled bytes in base64, and more digits.
fn qq_sign(data: &str) -> String {
    let digest = Sha1::digest(data.as_bytes());
    let hash = hex_upper(digest);
    let pick = |indices: &[usize]| indices.iter().map(|&i| hash.as_bytes().get(i).copied().unwrap_or(b'0') as char).collect::<String>();
    let part1 = pick(&[23, 14, 6, 36, 16, 7, 19]);
    let part2 = pick(&[16, 1, 32, 12, 19, 27, 8, 5]);
    const SCRAMBLE: [u8; 20] = [89, 39, 179, 150, 218, 82, 58, 252, 177, 52, 186, 123, 120, 64, 242, 133, 143, 161, 121, 179];
    let mut xor = [0u8; 20];
    for (i, byte) in xor.iter_mut().enumerate() {
        *byte = SCRAMBLE[i] ^ digest[i];
    }
    let b64 = base64::engine::general_purpose::STANDARD.encode(xor);
    let b64: String = b64.chars().filter(|c| *c != '/' && *c != '+' && *c != '=').collect();
    format!("zzc{part1}{b64}{part2}").to_lowercase()
}

fn hex_upper(bytes: impl AsRef<[u8]>) -> String {
    bytes.as_ref().iter().map(|b| format!("{b:02X}")).collect()
}

fn pick_qq_song<'a>(songs: &'a [Value], details: &Details) -> Option<&'a Value> {
    let target = details.duration.as_deref().and_then(|d| d.parse::<i64>().ok());
    songs.iter().filter(|s| s["mid"].as_str().is_some()).max_by_key(|s| {
        let singers = s["singer"].as_array().map(|list| list.iter().filter_map(|v| v["name"].as_str()).collect::<Vec<_>>().join(", "));
        let mut score = name_score(s["title"].as_str(), details.song.as_deref()) + name_score(singers.as_deref(), details.artist.as_deref());
        if let (Some(t), Some(d)) = (target, s["interval"].as_i64()) {
            score += 100 - (d - t).abs().min(100);
        }
        score
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn details(pairs: &[(&str, &str)]) -> Details {
        Details::from_fields(&pairs.iter().map(|(k, v)| ((*k).to_string(), (*v).to_string())).collect::<Vec<_>>())
    }

    #[test]
    fn stream_has_metadata_events_and_done() {
        let s = Stream::new(&details(&[("song", "Song"), ("artist", "Artist"), ("duration", "200")])).finish();
        assert!(s.starts_with("event: metadata\ndata: {\"artist\":\"Artist\",\"duration\":\"200\",\"song\":\"Song\"}\n\n"));
        assert!(s.ends_with("event: done\ndata: {}\n\n"));
        let mut s = Stream::new(&details(&[]));
        assert!(s.add("golyrics", "golyrics", json!({ "lyrics": "<tt/>" })));
        assert!(!s.add("golyrics", "golyrics", json!({ "lyrics": "other" })));
        let done = s.finish();
        assert_eq!(done.matches("event: provider").count(), 1);
        assert!(!done.contains("\"creditSource\""));
    }

    #[test]
    fn credits_are_in_results() {
        let mut r = json!({ "lyrics": "x" });
        credit(&mut r, "LRC.RED", LRC_RED);
        assert_eq!(r["creditSource"], "LRC.RED");
        assert_eq!(r["creditUrl"], "https://lrc.red");
    }

    #[test]
    fn identifying_user_agent_meets_lrc_red_requirements() {
        assert!(IDENTIFYING_USER_AGENT.contains("soniv/"));
        assert!(IDENTIFYING_USER_AGENT.contains("https://github.com/mhafizhibrahim/soniv"));
        assert!(IDENTIFYING_USER_AGENT.contains("@"));
        assert!(IDENTIFYING_USER_AGENT.contains("+https://lrc.red"));
    }

    #[test]
    fn ttml_word_detection() {
        let word = "<tt xmlns:lrc=\"x\" lrc:timing=\"Word\"><body><p begin=\"1s\" end=\"2s\"><span begin=\"1s\" end=\"1.5s\">Hi</span></p></body></tt>";
        assert!(valid_ttml(word) && ttml_word_synced(word));
        let line = "<tt lrc:timing=\"Line\"><body><p begin=\"1s\" end=\"2s\">Hi there</p></body></tt>";
        assert!(valid_ttml(line) && !ttml_word_synced(line));
        let spans = "<tt><body><p begin=\"1s\" end=\"2s\"><span begin=\"1s\" end=\"1.5s\">Hi</span></p></body></tt>";
        assert!(ttml_word_synced(spans));
        assert!(!valid_ttml("not ttml"));
    }

    #[test]
    fn line_only_ttml_leaves_golyrics_open_for_word_level() {
        let line = "<tt lrc:timing=\"Line\"><body><p begin=\"1s\" end=\"2s\">Hi there</p></body></tt>";
        let word = "<tt><body><p begin=\"1s\" end=\"2s\"><span begin=\"1s\" end=\"1.5s\">Hi</span><span begin=\"1.5s\" end=\"2s\"> there</span></p></body></tt>";
        let mut s = Stream::new(&details(&[]));
        add_lrc_red_ttml(&mut s, line);
        assert!(!s.has("golyrics"));
        assert!(s.has("binimum"));
        assert!(s.body.contains("\"timingType\":\"line\""));
        // lrcmux can then fill the open slot with word-level lyrics.
        let mut cached = json!({ "lyrics": word });
        credit(&mut cached, "Deezer", "https://www.deezer.com");
        assert!(s.add("golyrics", "golyrics", cached));
        let body = s.finish();
        assert!(body.contains("\"creditSource\":\"LRC.RED\""));
        assert!(body.contains("\"creditSource\":\"Deezer\""));
    }

    #[test]
    fn word_synced_ttml_fills_both_lrc_red_slots() {
        let word = "<tt><body><p begin=\"1s\" end=\"2s\"><span begin=\"1s\" end=\"1.5s\">Hi</span></p></body></tt>";
        let mut s = Stream::new(&details(&[]));
        add_lrc_red_ttml(&mut s, word);
        assert!(s.has("golyrics") && s.has("binimum"));
        let body = s.finish();
        assert_eq!(body.matches("event: provider").count(), 2);
        assert_eq!(body.matches("\"timingType\":\"syllable\"").count(), 1);
    }

    #[test]
    fn cached_word_ttml_can_fill_binimum_after_lrcmux_line() {
        let line = "<tt lrc:timing=\"Line\"><body><p begin=\"1s\" end=\"2s\">Hi there</p></body></tt>";
        let word = "<tt><body><p begin=\"1s\" end=\"2s\"><span begin=\"1s\" end=\"1.5s\">Hi</span></p></body></tt>";
        let mut s = Stream::new(&details(&[]));
        let mut lrcmux = json!({ "lyrics": line });
        credit(&mut lrcmux, "Deezer", "https://www.deezer.com");
        assert!(s.add("golyrics", "golyrics", lrcmux));
        add_bl_cache_ttml(&mut s, word);
        assert!(s.has("binimum"));
        let body = s.finish();
        assert!(body.contains("\"timingType\":\"syllable\""));
        assert!(body.contains("\"creditSource\":\"Better Lyrics\""));
    }

    #[test]
    fn lrc_red_result_picking_prefers_word_and_close_duration() {
        let results = serde_json::json!([
            { "track_name": "Blinding Lights", "artist_name": "The Weeknd", "duration": 216, "timing_type": "line", "lyricsUrl": "https://lrc.red/s/A.ttml" },
            { "track_name": "Blinding Lights (Remix)", "artist_name": "The Weeknd", "duration": 200, "timing_type": "word", "lyricsUrl": "https://lrc.red/s/B.ttml" },
            { "track_name": "Blinding Lights", "artist_name": "The Weeknd", "duration": 200, "timing_type": "word", "lyricsUrl": "https://lrc.red/s/C.ttml" },
            { "track_name": "Blinding Lights", "artist_name": "The Weeknd", "duration": 200, "timing_type": "word", "lyricsUrl": "https://evil.example/C.ttml" }
        ]);
        let arr = results.as_array().unwrap();
        let picked = pick_lrc_red(arr, &details(&[("song", "Blinding Lights"), ("artist", "The Weeknd"), ("duration", "200")]));
        assert_eq!(picked.unwrap()["lyricsUrl"], "https://lrc.red/s/C.ttml");
    }

    #[test]
    fn lrcmux_json_becomes_word_synced_ttml() {
        let lines = serde_json::json!([
            { "text": "I've been tryna call", "start": 27462, "end": 28375, "words": [
                { "text": "I've ", "start": 27462, "end": 27562 },
                { "text": "been <3", "start": 27587, "end": 27675 }
            ] },
            { "text": "", "start": 30000, "end": 31000 }
        ]);
        let ttml = lrcmux_ttml(lines.as_array().unwrap()).unwrap();
        assert!(ttml.contains("<p begin=\"27.462s\" end=\"28.375s\">"));
        assert!(ttml.contains("<span begin=\"27.462s\" end=\"27.562s\">I've </span>"));
        assert!(ttml.contains("been &lt;3</span>"));
        assert_eq!(ttml.matches("<p ").count(), 1);
        assert!(lrcmux_ttml(&[]).is_none());
    }

    #[test]
    fn qq_signature_has_expected_shape() {
        let sign = qq_sign("{\"comm\":{}}");
        assert!(sign.starts_with("zzc"));
        assert!(sign.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit()));
        assert!(!sign.contains('/') && !sign.contains('+') && !sign.contains('='));
        assert_eq!(sign.len(), 3 + 7 + 27 + 8);
        assert_eq!(qq_sign("a"), qq_sign("a"));
        assert_ne!(qq_sign("a"), qq_sign("b"));
    }

    #[test]
    fn qq_body_uses_dynamic_module_method_key() {
        let body = parse_json(&qq_body("music.search.SearchCgiService", "DoSearchForQQMusicMobile", &json!({ "query": "x" }))).unwrap();
        assert_eq!(body["comm"]["tmeAppID"], "qqmusic");
        assert_eq!(body["music.search.SearchCgiService.DoSearchForQQMusicMobile"]["module"], "music.search.SearchCgiService");
        assert_eq!(body["music.search.SearchCgiService.DoSearchForQQMusicMobile"]["method"], "DoSearchForQQMusicMobile");
        assert_eq!(body["music.search.SearchCgiService.DoSearchForQQMusicMobile"]["param"]["query"], "x");
    }

    #[test]
    fn state_tracks_answers_and_retry_after() {
        let ok = FetchResult { status: 200, body: String::new(), retry_after: None };
        let limited = |s: &str| FetchResult { status: 429, body: String::new(), retry_after: Some(s.to_owned()) };
        let mut state = State { answered: false, retry_after: None };
        state.note(&limited("120"));
        state.note(&limited("30"));
        state.note(&ok);
        assert!(state.answered);
        assert_eq!(state.retry_after.as_deref(), Some("30"));
    }

    #[test]
    fn kugou_and_qq_candidate_picking() {
        let songs = serde_json::json!([
            { "hash": "aaa", "songname": "Blinding Lights (Remix)", "singername": "The Weeknd", "duration": 200 },
            { "hash": "bbb", "songname": "Blinding Lights", "singername": "The Weeknd", "duration": 200 }
        ]);
        assert_eq!(pick_kugou_song(songs.as_array().unwrap(), &details(&[("song", "Blinding Lights"), ("artist", "The Weeknd"), ("duration", "200")])).unwrap()["hash"], "bbb");
        let qq = serde_json::json!([
            { "mid": "001", "title": "Hello", "singer": [{ "name": "Adele" }], "interval": 235 },
            { "mid": "002", "title": "Hello", "singer": [{ "name": "Adele" }], "interval": 295 }
        ]);
        assert_eq!(pick_qq_song(qq.as_array().unwrap(), &details(&[("song", "Hello"), ("artist", "Adele"), ("duration", "295")])).unwrap()["mid"], "002");
    }

    #[test]
    fn lyrics_are_wrapped_for_from_stream() {
        let s = wrapped_lyrics("[00:01.00]hi");
        assert_eq!(parse_json(&s).unwrap()["lyrics"], "[00:01.00]hi");
    }

    #[test]
    fn clean_title_strips_video_markers_but_keeps_versions() {
        assert_eq!(clean_title("Blinding Lights (Official Video)"), "Blinding Lights");
        assert_eq!(clean_title("Gurenge [4K] | Lyric Video"), "Gurenge");
        assert_eq!(clean_title("Shape of You - Official Audio"), "Shape of You");
        assert_eq!(clean_title("Song (feat. Someone)"), "Song");
        assert_eq!(clean_title("Bohemian Rhapsody (Live)"), "Bohemian Rhapsody (Live)");
        assert_eq!(clean_artist("The Weeknd - Topic"), "The Weeknd");
    }

    #[test]
    fn lrc_red_queries_try_full_then_title_only_without_repeats() {
        let d = details(&[("song", "Gurenge (Official Video)"), ("artist", "LiSA")]);
        assert_eq!(lrc_red_queries(&d), ["Gurenge (Official Video) LiSA", "Gurenge", "Gurenge LiSA"]);
        let d = details(&[("song", "Gurenge"), ("artist", "LiSA")]);
        assert_eq!(lrc_red_queries(&d), ["Gurenge LiSA", "Gurenge"]);
    }

    #[test]
    fn artist_and_title_matching_rejects_covers_and_short_substrings() {
        assert!(artist_matches("The Weeknd", "The Weeknd, ROSALÍA"));
        assert!(artist_matches("LiSA", "LiSA"));
        assert!(artist_matches("Adele", "Adele - Topic"));
        assert!(!artist_matches("LiSA", "Ayu Brazil"));
        assert!(!artist_matches("A", "Adele"));
        assert!(names_match("Blinding Lights", "Blinding Lights (Remix)"));
        let d = details(&[("song", "Gurenge"), ("artist", "LiSA")]);
        let wrong = json!({ "track_name": "Gurenge (De \"Lisa\")", "artist_name": "Ayu Brazil", "duration": 234, "lyricsUrl": "https://lrc.red/s/A.ttml" });
        assert!(!lrc_red_acceptable(&wrong, &d));
    }

    #[test]
    fn lrc_red_gate_rejects_wrong_artist_duration_and_url() {
        let d = details(&[("song", "Blinding Lights"), ("artist", "The Weeknd"), ("duration", "200")]);
        let ok = json!({ "track_name": "Blinding Lights", "artist_name": "The Weeknd", "duration": 200, "timing_type": "word", "lyricsUrl": "https://lrc.red/s/US.ttml" });
        assert!(lrc_red_acceptable(&ok, &d));
        let mut cover = ok.clone();
        cover["artist_name"] = json!("Cover Band");
        assert!(!lrc_red_acceptable(&cover, &d));
        let mut edit = ok.clone();
        edit["duration"] = json!(216);
        assert!(lrc_red_acceptable(&edit, &d));
        let mut length = ok.clone();
        length["duration"] = json!(600);
        assert!(!lrc_red_acceptable(&length, &d));
        let mut foreign = ok;
        foreign["lyricsUrl"] = json!("https://evil.example/x.ttml");
        assert!(!lrc_red_acceptable(&foreign, &d));
    }

    #[test]
    fn lrcmux_credits_actual_source_and_skips_untimed_lines() {
        let root = json!({
            "meta": { "level": "word", "source": { "id": "kugou", "name": "KuGou", "url": "https://kugou.com" } },
            "lines": [{ "text": "強", "start": 1000, "end": 2000, "words": [{ "text": "強", "start": 1000, "end": 2000 }] }]
        });
        let (name, url) = lrcmux_source(&root);
        assert_eq!((name, url.as_str()), ("KuGou", "https://kugou.com"));
        let ttml = lrcmux_ttml(root["lines"].as_array().unwrap()).unwrap();
        assert!(ttml.contains("<p begin=\"1.000s\" end=\"2.000s\">"));
        assert!(ttml.contains("<span begin=\"1.000s\" end=\"2.000s\">強</span>"));
        let plain = json!([{ "text": "no timestamps" }]);
        assert!(lrcmux_ttml(plain.as_array().unwrap()).is_none());
    }
}
