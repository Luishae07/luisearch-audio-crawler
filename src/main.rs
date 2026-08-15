mod seeds;

use reqwest::blocking::Client;
use reqwest::cookie::Jar;
use serde_json::json;
use std::collections::{HashSet, VecDeque};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

const WORKERS: usize = 40;
const MAX_FRONTIER: usize = 20_000;
const AUDIO_EXTS: &[&str] = &["mp3", "wav", "ogg", "oga", "flac", "m4a", "opus", "aac"];

struct Semaphore {
    count: Mutex<usize>,
    cvar: Condvar,
}
impl Semaphore {
    fn new(n: usize) -> Self {
        Semaphore { count: Mutex::new(n), cvar: Condvar::new() }
    }
    fn acquire(&self) {
        let mut c = self.count.lock().unwrap();
        while *c == 0 {
            c = self.cvar.wait(c).unwrap();
        }
        *c -= 1;
    }
    fn release(&self) {
        let mut c = self.count.lock().unwrap();
        *c += 1;
        self.cvar.notify_one();
    }
}

fn resolve_url(base: &str, href: &str) -> String {
    if href.starts_with("http://") || href.starts_with("https://") {
        return href.to_string();
    }
    if href.starts_with("//") {
        let scheme = if base.starts_with("https") { "https:" } else { "http:" };
        return format!("{scheme}{href}");
    }
    let base_parsed = match reqwest::Url::parse(base) {
        Ok(u) => u,
        Err(_) => return href.to_string(),
    };
    match base_parsed.join(href) {
        Ok(u) => u.to_string(),
        Err(_) => href.to_string(),
    }
}

fn attr_value(tag: &str, name: &str) -> Option<String> {
    let needle = format!("{name}=\"");
    let start = tag.find(&needle)? + needle.len();
    let rest = &tag[start..];
    let end = rest.find('"')?;
    Some(rest[..end].to_string())
}

fn is_junk_link(url: &str) -> bool {
    let lower = url.to_lowercase();
    if lower.contains("special:") || lower.contains("title=special") {
        return true;
    }
    const JUNK: &[&str] = &[
        "action=login", "action=edit", "action=history",
        "/login", "/signin", "/sign-in", "/signup", "/sign-up", "/register",
        "auth.wikimedia.org", "centralauthlogintoken",
        "returnto=", "returntoquery=",
        "donate.wikimedia.org", "recentchanges", "fundraiser",
    ];
    JUNK.iter().any(|p| lower.contains(p))
}

fn extract_links(html: &str, base_url: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while let Some(rel) = html[pos..].find("<a ") {
        let tag_start = pos + rel;
        let Some(tag_end_rel) = html[tag_start..].find('>') else { break };
        let tag = &html[tag_start..tag_start + tag_end_rel];
        pos = tag_start + tag_end_rel + 1;
        let Some(href) = attr_value(tag, "href") else { continue };
        if href.starts_with('#') || href.starts_with("javascript:") || href.starts_with("mailto:") {
            continue;
        }
        let url = resolve_url(base_url, &href);
        if !url.starts_with("http://") && !url.starts_with("https://") {
            continue;
        }
        let url = url.split('#').next().unwrap_or(&url).to_string();
        if is_junk_link(&url) {
            continue;
        }
        out.push(url);
        if out.len() >= 25 {
            break;
        }
    }
    out
}

struct AudioEntry {
    url: String,
    title: String,
    format: String,
}

fn audio_format(url: &str) -> Option<String> {
    let clean = url.split(['?', '#']).next().unwrap_or(url).to_lowercase();
    for ext in AUDIO_EXTS {
        if clean.ends_with(&format!(".{ext}")) {
            return Some(ext.to_string());
        }
    }
    None
}

fn page_title(html: &str) -> String {
    if let Some(start) = html.find("<title>") {
        if let Some(end) = html[start..].find("</title>") {
            return html[start + 7..start + end].trim().to_string();
        }
    }
    String::new()
}

fn extract_audio(html: &str, base_url: &str) -> Vec<AudioEntry> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let page_t = page_title(html);

    // <a href="....mp3"> style links (Wikimedia Commons file pages list
    // these prominently), and raw <audio>/<source src="...">.
    for tag_open in ["<a ", "<source ", "<audio "] {
        let mut pos = 0usize;
        while let Some(rel) = html[pos..].find(tag_open) {
            let tag_start = pos + rel;
            let Some(tag_end_rel) = html[tag_start..].find('>') else { break };
            let tag = &html[tag_start..tag_start + tag_end_rel];
            pos = tag_start + tag_end_rel + 1;
            let attr = if tag_open == "<a " { "href" } else { "src" };
            let Some(link) = attr_value(tag, attr) else { continue };
            let url = resolve_url(base_url, &link);
            // Any <a href> pointing at a wikipedia.org/wikimedia.org
            // /wiki/ page is an HTML page ABOUT a file, never the file
            // itself -- File:, File_talk:, Special:WhatLinksHere/File:,
            // and every language's own localized namespace word (French
            // "Fichier:", Bengali "চিত্র:", Afrikaans "Lêer:", etc) all
            // just happen to end in the filename's extension. There's no
            // bounded list of namespace names to match against, so reject
            // the whole class: only upload.wikimedia.org (or a non-wiki
            // host entirely) ever serves real bytes.
            let is_wiki_page_link = tag_open == "<a "
                && url.contains("/wiki/")
                && (url.contains("wikipedia.org/") || url.contains("wikimedia.org/"))
                && !url.contains("upload.wikimedia.org/");
            if is_wiki_page_link {
                continue;
            }
            let Some(fmt) = audio_format(&url) else { continue };
            if !seen.insert(url.clone()) {
                continue;
            }
            let title = url
                .rsplit('/')
                .next()
                .unwrap_or(&page_t)
                .replace(['_', '-'], " ")
                .trim_end_matches(&format!(".{fmt}"))
                .to_string();
            let title = if title.is_empty() { page_t.clone() } else { title };
            out.push(AudioEntry { url, title, format: fmt });
            if out.len() >= 60 {
                return out;
            }
        }
    }
    out
}

struct FetchResult {
    audio: Vec<AudioEntry>,
    links: Vec<String>,
}

fn fetch_page(client: &Client, url: &str) -> Option<FetchResult> {
    let resp = client.get(url).send().ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let ctype = resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    if !ctype.contains("text/html") {
        return None;
    }
    let html = resp.text().ok()?;
    let audio = extract_audio(&html, url);
    let links = extract_links(&html, url);
    Some(FetchResult { audio, links })
}

fn is_server_error(status: reqwest::StatusCode) -> bool {
    status.as_u16() >= 500
}

fn ingest_audio(client: &Client, ingest_url: &str, ingest_token: &str, sem: &Semaphore, page_url: &str, items: Vec<AudioEntry>) {
    if items.is_empty() {
        return;
    }
    let host = reqwest::Url::parse(page_url)
        .ok()
        .and_then(|u| u.host_str().map(|s| s.to_string()))
        .unwrap_or_default();
    let audio_json: Vec<_> = items
        .iter()
        .map(|a| {
            json!({
                "title": a.title,
                "url": a.url,
                "duration": "",
                "description": "",
                "source_page": page_url,
                "host": host,
                "format": a.format,
            })
        })
        .collect();
    let body = json!({ "audio": audio_json });

    sem.acquire();
    for attempt in 1..=3 {
        let res = client
            .post(ingest_url)
            .bearer_auth(ingest_token)
            .json(&body)
            .send();
        match res {
            Ok(r) if r.status().is_success() => break,
            Ok(r) if is_server_error(r.status()) && attempt < 3 => {
                thread::sleep(Duration::from_millis(300 * attempt as u64));
                continue;
            }
            _ if attempt < 3 => {
                thread::sleep(Duration::from_millis(300 * attempt as u64));
                continue;
            }
            _ => break,
        }
    }
    sem.release();
}

fn crawl_forever(ingest_url: String, ingest_token: String) {
    let jar = Arc::new(Jar::default());
    let client = Client::builder()
        .cookie_provider(jar)
        .timeout(Duration::from_secs(20))
        .user_agent("Mozilla/5.0 (compatible; LuisearchAudioBot/1.0)")
        .build()
        .expect("client build");

    let frontier: Arc<Mutex<VecDeque<String>>> = Arc::new(Mutex::new(
        seeds::SEED_URLS.iter().map(|s| s.to_string()).collect(),
    ));
    let visited: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
    let ingest_sem = Arc::new(Semaphore::new(5));

    let mut handles = Vec::new();
    for _ in 0..WORKERS {
        let client = client.clone();
        let frontier = Arc::clone(&frontier);
        let visited = Arc::clone(&visited);
        let ingest_sem = Arc::clone(&ingest_sem);
        let ingest_url = ingest_url.clone();
        let ingest_token = ingest_token.clone();

        handles.push(thread::spawn(move || loop {
            let url = {
                let mut f = frontier.lock().unwrap();
                if f.is_empty() {
                    let mut v = visited.lock().unwrap();
                    v.clear();
                    for s in seeds::SEED_URLS {
                        f.push_back(s.to_string());
                    }
                }
                f.pop_front()
            };
            let Some(url) = url else {
                thread::sleep(Duration::from_millis(200));
                continue;
            };
            {
                let mut v = visited.lock().unwrap();
                if !v.insert(url.clone()) {
                    continue;
                }
            }

            if let Some(result) = fetch_page(&client, &url) {
                println!("{:?}: {} audio files", url, result.audio.len());
                ingest_audio(&client, &ingest_url, &ingest_token, &ingest_sem, &url, result.audio);

                let mut f = frontier.lock().unwrap();
                if f.len() < MAX_FRONTIER {
                    let v = visited.lock().unwrap();
                    for link in result.links {
                        if !v.contains(&link) {
                            f.push_back(link);
                        }
                    }
                }
            }
        }));
    }

    for h in handles {
        let _ = h.join();
    }
}

fn health_server(port: u16) {
    let listener = TcpListener::bind(("0.0.0.0", port)).expect("bind health port");
    for stream in listener.incoming() {
        if let Ok(mut stream) = stream {
            let mut buf = [0u8; 512];
            let _ = stream.read(&mut buf);
            let body = "ok";
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(resp.as_bytes());
        }
    }
}

fn main() {
    let port: u16 = std::env::var("PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(8080);
    let ingest_url = std::env::var("INGEST_URL").unwrap_or_default();
    let ingest_token = std::env::var("INGEST_TOKEN").unwrap_or_default();

    thread::spawn(move || health_server(port));

    if ingest_url.is_empty() || ingest_token.is_empty() {
        eprintln!("INGEST_URL/INGEST_TOKEN not set, health server only");
        loop {
            thread::sleep(Duration::from_secs(3600));
        }
    }

    crawl_forever(ingest_url, ingest_token);
}
