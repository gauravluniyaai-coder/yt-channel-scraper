#!/usr/bin/env python3
"""
YouTube Channel Full Scraper (Concurrent)
=========================================
Paste a YouTube channel link and this tool pulls, in one run:

  1. All VIDEOS      -> transcripts (captions) + comments
  2. All SHORTS      -> transcripts (captions) + comments
  3. All LIVE/VODs   -> transcripts (captions) + comments
  4. Community POSTS -> post text, likes, attachments
  5. Comments on each community post

Everything runs SIMULTANEOUSLY using a thread pool (videos, shorts,
live and community posts are scraped in parallel, not one by one).

Everything is merged into a SINGLE .json file and a SINGLE .txt file,
saved to your Desktop.

Usage:
    python youtube_channel_scraper.py "https://www.youtube.com/@ChannelName"
    python youtube_channel_scraper.py "https://youtube.com/@X" --max-videos 50 --workers 8

Requirements:
    pip install -r requirements.txt
    (yt-dlp, youtube-transcript-api, requests)

Notes:
    - No YouTube Data API key needed. Uses public web endpoints.
    - Some videos have no captions -> transcript will be null.
    - Comment counts capped by --max-comments per video for speed.
    - Don't crank --workers too high or YouTube will rate-limit you (8 is a sweet spot).
"""

import argparse
import json
import os
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

import requests
import yt_dlp

try:
    from youtube_transcript_api import YouTubeTranscriptApi, TranscriptsDisabled, NoTranscriptFound
except ImportError:
    print("ERROR: missing dependency 'youtube-transcript-api'. Run: pip install -r requirements.txt")
    sys.exit(1)

DESKTOP = os.path.join(os.path.expanduser("~"), "Desktop")
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"
    ),
    "Accept-Language": "en-US,en;q=0.9",
}
INNERTUBE_KEY = "AIzaSyAO_FJ2SlqU8Q4STEHLGCilw_Y9_11qcW8"  # public web client key

_print_lock = threading.Lock()
_progress = {"done": 0, "total": 0}


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------

def log(msg: str):
    with _print_lock:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def log_progress(msg: str):
    """Log with an overall progress counter (thread-safe)."""
    with _print_lock:
        _progress["done"] += 1
        done, total = _progress["done"], _progress["total"]
        pct = f" ({done}/{total})" if total else ""
        print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}{pct}", flush=True)


def safe_get(d, *keys, default=None):
    """Safely walk nested dicts/lists."""
    cur = d
    for k in keys:
        if cur is None:
            return default
        if isinstance(k, int) and isinstance(cur, list):
            cur = cur[k] if k < len(cur) else None
        elif isinstance(cur, dict):
            cur = cur.get(k)
        else:
            return default
    return cur if cur is not None else default


def clean_text(s):
    if not s:
        return ""
    return re.sub(r"\s+", " ", str(s)).strip()


# --------------------------------------------------------------------------
# Channel resolution
# --------------------------------------------------------------------------

def normalize_channel_url(url: str) -> str:
    """Accept many forms of channel links and normalize."""
    url = url.strip().rstrip("/")
    for suffix in ("/videos", "/shorts", "/streams", "/community", "/featured"):
        if url.endswith(suffix):
            url = url[: -len(suffix)]
            break
    if not re.search(r"(youtube\.com|youtu\.be)", url):
        raise ValueError(f"Not a YouTube URL: {url}")
    return url


def resolve_channel(url: str) -> dict:
    """Resolve any channel link form into canonical info using yt-dlp."""
    log(f"Resolving channel: {url}")
    opts = {"quiet": True, "extract_flat": True, "skip_download": True}
    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(url, download=False)
    if not info:
        raise RuntimeError("Could not resolve channel.")
    channel_id = info.get("channel_id") or info.get("id")
    base = f"https://www.youtube.com/channel/{channel_id}"
    return {
        "channel_id": channel_id,
        "name": info.get("channel") or info.get("title") or info.get("uploader"),
        "url": base,
        "handle": info.get("uploader_url"),
        "subscriber_count": info.get("channel_follower_count"),
        "description": clean_text(info.get("description")),
    }


# --------------------------------------------------------------------------
# Tab listing (videos / shorts / live)
# --------------------------------------------------------------------------

def list_channel_items(base_url: str, tab: str, limit: int | None) -> list[dict]:
    """Flat-list all items in a channel tab (videos, shorts, or streams)."""
    target = f"{base_url}/{tab}"
    opts = {
        "quiet": True,
        "extract_flat": "in_playlist",
        "skip_download": True,
        "playlistend": limit if limit else None,
    }
    try:
        with yt_dlp.YoutubeDL(opts) as ydl:
            info = ydl.extract_info(target, download=False)
    except Exception as e:
        log(f"! Could not list {tab}: {e}")
        return []

    items = []
    for e in info.get("entries") or []:
        if not e:
            continue
        vid = e.get("id")
        if not vid:
            continue
        items.append({
            "video_id": vid,
            "url": e.get("url") or f"https://www.youtube.com/watch?v={vid}",
            "title": clean_text(e.get("title")),
            "duration": e.get("duration"),
            "view_count": e.get("view_count"),
        })
    log(f"-> {tab}: found {len(items)} items")
    return items


def fetch_video_details_and_comments(video_url: str, max_comments: int | None) -> tuple[dict, list]:
    """Full metadata + comments for a single video via yt-dlp."""
    opts = {"quiet": True, "skip_download": True, "getcomments": True}
    if max_comments:
        opts["max_comments"] = max_comments
    try:
        with yt_dlp.YoutubeDL(opts) as ydl:
            info = ydl.extract_info(video_url, download=False)
    except Exception as e:
        log(f"  ! failed metadata/comments for {video_url}: {e}")
        return {}, []

    details = {
        "title": clean_text(info.get("title")),
        "upload_date": info.get("upload_date"),
        "duration": info.get("duration"),
        "view_count": info.get("view_count"),
        "like_count": info.get("like_count"),
        "comment_count": info.get("comment_count"),
        "live_status": info.get("live_status"),
        "categories": info.get("categories"),
        "tags": info.get("tags"),
        "description": (info.get("description") or "").strip(),
        "channel": info.get("channel"),
        "chapters": [
            {"start_time": c.get("start_time"), "title": c.get("title")}
            for c in (info.get("chapters") or [])
        ],
    }

    comments = []
    for c in info.get("comments") or []:
        comments.append({
            "author": c.get("author"),
            "author_id": c.get("author_id"),
            "text": (c.get("text") or "").strip(),
            "like_count": c.get("like_count"),
            "is_favorited_by_owner": c.get("is_favorited_by_owner"),
            "is_pinned": c.get("pinned"),
            "parent": c.get("parent"),
            "id": c.get("id"),
            "timestamp": c.get("timestamp"),
        })
    return details, comments


# --------------------------------------------------------------------------
# Transcripts
# --------------------------------------------------------------------------

def get_transcript(video_id: str) -> dict | None:
    """Try to pull the best available transcript. Returns None if unavailable."""
    try:
        api = YouTubeTranscriptApi()
        fetched = None
        # Prefer English, then any language, then auto-generated English
        for langs in (["en"], ["en-US", "en-GB"], None):
            try:
                if langs:
                    fetched = api.fetch(video_id, languages=langs)
                else:
                    tl = api.list(video_id)
                    first = next(iter(tl), None)
                    if first is None:
                        return None
                    fetched = first.fetch()
                break
            except NoTranscriptFound:
                continue
            except Exception:
                continue
        if fetched is None:
            return None
        segments = [{"start": s.start, "duration": getattr(s, "duration", None),
                     "text": clean_text(s.text)} for s in fetched]
        return {"language": getattr(fetched, "language_code", "unknown"),
                "is_generated": getattr(fetched, "is_generated", None),
                "full_text": " ".join(s["text"] for s in segments),
                "segments": segments}
    except (TranscriptsDisabled,):
        return None
    except Exception:
        return None


# --------------------------------------------------------------------------
# Per-item worker (runs in parallel for every video/short/live)
# --------------------------------------------------------------------------

def process_item(item: dict, kind: str, include_transcripts: bool, max_comments: int | None) -> dict:
    """Worker: transcript + details + comments for ONE video/short/live."""
    title_preview = item.get("title", "")[:55]
    log_progress(f"[{kind}] START \"{title_preview}\"")

    if include_transcripts:
        item["transcript"] = get_transcript(item["video_id"])
    else:
        item["transcript"] = None

    details, comments = fetch_video_details_and_comments(item["url"], max_comments)
    item["details"] = details
    item["comments"] = comments

    tr_status = "ok" if item["transcript"] else "none"
    log_progress(f"[{kind}] DONE  \"{title_preview}\" (transcript: {tr_status}, comments: {len(comments)})")
    return item


# --------------------------------------------------------------------------
# Community posts (+ their comments)
# --------------------------------------------------------------------------

def innertube_browse(params_b64: str | None = None, continuation: str | None = None) -> dict:
    """Call YouTube's internal browse endpoint (used for community pagination)."""
    body = {"context": {"client": {"clientName": "WEB", "clientVersion": "2.20240401.00.00"}}}
    if params_b64:
        body["params"] = params_b64
    if continuation:
        body["continuation"] = continuation
    r = requests.post(
        f"https://www.youtube.com/youtubei/v1/browse?key={INNERTUBE_KEY}",
        headers=HEADERS, json=body, timeout=30,
    )
    r.raise_for_status()
    return r.json()


def parse_post(post_renderer: dict) -> dict:
    """Extract fields from a backstagePostRenderer."""
    post = {"post_text": "", "publish_time": "", "like_count": None,
            "comment_count": None, "attachments": {}, "comments": []}

    content = safe_get(post_renderer, "contentText", "runs") or []
    post["post_text"] = clean_text("".join(r.get("text", "") for r in content))
    post["publish_time"] = safe_get(post_renderer, "publishedTimeText", "simpleText", default="")
    vote = safe_get(post_renderer, "voteCount", "simpleText")
    if vote:
        post["like_count"] = vote
    post["post_id"] = safe_get(post_renderer, "postId")

    back = safe_get(post_renderer, "backstageAttachment") or []
    att = {}
    for item in back:
        if "backstageImageRenderer" in item:
            img = item["backstageImageRenderer"]
            att.setdefault("images", []).append(safe_get(img, "image", "sources", 0, "url"))
        elif "pollRenderer" in item:
            poll = item["pollRenderer"]
            choices = [
                {"option": safe_get(c, "text", "simpleText"),
                 "votes": safe_get(c, "voteCountIfNotSelected", "simpleText")}
                for c in safe_get(poll, "choices", default=[])
            ]
            att["poll"] = {"options": choices}
        elif "videoRenderer" in item:
            v = item["videoRenderer"]
            att.setdefault("videos", []).append({
                "video_id": v.get("videoId"),
                "title": clean_text(safe_get(v, "title", "runs", 0, "text")),
            })
        elif "playlistRenderer" in item:
            p = item["playlistRenderer"]
            att.setdefault("playlists", []).append({
                "playlist_id": p.get("playlistId"),
                "title": clean_text(safe_get(p, "title", "simpleText")),
            })
    post["attachments"] = att

    # stash continuation tokens for the comment-fetch worker
    post["_comment_tokens"] = find_continuation_tokens(post_renderer)[:6]
    return post


def find_continuation_tokens(node, tokens=None):
    """Recursively collect all continuation tokens in an innertube payload."""
    if tokens is None:
        tokens = []
    if isinstance(node, dict):
        if "continuationCommand" in node:
            tok = node["continuationCommand"].get("token")
            if tok:
                tokens.append(tok)
        for v in node.values():
            find_continuation_tokens(v, tokens)
    elif isinstance(node, list):
        for v in node:
            find_continuation_tokens(v, tokens)
    return tokens


def parse_comment_thread(node, comments):
    """Recursively extract commentEntityPayload-style comments."""
    if isinstance(node, dict):
        if "commentEntityPayload" in node:
            ce = node["commentEntityPayload"]
            props = ce.get("properties", {})
            author = ce.get("author", {})
            toolbar = ce.get("toolbar", {})
            comments.append({
                "author": author.get("displayName"),
                "text": clean_text(props.get("content", {}).get("content", "")),
                "like_count": toolbar.get("likeCountNotliked") or toolbar.get("likeCountLiked"),
                "published": props.get("publishedTimeText", ""),
                "reply_count": toolbar.get("replyCount"),
                "comment_id": ce.get("commentId") or props.get("commentId"),
            })
        for v in node.values():
            parse_comment_thread(v, comments)
    elif isinstance(node, list):
        for v in node:
            parse_comment_thread(v, comments)


def fetch_post_comments_worker(post: dict) -> dict:
    """Worker: fetch all comment threads of ONE community post (parallel-safe)."""
    comments = []
    seen_texts = set()
    for tok in post.pop("_comment_tokens", []):
        try:
            resp = innertube_browse(continuation=tok)
        except Exception:
            continue
        parse_comment_thread(resp, comments)
    post["comments"] = [
        c for c in comments
        if not (c["text"] in seen_texts or seen_texts.add(c["text"]))
    ]
    log_progress(f"[post] DONE  {post.get('post_id', '?')[:20]}... (comments: {len(post['comments'])})")
    return post


def fetch_community_posts(channel_base_url: str, max_posts: int | None,
                          workers: int, fetch_comments: bool) -> tuple[list[dict], str]:
    """Scrape the /community tab: pagination sequentially, comments in PARALLEL."""
    handle_or_id = channel_base_url.rsplit("/", 1)[-1]
    community_url = (
        f"https://www.youtube.com/{'channel/' + handle_or_id if handle_or_id.startswith('UC') else '@' + handle_or_id.lstrip('@')}/community"
    )
    log("Fetching community posts page ...")
    r = requests.get(community_url, headers=HEADERS, timeout=30)
    r.raise_for_status()

    m = re.search(r"var ytInitialData = ({.*?});</script>", r.text, re.DOTALL)
    if not m:
        m = re.search(r"ytInitialData\s*=\s*({.*?});", r.text, re.DOTALL)
    if not m:
        log("! Could not find ytInitialData — community posts may be disabled.")
        return [], community_url

    data = json.loads(m.group(1))

    def extract_posts(payload):
        posts = []
        def walk(n):
            if isinstance(n, dict):
                if "backstagePostRenderer" in n:
                    posts.append(n["backstagePostRenderer"])
                for v in n.values():
                    walk(v)
            elif isinstance(n, list):
                for v in n:
                    walk(v)
        walk(payload)
        return posts

    posts_renderers = extract_posts(data)
    conts = find_continuation_tokens(data)
    continuation = conts[-1] if conts else None

    # Paginate (must stay sequential — each page depends on previous token)
    pages = 0
    while continuation and (not max_posts or len(posts_renderers) < max_posts) and pages < 40:
        try:
            more = innertube_browse(continuation=continuation)
        except Exception as e:
            log(f"! community pagination stopped: {e}")
            break
        new_posts = extract_posts(more)
        if not new_posts:
            break
        posts_renderers.extend(new_posts)
        conts = find_continuation_tokens(more)
        continuation = conts[-1] if conts else None
        pages += 1
        time.sleep(0.4)

    if max_posts:
        posts_renderers = posts_renderers[:max_posts]

    posts = [parse_post(pr) for pr in posts_renderers]
    log(f"-> community: found {len(posts)} posts")

    # Fetch every post's comments IN PARALLEL
    if fetch_comments and posts:
        with ThreadPoolExecutor(max_workers=min(workers, len(posts))) as ex:
            futures = {ex.submit(fetch_post_comments_worker, p): i for i, p in enumerate(posts)}
            for fut in as_completed(futures):
                idx = futures[fut]
                try:
                    posts[idx] = fut.result()
                except Exception as e:
                    log(f"  ! post comments failed: {e}")

    return posts, community_url


# --------------------------------------------------------------------------
# Main pipeline (concurrent)
# --------------------------------------------------------------------------

def scrape_channel(url: str, max_videos: int | None, max_comments: int | None,
                   max_posts: int | None, include_transcripts=True,
                   include_posts=True, workers: int = 8) -> dict:
    url = normalize_channel_url(url)
    ch = resolve_channel(url)
    base = ch["url"]

    result = {
        "source_url": url,
        "scraped_at": datetime.now(timezone.utc).isoformat(),
        "channel": ch,
        "videos": {"items": []},
        "shorts": {"items": []},
        "live": {"items": []},
        "posts": [],
    }
    tabs = [("videos", "videos"), ("shorts", "shorts"), ("streams", "live")]

    # ---- PHASE 1: list all three tabs SIMULTANEOUSLY ----------------------
    log(f"Listing videos + shorts + live tabs in parallel ...")
    listed: dict[str, list[dict]] = {}
    with ThreadPoolExecutor(max_workers=len(tabs)) as ex:
        futs = {ex.submit(list_channel_items, base, tab, max_videos): key
                for tab, key in tabs}
        for fut in as_completed(futs):
            key = futs[fut]
            try:
                listed[key] = fut.result()
            except Exception as e:
                log(f"! listing {key} failed: {e}")
                listed[key] = []

    jobs = [(key, i, item) for key in ("videos", "shorts", "live") for i, item in enumerate(listed.get(key, []))]
    _progress["total"] = len(jobs)
    log(f"Total media items to scrape: {len(jobs)} "
        f"(videos: {len(listed.get('videos', []))}, shorts: {len(listed.get('shorts', []))}, "
        f"live: {len(listed.get('live', []))})")

    # ---- PHASE 2: process EVERYTHING in parallel --------------------------
    buckets: dict[str, list] = {k: [] for k, _ in tabs}
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futures = {ex.submit(process_item, item, key, include_transcripts, max_comments): (key, i)
                   for key, i, item in jobs}
        for fut in as_completed(futures):
            key, i = futures[fut]
            try:
                buckets[key].append((i, fut.result()))
            except Exception as e:
                log(f"  ! [{key}] item failed: {e}")

    # Restore original order per section
    for key in buckets:
        buckets[key].sort(key=lambda pair: pair[0])
        result[key]["items"] = [item for _, item in buckets[key]]

    # ---- PHASE 3: community posts -----------------------------------------
    if include_posts:
        result["posts"], _ = fetch_community_posts(base, max_posts, workers, fetch_comments=True)

    return result


def render_txt(result: dict) -> str:
    L = []
    ch = result["channel"]

    L.append("=" * 80)
    L.append("YOUTUBE CHANNEL FULL SCRAPE")
    L.append("=" * 80)
    L.append(f"Channel       : {ch['name']}")
    L.append(f"Channel ID    : {ch['channel_id']}")
    L.append(f"URL           : {ch['url']}")
    L.append(f"Subscribers   : {ch.get('subscriber_count')}")
    L.append(f"Description   : {ch.get('description', '')[:500]}")
    L.append(f"Scraped at    : {result['scraped_at']}")
    L.append("")

    for kind in ("videos", "shorts", "live"):
        section = result[kind]
        L.append("")
        L.append("#" * 80)
        L.append(f"# {kind.upper()}  ({len(section['items'])} items)")
        L.append("#" * 80)
        for i, it in enumerate(section["items"], 1):
            d = it.get("details", {})
            tr = it.get("transcript")
            L.append("")
            L.append("-" * 80)
            L.append(f"[{kind.upper()} {i}] {it.get('title')}")
            L.append(f"URL          : {it.get('url')}")
            L.append(f"Published    : {d.get('upload_date')}")
            L.append(f"Views/Likes  : {d.get('view_count')} / {d.get('like_count')}")
            if kind == "live":
                L.append(f"Live status  : {d.get('live_status')}")
            L.append("")
            L.append("DESCRIPTION:")
            L.append(d.get("description", "") or "(none)")
            L.append("")
            if tr:
                L.append(f"TRANSCRIPT ({tr.get('language')}, generated={tr.get('is_generated')}):")
                L.append(tr.get("full_text", ""))
            else:
                L.append("TRANSCRIPT: (unavailable)")
            L.append("")
            comments = it.get("comments", [])
            L.append(f"COMMENTS ({len(comments)}):")
            for c in comments:
                reply_indent = "    " if c.get("parent") else ""
                L.append(f"{reply_indent}> {c.get('author')} ({c.get('like_count')} likes): {c.get('text')}")

    posts = result.get("posts", [])
    L.append("")
    L.append("#" * 80)
    L.append(f"# COMMUNITY POSTS  ({len(posts)} posts)")
    L.append("#" * 80)
    for i, p in enumerate(posts, 1):
        L.append("")
        L.append("-" * 80)
        L.append(f"[POST {i}] {p.get('post_id', '')}")
        L.append(f"Time : {p.get('publish_time')}   Likes: {p.get('like_count')}")
        L.append("")
        L.append(p.get("post_text", "") or "(no text)")
        att = p.get("attachments", {})
        if att.get("images"):
            L.append(f"[images: {len(att['images'])}]")
        if att.get("poll"):
            L.append("[contains a poll]")
        if att.get("videos"):
            for v in att["videos"]:
                L.append(f"[attached video] {v.get('title')} https://www.youtube.com/watch?v={v.get('video_id')}")
        L.append("")
        cs = p.get("comments", [])
        L.append(f"POST COMMENTS ({len(cs)}):")
        for c in cs:
            L.append(f"  > {c.get('author')}: {c.get('text')}")

    return "\n".join(L)


def main():
    ap = argparse.ArgumentParser(description="Concurrently scrape a whole YouTube channel into JSON + TXT on Desktop")
    ap.add_argument("channel_url", help="Any YouTube channel link (@handle, /channel/, /c/, /user/)")
    ap.add_argument("--max-videos", type=int, default=None, help="Max items per tab (default: all)")
    ap.add_argument("--max-comments", type=int, default=None, help="Max comments per video (default: all)")
    ap.add_argument("--max-posts", type=int, default=None, help="Max community posts (default: all)")
    ap.add_argument("--workers", type=int, default=8, help="Parallel workers (default 8; don't go crazy or YT rate-limits you)")
    ap.add_argument("--no-transcripts", action="store_true", help="Skip transcripts")
    ap.add_argument("--no-posts", action="store_true", help="Skip community posts")
    ap.add_argument("--outdir", default=DESKTOP, help=f"Output directory (default: {DESKTOP})")
    args = ap.parse_args()

    t0 = time.time()
    log(f"Starting CONCURRENT scrape of {args.channel_url} with {args.workers} workers")
    result = scrape_channel(
        args.channel_url,
        args.max_videos,
        args.max_comments,
        args.max_posts,
        include_transcripts=not args.no_transcripts,
        include_posts=not args.no_posts,
        workers=args.workers,
    )

    os.makedirs(args.outdir, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    slug = re.sub(r"[^A-Za-z0-9_-]+", "_", result["channel"]["name"] or "channel").strip("_")

    json_path = os.path.join(args.outdir, f"{slug}_full_scrape_{stamp}.json")
    txt_path = os.path.join(args.outdir, f"{slug}_full_scrape_{stamp}.txt")

    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False, indent=2)
    with open(txt_path, "w", encoding="utf-8") as f:
        f.write(render_txt(result))

    mins = (time.time() - t0) / 60
    total_videos = sum(len(result[k]["items"]) for k in ("videos", "shorts", "live"))
    log("DONE ✅")
    log(f"  Videos+Shorts+Live : {total_videos}")
    log(f"  Community posts    : {len(result['posts'])}")
    log(f"  JSON -> {json_path}")
    log(f"  TXT  -> {txt_path}")
    log(f"  Took {mins:.1f} min")


if __name__ == "__main__":
    main()
