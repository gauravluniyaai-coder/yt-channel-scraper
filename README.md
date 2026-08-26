# 📺 YouTube Channel Full Scraper ⚡ (Concurrent)

Paste a YouTube **channel link** → get **everything** in a single JSON + single TXT file, saved straight to your **Desktop**.

## ⚡ Concurrent by design

Everything runs **simultaneously**, not one by one:
- Videos, Shorts, and Live tabs are all listed at the same time
- Every video/short/live item is processed (transcript + comments) in a parallel thread pool (`--workers 8` default)
- Community post comments are also fetched in parallel

This makes big channels ~8x faster than a sequential scrape.

## What it pulls

| Content | Transcript | Comments |
|---|---|---|
| 🎬 Videos | ✅ captions | ✅ incl. replies |
| ⚡ Shorts | ✅ captions | ✅ |
| 🔴 Live VODs | ✅ captions | ✅ |
| 📢 Community Posts | — (text/likes/attachments) | ✅ comments on each post |

No YouTube Data API key required — it uses the public web endpoints via `yt-dlp`, `youtube-transcript-api`, and YouTube's internal innertube API.

## Setup

```bash
pip install -r requirements.txt
```

## Usage

```bash
# Everything (can take a long time on big channels!)
python youtube_channel_scraper.py "https://www.youtube.com/@MrBeast"

# Test run: only 5 items per tab, 50 comments per video
python youtube_channel_scraper.py "https://www.youtube.com/@Fireship" --max-videos 5 --max-comments 50

# Skip community posts or transcripts
python youtube_channel_scraper.py "https://www.youtube.com/@veritasium" --no-posts
python youtube_channel_scraper.py "https://www.youtube.com/@lexfridman" --no-transcripts
```

Accepted link formats:
- `https://www.youtube.com/@handle`
- `https://www.youtube.com/channel/UCxxxx`
- `https://www.youtube.com/c/CustomName`
- `https://www.youtube.com/user/OldStyle`

## Output

Two files on your Desktop:

- `<ChannelName>_full_scrape_<timestamp>.json` — full structured data (transcripts with timestamps, all comments, post attachments)
- `<ChannelName>_full_scrape_<timestamp>.txt` — human-readable flat document

## Flags

| Flag | Effect |
|---|---|
| `--max-videos N` | Limit per tab (videos/shorts/live) |
| `--max-comments N` | Limit comments per video |
| `--max-posts N` | Limit community posts |
| `--no-transcripts` | Skip caption fetching (much faster) |
| `--no-posts` | Skip community posts |
| `--outdir PATH` | Save somewhere other than Desktop |

## Notes & caveats

- Videos without any captions get `"transcript": null`.
- Very large channels can take hours; use `--max-videos` for a first pass.
- Community-post scraping is best-effort (YouTube has no public API for it) — polls/images are flagged but not OCR'd.
- Rate-limit friendly: small delays between requests.
- For personal/research use. Respect YouTube's ToS and creators' rights.

## License

MIT
