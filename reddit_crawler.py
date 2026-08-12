#!/usr/bin/env python3
"""Render-hosted Reddit crawler.

Reddit's HTML pages return a "please wait for verification" wall (confirmed:
the only 2 reddit.com rows in search-index.db are that interstitial, not
real content) and even the plain JSON API (old.reddit.com/.../top.json)
403s / redirects to a login wall from this box's home IP. Reddit's JSON
endpoints need no JS rendering at all though -- they ARE the real content,
structured -- so this just needs to run from an IP Reddit hasn't walled.
Hence Render instead of the local box.

Pulls top posts (and their top comments) from a curated subreddit list via
old.reddit.com's public JSON API, then pushes them to /api/crawl-ingest --
same as railway/apify_crawler's pattern, since this box's search-index.db
only exists locally.

Env vars:
  INGEST_URL   -- e.g. https://<tunnel>/api/crawl-ingest
  INGEST_TOKEN -- bearer token for that endpoint
"""
import json, os, threading, time, urllib.error, urllib.parse, urllib.request

INGEST_URL = os.environ['INGEST_URL']
INGEST_TOKEN = os.environ['INGEST_TOKEN']
STATUS_REPORT_URL = INGEST_URL.rsplit('/', 1)[0] + '/crawl-status-report'

UA = ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
      '(KHTML, like Gecko) Chrome/124.0 Safari/537.36')

SUBREDDITS = [
    'technology', 'science', 'programming', 'worldnews', 'todayilearned',
    'askscience', 'explainlikeimfive', 'space', 'gaming', 'movies',
    'books', 'history', 'philosophy', 'DIY', 'gadgets', 'linux',
    'MachineLearning', 'personalfinance', 'cooking', 'fitness', 'travel',
    'AskReddit', 'dataisbeautiful', 'artificial', 'homeimprovement',
    'buildapc', 'cars', 'photography', 'music', 'boardgames',
]

POSTS_PER_SUB = 25
PASS_INTERVAL_SECONDS = 3 * 60 * 60


def report_status(state, subs_done, subs_total, new_pages):
    req = urllib.request.Request(
        STATUS_REPORT_URL,
        data=json.dumps({
            'state': state, 'sites_done': subs_done, 'sites_total': subs_total,
            'new_pages': new_pages, 'budget_left': 'n/a (reddit json api, no budget)',
        }).encode(),
        method='POST',
        headers={'Authorization': f'Bearer {INGEST_TOKEN}', 'Content-Type': 'application/json'},
    )
    try:
        urllib.request.urlopen(req, timeout=15)
    except Exception:
        pass


def fetch_json(url, timeout=15):
    req = urllib.request.Request(url, headers={'User-Agent': UA, 'Accept': 'application/json'})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read())


def crawl_subreddit(sub, limit=POSTS_PER_SUB):
    """Top posts for one subreddit, each turned into an indexable page --
    selftext (or link target) plus the top few comments, so the page has
    real discussion content, not just a title."""
    url = f'https://old.reddit.com/r/{sub}/top.json?limit={limit}&t=day&raw_json=1'
    data = fetch_json(url)
    pages = []
    for child in data.get('data', {}).get('children', []):
        p = child.get('data', {})
        permalink = p.get('permalink')
        title = (p.get('title') or '').strip()
        if not permalink or not title:
            continue
        page_url = 'https://www.reddit.com' + permalink
        selftext = (p.get('selftext') or '').strip()
        score = p.get('score', 0)
        num_comments = p.get('num_comments', 0)

        comments_text = ''
        try:
            c_url = f'https://old.reddit.com{permalink}.json?limit=8&raw_json=1'
            c_data = fetch_json(c_url, timeout=15)
            if isinstance(c_data, list) and len(c_data) > 1:
                comments = c_data[1].get('data', {}).get('children', [])
                bodies = []
                for c in comments:
                    body = (c.get('data', {}).get('body') or '').strip()
                    if body and body not in ('[deleted]', '[removed]'):
                        bodies.append(body)
                comments_text = ' '.join(bodies)[:3000]
        except Exception:
            pass

        content = f'{selftext} {comments_text}'.strip()[:5000]
        if not content:
            content = title  # link-only posts still get indexed on title+comments
        description = f'r/{sub} • {score} points • {num_comments} comments'
        pages.append({
            'url': page_url, 'title': title, 'content': content,
            'description': description, 'links': [],
        })
    return pages


def ingest(pages):
    if not pages:
        return 0
    req = urllib.request.Request(
        INGEST_URL, data=json.dumps({'pages': pages}).encode(), method='POST',
        headers={'Authorization': f'Bearer {INGEST_TOKEN}', 'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return json.loads(r.read()).get('new_pages', 0)
    except Exception as e:
        print(f'  ingest failed: {e}', flush=True)
        return 0


def run():
    total_new = 0
    subs_done = 0
    report_status('starting', 0, len(SUBREDDITS), 0)
    for sub in SUBREDDITS:
        print(f'Crawling r/{sub}...', flush=True)
        report_status(f'crawling:r/{sub}', subs_done, len(SUBREDDITS), total_new)
        try:
            pages = crawl_subreddit(sub)
        except urllib.error.HTTPError as e:
            print(f'  r/{sub} failed: HTTP {e.code}', flush=True)
            subs_done += 1
            continue
        except Exception as e:
            print(f'  r/{sub} failed: {e}', flush=True)
            subs_done += 1
            continue
        new_here = ingest(pages)
        print(f'  +{new_here} new pages from r/{sub} ({len(pages)} fetched)', flush=True)
        total_new += new_here
        subs_done += 1
        report_status(f'crawling:r/{sub}', subs_done, len(SUBREDDITS), total_new)
        time.sleep(2)  # be polite to Reddit's API between subs
    print(f'\nDone. {total_new} new pages indexed from Reddit.', flush=True)
    report_status('done', subs_done, len(SUBREDDITS), total_new)


def crawl_loop():
    while True:
        try:
            run()
        except Exception as e:
            print(f'pass failed: {e}', flush=True)
        print(f'sleeping {PASS_INTERVAL_SECONDS // 3600}h before next pass', flush=True)
        time.sleep(PASS_INTERVAL_SECONDS)


if __name__ == '__main__':
    # Render's free tier only allows Web Services (must bind $PORT), not
    # Background Workers -- same pattern as railway/apify_crawler: the real
    # crawl loop runs in a thread, this trivial HTTP server just satisfies
    # that requirement / gives something to health-check against.
    import http.server

    threading.Thread(target=crawl_loop, daemon=True).start()

    port = int(os.environ.get('PORT', 8080))

    class HealthHandler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            self.send_response(200)
            self.send_header('Content-Type', 'text/plain')
            self.end_headers()
            self.wfile.write(b'luisearch-reddit-crawler: running\n')

    http.server.HTTPServer(('0.0.0.0', port), HealthHandler).serve_forever()
