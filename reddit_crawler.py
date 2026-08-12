#!/usr/bin/env python3
"""Render-hosted Lemmy crawler.

Started life targeting Reddit -- Reddit's HTML walls bots ("please wait for
verification"), and even its plain JSON API (old.reddit.com/.../top.json)
403s / login-redirects everyone including datacenter IPs, confirmed both
from this box's home IP and from Render's. Root cause turned out to be
client/TLS fingerprinting, not IP reputation: the exact same request via curl
got a redirect while Python's urllib got a flat 404, on both boxes. Getting
proper access needs either Reddit's OAuth API (blocked right now by a broken
"Responsible Builder Policy" step in their own app-creation flow -- a known,
open upstream issue, not fixable on our end) or paid JS-rendering credits.

Lemmy -- the open, federated Reddit-alternative -- has no bot wall at all
(federated instances want to be crawled/discovered) and a clean public JSON
API needing no auth, no JS rendering, no credits. Structurally the same
shape as Reddit (communities ~ subreddits, posts, comments, votes), so this
is a straight swap of target, not a new architecture.

Pulls active posts (and top comments) from a few large Lemmy instances, then
pushes them to /api/crawl-ingest -- same as railway/apify_crawler's pattern,
since this box's search-index.db only exists locally.

Env vars:
  INGEST_URL   -- e.g. https://<tunnel>/api/crawl-ingest
  INGEST_TOKEN -- bearer token for that endpoint
"""
import json, os, threading, time, urllib.error, urllib.parse, urllib.request

INGEST_URL = os.environ['INGEST_URL']
INGEST_TOKEN = os.environ['INGEST_TOKEN']
STATUS_REPORT_URL = INGEST_URL.rsplit('/', 1)[0] + '/crawl-status-report'

UA = 'LuisearchLemmyCrawler/1.0 (+https://luisearch.pages.dev)'

# A handful of the largest general-purpose Lemmy instances -- each one's
# "Local" post list already spans hundreds of communities on that instance,
# so this doesn't need a per-community seed list the way Reddit would have.
INSTANCES = [
    'lemmy.world',
    'lemmy.ml',
    'sh.itjust.works',
    'lemmy.ca',
    'sopuli.xyz',
    'programming.dev',
    'infosec.pub',
    'discuss.tchncs.de',
]

POSTS_PER_INSTANCE = 40
PASS_INTERVAL_SECONDS = 3 * 60 * 60


def report_status(state, done, total, new_pages):
    req = urllib.request.Request(
        STATUS_REPORT_URL,
        data=json.dumps({
            'state': state, 'sites_done': done, 'sites_total': total,
            'new_pages': new_pages, 'budget_left': 'n/a (lemmy public api, no budget)',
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


def crawl_instance(instance, limit=POSTS_PER_INSTANCE):
    """Active posts from one Lemmy instance, each turned into an indexable
    page -- body text (or link target) plus top comments, so the page has
    real discussion content, not just a title."""
    url = f'https://{instance}/api/v3/post/list?type_=Local&sort=Active&limit={limit}'
    data = fetch_json(url)
    pages = []
    for item in data.get('posts', []):
        post = item.get('post', {})
        community = item.get('community', {})
        counts = item.get('counts', {})
        title = (post.get('name') or '').strip()
        post_id = post.get('id')
        if not title or not post_id:
            continue
        page_url = f'https://{instance}/post/{post_id}'
        body = (post.get('body') or '').strip()

        comments_text = ''
        try:
            c_url = f'https://{instance}/api/v3/comment/list?post_id={post_id}&sort=Top&limit=10'
            c_data = fetch_json(c_url, timeout=15)
            bodies = [
                (c.get('comment', {}).get('content') or '').strip()
                for c in c_data.get('comments', [])
            ]
            comments_text = ' '.join(b for b in bodies if b)[:3000]
        except Exception:
            pass

        content = f'{body} {comments_text}'.strip()[:5000]
        if not content:
            content = title  # link-only posts still get indexed on title+comments
        score = counts.get('score', 0)
        num_comments = counts.get('comments', 0)
        community_name = community.get('name', '')
        description = f'!{community_name}@{instance} • {score} points • {num_comments} comments'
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
    done = 0
    report_status('starting', 0, len(INSTANCES), 0)
    for instance in INSTANCES:
        print(f'Crawling {instance}...', flush=True)
        report_status(f'crawling:{instance}', done, len(INSTANCES), total_new)
        try:
            pages = crawl_instance(instance)
        except urllib.error.HTTPError as e:
            print(f'  {instance} failed: HTTP {e.code}', flush=True)
            done += 1
            continue
        except Exception as e:
            print(f'  {instance} failed: {e}', flush=True)
            done += 1
            continue
        new_here = ingest(pages)
        print(f'  +{new_here} new pages from {instance} ({len(pages)} fetched)', flush=True)
        total_new += new_here
        done += 1
        report_status(f'crawling:{instance}', done, len(INSTANCES), total_new)
        time.sleep(2)  # be polite between instances
    print(f'\nDone. {total_new} new pages indexed from Lemmy.', flush=True)
    report_status('done', done, len(INSTANCES), total_new)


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
            self.wfile.write(b'luisearch-lemmy-crawler: running\n')

    http.server.HTTPServer(('0.0.0.0', port), HealthHandler).serve_forever()
