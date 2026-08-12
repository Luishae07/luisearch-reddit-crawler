#!/usr/bin/env python3
"""Render-hosted Lemmy crawler.

Started life targeting Reddit -- Reddit's HTML walls bots ("please wait for
verification"), and even its plain JSON API (old.reddit.com/.../top.json)
403s / login-redirects everyone including datacenter IPs, confirmed both
from this box's home IP and from Render's. Root cause turned out to be
client/TLS fingerprinting, not IP reputation. Getting proper access needs
either Reddit's OAuth API (blocked right now by a broken "Responsible
Builder Policy" step in their own app-creation flow -- a known, open
upstream issue) or paid JS-rendering credits.

Lemmy -- the open, federated Reddit-alternative -- has no bot wall at all
and a clean public JSON API needing no auth, no JS rendering, no credits.
Structurally the same shape as Reddit (communities ~ subreddits, posts,
comments, votes), so this is a straight swap of target.

Pulls the instance list dynamically from lemmyverse's public directory
(~500 known instances, ranked by activity score) instead of a hardcoded
handful, and deep-paginates each one via Lemmy's cursor-based pagination
(sort=New) instead of just the top ~40 -- that's the actual lever for scale:
one instance alone can yield thousands of posts by paging back through New,
not just the current front page.

Pushes results to /api/crawl-ingest -- same as railway/apify_crawler's
pattern, since this box's search-index.db only exists locally. Comments are
only fetched for a sample of posts per page (not every single one) to keep
throughput high -- with deep pagination across dozens of instances, an extra
HTTP round-trip per post would dominate wall-clock time for little gain,
since the post title+body alone is already real, distinct, indexable content.

Env vars:
  INGEST_URL   -- e.g. https://<tunnel>/api/crawl-ingest
  INGEST_TOKEN -- bearer token for that endpoint
"""
import json, os, threading, time, urllib.error, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed

INGEST_URL = os.environ['INGEST_URL']
INGEST_TOKEN = os.environ['INGEST_TOKEN']
STATUS_REPORT_URL = INGEST_URL.rsplit('/', 1)[0] + '/crawl-status-report'
INSTANCE_LIST_URL = 'https://data.lemmyverse.net/data/instance.min.json'

UA = 'LuisearchLemmyCrawler/1.0 (+https://luisearch.pages.dev)'

NUM_INSTANCES = int(os.environ.get('NUM_INSTANCES', 50))
PAGES_PER_INSTANCE = int(os.environ.get('PAGES_PER_INSTANCE', 40))  # ~50 posts/page
POSTS_PER_PAGE = 50
COMMENT_SAMPLE_EVERY = 5  # fetch comments for 1 in every N posts, not all
MAX_WORKERS = 8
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


def get_instances(n=NUM_INSTANCES):
    data = fetch_json(INSTANCE_LIST_URL, timeout=30)
    data.sort(key=lambda x: -x.get('score', 0))
    return [x['base'] for x in data[:n] if x.get('base')]


def crawl_instance(instance, pages=PAGES_PER_INSTANCE):
    """Deep-paginates one Lemmy instance's Local/New feed via cursor
    pagination -- yields far more posts than just the current front page."""
    pages_out = []
    cursor = None
    post_count = 0
    for i in range(pages):
        url = f'https://{instance}/api/v3/post/list?type_=Local&sort=New&limit={POSTS_PER_PAGE}'
        if cursor:
            url += f'&page_cursor={cursor}'
        try:
            data = fetch_json(url)
        except Exception:
            break
        posts = data.get('posts', [])
        if not posts:
            break
        for item in posts:
            post = item.get('post', {})
            community = item.get('community', {})
            counts = item.get('counts', {})
            title = (post.get('name') or '').strip()
            post_id = post.get('id')
            if not title or not post_id:
                continue
            page_url = f'https://{instance}/post/{post_id}'
            body = (post.get('body') or '').strip()
            post_count += 1

            comments_text = ''
            if post_count % COMMENT_SAMPLE_EVERY == 0:
                try:
                    c_url = f'https://{instance}/api/v3/comment/list?post_id={post_id}&sort=Top&limit=10'
                    c_data = fetch_json(c_url, timeout=10)
                    bodies = [
                        (c.get('comment', {}).get('content') or '').strip()
                        for c in c_data.get('comments', [])
                    ]
                    comments_text = ' '.join(b for b in bodies if b)[:2000]
                except Exception:
                    pass

            content = f'{body} {comments_text}'.strip()[:5000]
            if not content:
                content = title
            score = counts.get('score', 0)
            num_comments = counts.get('comments', 0)
            community_name = community.get('name', '')
            description = f'!{community_name}@{instance} • {score} points • {num_comments} comments'
            pages_out.append({
                'url': page_url, 'title': title, 'content': content,
                'description': description, 'links': [],
            })
        cursor = data.get('next_page')
        if not cursor:
            break
    return pages_out


def ingest(pages):
    """Chunked -- the ingest endpoint caps at 500 pages/request server-side,
    and with deep pagination a single instance can yield thousands."""
    total_new = 0
    for i in range(0, len(pages), 500):
        chunk = pages[i:i + 500]
        req = urllib.request.Request(
            INGEST_URL, data=json.dumps({'pages': chunk}).encode(), method='POST',
            headers={'Authorization': f'Bearer {INGEST_TOKEN}', 'Content-Type': 'application/json'})
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                total_new += json.loads(r.read()).get('new_pages', 0)
        except Exception as e:
            print(f'  ingest chunk failed: {e}', flush=True)
    return total_new


def run():
    try:
        instances = get_instances()
    except Exception as e:
        print(f'failed to fetch instance list: {e}', flush=True)
        return
    print(f'Crawling {len(instances)} instances (up to {PAGES_PER_INSTANCE} pages each)...', flush=True)
    stats_lock = threading.Lock()
    total_new = 0
    done = 0
    report_status('starting', 0, len(instances), 0)

    def process_one(instance):
        nonlocal total_new, done
        try:
            pages = crawl_instance(instance)
        except Exception as e:
            print(f'  {instance} failed: {e}', flush=True)
            with stats_lock:
                done += 1
            return
        new_here = ingest(pages)
        print(f'  +{new_here} new pages from {instance} ({len(pages)} fetched)', flush=True)
        with stats_lock:
            total_new += new_here
            done += 1
            report_status(f'crawling ({done}/{len(instances)})', done, len(instances), total_new)

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        futures = [ex.submit(process_one, inst) for inst in instances]
        for f in as_completed(futures):
            f.result()

    print(f'\nDone. {total_new} new pages indexed from Lemmy.', flush=True)
    report_status('done', done, len(instances), total_new)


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
