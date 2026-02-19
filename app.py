import os
import re
import time
import json
import base64
import hashlib
import threading
import queue
from pathlib import Path

import requests as http_client
from flask import Flask, render_template, request, jsonify, Response

app = Flask(__name__)

COLLECTIONS_DIR = Path(__file__).parent / "collections"
COLLECTIONS_DIR.mkdir(exist_ok=True)
SEEK_FILE = Path(__file__).parent / "seek.txt"

GITHUB_API = "https://api.github.com"
GITHUB_TOKEN = os.environ.get("GITHUB_TOKEN", "")


# ---------------------------------------------------------------------------
# GitHub API client — Events API + Repos/Trees/Contents (core API only)
# ---------------------------------------------------------------------------
# Flow: GET /events → filter PushEvent → for each repo use payload.head (commit),
# get commit → tree SHA → get tree recursive → find blobs matching filename →
# GET /repos/.../contents/{path}?ref=commit_sha, decode base64, save.
# Core API: 5 000 requests/hour authenticated. Throttle ~0.75s between calls (~4800/hr).
# Serial requests only; honour x-ratelimit-remaining, retry-after, exponential backoff.
# ---------------------------------------------------------------------------


class GitHubClient:
    CORE_INTERVAL = 0.75
    SEARCH_INTERVAL = 7.0  # code search: 9 req/min

    def __init__(self, token: str):
        self.token = token
        self.core_remaining = 5000
        self.core_reset = 0
        self.search_remaining = 9
        self.search_reset = 0
        self._last_core = 0.0
        self._last_search = 0.0
        self._lock = threading.Lock()

    def _base_headers(self):
        h = {
            "Accept": "application/vnd.github+json",
            "User-Agent": "GitBot-File-Collector/1.0",
            "X-GitHub-Api-Version": "2022-11-28",
        }
        if self.token:
            h["Authorization"] = f"Bearer {self.token}"
        return h

    def _update_limits(self, headers, is_search=False):
        with self._lock:
            r = headers.get("X-RateLimit-Remaining")
            t = headers.get("X-RateLimit-Reset")
            if r is not None:
                if is_search:
                    self.search_remaining = int(r)
                else:
                    self.core_remaining = int(r)
            if t is not None:
                if is_search:
                    self.search_reset = int(t)
                else:
                    self.core_reset = int(t)

    def _wait_for_quota(self):
        with self._lock:
            remaining = self.core_remaining
            reset_ts = self.core_reset
        if remaining <= 2 and reset_ts > 0:
            wait = max(0, reset_ts - time.time()) + 2
            if wait > 0:
                time.sleep(min(wait, 600))

    def _throttle_core(self):
        elapsed = time.time() - self._last_core
        gap = self.CORE_INTERVAL - elapsed
        if gap > 0:
            time.sleep(gap)
        self._last_core = time.time()

    def _core_get(self, url: str, params: dict | None = None, max_retries=4):
        self._wait_for_quota()
        self._throttle_core()
        backoff = 60
        for _ in range(max_retries):
            resp = http_client.get(
                url,
                headers=self._base_headers(),
                params=params,
                timeout=30,
            )
            self._update_limits(resp.headers)
            if resp.status_code == 200:
                return resp
            if resp.status_code in (403, 429):
                retry_after = resp.headers.get("Retry-After")
                delay = int(retry_after) + 1 if retry_after else backoff
                time.sleep(min(delay, 600))
                backoff *= 2
                continue
            if resp.status_code == 404:
                return resp
            resp.raise_for_status()
        return resp

    def get_events(self, page=1, per_page=100):
        url = f"{GITHUB_API}/events"
        return self._core_get(url, params={"page": page, "per_page": per_page})

    def get_commit(self, owner: str, repo: str, ref: str):
        url = f"{GITHUB_API}/repos/{owner}/{repo}/git/commits/{ref}"
        return self._core_get(url)

    def get_tree(self, owner: str, repo: str, tree_sha: str):
        url = f"{GITHUB_API}/repos/{owner}/{repo}/git/trees/{tree_sha}"
        return self._core_get(url, params={"recursive": "1"})

    def get_contents(self, owner: str, repo: str, path: str, ref: str):
        from urllib.parse import quote
        enc_path = quote(path, safe="")
        url = f"{GITHUB_API}/repos/{owner}/{repo}/contents/{enc_path}"
        return self._core_get(url, params={"ref": ref})

    def get_url(self, full_url: str):
        """GET a full URL (e.g. from Link next) with same throttling and rate-limit handling."""
        self._wait_for_quota()
        self._throttle_core()
        resp = http_client.get(full_url, headers=self._base_headers(), timeout=30)
        if resp.headers:
            self._update_limits(resp.headers, is_search=False)
        return resp

    def search_code(self, q: str, page=1, per_page=100):
        """Code search with text-match fragments (9 req/min)."""
        with self._lock:
            remaining = self.search_remaining
            reset_ts = self.search_reset
        if remaining <= 1 and reset_ts > 0:
            wait = max(0, reset_ts - time.time()) + 2
            if wait > 0:
                time.sleep(min(wait, 600))
        elapsed = time.time() - self._last_search
        gap = self.SEARCH_INTERVAL - elapsed
        if gap > 0:
            time.sleep(gap)
        self._last_search = time.time()
        headers = {**self._base_headers(), "Accept": "application/vnd.github.text-match+json"}
        resp = http_client.get(
            f"{GITHUB_API}/search/code",
            headers=headers,
            params={"q": q, "per_page": per_page, "page": page},
            timeout=30,
        )
        self._update_limits(resp.headers, is_search=True)
        return resp

    def rate_status(self):
        with self._lock:
            return {"core_remaining": self.core_remaining, "core_reset": self.core_reset}


def _parse_link_next(link_header: str | None) -> str | None:
    if not link_header:
        return None
    for part in link_header.split(","):
        part = part.strip()
        m = re.match(r'<([^>]+)>;\s*rel="next"', part)
        if m:
            return m.group(1)
    return None


github = GitHubClient(GITHUB_TOKEN)

# ---------------------------------------------------------------------------
# Job management
# ---------------------------------------------------------------------------

jobs = {}


class Job:
    def __init__(self, filename: str):
        self.id = hashlib.md5(f"{filename}{time.time()}".encode()).hexdigest()[:12]
        self.filename = filename
        self.active = True
        self.queue: queue.Queue = queue.Queue()
        self.downloaded = 0
        self.skipped = 0
        self.errors = 0
        self.thread: threading.Thread | None = None


def _emit(job: Job, event_type: str, **data):
    job.queue.put(json.dumps({"type": event_type, **data}))


def _collect(job: Job):
    """Endless collection: poll GET /events (newest first), process only PushEvent,
    use payload.head = latest pushed commit; each cycle follows pagination then
    cooldown and re-polls so new pushes are picked up continuously."""
    run_dir = COLLECTIONS_DIR / job.filename.replace(".", "_")
    run_dir.mkdir(parents=True, exist_ok=True)

    seen_files: set[str] = set()
    processed_pushes: set[tuple[str, str]] = set()
    counter = 0
    cycle = 0
    target_basename = os.path.basename(job.filename)

    _emit(job, "started", filename=job.filename, save_dir=str(run_dir))

    while job.active:
        cycle += 1
        page = 1
        next_url = None

        _emit(job, "cycle_start", cycle=cycle, rate=github.rate_status())

        while job.active:
            try:
                if next_url:
                    resp = github.get_url(next_url)
                else:
                    resp = github.get_events(page=page, per_page=100)

                if resp.status_code != 200:
                    _emit(job, "events_error", status=resp.status_code, detail=resp.text[:200])
                    time.sleep(10)
                    break

                events = resp.json()
                next_url = _parse_link_next(resp.headers.get("Link"))

                _emit(
                    job, "events",
                    page=page,
                    count=len(events),
                    rate=github.rate_status(),
                )

                push_events = [e for e in events if e.get("type") == "PushEvent"]
                for event in push_events:
                    if not job.active:
                        break
                    repo_name = event.get("repo", {}).get("name")
                    payload = event.get("payload", {})
                    head_sha = payload.get("head")
                    if not repo_name or not head_sha:
                        continue
                    if "/" not in repo_name:
                        continue
                    push_key = (repo_name, head_sha)
                    if push_key in processed_pushes:
                        job.skipped += 1
                        continue
                    processed_pushes.add(push_key)
                    owner, repo = repo_name.split("/", 1)

                    try:
                        commit_resp = github.get_commit(owner, repo, head_sha)
                        if commit_resp.status_code != 200:
                            job.errors += 1
                            continue
                        commit_data = commit_resp.json()
                        tree_sha = commit_data.get("tree", {}).get("sha")
                        if not tree_sha:
                            continue

                        tree_resp = github.get_tree(owner, repo, tree_sha)
                        if tree_resp.status_code != 200:
                            job.errors += 1
                            continue
                        tree_data = tree_resp.json()
                        tree_entries = tree_data.get("tree") or []

                        matching = [
                            e for e in tree_entries
                            if e.get("type") == "blob"
                            and os.path.basename(e.get("path", "")) == target_basename
                        ]

                        for entry in matching:
                            if not job.active:
                                break
                            path = entry.get("path")
                            if not path:
                                continue
                            file_uid = f"{repo_name}:{path}:{head_sha}"
                            file_uid_hash = hashlib.sha256(file_uid.encode()).hexdigest()[:16]
                            if file_uid_hash in seen_files:
                                job.skipped += 1
                                continue
                            seen_files.add(file_uid_hash)

                            info = _download_contents(
                                owner, repo, path, head_sha, run_dir, counter, file_uid_hash,
                            )
                            if info["status"] == "ok":
                                counter += 1
                                job.downloaded += 1
                            else:
                                job.errors += 1
                            _emit(
                                job, "file",
                                total_downloaded=job.downloaded,
                                total_seen=len(seen_files),
                                **info,
                            )

                    except Exception as exc:
                        job.errors += 1
                        _emit(job, "error", message=str(exc))

                if not next_url:
                    break
                page += 1

            except Exception as exc:
                _emit(job, "error", message=str(exc))
                time.sleep(10)
                break

        if job.active:
            _emit(
                job, "cycle_done",
                cycle=cycle,
                downloaded=job.downloaded,
                unique_seen=len(seen_files),
                skipped=job.skipped,
            )
            # Short cooldown then re-poll /events (endless: new pushes appear every few seconds)
            for _ in range(25):
                if not job.active:
                    break
                time.sleep(1)

    _emit(job, "stopped", total_downloaded=job.downloaded)


def _download_contents(
    owner: str, repo: str, path: str, ref: str,
    dest_dir: Path, counter: int, uid_hash: str,
) -> dict:
    repo_full = f"{owner}/{repo}"
    name = os.path.basename(path)

    try:
        resp = github.get_contents(owner, repo, path, ref)
        if resp.status_code != 200:
            return {"file": name, "repo": repo_full, "status": "error", "reason": f"HTTP {resp.status_code}"}
        data = resp.json()
        if data.get("encoding") == "base64":
            content = base64.b64decode(data["content"])
        else:
            content = data.get("content", "").encode("utf-8")
    except Exception as exc:
        return {"file": name, "repo": repo_full, "status": "error", "reason": str(exc)}

    safe_name = "".join(c if c.isalnum() or c in "._-" else "_" for c in name)
    saved_name = f"{counter:06d}_{uid_hash}_{safe_name}"
    (dest_dir / saved_name).write_bytes(content)

    return {
        "file": name,
        "repo": repo_full,
        "saved_as": saved_name,
        "size": len(content),
        "status": "ok",
    }


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@app.route("/")
def index():
    return render_template("index.html")


@app.route("/start", methods=["POST"])
def start():
    if not GITHUB_TOKEN:
        return jsonify({"error": "GITHUB_TOKEN not set. Export it before starting: export GITHUB_TOKEN=ghp_…"}), 400

    data = request.get_json(force=True)
    filename = data.get("filename", "").strip()
    if not filename:
        return jsonify({"error": "Filename is required"}), 400

    for j in jobs.values():
        j.active = False

    job = Job(filename)
    jobs[job.id] = job
    job.thread = threading.Thread(target=_collect, args=(job,), daemon=True)
    job.thread.start()

    return jsonify({"job_id": job.id})


@app.route("/stream/<job_id>")
def stream(job_id):
    job = jobs.get(job_id)
    if not job:
        return "Job not found", 404

    def generate():
        while job.active or not job.queue.empty():
            try:
                event = job.queue.get(timeout=2)
                yield f"data: {event}\n\n"
            except queue.Empty:
                yield f"data: {json.dumps({'type': 'heartbeat', 'downloaded': job.downloaded})}\n\n"
        while not job.queue.empty():
            event = job.queue.get_nowait()
            yield f"data: {event}\n\n"
        yield f"data: {json.dumps({'type': 'done', 'total': job.downloaded})}\n\n"

    return Response(
        generate(),
        mimetype="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.route("/stop", methods=["POST"])
def stop():
    for j in jobs.values():
        j.active = False
    return jsonify({"status": "stopping"})


@app.route("/seek", methods=["POST"])
def seek():
    if not GITHUB_TOKEN:
        return jsonify({"error": "GITHUB_TOKEN not set"}), 400
    data = request.get_json(force=True)
    query = (data.get("query") or data.get("q") or "").strip()
    if not query:
        return jsonify({"error": "Query string is required"}), 400

    # Phrase search so we get lines containing this exact string
    q = f'"{query}"'
    lines_out = []
    page = 1
    max_pages = 10

    while page <= max_pages:
        resp = github.search_code(q, page=page, per_page=100)
        if resp.status_code != 200:
            err = resp.json() if resp.text else {}
            return jsonify({"error": err.get("message", resp.text or f"HTTP {resp.status_code}")}), 502
        body = resp.json()
        items = body.get("items", [])
        if not items:
            break
        for item in items:
            repo = item.get("repository", {}).get("full_name", "?")
            path = item.get("path", "?")
            for tm in item.get("text_matches") or []:
                frag = (tm.get("fragment") or "").strip()
                if frag:
                    lines_out.append(f"[{repo}] {path} | {frag}")
        if len(items) < 100:
            break
        page += 1

    SEEK_FILE.write_text("\n".join(lines_out), encoding="utf-8")
    return jsonify({"written": len(lines_out), "path": str(SEEK_FILE)})


if __name__ == "__main__":
    app.run(debug=False, port=5001, threaded=True)
