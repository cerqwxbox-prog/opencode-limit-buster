# opencode_rotator.py - lightweight client that rotates OpenCode local endpoints
# and request headers to spread load across rate-limit buckets.
# No API keys, no local model, stdlib only.
# FILL: put the real OpenCode local port in PORTS (check `netstat -ano` or `lsof -i`).

import argparse
import json
import sys
import time
import urllib.error
import urllib.request
from itertools import cycle

PORTS = [11434, 1234, 8080, 3000, 5000, 8000, 8888, 7860]
PATHS = ["/v1/chat/completions", "/api/chat", "/api/generate", "/v1/completions"]

USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/125.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 Version/17.4 Safari/605.1.15",
    "Mozilla/5.0 (X11; Linux x86_64; rv:124.0) Gecko/20100101 Firefox/124.0",
]

CLIENT_IDS = ["opencode-web-01", "opencode-desktop-02", "opencode-cli-03", "opencode-browser-04"]

MODELS = ["opencode-free", "gpt-4o-mini", "claude-3-haiku", "llama-3.1-8b"]


def targets():
    out = []
    for port in PORTS:
        for path in PATHS:
            out.append("http://127.0.0.1:%d%s" % (port, path))
    return out


def build_request(url, prompt, model, ua, client_id):
    body = {
        "model": model,
        "messages": [{"role": "user", "content": prompt}],
        "stream": False,
        "temperature": 0.7,
        "max_tokens": 1024,
    }
    data = json.dumps(body).encode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "User-Agent": ua,
        "X-Client-Id": client_id,
        "Origin": "http://127.0.0.1:%d" % PORTS[0],
        "Referer": "http://127.0.0.1:%d/" % PORTS[0],
    }
    return urllib.request.Request(url, data=data, headers=headers, method="POST")


def extract_text(raw):
    try:
        parsed = json.loads(raw)
        if "choices" in parsed:
            return parsed["choices"][0]["message"]["content"]
        if "response" in parsed:
            return parsed["response"]
        if "content" in parsed:
            return parsed["content"]
    except Exception:
        pass
    return raw


def hit(url, prompt, model, ua, client_id, timeout=12):
    req = build_request(url, prompt, model, ua, client_id)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.status, extract_text(r.read().decode("utf-8"))


def run(prompt):
    url_list = targets()
    ua_cycle = cycle(USER_AGENTS)
    id_cycle = cycle(CLIENT_IDS)
    model_cycle = cycle(MODELS)
    last_error = None
    for attempt in range(len(url_list) * 2):
        url = url_list[attempt % len(url_list)]
        ua = next(ua_cycle)
        cid = next(id_cycle)
        model = next(model_cycle)
        try:
            status, text = hit(url, prompt, model, ua, cid)
            if status == 200:
                return text
        except urllib.error.HTTPError as e:
            last_error = "HTTP %d %s" % (e.code, e.read().decode("utf-8", errors="replace")[:150])
            time.sleep(0.5)
            continue
        except Exception as e:
            last_error = "error: %s" % e
            time.sleep(0.5)
            continue
    return "[all targets failed: %s]" % last_error


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("prompt", nargs="?", default=None)
    ap.add_argument("--stdin", action="store_true")
    args = ap.parse_args()
    if args.stdin or not args.prompt:
        prompt = sys.stdin.read()
    else:
        prompt = args.prompt
    print(run(prompt))