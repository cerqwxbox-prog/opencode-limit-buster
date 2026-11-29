# opencode_limit_buster.py
# Complex multi-threaded client for rotating OpenCode model endpoints without API keys.
# Rotates endpoints, HTTP/SOCKS5 proxies, headers, client IDs, models.
# Per-endpoint rate limiters, circuit breakers, health checks, weighted round-robin,
# prompt queue with worker pool, optional local HTTP proxy forwarding mode.
# Stdlib only. No local model. No API keys.
# FILL: put real OpenCode local ports and paths in config.json or edit ENDPOINTS below.

import argparse
import http.client
import json
import logging
import queue
import socket
import struct
import sys
import threading
import time
import urllib.error
import urllib.request
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import cycle

LOG = logging.getLogger("limit_buster")

ENDPOINTS = [
    # {"name": "opencode-1", "host": "127.0.0.1", "port": 11434,
    #  "path": "/v1/chat/completions", "model": "opencode-free",
    #  "rpm": 20, "weight": 1, "keys": []},
    # {"name": "opencode-2", "host": "127.0.0.1", "port": 8080,
    #  "path": "/api/chat", "model": "gpt-4o-mini",
    #  "rpm": 15, "weight": 2, "keys": []},
]

PROXIES = [
    # {"type": "http", "host": "proxy1.example", "port": 3128},
    # {"type": "socks5", "host": "socks5.example", "port": 1080},
]

USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/125.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 Version/17.4 Safari/605.1.15",
    "Mozilla/5.0 (X11; Linux x86_64; rv:124.0) Gecko/20100101 Firefox/124.0",
]

CLIENT_IDS = ["opencode-web-01", "opencode-desktop-02", "opencode-cli-03", "opencode-browser-04"]

MODELS = ["opencode-free", "gpt-4o-mini", "claude-3-haiku", "llama-3.1-8b"]


class RateLimiter:
    def __init__(self, rpm):
        self.rpm = rpm
        self.times = deque()
        self.lock = threading.Lock()

    def wait(self):
        if self.rpm <= 0:
            return
        with self.lock:
            now = time.time()
            while self.times and now - self.times[0] > 60:
                self.times.popleft()
            if len(self.times) >= self.rpm:
                sleep_for = 60 - (now - self.times[0]) + 0.25
                if sleep_for > 0:
                    time.sleep(sleep_for)
                now = time.time()
                while self.times and now - self.times[0] > 60:
                    self.times.popleft()
            self.times.append(time.time())


class CircuitBreaker:
    CLOSED, OPEN, HALF_OPEN = "closed", "open", "half_open"

    def __init__(self, failure_threshold=3, recovery_timeout=30.0):
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.state = self.CLOSED
        self.failures = 0
        self.opened_at = 0.0
        self.lock = threading.Lock()

    def record_success(self):
        with self.lock:
            self.failures = 0
            self.state = self.CLOSED

    def record_failure(self):
        with self.lock:
            self.failures += 1
            if self.state == self.HALF_OPEN:
                self.state = self.OPEN
                self.opened_at = time.time()
            elif self.failures >= self.failure_threshold:
                self.state = self.OPEN
                self.opened_at = time.time()

    def allow(self):
        with self.lock:
            if self.state == self.CLOSED:
                return True
            if self.state == self.OPEN:
                if time.time() - self.opened_at >= self.recovery_timeout:
                    self.state = self.HALF_OPEN
                    return True
                return False
            return True


class HeaderFactory:
    def __init__(self):
        self.ua_cycle = cycle(USER_AGENTS)
        self.id_cycle = cycle(CLIENT_IDS)
        self.model_cycle = cycle(MODELS)
        self.lock = threading.Lock()

    def headers(self, model_override=None):
        with self.lock:
            ua = next(self.ua_cycle)
            cid = next(self.id_cycle)
            model = model_override or next(self.model_cycle)
        return {
            "User-Agent": ua,
            "X-Client-Id": cid,
            "X-Request-Id": "%x" % (int(time.time() * 1000) % 0xFFFFFFFF),
            "Origin": "http://127.0.0.1:8080",
            "Referer": "http://127.0.0.1:8080/",
            "Accept": "application/json",
            "Accept-Language": "en-US,en;q=0.9",
            "model": model,
        }


class ProxyPool:
    def __init__(self, proxies):
        self.proxies = list(proxies)
        self.cycle = cycle(self.proxies) if self.proxies else None
        self.lock = threading.Lock()
        self.failures = {i: 0 for i in range(len(self.proxies))}

    def next(self):
        if not self.proxies:
            return None
        with self.lock:
            if self.cycle is None:
                return None
            p = next(self.cycle)
            return p

    def report_failure(self, proxy):
        if proxy is None:
            return
        try:
            idx = self.proxies.index(proxy)
        except ValueError:
            return
        with self.lock:
            self.failures[idx] += 1


class Transport:
    def request(self, host, port, path, headers, body, timeout=15):
        raise NotImplementedError


class DirectTransport(Transport):
    def request(self, host, port, path, headers, body, timeout=15):
        conn = http.client.HTTPConnection(host, port, timeout=timeout)
        conn.request("POST", path, body=body, headers=headers)
        resp = conn.getresponse()
        data = resp.read()
        conn.close()
        return resp.status, data.decode("utf-8", errors="replace")


class Socks5Transport(Transport):
    def __init__(self, proxy_host, proxy_port, timeout=15):
        self.proxy_host = proxy_host
        self.proxy_port = proxy_port
        self.timeout = timeout

    def _recv_exact(self, sock, n):
        data = b""
        while len(data) < n:
            chunk = sock.recv(n - len(data))
            if not chunk:
                raise IOError("socks5 connection closed early")
            data += chunk
        return data

    def request(self, host, port, path, headers, body, timeout=15):
        sock = socket.create_connection((self.proxy_host, self.proxy_port), timeout=self.timeout)
        sock.settimeout(self.timeout)
        sock.sendall(bytes([5, 1, 0]))
        resp = self._recv_exact(sock, 2)
        if resp[0] != 5 or resp[1] != 0:
            raise IOError("socks5 greeting rejected: %r" % resp)
        host_b = host.encode()
        req = bytes([5, 1, 0, 3]) + bytes([len(host_b)]) + host_b + struct.pack(">H", port)
        sock.sendall(req)
        resp = self._recv_exact(sock, 4)
        if resp[1] != 0:
            raise IOError("socks5 connect rejected: %r" % resp)
        atyp = resp[3]
        if atyp == 1:
            self._recv_exact(sock, 6)
        elif atyp == 3:
            n = self._recv_exact(sock, 1)[0]
            self._recv_exact(sock, n + 2)
        elif atyp == 4:
            self._recv_exact(sock, 18)
        lines = ["POST %s HTTP/1.1" % path, "Host: %s:%d" % (host, port)]
        for k, v in headers.items():
            lines.append("%s: %s" % (k, v))
        sock.sendall(("\r\n".join(lines) + "\r\n\r\n").encode("utf-8"))
        if body:
            sock.sendall(body)
        data = b""
        while True:
            try:
                chunk = sock.recv(4096)
            except socket.timeout:
                break
            if not chunk:
                break
            data += chunk
        sock.close()
        text = data.decode("utf-8", errors="replace")
        if "\r\n\r\n" in text:
            text = text.split("\r\n\r\n", 1)[1]
        return 200, text


class HttpProxyTransport(Transport):
    def __init__(self, proxy_host, proxy_port, timeout=15):
        self.proxy_host = proxy_host
        self.proxy_port = proxy_port
        self.timeout = timeout

    def request(self, host, port, path, headers, body, timeout=15):
        url = "http://%s:%d%s" % (host, port, path)
        req = urllib.request.Request(url, data=body, headers=headers, method="POST")
        handler = urllib.request.ProxyHandler({
            "http": "http://%s:%d" % (self.proxy_host, self.proxy_port),
            "https": "http://%s:%d" % (self.proxy_host, self.proxy_port),
        })
        opener = urllib.request.build_opener(handler)
        try:
            with opener.open(req, timeout=timeout) as r:
                return r.status, r.read().decode("utf-8", errors="replace")
        except urllib.error.HTTPError as e:
            return e.code, e.read().decode("utf-8", errors="replace")


class Endpoint:
    def __init__(self, cfg):
        self.cfg = cfg
        self.name = cfg.get("name", "endpoint")
        self.host = cfg["host"]
        self.port = cfg["port"]
        self.path = cfg.get("path", "/v1/chat/completions")
        self.model = cfg.get("model", "opencode-free")
        self.weight = cfg.get("weight", 1)
        self.limiter = RateLimiter(cfg.get("rpm", 0))
        self.breaker = CircuitBreaker()
        self.transport = DirectTransport()
        self.keys = list(cfg.get("keys", []))
        self.key_cycle = cycle(self.keys) if self.keys else None
        self.stats = {"ok": 0, "fail": 0, "latency": 0.0}
        self.stats_lock = threading.Lock()
        self.proxy = None

    def set_proxy(self, proxy):
        self.proxy = proxy
        if proxy is None:
            self.transport = DirectTransport()
        elif proxy.get("type") == "socks5":
            self.transport = Socks5Transport(proxy["host"], proxy["port"])
        else:
            self.transport = HttpProxyTransport(proxy["host"], proxy["port"])

    def key(self):
        if self.key_cycle is None:
            return None
        return next(self.key_cycle)

    def headers(self, factory):
        h = factory.headers(model_override=self.model)
        k = self.key()
        if k:
            h["Authorization"] = "Bearer " + k
        return h

    def mark_ok(self, latency):
        self.breaker.record_success()
        self.limiter.wait()
        with self.stats_lock:
            self.stats["ok"] += 1
            self.stats["latency"] = (self.stats["latency"] + latency) / 2

    def mark_fail(self):
        self.breaker.record_failure()
        with self.stats_lock:
            self.stats["fail"] += 1

    def available(self):
        return self.breaker.allow()


class Router:
    def __init__(self, endpoints, proxy_pool, header_factory):
        self.endpoints = endpoints
        self.proxy_pool = proxy_pool
        self.factory = header_factory
        self.index = 0
        self.lock = threading.Lock()

    def select(self):
        healthy = [e for e in self.endpoints if e.available()]
        if not healthy:
            healthy = self.endpoints
        total_weight = sum(e.weight for e in healthy)
        with self.lock:
            self.index += 1
            pick = self.index % total_weight
        acc = 0
        for e in healthy:
            acc += e.weight
            if pick < acc:
                if self.proxy_pool:
                    p = self.proxy_pool.next()
                    e.set_proxy(p)
                return e
        return healthy[0]

    def all_stats(self):
        return [e.stats for e in self.endpoints]


class Requester:
    def __init__(self, router, header_factory):
        self.router = router
        self.factory = header_factory

    def send(self, prompt, timeout=15):
        endpoint = self.router.select()
        headers = endpoint.headers(self.factory)
        headers["Content-Type"] = "application/json"
        body = json.dumps({
            "model": endpoint.model,
            "messages": [{"role": "user", "content": prompt}],
            "stream": False,
            "temperature": 0.7,
            "max_tokens": 1024,
        }).encode("utf-8")
        start = time.time()
        try:
            status, text = endpoint.transport.request(
                endpoint.host, endpoint.port, endpoint.path, headers, body, timeout=timeout
            )
            latency = time.time() - start
            if 200 <= status < 300:
                endpoint.mark_ok(latency)
                return self._extract(text), None
            else:
                endpoint.mark_fail()
                if endpoint.proxy:
                    self.router.proxy_pool.report_failure(endpoint.proxy)
                return None, "HTTP %d %s" % (status, text[:200])
        except Exception as e:
            endpoint.mark_fail()
            if endpoint.proxy:
                self.router.proxy_pool.report_failure(endpoint.proxy)
            return None, str(e)

    def _extract(self, text):
        try:
            parsed = json.loads(text)
            if "choices" in parsed:
                return parsed["choices"][0]["message"]["content"]
            if "response" in parsed:
                return parsed["response"]
            if "content" in parsed:
                return parsed["content"]
        except Exception:
            pass
        return text


class HealthChecker(threading.Thread):
    def __init__(self, router, interval=15.0):
        super().__init__(daemon=True)
        self.router = router
        self.interval = interval
        self.running = True

    def run(self):
        while self.running:
            time.sleep(self.interval)
            for ep in self.router.endpoints:
                try:
                    if not ep.breaker.allow():
                        continue
                    headers = ep.headers(self.router.factory)
                    headers["Content-Type"] = "application/json"
                    body = json.dumps({
                        "model": ep.model,
                        "messages": [{"role": "user", "content": "ping"}],
                        "stream": False,
                        "max_tokens": 5,
                    }).encode("utf-8")
                    try:
                        ep.transport.request(ep.host, ep.port, ep.path, headers, body, timeout=8)
                        ep.mark_ok(0.0)
                    except Exception:
                        ep.mark_fail()
                except Exception:
                    pass

    def stop(self):
        self.running = False


class Worker(threading.Thread):
    def __init__(self, requester, results, prompt_queue):
        super().__init__(daemon=True)
        self.requester = requester
        self.results = results
        self.queue = prompt_queue

    def run(self):
        while True:
            try:
                item = self.queue.get()
                if item is None:
                    break
                idx, prompt = item
                text, err = self.requester.send(prompt)
                self.results[idx] = (text, err)
            except Exception:
                pass
            finally:
                self.queue.task_done()


class LocalProxyHandler(BaseHTTPRequestHandler):
    requester = None

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        raw = self.rfile.read(length)
        try:
            parsed = json.loads(raw)
            prompt = parsed.get("prompt", raw.decode("utf-8", errors="replace"))
        except Exception:
            prompt = raw.decode("utf-8", errors="replace")
        text, err = LocalProxyHandler.requester.send(prompt)
        if err:
            body = json.dumps({"error": err}).encode("utf-8")
            self.send_response(502)
        else:
            body = json.dumps({"response": text}).encode("utf-8")
            self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt, *args):
        pass


class App:
    def __init__(self):
        self.endpoints = [Endpoint(c) for c in ENDPOINTS]
        self.proxy_pool = ProxyPool(PROXIES)
        self.factory = HeaderFactory()
        self.router = Router(self.endpoints, self.proxy_pool, self.factory)
        self.requester = Requester(self.router, self.factory)
        self.results = {}
        self.prompt_queue = queue.Queue()

    def run_batch(self, prompts, workers=4):
        self.results = {}
        for i, p in enumerate(prompts):
            self.prompt_queue.put((i, p))
        workers_list = [Worker(self.requester, self.results, self.prompt_queue) for _ in range(workers)]
        for w in workers_list:
            w.start()
        self.prompt_queue.join()
        for _ in workers_list:
            self.prompt_queue.put(None)
        return [self.results.get(i, (None, "no result")) for i in range(len(prompts))]

    def run_local_proxy(self, listen_port):
        LocalProxyHandler.requester = self.requester
        server = ThreadingHTTPServer(("127.0.0.1", listen_port), LocalProxyHandler)
        LOG.info("local proxy on 127.0.0.1:%d", listen_port)
        server.serve_forever()


def main():
    ap = argparse.ArgumentParser(description="OpenCode limit buster: rotating client without keys")
    ap.add_argument("prompt", nargs="?", default=None)
    ap.add_argument("--stdin", action="store_true")
    ap.add_argument("--config", default=None)
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--proxy", action="store_true", help="run local HTTP proxy mode")
    ap.add_argument("--proxy-port", type=int, default=8765)
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args()

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")

    app = App()
    if args.config:
        with open(args.config, encoding="utf-8") as f:
            raw = json.load(f)
        app.endpoints = [Endpoint(c) for c in raw.get("endpoints", [])]
        app.proxy_pool = ProxyPool(raw.get("proxies", []))
        app.router = Router(app.endpoints, app.proxy_pool, app.factory)
        app.requester = Requester(app.router, app.factory)

    hc = HealthChecker(app.router)
    hc.start()

    if args.proxy:
        try:
            app.run_local_proxy(args.proxy_port)
        except KeyboardInterrupt:
            pass
        return

    if args.stdin or not args.prompt:
        prompt = sys.stdin.read()
    else:
        prompt = args.prompt

    text, err = app.requester.send(prompt)
    if err:
        print("error:", err, file=sys.stderr)
    else:
        print(text)


if __name__ == "__main__":
    main()