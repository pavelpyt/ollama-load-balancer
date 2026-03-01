#!/usr/bin/env python3
"""
Ollama Load Balancer with Rate Limiting

Round-robin routing with a global concurrency cap and automatic failover.
Prevents overwhelming GPU servers by rejecting requests when all slots are full.

Usage:
    python3 parallel-proxy.py
    python3 parallel-proxy.py --servers http://gpu1:11434,http://gpu2:11434 --max-concurrent 8
"""
import argparse
import http.server
import threading
import time
import urllib.request
from datetime import datetime


def log(msg):
    ts = datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def create_handler(servers, semaphore, stats, stats_lock):
    request_counter = [0]
    counter_lock = threading.Lock()

    class ProxyHandler(http.server.BaseHTTPRequestHandler):
        def _get_next_server(self):
            with counter_lock:
                server = servers[request_counter[0] % len(servers)]
                request_counter[0] += 1
                return server

        def do_request(self):
            acquired = semaphore.acquire(timeout=60)
            if not acquired:
                self.send_response(503)
                self.end_headers()
                log(f"THROTTLED {self.path} - too many concurrent requests")
                return

            try:
                length = int(self.headers.get("Content-Length", 0))
                body = self.rfile.read(length) if length else None

                server = self._get_next_server()
                start = time.time()

                with stats_lock:
                    stats[server]["active"] += 1

                try:
                    url = f"{server}{self.path}"
                    req = urllib.request.Request(url, data=body, method=self.command)
                    req.add_header(
                        "Content-Type",
                        self.headers.get("Content-Type", "application/json"),
                    )

                    with urllib.request.urlopen(req, timeout=300) as resp:
                        data = resp.read()
                        elapsed = time.time() - start

                        self.send_response(resp.status)
                        self.send_header("X-Ollama-Server", server)
                        self.send_header("X-Response-Time", f"{elapsed:.2f}s")
                        self.end_headers()
                        self.wfile.write(data)

                        with stats_lock:
                            stats[server]["success"] += 1
                            stats[server]["active"] -= 1

                        srv_idx = servers.index(server) + 1
                        short_path = (
                            self.path[:30] + "..."
                            if len(self.path) > 30
                            else self.path
                        )
                        log(
                            f"{self.command:4} {short_path:35} -> SRV{srv_idx} ({elapsed:.1f}s)"
                        )

                except Exception:
                    with stats_lock:
                        stats[server]["fail"] += 1
                        stats[server]["active"] -= 1

                    # Try fallback
                    fallback = [s for s in servers if s != server][0]
                    try:
                        url = f"{fallback}{self.path}"
                        req = urllib.request.Request(
                            url, data=body, method=self.command
                        )
                        req.add_header(
                            "Content-Type",
                            self.headers.get("Content-Type", "application/json"),
                        )

                        with urllib.request.urlopen(req, timeout=300) as resp:
                            data = resp.read()
                            elapsed = time.time() - start

                            self.send_response(resp.status)
                            self.send_header("X-Ollama-Server", fallback)
                            self.send_header("X-Fallback", "true")
                            self.end_headers()
                            self.wfile.write(data)

                            with stats_lock:
                                stats[fallback]["success"] += 1

                            srv_idx = servers.index(fallback) + 1
                            log(
                                f"{self.command:4} -> SRV{srv_idx} (FALLBACK, {elapsed:.1f}s)"
                            )
                    except Exception:
                        self.send_response(502)
                        self.end_headers()
                        log(f"FAIL {self.path[:30]} - both servers down")
            finally:
                semaphore.release()

        def do_GET(self):
            self.do_request()

        def do_POST(self):
            self.do_request()

        def log_message(self, *args):
            pass

    return ProxyHandler


def print_stats_loop(servers, stats, stats_lock):
    while True:
        time.sleep(30)
        with stats_lock:
            log("=== Stats ===")
            for i, server in enumerate(servers, 1):
                s = stats[server]
                log(
                    f"  SRV{i}: {s['success']} ok, {s['fail']} fail, {s['active']} active"
                )


def main():
    parser = argparse.ArgumentParser(
        description="Ollama load balancer with rate limiting and failover"
    )
    parser.add_argument(
        "--servers",
        default="http://localhost:11434,http://localhost:11435",
        help="Comma-separated Ollama server URLs",
    )
    parser.add_argument(
        "--port", type=int, default=11435, help="Proxy listen port (default: 11435)"
    )
    parser.add_argument(
        "--max-concurrent",
        type=int,
        default=8,
        help="Max concurrent requests across all servers (default: 8)",
    )
    args = parser.parse_args()

    servers = [s.strip().rstrip("/") for s in args.servers.split(",")]
    stats = {server: {"success": 0, "fail": 0, "active": 0} for server in servers}
    stats_lock = threading.Lock()
    semaphore = threading.Semaphore(args.max_concurrent)

    print("=" * 50)
    print("  Ollama Load Balancer (Rate Limited)")
    print("=" * 50)
    print(f"Port: {args.port}")
    print(f"Max concurrent: {args.max_concurrent}")
    for i, s in enumerate(servers, 1):
        print(f"SRV{i}: {s}")
    print("=" * 50)
    print()

    threading.Thread(
        target=print_stats_loop, args=(servers, stats, stats_lock), daemon=True
    ).start()

    try:
        handler = create_handler(servers, semaphore, stats, stats_lock)
        httpd = http.server.HTTPServer(("0.0.0.0", args.port), handler)
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped")


if __name__ == "__main__":
    main()
