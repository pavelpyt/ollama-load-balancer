#!/usr/bin/env python3
"""
Ollama Smart Scheduler — Capacity-aware load balancing for GPU inference.

Features:
- Least-connections routing (sends work to the least busy GPU)
- Per-server concurrency limits
- 429 rejection when at capacity (fail fast, don't queue into GPU OOM)
- Background health checks with automatic failover
- /health endpoint for monitoring
- Backpressure support for upstream callers

Designed for dual-GPU setups running at ~90% utilization where
round-robin causes uneven load and timeouts.

Usage:
    python3 ollama-scheduler.py
    python3 ollama-scheduler.py --servers http://gpu1:11434,http://gpu2:11434 --max-per-server 4
"""
import argparse
import http.server
import json
import random
import threading
import time
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional


@dataclass
class ServerState:
    url: str
    name: str
    max_concurrent: int
    active: int = 0
    queued: int = 0
    success: int = 0
    fail: int = 0
    healthy: bool = True
    last_health_check: float = 0
    lock: threading.Lock = field(default_factory=threading.Lock)


def log(msg: str, level: str = "INFO"):
    ts = datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}] {level}: {msg}", flush=True)


def get_least_loaded_server(servers: dict) -> Optional[ServerState]:
    """
    Pick the server with the most available capacity.
    Randomize when tied to avoid herding.
    Returns None if all servers are full or unhealthy.
    """
    candidates = []
    best_available = -1

    for server in servers.values():
        if not server.healthy:
            continue

        with server.lock:
            available = server.max_concurrent - server.active

        if available > best_available:
            best_available = available
            candidates = [server]
        elif available == best_available and available > 0:
            candidates.append(server)

    if not candidates or best_available <= 0:
        return None

    return random.choice(candidates)


def check_server_health(server: ServerState) -> bool:
    try:
        req = urllib.request.Request(f"{server.url}/api/tags", method="GET")
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status == 200
    except Exception:
        return False


def health_checker(servers: dict):
    while True:
        time.sleep(10)
        for server in servers.values():
            was_healthy = server.healthy
            server.healthy = check_server_health(server)
            server.last_health_check = time.time()

            if was_healthy and not server.healthy:
                log(f"{server.name} went DOWN", "WARN")
            elif not was_healthy and server.healthy:
                log(f"{server.name} is back UP", "INFO")


def stats_printer(servers: dict):
    while True:
        time.sleep(30)
        lines = ["=== Scheduler Stats ==="]
        total_active = 0

        for server in servers.values():
            with server.lock:
                status = "UP" if server.healthy else "DOWN"
                lines.append(
                    f"  {server.name}: {server.active}/{server.max_concurrent} active, "
                    f"{server.success} ok, {server.fail} fail [{status}]"
                )
                total_active += server.active

        lines.append(f"  Total active: {total_active}")
        log("\n".join(lines))


def create_handler(servers: dict, max_queue_depth: int, request_timeout: int):
    class SchedulerHandler(http.server.BaseHTTPRequestHandler):
        def do_request(self):
            # Check global capacity
            total_active = sum(s.active for s in servers.values())
            if total_active >= max_queue_depth:
                self.send_response(429)
                self.send_header("Retry-After", "5")
                self.send_header("X-Reason", "scheduler-at-capacity")
                self.end_headers()
                self.wfile.write(b'{"error": "Server at capacity, retry later"}')
                log(
                    f"REJECTED {self.path[:30]} - at capacity ({total_active}/{max_queue_depth})",
                    "WARN",
                )
                return

            server = get_least_loaded_server(servers)

            if not server:
                self.send_response(503)
                self.send_header("Retry-After", "10")
                self.send_header("X-Reason", "no-healthy-servers")
                self.end_headers()
                self.wfile.write(b'{"error": "No healthy servers available"}')
                log(f"REJECTED {self.path[:30]} - no healthy servers", "ERROR")
                return

            with server.lock:
                server.active += 1
                current_load = server.active

            start = time.time()

            try:
                length = int(self.headers.get("Content-Length", 0))
                body = self.rfile.read(length) if length else None

                url = f"{server.url}{self.path}"
                req = urllib.request.Request(url, data=body, method=self.command)
                req.add_header(
                    "Content-Type",
                    self.headers.get("Content-Type", "application/json"),
                )

                with urllib.request.urlopen(req, timeout=request_timeout) as resp:
                    data = resp.read()
                    elapsed = time.time() - start

                    self.send_response(resp.status)
                    self.send_header("X-Scheduler-Server", server.name)
                    self.send_header(
                        "X-Scheduler-Load",
                        f"{current_load}/{server.max_concurrent}",
                    )
                    self.send_header("X-Response-Time", f"{elapsed:.2f}s")
                    self.end_headers()
                    self.wfile.write(data)

                    with server.lock:
                        server.success += 1

                    log(
                        f"{self.command} {self.path[:35]:35} -> {server.name} "
                        f"({current_load}/{server.max_concurrent}) {elapsed:.1f}s"
                    )

            except Exception:
                elapsed = time.time() - start

                with server.lock:
                    server.fail += 1

                # Try fallback
                fallback = None
                for s in servers.values():
                    if s.url != server.url and s.healthy:
                        with s.lock:
                            if s.active < s.max_concurrent:
                                s.active += 1
                                fallback = s
                                break

                if fallback:
                    try:
                        url = f"{fallback.url}{self.path}"
                        req = urllib.request.Request(
                            url, data=body, method=self.command
                        )
                        req.add_header(
                            "Content-Type",
                            self.headers.get("Content-Type", "application/json"),
                        )

                        with urllib.request.urlopen(
                            req, timeout=request_timeout
                        ) as resp:
                            data = resp.read()
                            elapsed = time.time() - start

                            self.send_response(resp.status)
                            self.send_header("X-Scheduler-Server", fallback.name)
                            self.send_header("X-Scheduler-Fallback", "true")
                            self.end_headers()
                            self.wfile.write(data)

                            with fallback.lock:
                                fallback.success += 1

                            log(
                                f"{self.command} -> {fallback.name} (FALLBACK) {elapsed:.1f}s",
                                "WARN",
                            )
                    except Exception:
                        with fallback.lock:
                            fallback.fail += 1
                            fallback.active -= 1

                        self.send_response(502)
                        self.end_headers()
                        self.wfile.write(b'{"error": "All servers failed"}')
                        log(
                            f"FAIL {self.path[:30]} - all servers failed", "ERROR"
                        )
                else:
                    self.send_response(502)
                    self.end_headers()
                    self.wfile.write(
                        b'{"error": "Server failed, no fallback available"}'
                    )
                    log(
                        f"FAIL {self.path[:30]} - {server.name} failed, no fallback",
                        "ERROR",
                    )

            finally:
                with server.lock:
                    server.active -= 1

        def do_GET(self):
            if self.path == "/health":
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()

                status = {
                    "healthy": any(s.healthy for s in servers.values()),
                    "servers": {
                        s.name: {
                            "healthy": s.healthy,
                            "active": s.active,
                            "max_concurrent": s.max_concurrent,
                            "success": s.success,
                            "fail": s.fail,
                        }
                        for s in servers.values()
                    },
                    "total_active": sum(s.active for s in servers.values()),
                    "max_queue_depth": max_queue_depth,
                }
                self.wfile.write(json.dumps(status, indent=2).encode())
                return

            self.do_request()

        def do_POST(self):
            self.do_request()

        def log_message(self, *args):
            pass

    return SchedulerHandler


def main():
    parser = argparse.ArgumentParser(
        description="Smart capacity-aware load balancer for Ollama GPU servers",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Two local servers, default settings
  python3 ollama-scheduler.py --servers http://gpu1:11434,http://gpu2:11434

  # High-VRAM GPUs (RTX 5090) — allow more concurrency
  python3 ollama-scheduler.py \\
    --servers http://gpu1:11434,http://gpu2:11434 \\
    --max-per-server 6 --max-queue 20

  # Conservative for smaller GPUs
  python3 ollama-scheduler.py \\
    --servers http://gpu1:11434,http://gpu2:11434 \\
    --max-per-server 2 --max-queue 6
        """,
    )
    parser.add_argument(
        "--servers",
        default="http://localhost:11434,http://localhost:11435",
        help="Comma-separated Ollama server URLs",
    )
    parser.add_argument(
        "--port", type=int, default=11435, help="Scheduler listen port (default: 11435)"
    )
    parser.add_argument(
        "--max-per-server",
        type=int,
        default=4,
        help="Max concurrent requests per server (default: 4)",
    )
    parser.add_argument(
        "--max-queue",
        type=int,
        default=16,
        help="Global max active requests before 429 rejection (default: 16)",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=300,
        help="Request timeout in seconds (default: 300)",
    )
    args = parser.parse_args()

    server_urls = [s.strip().rstrip("/") for s in args.servers.split(",")]
    servers = {}
    for i, url in enumerate(server_urls, 1):
        name = f"SRV{i}"
        servers[url] = ServerState(
            url=url, name=name, max_concurrent=args.max_per_server
        )

    print("=" * 60)
    print("  Ollama Smart Scheduler")
    print("  Capacity-aware GPU load balancing")
    print("=" * 60)
    print(f"Port: {args.port}")
    print(f"Max queue depth: {args.max_queue}")
    print(f"Request timeout: {args.timeout}s")
    print()
    for s in servers.values():
        print(f"  {s.name}: {s.url} (max {s.max_concurrent} concurrent)")
    print()
    print("Routing: LEAST-CONNECTIONS (not round-robin)")
    print("Overload: 429 rejection (not timeout)")
    print("=" * 60)
    print()

    threading.Thread(target=health_checker, args=(servers,), daemon=True).start()
    threading.Thread(target=stats_printer, args=(servers,), daemon=True).start()

    log("Checking server health...")
    for server in servers.values():
        server.healthy = check_server_health(server)
        status = "UP" if server.healthy else "DOWN"
        log(f"  {server.name}: {status}")

    try:
        handler = create_handler(servers, args.max_queue, args.timeout)
        httpd = http.server.HTTPServer(("0.0.0.0", args.port), handler)
        log("Scheduler started")
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped")


if __name__ == "__main__":
    main()
