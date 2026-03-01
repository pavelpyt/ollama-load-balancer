#!/usr/bin/env python3
"""
Simple Round-Robin Proxy for Ollama Servers

The simplest option — alternates requests between two Ollama instances.
No health checks, no concurrency limits. Good for quick testing.

Usage:
    python3 ollama-proxy.py
    python3 ollama-proxy.py --servers http://gpu1:11434,http://gpu2:11434 --port 11435
"""
import argparse
import http.server
import itertools
import sys
import urllib.request

DEFAULT_SERVERS = [
    "http://localhost:11434",
    "http://localhost:11435",
]


def create_handler(servers):
    server_cycle = itertools.cycle(servers)

    class ProxyHandler(http.server.BaseHTTPRequestHandler):
        def do_request(self):
            server = next(server_cycle)
            url = f"{server}{self.path}"

            try:
                length = int(self.headers.get("Content-Length", 0))
                body = self.rfile.read(length) if length else None

                req = urllib.request.Request(url, data=body, method=self.command)
                for header in ["Content-Type", "Accept"]:
                    if self.headers.get(header):
                        req.add_header(header, self.headers.get(header))

                with urllib.request.urlopen(req, timeout=300) as resp:
                    self.send_response(resp.status)
                    for header in ["Content-Type", "Content-Length"]:
                        val = resp.headers.get(header)
                        if val:
                            self.send_header(header, val)
                    self.end_headers()
                    self.wfile.write(resp.read())

            except Exception as e:
                print(f"Error: {e}", file=sys.stderr)
                self.send_response(502)
                self.end_headers()
                self.wfile.write(str(e).encode())

        def do_GET(self):
            self.do_request()

        def do_POST(self):
            self.do_request()

        def log_message(self, format, *args):
            print(f"[{args[0]}] {args[1]}")

    return ProxyHandler


def main():
    parser = argparse.ArgumentParser(
        description="Simple round-robin proxy for Ollama servers"
    )
    parser.add_argument(
        "--servers",
        default=",".join(DEFAULT_SERVERS),
        help="Comma-separated Ollama server URLs (default: %(default)s)",
    )
    parser.add_argument(
        "--port", type=int, default=11435, help="Proxy listen port (default: 11435)"
    )
    args = parser.parse_args()

    servers = [s.strip().rstrip("/") for s in args.servers.split(",")]

    print(f"Ollama Proxy starting on port {args.port}")
    for s in servers:
        print(f"  -> {s}")
    print("Press Ctrl+C to stop")

    try:
        handler = create_handler(servers)
        httpd = http.server.HTTPServer(("0.0.0.0", args.port), handler)
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped")


if __name__ == "__main__":
    main()
