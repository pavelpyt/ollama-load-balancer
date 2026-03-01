# Ollama Load Balancer

Load balancing for multi-GPU Ollama setups. Three scripts, pick the one that matches your needs.

Born from running batch inference at ~90% utilization on dual RTX 5090 — where naive round-robin causes one GPU to choke while the other idles.

## The Problem

You have two (or more) machines running Ollama with models preloaded in VRAM. You call them via API from scripts, pipelines, or apps. Under heavy load:

- **Round-robin** sends requests blindly — one server gets 3 long-running prompts while the other finishes fast, causing uneven GPU utilization and timeouts
- **No concurrency limits** means your script fires 20 requests at once, GPU runs out of VRAM, Ollama starts swapping to RAM, inference drops from seconds to minutes
- **No failover** means one server going down kills your entire pipeline

These scripts sit between your application and the Ollama servers, distributing load intelligently.

```
Your App / Script / Pipeline
         │
         ▼
   ┌─────────────┐
   │ Load Balancer│  ← picks the best server
   │  :11435      │
   └──────┬──────┘
          │
    ┌─────┴─────┐
    ▼           ▼
┌────────┐ ┌────────┐
│ Ollama │ │ Ollama │
│ GPU 1  │ │ GPU 2  │
│ :11434 │ │ :11434 │
└────────┘ └────────┘
```

## Which Script Should I Use?

| Script | Routing | Concurrency Limit | Health Checks | Failover | Best For |
|--------|---------|-------------------|---------------|----------|----------|
| `ollama-proxy.py` | Round-robin | No | No | No | Quick testing, light loads |
| `parallel-proxy.py` | Round-robin | Global cap | No | Yes | Batch jobs with known load |
| `ollama-scheduler.py` | Least-connections | Per-server caps | Yes (10s) | Yes | Production, high utilization |

**TL;DR:** Use `ollama-scheduler.py` unless you have a reason not to.

## Quick Start

No dependencies — pure Python 3 stdlib.

```bash
# 1. Clone
git clone https://github.com/YOUR_USERNAME/ollama-load-balancer.git
cd ollama-load-balancer

# 2. Run (replace with your server IPs)
python3 ollama-scheduler.py \
  --servers http://192.168.1.10:11434,http://192.168.1.11:11434

# 3. Point your app at the balancer instead of Ollama directly
curl http://localhost:11435/api/generate \
  -d '{"model": "llama3", "prompt": "Hello"}'
```

## Scripts

### 1. `ollama-proxy.py` — Simple Round-Robin

The simplest option. Alternates requests between servers, no questions asked.

```bash
python3 ollama-proxy.py \
  --servers http://gpu1:11434,http://gpu2:11434 \
  --port 11435
```

| Arg | Default | Description |
|-----|---------|-------------|
| `--servers` | `localhost:11434,localhost:11435` | Comma-separated Ollama URLs |
| `--port` | `11435` | Proxy listen port |

**When to use:** Testing, light workloads, or when you just need "something" to split traffic.

**Limitation:** No awareness of server load. If one request takes 60s and the next takes 2s, the slow server still gets the next request in line.

---

### 2. `parallel-proxy.py` — Rate-Limited Round-Robin

Round-robin with a global concurrency cap. When all slots are taken, new requests block (up to 60s) or get rejected with `503`.

```bash
python3 parallel-proxy.py \
  --servers http://gpu1:11434,http://gpu2:11434 \
  --max-concurrent 8 \
  --port 11435
```

| Arg | Default | Description |
|-----|---------|-------------|
| `--servers` | `localhost:11434,localhost:11435` | Comma-separated Ollama URLs |
| `--port` | `11435` | Proxy listen port |
| `--max-concurrent` | `8` | Max total in-flight requests (across all servers) |

**When to use:** Batch inference scripts where you control the caller and want backpressure.

**Features:**
- Automatic failover — if one server fails, retries on the other
- Stats printed every 30s (success/fail/active per server)
- Response headers show which server handled the request (`X-Ollama-Server`)

---

### 3. `ollama-scheduler.py` — Smart Scheduler (Recommended)

Least-connections routing with per-server limits, background health checks, and proper 429 rejection.

```bash
python3 ollama-scheduler.py \
  --servers http://gpu1:11434,http://gpu2:11434 \
  --max-per-server 4 \
  --max-queue 16 \
  --port 11435
```

| Arg | Default | Description |
|-----|---------|-------------|
| `--servers` | `localhost:11434,localhost:11435` | Comma-separated Ollama URLs |
| `--port` | `11435` | Proxy listen port |
| `--max-per-server` | `4` | Max concurrent requests per server |
| `--max-queue` | `16` | Global max active requests (429 beyond this) |
| `--timeout` | `300` | Per-request timeout in seconds |

**When to use:** Production setups, high GPU utilization, when you need reliability.

**Features:**
- **Least-connections routing** — always sends to the GPU with the most headroom
- **Per-server caps** — prevents any single GPU from being overloaded
- **429 rejection** — when at capacity, rejects immediately with `Retry-After` header instead of queuing into a timeout
- **Health checks** — pings `/api/tags` every 10s, routes around dead servers
- **Failover** — if the chosen server fails mid-request, retries on another
- **`/health` endpoint** — JSON status of all servers for monitoring

#### Health Endpoint

```bash
curl http://localhost:11435/health
```

```json
{
  "healthy": true,
  "servers": {
    "SRV1": { "healthy": true, "active": 2, "max_concurrent": 4, "success": 147, "fail": 0 },
    "SRV2": { "healthy": true, "active": 3, "max_concurrent": 4, "success": 152, "fail": 1 }
  },
  "total_active": 5,
  "max_queue_depth": 16
}
```

## Integration

### Replace Ollama URL in Your App

The balancer is a drop-in replacement. Change the Ollama URL from your server to the balancer:

```diff
- OLLAMA_HOST=http://gpu1:11434
+ OLLAMA_HOST=http://balancer-host:11435
```

### Python (requests / langchain / etc.)

```python
import requests

# Before: direct to one server
# response = requests.post("http://gpu1:11434/api/generate", json={...})

# After: through the balancer
response = requests.post("http://localhost:11435/api/generate", json={
    "model": "llama3",
    "prompt": "Explain quantum computing",
    "stream": False
})

# Check which server handled it
print(response.headers.get("X-Scheduler-Server"))  # "SRV1"
print(response.headers.get("X-Scheduler-Load"))     # "2/4"
```

### LangChain / LlamaIndex

```python
from langchain_ollama import OllamaLLM

# Point base_url at the balancer
llm = OllamaLLM(
    model="llama3",
    base_url="http://localhost:11435"  # balancer, not direct
)
```

### Open WebUI

In your Open WebUI config:

```
OLLAMA_BASE_URL=http://localhost:11435
```

### Shell / curl

```bash
# Works exactly like calling Ollama directly
curl http://localhost:11435/api/generate \
  -d '{"model": "llama3", "prompt": "Hello", "stream": false}'

# Check server assignment via response headers
curl -v http://localhost:11435/api/generate \
  -d '{"model": "llama3", "prompt": "Hello", "stream": false}' \
  2>&1 | grep X-Scheduler
```

### Handle 429 in Your Client

When the scheduler is at capacity, it returns `429 Too Many Requests` with a `Retry-After` header. Your client should handle this:

```python
import time
import requests

def call_ollama(prompt, retries=5):
    for attempt in range(retries):
        resp = requests.post("http://localhost:11435/api/generate", json={
            "model": "llama3",
            "prompt": prompt,
            "stream": False
        })
        if resp.status_code == 429:
            wait = int(resp.headers.get("Retry-After", 5))
            print(f"At capacity, retrying in {wait}s...")
            time.sleep(wait)
            continue
        resp.raise_for_status()
        return resp.json()
    raise Exception("Server at capacity after retries")
```

## Tuning for High GPU Utilization

These settings were developed running batch inference at ~90% GPU utilization on dual RTX 5090.

### Recommended Settings by GPU

| GPU | `--max-per-server` | `--max-queue` | Notes |
|-----|-------------------|---------------|-------|
| RTX 5090 / A100 (24-80 GB) | 4-6 | 16-20 | High VRAM, handles concurrent well |
| RTX 4090 / A6000 (24 GB) | 3-4 | 10-12 | Good but watch VRAM with large models |
| RTX 3090 / A5000 (24 GB) | 2-3 | 8-10 | Lower bandwidth, be conservative |
| RTX 4080 / A4000 (16 GB) | 2 | 6-8 | Limited VRAM, small models only |

### Signs You Need to Tune

| Symptom | Problem | Fix |
|---------|---------|-----|
| Frequent 429s | `--max-queue` too low | Increase `--max-queue`, or add more servers |
| Response times climbing | `--max-per-server` too high | Decrease — GPU is context-switching too much |
| One server always busier | Round-robin (wrong script) | Switch to `ollama-scheduler.py` |
| OOM kills in Ollama logs | Too many concurrent + large model | Lower `--max-per-server` to 2 |
| Timeouts on long prompts | Default 300s not enough | Increase `--timeout` |

### Preload Models

For best results, preload your models into VRAM on each server before starting the balancer:

```bash
# On each GPU server
curl http://localhost:11434/api/generate \
  -d '{"model": "llama3", "keep_alive": -1}'
```

`keep_alive: -1` tells Ollama to keep the model loaded indefinitely.

## Running as a Service

### systemd (Linux)

```ini
# /etc/systemd/system/ollama-balancer.service
[Unit]
Description=Ollama Load Balancer
After=network.target

[Service]
Type=simple
ExecStart=/usr/bin/python3 /opt/ollama-load-balancer/ollama-scheduler.py \
  --servers http://gpu1:11434,http://gpu2:11434 \
  --max-per-server 4
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl enable --now ollama-balancer
```

### launchd (macOS)

```xml
<!-- ~/Library/LaunchAgents/com.ollama.balancer.plist -->
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN"
  "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>com.ollama.balancer</string>
    <key>ProgramArguments</key>
    <array>
        <string>/usr/bin/python3</string>
        <string>/opt/ollama-load-balancer/ollama-scheduler.py</string>
        <string>--servers</string>
        <string>http://gpu1:11434,http://gpu2:11434</string>
    </array>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
</dict>
</plist>
```

### Docker

```dockerfile
FROM python:3.12-slim
COPY ollama-scheduler.py /app/
WORKDIR /app
EXPOSE 11435
ENTRYPOINT ["python3", "ollama-scheduler.py"]
```

```bash
docker run -d --name ollama-balancer -p 11435:11435 \
  ollama-balancer --servers http://gpu1:11434,http://gpu2:11434
```

## Limitations

- **No streaming support** — responses are buffered completely before forwarding. Streaming (`"stream": true`) will work but you won't see tokens incrementally.
- **No sticky sessions** — each request is routed independently. If your workflow requires session affinity, pin to a specific server.
- **No TLS** — runs plain HTTP. Put behind nginx/caddy if you need HTTPS.
- **Two-server bias** — failover logic assumes 2 servers. Works with more, but fallback only tries one alternative.

## License

MIT
