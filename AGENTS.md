# Request distribution across Ollama instances

[`ollama-proxy.py`](ollama-proxy.py) · [`ollama-scheduler.py`](ollama-scheduler.py) · [`parallel-proxy.py`](parallel-proxy.py)

## Verification

```sh
python -m py_compile ollama-proxy.py ollama-scheduler.py parallel-proxy.py
```

Identify the affected proxy variant. Test streaming, cancellation and an unavailable backend with local stubs. Record latency and concurrency for performance changes.

Optional skill `define-goal`. Syntax checks alone do not verify behavior. Report what you ran, the result and any checks still pending.
