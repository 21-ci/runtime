#!/usr/bin/env python3
"""Real isolated stock-rt smoke hook; intentionally cannot claim adaptive/pressure controls.

STAGE must name a local directory containing an already built rt. Linux only (the existing
Target reads /proc). All files remain in a fresh temporary directory for inspection.
"""
import asyncio
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import tomllib
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE/"tiers"))
from harness import Target, STAGE
from csload import open_loop
from evidence import evaluate

CAPABILITIES = {"policy": ["baseline"], "pressure": ["normal"], "locality": ["uniform"],
                "churn": [0], "retention_s": [0], "soak_s": [1]}


def main():
    action = sys.argv[1]
    settings = json.load(sys.stdin)
    if action == "capabilities":
        print(json.dumps(CAPABILITIES))
        return
    if action != "run" or any(settings.get(k) not in values for k, values in CAPABILITIES.items()):
        raise ValueError("stock fixture supports only isolated baseline smoke; policy/pressure controls unavailable")
    if sys.platform != "linux" or not os.environ.get("STAGE") or not (STAGE/"rt").is_file():
        raise ValueError("Linux and explicit STAGE containing a prebuilt rt required")
    # Never inherit a caller's network binding or cgroup controls.
    for key in list(os.environ):
        if key.startswith("RT_") or key in ("MEMORY_LIMIT_MB", "CLUSTER_CONFIG"):
            os.environ.pop(key)
    os.environ["BIND"] = "127.0.0.1"
    root = Path(tempfile.mkdtemp(prefix="rt-evidence-"))
    target = Target("rt-deno", root/"node", 1)
    try:
        target.start()
        target.deploy("cs-0", b"export default {fetch(){return new Response('ok\\n')}}")
        # Read the resolved stock configuration from the same binary and config file,
        # extracting only scheduler knobs (never print config/secrets to the protocol).
        config = root/"node"/"etc"/"rt.toml"
        resolved = subprocess.run([str(STAGE/"rt"), "--config", str(config), "--print-config"],
                                  check=True, stdout=subprocess.PIPE, text=True)
        effective = tomllib.loads(resolved.stdout)
        knobs = {key: effective[key] for key in ("profile", "deno", "scheduler") if key in effective}
        a = SimpleNamespace(host="127.0.0.1", port=int(target.invoke_url.rsplit(":", 1)[1]),
                            rate=settings["requests"]/settings["soak_s"], secs=settings["soak_s"],
                            conc=4, seed=settings["seed"], n=1, prefix="cs-", path=None,
                            timeout=5, validate_body=True)
        import time
        start = time.monotonic()
        with (root/"requests.jsonl").open("w") as raw, (root/"latency.hlog").open("w") as hdr:
            rows = asyncio.run(open_loop(a, 0, raw, hdr))
        run = evaluate(rows, time.monotonic()-start, 1000, ["/s/cs-0/"])
        state = {"isolated": True, "endpoint": target.invoke_url, "policy": "baseline", "pressure": "normal",
                 "observations": {"policy": {"effective": "baseline", "definition": "stock runtime defaults; not fixed/adaptive/histogram comparison", "scheduler": knobs},
                                  "pressure": {"injected": False, "rss_bytes": target.rss()}}}
        print(json.dumps({"settings": settings, "readback": state, "run": run, "artifacts": str(root)}))
    finally:
        target.stop()


if __name__ == "__main__":
    main()
