#!/usr/bin/env python3
"""Capture non-secret source, host and tool provenance (stdlib only)."""
import hashlib
import json
import os
import platform
import subprocess
import sys
import time
from pathlib import Path


def command(*args):
    try:
        p = subprocess.run(args, capture_output=True, text=True, timeout=10)
        return {"exit": p.returncode, "stdout": p.stdout.strip(), "stderr": p.stderr.strip()}
    except (OSError, subprocess.TimeoutExpired) as e:
        return {"error": str(e)}


def capture(config):
    root = Path(__file__).resolve().parents[2]
    patch = command("git", "-C", str(root), "diff", "HEAD").get("stdout", "")
    binary = os.environ.get("RT_BIN")
    files = [p for p in Path(__file__).parent.glob("*.py")]
    if binary and Path(binary).is_file():
        files.append(Path(binary))
    hashes = {}
    for path in files:
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024*1024), b""):
                digest.update(chunk)
        hashes[str(path)] = digest.hexdigest()
    return {"schema": 1, "utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "git": os.environ.get("BENCH_GIT_SHA") or command("git", "-C", str(root), "rev-parse", "HEAD"),
            "sha256": hashes, "binary_version": command(binary, "--version") if binary else None,
            "dirty_patch_sha256": hashlib.sha256(patch.encode()).hexdigest(),
            "config": config, "host": {"platform": platform.platform(), "kernel": platform.release(),
            "cpu_count": os.cpu_count(), "cpu": command("lscpu"), "ram": command("free", "-b"),
            "affinity": sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None},
            "versions": {tool: command(tool, "--version") for tool in ("python3", "rustc", "cargo", "oha")},
            "cargo_lock_sha256": hashlib.sha256((root / "Cargo.lock").read_bytes()).hexdigest() if (root / "Cargo.lock").exists() else None}


if __name__ == "__main__":
    print(json.dumps(capture({"arguments": sys.argv[1:]}), indent=2))
