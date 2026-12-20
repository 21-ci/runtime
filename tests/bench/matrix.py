#!/usr/bin/env python3
"""Opt-in isolated benchmark driver. Hooks are trusted local executables, never shell text.

Protocol: argv ACTION, JSON stdin, JSON stdout. capabilities declares supported dimensions;
run owns an isolated fixture lifecycle and returns readback plus the complete measured run.
No existing/live endpoint is accepted. Missing capability or observed state fails closed.
"""
import argparse
import ipaddress
import json
import os
from pathlib import Path
import subprocess
from urllib.parse import urlsplit

from evidence import matrix


def validate_readback(settings, state):
    endpoint = urlsplit(state.get("endpoint", ""))
    try:
        local = ipaddress.ip_address(endpoint.hostname or "").is_loopback
    except ValueError:
        local = False
    if state.get("isolated") is not True or endpoint.scheme != "http" or not local:
        raise ValueError("hook must own an isolated loopback HTTP fixture")
    observations = state.get("observations", {})
    for key in ("policy", "pressure"):
        if state.get(key) != settings[key] or not isinstance(observations.get(key), dict) or not observations[key]:
            raise ValueError("missing or mismatched observed " + key)
    if observations["policy"].get("effective") != settings["policy"]:
        raise ValueError("effective policy readback mismatch")
    if settings["pressure"] == "memory":
        pressure = observations["pressure"]
        current, limit = pressure.get("current_bytes", 0), pressure.get("limit_bytes", 0)
        if not isinstance(current, (int, float)) or not isinstance(limit, (int, float)) or limit <= 0 or current/limit < .8:
            raise ValueError("memory pressure not observed at >=80% of isolated limit")


def call(hook, action, payload, timeout):
    result = subprocess.run([str(hook), action], input=json.dumps(payload), text=True,
                            stdout=subprocess.PIPE, check=True, timeout=timeout)
    return json.loads(result.stdout)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--hook", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--seed", type=int, default=1729)
    p.add_argument("--isolated-local-only", action="store_true", required=True)
    p.add_argument("--fixture-smoke", action="store_true", help="baseline-only fixture smoke, not a matched policy comparison")
    a = p.parse_args()
    hook = a.hook.resolve(strict=True)
    if not hook.is_file() or not os.access(hook, os.X_OK):
        p.error("hook must be an executable local file")
    caps = call(hook, "capabilities", {}, 10)
    cells = matrix(a.seed)
    if a.fixture_smoke:
        cells = [{"control": dict(seed=a.seed, requests=20, churn=0, pressure="normal",
                                   locality="uniform", soak_s=1, retention_s=0, policy="baseline")}]
    dimensions = ("policy", "pressure", "locality", "churn", "retention_s", "soak_s")
    for cell in cells:
        for settings in cell.values():
            if any(settings[k] not in caps.get(k, []) for k in dimensions):
                p.error("hook lacks matrix capabilities; no workload started")
    a.out.mkdir(parents=True, exist_ok=False)
    (a.out/"matrix.json").write_text(json.dumps(cells, indent=2))
    for index, cell in enumerate(cells):
        for role, settings in cell.items():
            result = call(hook, "run", settings, settings["soak_s"]+300)
            validate_readback(settings, result["readback"])
            if result.get("settings") != settings or not result.get("run", {}).get("offered"):
                raise ValueError("hook did not return the requested workload and measured requests")
            (a.out/f"{index}-{role}.json").write_text(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
