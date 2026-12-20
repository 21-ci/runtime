#!/usr/bin/env bash
# Profile-guided optimisation of the `rt` node binary (LLVM instrumentation PGO).
#
#   scripts/pgo.sh instrument            build rt with -Cprofile-generate  -> target/pgo-instr
#   scripts/pgo.sh train                 run the workload on it; raw profiles -> target/pgo/raw
#   scripts/pgo.sh merge                 llvm-profdata merge                -> target/pgo/merged.profdata
#   scripts/pgo.sh optimize              rebuild with -Cprofile-use         -> target/pgo-use/release/rt
#   scripts/pgo.sh all                   instrument, train, merge, optimize
#   scripts/pgo.sh eval VARIANT...       build + measure variants, print deltas vs the first
#   scripts/pgo.sh -n|--dry-run CMD ...  print the commands only
#
# Release builds (`optimize`) never set -Ctarget-cpu: a PGO artifact must run on every machine of its
# target triple. LTO and CPU tuning are judged separately, only through `eval`:
#   base            profile-less build, repo profile (thin LTO)         fresh target/pgo-eval.XXXXXXXX
#   pgo             profile-use, repo profile                           target/pgo-use
#   pgo-fatlto      profile-use + CARGO_PROFILE_RELEASE_LTO=fat         fresh target/pgo-eval.XXXXXXXX
#   pgo-cpu=CPU     profile-use + -Ctarget-cpu=CPU (host-specific, never ship it)  fresh target/pgo-eval.XXXXXXXX
#   fatlto          fat LTO without a profile                           fresh target/pgo-eval.XXXXXXXX
#   cpu=CPU         -Ctarget-cpu=CPU without a profile                  fresh target/pgo-eval.XXXXXXXX
# Only one knob differs per comparison, so e.g. `eval base pgo` isolates PGO, `eval pgo pgo-fatlto` LTO.
#
# Env:
#   PGO_DIR            profile dir (default target/pgo)
#   PGO_BUDGET         requests per workload phase while training (default 4000)
#   PGO_SECS           seconds per phase for eval (default 10)
#   PGO_PERF_TESTS=1   also train on the perf-ignored tests of rt-sched and rt-store (instrumented, release)
#   PGO_KEEP_VARIANTS=1  keep target/pgo-eval.* after measuring (default: pruned, only those dirs)
#   LLVM_PROFDATA      llvm-profdata to use (default: the one in the toolchain's `llvm-tools` component,
#                      which matches rustc's LLVM; nothing is installed here)
#
# Prerequisites: the pinned toolchain with `llvm-tools` (rust-toolchain.toml), python3, the
# `hello` WASM fixture (scripts/build-fixtures.sh hello). Disk: each variant is a full release build.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
PGO_DIR="${PGO_DIR:-target/pgo}"
RAW="$PGO_DIR/raw"
MERGED="$PGO_DIR/merged.profdata"
INSTR_TARGET=target/pgo-instr
USE_TARGET=target/pgo-use
DRY=0

die() { echo "error: $*" >&2; exit 1; }
usage() { sed -n '2,/^set -euo/{/^set -euo/d;s/^# \{0,1\}//;p;}' "${BASH_SOURCE[0]}"; }
run() { if [[ $DRY == 1 ]]; then echo "+ $*"; else "$@"; fi; }
abs() { case "$1" in /*) echo "$1" ;; *) echo "$ROOT/$1" ;; esac; }

# cargo build of the node binary into target dir $1 with RUSTFLAGS $2 (extra env via the caller).
build_rt() {
  local tdir="$1" flags="$2"
  echo "== build rt -> $tdir  RUSTFLAGS='${flags}'"
  RUSTFLAGS="$flags" run cargo build --release --locked -p rt-server --bin rt --target-dir "$tdir"
}

reject_cpu_flag() {
  [[ -z "${CARGO_ENCODED_RUSTFLAGS:-}" ]] || die "CARGO_ENCODED_RUSTFLAGS is set: cargo would ignore the RUSTFLAGS this script sets; unset it"
  case "${RUSTFLAGS:-} ${CARGO_ENCODED_RUSTFLAGS:-}" in
    *target-cpu*) die "RUSTFLAGS contains target-cpu: PGO release artifacts must be portable; use 'eval cpu=...' to measure it" ;;
  esac
}

profdata_bin() {
  if [[ -n "${LLVM_PROFDATA:-}" ]]; then echo "$LLVM_PROFDATA"; return; fi
  local sysroot host
  sysroot="$(rustc --print sysroot)"; host="$(rustc -vV | sed -n 's/^host: //p')"
  local p="$sysroot/lib/rustlib/$host/bin/llvm-profdata"
  [[ -x $p ]] || die "llvm-profdata not found at $p: add the llvm-tools component (rust-toolchain.toml lists it) or set LLVM_PROFDATA"
  echo "$p"
}

# Receipts bind completed training to its executable, workload and exact raw profiles.
# A failed/interrupted attempt invalidates earlier receipts before doing any work.
profile_state() {
  [[ $DRY != 1 ]] || return 0
  python3 - "$1" "$PGO_DIR" "$INSTR_TARGET/release/rt" <<'PY'
import hashlib
import json
import os
from pathlib import Path
import sys

action, directory, binary = sys.argv[1:]
root = Path(directory)
training = root / "training.json"
pending = root / "training.pending.json"
merged = root / "merged.json"

def digest(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()

def inputs():
    paths = [Path(binary), Path("scripts/pgo.sh"), Path("tests/bench/pgo/workload.py"),
             Path("bench/rt.toml"), Path("tests/bench/svc/data.ts"),
             Path("sample/deno/hello/main.ts"), Path("sample/deno/sql-todo/main.ts"),
             Path("fixtures/wasm/out/hello.wasm"), Path("Cargo.lock")]
    return {str(p): digest(p) for p in paths}

def raw():
    paths = sorted((root / "raw").glob("*.profraw"))
    if not paths or any(p.stat().st_size == 0 for p in paths):
        raise ValueError("training produced no complete raw profiles")
    return {str(p): digest(p) for p in paths}

def save(path, value):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, sort_keys=True))
    os.replace(temporary, path)

def check():
    value = json.loads(training.read_text())
    if value != {"inputs": inputs(), "raw": raw()}:
        raise ValueError("training inputs or raw profiles changed")
    return value

try:
    if action in ("invalidate", "start"):
        root.mkdir(parents=True, exist_ok=True)
        for path in (training, pending, merged):
            path.unlink(missing_ok=True)
        if action == "start":
            # Build-time and previous attempts' profiles must never enter this training.
            for path in (root / "raw").glob("*.profraw"):
                path.unlink()
            save(pending, inputs())
    elif action == "finish":
        if json.loads(pending.read_text()) != inputs():
            raise ValueError("training inputs changed during the workload")
        save(training, {"inputs": inputs(), "raw": raw()})
        pending.unlink()
    elif action in ("check", "merge", "use"):
        value = check()
        if action == "merge":
            save(merged, {"training": value, "profile": digest(root / "merged.profdata")})
        elif action == "use":
            if json.loads(merged.read_text()) != {"training": value, "profile": digest(root / "merged.profdata")}:
                raise ValueError("merged profile is stale")
    else:
        raise ValueError("unknown profile state action")
except (OSError, ValueError) as error:
    sys.exit(f"error: successful unchanged training and merge required: {error}")
PY
}

cmd_instrument() {
  reject_cpu_flag
  profile_state invalidate
  [[ $DRY == 1 ]] || rm -rf "$(abs "$RAW")"
  build_rt "$INSTR_TARGET" "${RUSTFLAGS:-} -Cprofile-generate=$(abs "$RAW")"
}

cmd_train() {
  local bin="$INSTR_TARGET/release/rt"
  profile_state start
  [[ $DRY == 1 || -x $bin ]] || die "$bin missing: run 'scripts/pgo.sh instrument'"
  run mkdir -p "$RAW"
  echo "== train: HTTP / storage / scheduler / mixed workload"
  run python3 tests/bench/pgo/workload.py --bin "$bin" --mode train --out "$RAW" --budget "${PGO_BUDGET:-4000}"
  if [[ "${PGO_PERF_TESTS:-0}" == 1 ]]; then
    echo "== train: perf-ignored tests (rt-sched, rt-store)"
    LLVM_PROFILE_FILE="$(abs "$RAW")/test-%p-%m.profraw" RUSTFLAGS="${RUSTFLAGS:-} -Cprofile-generate=$(abs "$RAW")" \
      run cargo test --release --locked --target-dir "$INSTR_TARGET" -p rt-sched -p rt-store -- --ignored --test-threads=1
  fi
  profile_state finish
}

cmd_merge() {
  profile_state check
  [[ $DRY == 1 ]] || rm -f "$PGO_DIR/merged.json"
  local tool; tool="$(profdata_bin)"
  if [[ $DRY != 1 ]]; then
    compgen -G "$RAW/*.profraw" >/dev/null || die "no .profraw in $RAW: run 'scripts/pgo.sh train'"
  fi
  echo "== merge -> $MERGED"
  run "$tool" merge -sparse -o "$MERGED" "$RAW"/*.profraw
  profile_state merge
}

use_flags() { echo "${RUSTFLAGS:-} -Cprofile-use=$(abs "$MERGED") -Cllvm-args=-pgo-warn-missing-function"; }

cmd_optimize() {
  reject_cpu_flag
  profile_state use
  [[ $DRY == 1 || -f $MERGED ]] || die "$MERGED missing: run 'scripts/pgo.sh merge'"
  build_rt "$USE_TARGET" "$(use_flags)"
}

# eval variant -> "<target dir|OWNED> | <rustflags> | <lto>" ; lto empty = repo profile.
# OWNED = a fresh mktemp dir created (and later pruned) by cmd_eval.
variant_spec() {
  local v="$1" cpu
  case "$v" in
    base)       echo "OWNED|${RUSTFLAGS:-}|" ;;
    pgo)        echo "$USE_TARGET|$(use_flags)|" ;;
    fatlto)     echo "OWNED|${RUSTFLAGS:-}|fat" ;;
    pgo-fatlto) echo "OWNED|$(use_flags)|fat" ;;
    cpu=*)      cpu="${v#cpu=}"; echo "OWNED|${RUSTFLAGS:-} -Ctarget-cpu=$cpu|" ;;
    pgo-cpu=*)  cpu="${v#pgo-cpu=}"; echo "OWNED|$(use_flags) -Ctarget-cpu=$cpu|" ;;
  esac
}

# Names end up in file names and rustc flags: accept only the known shapes, CPU = [A-Za-z0-9][A-Za-z0-9_+-]*.
validate_variant() {
  case "$1" in
    base|pgo|fatlto|pgo-fatlto) ;;
    cpu=*|pgo-cpu=*)
      [[ "${1#*=}" =~ ^[A-Za-z0-9][A-Za-z0-9_+-]*$ ]] || die "invalid CPU name in variant '$1'" ;;
    *) die "invalid variant '$1' (base pgo fatlto pgo-fatlto cpu=CPU pgo-cpu=CPU)" ;;
  esac
}

reject_cpu_flag_env() {
  reject_cpu_flag
}

cmd_eval() {
  reject_cpu_flag_env
  [[ $# -ge 2 ]] || die "eval needs at least two variants (the first is the baseline)"
  local out="$PGO_DIR/eval" v spec tdir flags lto owned files=()
  for v in "$@"; do validate_variant "$v"; done
  [[ ! -L target ]] || die "target is a symlink: refusing to create or prune variant dirs in it"
  [[ $DRY == 1 || -d target ]] || mkdir target
  run mkdir -p "$out"
  for v in "$@"; do
    if [[ $v == pgo* ]]; then profile_state use; fi
    spec="$(variant_spec "$v")"
    IFS='|' read -r tdir flags lto <<<"$spec"
    owned=0
    if [[ $tdir == OWNED ]]; then
      owned=1
      if [[ $DRY == 1 ]]; then tdir="target/pgo-eval.DRYRUN"
      else tdir="$(mktemp -d target/pgo-eval.XXXXXXXX)"; fi
    fi
    if [[ -n $lto ]]; then CARGO_PROFILE_RELEASE_LTO=$lto build_rt "$tdir" "$flags"; else build_rt "$tdir" "$flags"; fi
    echo "== measure $v"
    run python3 tests/bench/pgo/workload.py --bin "$tdir/release/rt" --mode measure --out "$out" \
      --label "$v" --secs "${PGO_SECS:-10}"
    files+=("$out/$v.json")
    # Keep disk small: variant builds owned by this script (fresh target/pgo-eval.XXXXXXXX) are removed once measured;
    # the profile, target/pgo-instr and target/pgo-use (the shipped candidate) stay.
    if [[ $owned == 1 && ${PGO_KEEP_VARIANTS:-0} != 1 ]]; then run rm -rf "$tdir"; fi
  done
  run python3 tests/bench/pgo/compare.py "${files[@]}"
}

[[ $# -gt 0 ]] || { usage; exit 2; }
if [[ $1 == -n || $1 == --dry-run ]]; then DRY=1; shift; fi
CMD="${1:-}"; shift || true
case "$CMD" in
  -h|--help|help) usage ;;
  instrument) cmd_instrument ;;
  train)      cmd_train ;;
  merge)      cmd_merge ;;
  optimize)   cmd_optimize ;;
  all)        cmd_instrument; cmd_train; cmd_merge; cmd_optimize ;;
  eval)       cmd_eval "$@" ;;
  *) usage >&2; exit 2 ;;
esac
