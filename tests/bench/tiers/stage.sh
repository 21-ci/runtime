#!/usr/bin/env bash
# Explicit installation only on big SUT. Never invoke this on medium/OCI.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
STAGE="${STAGE:-/root/compare-tiers/stage}"
[[ "$(hostname -I) " == *'2.29.181.252 '* ]] || { echo 'stage.sh is restricted to 2.29.181.252' >&2; exit 1; }
export PATH=/root/.cargo/bin:$PATH
mkdir -p "$STAGE/wasm"
docker images --no-trunc --format '{{.ID}}' | sort -u >"$STAGE/images-before.txt"
# Resolve stable upstream release/tag at preparation time, save metadata with assets.
curl -fsSL https://api.github.com/repos/cloudflare/workerd/releases/latest >"$STAGE/workerd-release.json"
url="$(jq -r '.assets[]|select(.name=="workerd-linux-64.gz")|.browser_download_url' "$STAGE/workerd-release.json")"
curl -fsSL "$url" | gzip -d >"$STAGE/workerd"
chmod +x "$STAGE/workerd"
cp "${RT_BIN:-/root/tgt-bench/release/rt}" "$STAGE/rt"
cp "${OW_BIN:-/root/compare/ow}" "$STAGE/ow"
curl -fsSL 'https://api.github.com/repos/openworkers/openworkers-runner/tags?per_page=100' >"$STAGE/openworkers-tags.json"
version="$(jq -r '[.[]|.name|select(test("^v[0-9]+\\.[0-9]+\\.[0-9]+$"))][0]' "$STAGE/openworkers-tags.json")"
# Runner publishes the V8 feature image under stable-version-v8.
docker pull "ghcr.io/openworkers/openworkers-runner:${version}-v8"
# Resolve current stable postgres official Docker tag, then pin immutable digests.
curl -fsSL https://raw.githubusercontent.com/docker-library/official-images/master/library/postgres >"$STAGE/postgres-official.txt"
pg="$(sed -n 's/^Tags: \([^,]*\),.*/\1/p' "$STAGE/postgres-official.txt" | head -1)"
docker pull "postgres:$pg"
wd="$(jq -r .tag_name "$STAGE/workerd-release.json")"
ow="$(docker inspect --format '{{index .RepoDigests 0}}' "ghcr.io/openworkers/openworkers-runner:${version}-v8")"
pg="$(docker inspect --format '{{index .RepoDigests 0}}' "postgres:$pg")"
jq -n --arg workerd "$wd" --arg ow "$ow" --arg pg "$pg" --arg rt "$("$STAGE/rt" --version)" --arg cli "$("$STAGE/ow" --version)" '{workerd:$workerd,openworkers_image:$ow,postgres_image:$pg,rt:$rt,ow_cli:$cli}' >"$STAGE/versions.json"
sha256sum "$STAGE/rt" "$STAGE/workerd" "$STAGE/ow" >"$STAGE/SHA256SUMS"
python3 - "$STAGE" <<'PY'
import json,pathlib,subprocess,sys
stage=pathlib.Path(sys.argv[1]);before=set((stage/'images-before.txt').read_text().splitlines())
versions=json.loads((stage/'versions.json').read_text());installed=[]
for ref in [versions['openworkers_image'],versions['postgres_image']]:
    image=subprocess.check_output(['docker','image','inspect','--format','{{.Id}}',ref],text=True).strip()
    if image not in before: installed.append(ref)
(stage/'ownership.json').write_text(json.dumps({'installed_images':installed},indent=2)+'\n')
PY
# Remote-only Rust builds, with own target directory and required shared build lock.
export CARGO_TARGET_DIR="$STAGE/wasm-target"
flock /root/gate.lock true
build() { flock -s /root/bench.lock cargo build --manifest-path "$HERE/wasm/Cargo.toml" --target wasm32-wasip2 --release --locked -j4; }
(cd "$HERE/wasm" && cargo generate-lockfile)
build
cp "$CARGO_TARGET_DIR/wasm32-wasip2/release/tiers.wasm" "$STAGE/wasm/tiers.wasm"
for mode in read write rw; do
  for stores in sql kv blob sql+kv sql+blob blob+kv sql+kv+blob; do
    MODE="$mode" STORES="$stores" build
    cp "$CARGO_TARGET_DIR/wasm32-wasip2/release/tiers.wasm" "$STAGE/wasm/$mode-$stores.wasm"
  done
done
sha256sum "$STAGE/wasm/"*.wasm >>"$STAGE/SHA256SUMS"
