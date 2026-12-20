#!/bin/sh
# Offline consumer-level installer regression checks; never contacts a host.
set -eu
installer=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)/install.sh
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT HUP INT TERM
mkdir "$tmp/bin" "$tmp/releases" "$tmp/dest"
fail() { printf 'FAIL: %s\n' "$*" >&2; [ ! -f "$tmp/log" ] || cat "$tmp/log" >&2; exit 1; }
cat >"$tmp/bin/curl" <<'EOF'
#!/bin/sh
out=
while [ "$#" -gt 0 ]; do
  case "$1" in -o) out=$2; shift 2;; *) url=$1; shift;; esac
done
[ -n "$out" ] || exit 90
cp "$FIXTURE/${url##*/}" "$out"
EOF
cat >"$tmp/bin/uname" <<'EOF'
#!/bin/sh
case "$1" in -s) echo Linux;; -m) echo x86_64;; esac
EOF
cat >"$tmp/bin/cosign" <<'EOF'
#!/bin/sh
[ "${BAD_SIGNATURE:-0}" = 0 ]
EOF
chmod +x "$tmp/bin/"*
export FIXTURE="$tmp/releases" PATH="$tmp/bin:$PATH"
# Real shells may implement uname internally, bypassing PATH mocks.
# Supply every supported host artifact rather than relying on intercepted uname.
: >"$FIXTURE/SHA256SUMS"
for target in x86_64-unknown-linux-musl aarch64-unknown-linux-musl x86_64-apple-darwin aarch64-apple-darwin; do
  name=21ci-1.2.3-$target
  mkdir "$tmp/$name"
  printf '#!/bin/sh\nprintf "fixture-cli\\n"\n' >"$tmp/$name/21ci"
  tar -czf "$FIXTURE/$name.tar.gz" -C "$tmp" "$name"
  if command -v sha256sum >/dev/null 2>&1; then
    hash=$(sha256sum "$FIXTURE/$name.tar.gz" | awk '{print $1}')
  else
    hash=$(shasum -a 256 "$FIXTURE/$name.tar.gz" | awk '{print $1}')
  fi
  printf '%s  %s.tar.gz\n' "$hash" "$name" >>"$FIXTURE/SHA256SUMS"
done
printf '{}\n' >"$FIXTURE/SHA256SUMS.sigstore.json"
# The historical stdin/curl|sh entry point must still install a signed release.
sh -s -- --only 21ci --version 1.2.3 --bin-dir "$tmp/dest" --verify-signature <"$installer" >"$tmp/log" 2>&1 || fail 'signed stdin installation failed'
[ "$("$tmp/dest/21ci")" = fixture-cli ] || fail 'stdin install'
printf 'existing\n' >"$tmp/dest/21ci"
if BAD_SIGNATURE=1 sh "$installer" --only 21ci --version 1.2.3 --bin-dir "$tmp/dest" --verify-signature >"$tmp/log" 2>&1; then fail 'accepted bad signature'; fi
[ "$(cat "$tmp/dest/21ci")" = existing ] || fail 'modified binary after signature failure'
# All malformed deployment inputs must fail before any network/SSH activity.
for ip in '10.0.0.1;touch /tmp/rt-injected' '-oProxyCommand=id' 'host.example' '999.0.0.1' '10.0.0.1/24' '10.0.0.1:22'; do
  if sh "$installer" --cluster --non-interactive --node "$ip" --haproxy 10.0.0.9 --ssh-key "$tmp/missing" >"$tmp/log" 2>&1; then fail "accepted invalid IP $ip"; fi
  grep -q 'invalid.*IP' "$tmp/log" || fail "IP validation did not run: $ip"
done
if sh "$installer" --cluster --non-interactive >"$tmp/log" 2>&1; then fail 'accepted missing topology'; fi
grep -q 'node' "$tmp/log" || fail 'missing topology diagnostic'
if sh "$installer" --node 10.0.0.1 >"$tmp/log" 2>&1; then fail 'accepted node outside cluster mode'; fi
sh "$installer" --help >"$tmp/help"
for flag in --cluster --node --haproxy --ssh-key --non-interactive; do
  grep -q -- "$flag" "$tmp/help" || fail "missing help for $flag"
done
# An unknown SSH host fails closed and no provisioning command is run.
cat >"$tmp/bin/ssh-keygen" <<'EOF'
#!/bin/sh
printf 'ssh-ed25519 fixture-public-key\n'
EOF
cat >"$tmp/bin/ssh" <<'EOF'
#!/bin/sh
printf '%s\n' "$@" >"$SSH_ARGUMENTS"
# Simulate OpenSSH refusing an unknown host, rather than accepting it.
exit 255
EOF
# jq is only needed after remote preflight, so this mock must never execute.
cat >"$tmp/bin/jq" <<'EOF'
#!/bin/sh
exit 91
EOF
chmod +x "$tmp/bin/ssh-keygen" "$tmp/bin/ssh" "$tmp/bin/jq"
printf 'not-a-real-private-key\n' >"$tmp/identity"
export SSH_ARGUMENTS="$tmp/ssh-arguments"
if sh "$installer" --cluster --non-interactive --node 10.23.42.11 \
  --haproxy 10.23.42.12 --ssh-key "$tmp/identity" >"$tmp/log" 2>&1; then
  fail 'accepted unknown SSH host'
fi
grep -q 'host preflight failed' "$tmp/log" || fail 'unknown host failure not surfaced'
grep -Fxq 'StrictHostKeyChecking=yes' "$SSH_ARGUMENTS" || fail 'SSH host verification disabled'
grep -Fxq 'BatchMode=yes' "$SSH_ARGUMENTS" || fail 'SSH can prompt for passwords'
grep -Fxq 'ForwardAgent=no' "$SSH_ARGUMENTS" || fail 'SSH agent exposed'
grep -q 'fixture-public-key' "$tmp/log" || fail 'public key not displayed'
if grep -q 'not-a-real-private-key' "$tmp/log"; then fail 'private key logged'; fi
# Exercise the actual generated node payload in an isolated filesystem.
# Only OS integration commands are faked; generated configs and unit files are real.
sandbox="$tmp/host"
mkdir -p "$sandbox/etc/rt-cluster" "$sandbox/opt/rt-cluster/bin" "$sandbox/var/lib" "$tmp/host-bin"
awk '/^  cat >"\$tmp\/node.sh" / {body=1; next} body && /^NODE$/ {exit} body {print}' "$installer" |
  sed "s|/etc/rt-cluster|$sandbox/etc/rt-cluster|g; s|/etc/systemd|$sandbox/etc/systemd|g; s|/opt/rt-cluster|$sandbox/opt/rt-cluster|g; s|/var/lib/rt-cluster|$sandbox/var/lib/rt-cluster|g" >"$tmp/node-payload"
mkdir -p "$sandbox/etc/systemd/system"
for tool in chown systemctl useradd; do
  printf '#!/bin/sh\nexit 0\n' >"$tmp/host-bin/$tool"
done
cat >"$tmp/host-bin/id" <<'EOF'
#!/bin/sh
exit 0
EOF
cat >"$tmp/host-bin/install" <<'EOF'
#!/bin/sh
for arg do destination=$arg; done
mkdir -p "$destination"
EOF
cat >"$tmp/host-bin/openssl" <<'EOF'
#!/bin/sh
if [ "$1" = rand ]; then printf 'fixture-secret\n'; exit 0; fi
while [ "$#" -gt 0 ]; do
  if [ "$1" = -out ]; then printf 'fixture-key-or-csr\n' >"$2"; exit 0; fi
  shift
done
exit 1
EOF
chmod +x "$tmp/host-bin/"*
PATH="$tmp/host-bin:$PATH" sh "$tmp/node-payload" 10.23.42.11 >"$tmp/log" 2>&1 || fail 'node payload generation'
config="$sandbox/etc/rt-cluster/rt.toml"
# A new host must serve HTTP rather than redirect to a certificate-less TLS endpoint.
awk '/^\[tls\]/{tls=1;next} /^\[/{tls=0} tls && /^http_redirect = false$/{ok=1} END{exit !ok}' "$config" ||
  fail 'new node redirects HTTP before TLS certificate enrollment'
grep -Fxq 'public = "10.23.42.11:80"' "$config" || fail 'public bind contract'
grep -Fxq 'control = "127.0.0.1:18081"' "$config" || fail 'operator API exposed'
printf '\n# operator customization\n' >>"$config"
PATH="$tmp/host-bin:$PATH" sh "$tmp/node-payload" 10.23.42.11 >"$tmp/log" 2>&1 || fail 'node payload retry'
grep -q 'operator customization' "$config" || fail 'retry overwrote operator configuration'
# Render the actual proxy payload with existing fixture executables: no build/download.
awk '/^  cat >"\$tmp\/haproxy.sh" / {body=1; next} body && /^PROXY$/ {exit} body {print}' "$installer" |
  sed "s|/etc/rt-cluster|$sandbox/etc/rt-cluster|g; s|/etc/systemd|$sandbox/etc/systemd|g; s|/opt/rt-cluster|$sandbox/opt/rt-cluster|g; s|/var/lib/rt-dataplane|$sandbox/var/lib/rt-dataplane|g; s|/run/rt-haproxy|$sandbox/run/rt-haproxy|g" >"$tmp/proxy-payload"
for binary in haproxy dataplaneapi; do
  printf '#!/bin/sh\nexit 0\n' >"$sandbox/opt/rt-cluster/bin/$binary"
  chmod +x "$sandbox/opt/rt-cluster/bin/$binary"
done
for certificate in ca.crt ca.key server.key; do
  printf 'fixture\n' >"$sandbox/etc/rt-cluster/$certificate"
done
cat >"$tmp/host-bin/openssl" <<'EOF'
#!/bin/sh
if [ "$1" = rand ]; then printf '0123456789abcdef\n'; exit 0; fi
if [ "$1" = x509 ] && [ "$2" = -checkend ]; then
  if [ "$3" = 2592000 ] && [ "${EXPIRE_LEAF:-0}" = 1 ]; then exit 1; fi
  exit 0
fi
while [ "$#" -gt 0 ]; do
  if [ "$1" = -out ]; then printf 'fixture-certificate\n' >"$2"; exit 0; fi
  shift
done
exit 1
EOF
chmod +x "$tmp/host-bin/openssl"
PATH="$tmp/host-bin:$PATH" sh "$tmp/proxy-payload" 10.23.42.12 >"$tmp/log" 2>&1 || fail 'proxy payload generation'
dpa="$sandbox/etc/rt-cluster/dataplane.yaml"
grep -Fxq '  scheme: [https]' "$dpa" || fail 'DPA permits plaintext transport'
grep -Fxq '    tls_host: "10.23.42.12"' "$dpa" || fail 'DPA bound outside selected private address'
grep -Fxq "    tls_ca: $sandbox/etc/rt-cluster/ca.crt" "$dpa" || fail 'DPA client authentication absent'
grep -Fxq 'User=rt-ingress' "$sandbox/etc/systemd/system/rt-haproxy.service" || fail 'HAProxy runs as root'
grep -Fxq 'CapabilityBoundingSet=' "$sandbox/etc/systemd/system/rt-dataplane.service" || fail 'DPA retains root capabilities'
grep -Fxq 'ProtectSystem=strict' "$sandbox/etc/systemd/system/rt-dataplane.service" || fail 'DPA filesystem unrestricted'
[ -s "$sandbox/etc/rt-cluster/server.crt" ] || fail 'server certificate not issued'
printf 'existing-valid-leaf\n' >"$sandbox/etc/rt-cluster/server.crt"
PATH="$tmp/host-bin:$PATH" sh "$tmp/proxy-payload" 10.23.42.12 >"$tmp/log" 2>&1 || fail 'proxy payload retry'
[ "$(cat "$sandbox/etc/rt-cluster/server.crt")" = existing-valid-leaf ] || fail 'valid server leaf replaced unexpectedly'
EXPIRE_LEAF=1 PATH="$tmp/host-bin:$PATH" sh "$tmp/proxy-payload" 10.23.42.12 >"$tmp/log" 2>&1 || fail 'expiring server leaf renewal'
[ "$(cat "$sandbox/etc/rt-cluster/server.crt")" = fixture-certificate ] || fail 'expiring server leaf not renewed'
[ "$(cat "$sandbox/etc/rt-cluster/ca.key")" = fixture ] || fail 'renewal replaced the trust root'
printf 'installer offline regressions passed\n'
