#!/bin/sh
# Install rt (the runtime node) and/or 21ci (the CLI) from GitHub Releases.
#
#   curl -fsSL https://21-ci.github.io/runtime/install.sh | sh
#   curl -fsSL https://21-ci.github.io/runtime/install.sh | sh -s -- --only 21ci --version 1.2.3
#
# Options:
#   --only rt|21ci        install one binary (default: both; on musl systems only 21ci)
#   --version X.Y.Z       a release (default: the latest)
#   --bin-dir DIR         where to put the binaries (default: /usr/local/bin as root, else ~/.local/bin)
#   --verify-signature    also verify SHA256SUMS with cosign (keyless, Sigstore); fails if cosign is missing
#   --no-verify-signature skip the cosign check even when cosign is installed
#   -h, --help
#
# Every download is checked against the release's SHA256SUMS. When cosign is on PATH, SHA256SUMS itself is verified
# against the release workflow's Sigstore identity, so a tampered checksum file is caught too.
#
# Environment: RT_INSTALL_REPO (default 21-ci/runtime), RT_INSTALL_BASE_URL (mirror of the release downloads),
# GITHUB_TOKEN (optional, raises the API rate limit for the latest-version lookup).
set -eu
set +x
set -f

REPO=${RT_INSTALL_REPO:-21-ci/runtime}
BASE_URL=${RT_INSTALL_BASE_URL:-https://github.com/$REPO/releases/download}
ONLY=""
VERSION=""
BIN_DIR=""
VERIFY_SIG=auto
CLUSTER=no
NODES=""
HAPROXY=""
SSH_KEY=""
NON_INTERACTIVE=no

say() { printf '%s\n' "install: $*" >&2; }
die() {
  say "error: $*"
  exit 1
}
need() { command -v "$1" >/dev/null 2>&1 || die "this installer needs '$1' on PATH"; }

usage() {
  cat <<'EOF'
usage: install.sh [--only rt|21ci] [--version X.Y.Z] [--bin-dir DIR] [--verify-signature | --no-verify-signature]

Installs rt and/or 21ci from GitHub Releases, verifying SHA256SUMS (and its Sigstore signature when cosign is on PATH).

Cluster wizard (Linux systemd hosts; root SSH with preverified known_hosts):
  --cluster              provision a new isolated cluster
  --node IP              runtime node's private IPv4 address (repeatable)
  --haproxy IP           separate HAProxy Community / DPA host's private IPv4
  --ssh-key PATH         existing SSH identity (only its public key is displayed)
  --non-interactive      require all topology options; never prompt
Cluster installs require cosign, openssl, ssh and preverified host keys.
Existing /etc/rt, ingress listeners and HAProxy configurations are not replaced.
EOF
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --cluster) CLUSTER=yes; shift ;;
    --node)
      [ "$#" -ge 2 ] || die "--node needs an IP"
      valid_node_arg=$2
      case "$valid_node_arg" in *[!0-9.]* | "") die "invalid node IP";; esac
      NODES="$NODES $valid_node_arg"; shift 2 ;;
    --haproxy)
      [ "$#" -ge 2 ] || die "--haproxy needs an IP"
      HAPROXY=$2; shift 2 ;;
    --ssh-key)
      [ "$#" -ge 2 ] || die "--ssh-key needs a path"
      SSH_KEY=$2; shift 2 ;;
    --non-interactive) NON_INTERACTIVE=yes; shift ;;
    --only)
      [ "$#" -ge 2 ] || die "--only needs rt or 21ci"
      ONLY=$2
      shift 2
      ;;
    --version)
      [ "$#" -ge 2 ] || die "--version needs X.Y.Z"
      VERSION=${2#v}
      shift 2
      ;;
    --bin-dir)
      [ "$#" -ge 2 ] || die "--bin-dir needs a directory"
      BIN_DIR=$2
      shift 2
      ;;
    --verify-signature)
      VERIFY_SIG=yes
      shift
      ;;
    --no-verify-signature)
      VERIFY_SIG=no
      shift
      ;;
    -h | --help)
      usage
      exit 0
      ;;
    *) die "unknown option: $1 (see --help)" ;;
  esac
done

case "$ONLY" in
  "" | rt | 21ci) ;;
  *) die "--only takes rt or 21ci, not '$ONLY'" ;;
esac

# Validate deployment inputs before downloader, filesystem writes or SSH.
valid_ip() {
  printf '%s\n' "$1" | awk -F. '
    NR != 1 || NF != 4 { exit 1 }
    { for (i=1;i<=4;i++) if ($i !~ /^[0-9]+$/ || length($i)>3 || $i+0>255 ||
        (length($i)>1 && substr($i,1,1)=="0")) exit 1 }
  '
}
private_ip() {
  valid_ip "$1" || return 1
  case "$1" in
    10.* | 192.168.*) return 0 ;;
    172.*) second=${1#172.}; second=${second%%.*}; [ "$second" -ge 16 ] && [ "$second" -le 31 ]; return ;;
  esac
  return 1
}
for node in $NODES; do
  valid_ip "$node" || die "invalid node IP"
done
[ -z "$HAPROXY" ] || valid_ip "$HAPROXY" || die "invalid HAProxy IP"
if [ "$CLUSTER" != yes ]; then
  [ -z "$NODES$HAPROXY$SSH_KEY" ] && [ "$NON_INTERACTIVE" = no ] ||
    die "--node, --haproxy, --ssh-key and --non-interactive require --cluster"
fi

# --- downloader ----------------------------------------------------------------------------------------------------
if command -v curl >/dev/null 2>&1; then
  fetch() { curl --proto '=https' --tlsv1.2 -fsSL --retry 3 -o "$2" "$1"; }
  fetch_stdout() { curl --proto '=https' --tlsv1.2 -fsSL --retry 3 ${GITHUB_TOKEN:+-H "Authorization: Bearer $GITHUB_TOKEN"} "$1"; }
elif command -v wget >/dev/null 2>&1; then
  fetch() { wget -q --https-only -O "$2" "$1"; }
  fetch_stdout() { wget -q --https-only -O - ${GITHUB_TOKEN:+--header="Authorization: Bearer $GITHUB_TOKEN"} "$1"; }
else
  die "this installer needs curl or wget"
fi
need tar
need uname
need mktemp

if command -v sha256sum >/dev/null 2>&1; then
  sha256() { sha256sum "$1" | awk '{print $1}'; }
elif command -v shasum >/dev/null 2>&1; then
  sha256() { shasum -a 256 "$1" | awk '{print $1}'; }
elif command -v openssl >/dev/null 2>&1; then
  sha256() { openssl dgst -sha256 -r "$1" | awk '{print $1}'; }
else
  die "this installer needs sha256sum, shasum or openssl to verify downloads"
fi

# Cluster mode uses the same verified release artifacts as the historical installer.
# All executable payloads are embedded: this also works when this file is stdin.
cluster_install() {
  [ -z "$ONLY$BIN_DIR" ] || die "--cluster cannot be combined with --only or --bin-dir"
  [ "$VERIFY_SIG" != no ] || die "cluster installation requires signature verification"
  printf '\n%s\n' '+--------------------------------------+' '| 21 Cloud Runtime - Cluster installer |' '+--------------------------------------+'
  if [ "$NON_INTERACTIVE" != yes ]; then
    [ -r /dev/tty ] || die "use --non-interactive with explicit topology"
    if [ -z "$NODES" ]; then
      printf 'Private node IPv4 addresses (space separated): ' >/dev/tty
      IFS= read -r NODES </dev/tty
    fi
    if [ -z "$HAPROXY" ]; then
      printf 'Separate HAProxy private IPv4: ' >/dev/tty
      IFS= read -r HAPROXY </dev/tty
    fi
    if [ -z "$SSH_KEY" ]; then
      printf 'Existing SSH private key path: ' >/dev/tty
      IFS= read -r SSH_KEY </dev/tty
    fi
  fi
  [ -n "$NODES" ] || die "--cluster needs at least one --node"
  [ -n "$HAPROXY" ] || die "--cluster needs --haproxy"
  seen=" "
  for node in $NODES; do
    private_ip "$node" || die "invalid node IP: use a bare RFC1918 IPv4"
    case "$seen" in *" $node "*) die "duplicate node IP";; esac
    seen="$seen$node "
    [ "$node" != "$HAPROXY" ] || die "HAProxy must be a separate host"
  done
  private_ip "$HAPROXY" || die "invalid HAProxy IP: use a bare RFC1918 IPv4"
  for tool in ssh ssh-keygen openssl cosign awk sed tar jq grep; do need "$tool"; done
  [ -n "$SSH_KEY" ] && [ -f "$SSH_KEY" ] || die "--ssh-key needs an existing identity"
  case "$SSH_KEY" in /*) ;; *) SSH_KEY="$PWD/$SSH_KEY";; esac
  printf '\nSSH public key (authorize root on each remote host):\n'
  ssh-keygen -y -f "$SSH_KEY" || die "cannot read SSH public key"
  say "Nodes:$NODES"
  say "Ingress: $HAPROXY (HAProxy Community + DPA v3, private mTLS)"
  if [ "$NON_INTERACTIVE" != yes ]; then
    printf 'Provision these hosts? [y/N] ' >/dev/tty
    IFS= read -r answer </dev/tty
    [ "$answer" = y ] || die "cancelled"
  fi
  case "$REPO" in *[!A-Za-z0-9_./-]* | *..* | /* | "") die "invalid release repository";; esac
  case "$BASE_URL" in https://*) ;; *) die "cluster downloads require HTTPS";; esac
  umask 077
  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT HUP INT TERM
  # Arguments sent over SSH are always individually shell-quoted. No eval.
  host_run() {
    host=$1; shift
    quoted=""
    for arg do
      escaped=$(printf '%s' "$arg" | sed "s/'/'\\\\''/g")
      quoted="$quoted '$escaped'"
    done
    if [ "$(uname -s)" = Linux ] && command -v ip >/dev/null 2>&1 &&
       ip -o -4 addr show | awk '{split($4,a,"/"); print a[1]}' | grep -Fxq "$host"; then
      "$@"
    else
      ssh -F /dev/null -o StrictHostKeyChecking=yes -o BatchMode=yes \
        -o IdentitiesOnly=yes -o ForwardAgent=no -o ClearAllForwardings=yes \
        -o ConnectTimeout=10 -i "$SSH_KEY" "root@$host" "$quoted"
    fi
  }
  # Preflight every host before modifying any. Unknown host keys are never accepted.
  for host in $NODES "$HAPROXY"; do
    host_run "$host" sh -c '
      set -eu
      [ "$(uname -s)" = Linux ] && [ "$(id -u)" = 0 ]
      command -v systemctl >/dev/null
      command -v openssl >/dev/null
      command -v curl >/dev/null
      command -v tar >/dev/null
      command -v ss >/dev/null
      command -v install >/dev/null
      command -v useradd >/dev/null
      command -v sha256sum >/dev/null
      if [ -f /etc/rt-cluster/installer-owned ]; then
        [ "$(stat -c %u /etc/rt-cluster)" = 0 ]
        [ ! -L /etc/rt-cluster ]
      fi
      if [ ! -f /etc/rt-cluster/installer-owned ]; then
        [ ! -e /etc/rt-cluster ] && [ ! -e /etc/systemd/system/rt-cluster.service ]
        [ ! -e /etc/systemd/system/rt-haproxy.service ]
        [ ! -e /etc/systemd/system/rt-dataplane.service ]
        ! ss -H -ltn | awk "{print \$4}" | grep -Eq ":(80|443|5555|5556|7946|18081|19090)$"
      fi
    ' || die "host preflight failed (Linux/root/tools, existing ingress or unverified SSH host)"
  done
  host_run "$HAPROXY" sh -c '
    set -eu
    for tool in make cc pkg-config; do command -v "$tool" >/dev/null; done
    pkg-config --exists openssl zlib
  ' || die "HAProxy host needs a C compiler, make, pkg-config, OpenSSL and zlib development headers"
  if [ -z "$VERSION" ]; then
    VERSION=$(fetch_stdout "https://api.github.com/repos/$REPO/releases/latest" |
      sed -n 's/.*"tag_name": *"v\{0,1\}\([^"]*\)".*/\1/p' | head -n 1)
  fi
  case "$VERSION" in "" | *[!0-9A-Za-z.+-]*) die "invalid release version";; esac
  # A cluster always verifies the signed manifest before deploying any binary.
  release="$BASE_URL/v$VERSION"
  fetch "$release/SHA256SUMS" "$tmp/SHA256SUMS"
  fetch "$release/SHA256SUMS.sigstore.json" "$tmp/signature"
  cosign verify-blob --bundle "$tmp/signature" \
    --certificate-identity-regexp "^https://github.com/$REPO/\.github/workflows/release\.yml@refs/tags/v" \
    --certificate-oidc-issuer https://token.actions.githubusercontent.com \
    "$tmp/SHA256SUMS" >/dev/null 2>&1 || die "release signature verification failed"
  # Per-host Linux artifact, never copy a macOS/controller binary to Linux.
  for host in $NODES; do
    arch=$(host_run "$host" uname -m)
    case "$arch" in x86_64 | aarch64) ;; *) die "unsupported node architecture";; esac
    name="rt-$VERSION-$arch-unknown-linux-gnu"
    if [ ! -f "$tmp/$name/rt" ]; then
      fetch "$release/$name.tar.gz" "$tmp/$name.tar.gz"
      expected=$(awk -v f="$name.tar.gz" '$2==f || $2=="*"f {print $1}' "$tmp/SHA256SUMS")
      [ -n "$expected" ] && [ "$(sha256 "$tmp/$name.tar.gz")" = "$expected" ] || die "runtime checksum mismatch"
      tar -tvzf "$tmp/$name.tar.gz" | awk -v n="$name/rt" '
        $NF==n {if (substr($1,1,1)!="-") exit 1; found++}
        END {if(found!=1) exit 1}
      ' || die "runtime archive must contain one regular executable"
      tar -xzf "$tmp/$name.tar.gz" -C "$tmp" "$name/rt"
    fi
    host_run "$host" sh -c '
      set -eu; umask 077
      mkdir -p /etc/rt-cluster /opt/rt-cluster/bin
      touch /etc/rt-cluster/installer-owned
      cat > /opt/rt-cluster/bin/rt.next
      chmod 755 /opt/rt-cluster/bin/rt.next
      mv /opt/rt-cluster/bin/rt.next /opt/rt-cluster/bin/rt
    ' <"$tmp/$name/rt"
  done
  # Bind retries to exactly the same topology and controller order.
  printf '%s\n%s\n' "$NODES" "$HAPROXY" >"$tmp/topology"
  for host in $NODES "$HAPROXY"; do
    host_run "$host" sh -c '
      set -eu; umask 077
      mkdir -p /etc/rt-cluster
      touch /etc/rt-cluster/installer-owned
      candidate=$(mktemp /etc/rt-cluster/.topology.XXXXXX)
      trap '\''rm -f "$candidate"'\'' EXIT HUP INT TERM
      cat >"$candidate"
      if [ -f /etc/rt-cluster/topology ]; then
        cmp -s "$candidate" /etc/rt-cluster/topology
      else
        mv "$candidate" /etc/rt-cluster/topology
      fi
    ' <"$tmp/topology" || die "retry topology differs; refusing to change existing cluster"
  done
  cluster_provision
}
cluster_provision() {
  # These payloads contain no host secrets. Each host generates its own keys.
  cat >"$tmp/node.sh" <<'NODE'
set -eu
set +x
umask 077
address=$1
id rt-cluster >/dev/null 2>&1 || useradd --system --home-dir /var/lib/rt-cluster --shell /usr/sbin/nologin rt-cluster
install -d -m 750 -o rt-cluster -g rt-cluster /var/lib/rt-cluster
chown root:rt-cluster /etc/rt-cluster
chmod 750 /etc/rt-cluster
for secret in root-token master-key; do
  if [ ! -f "/etc/rt-cluster/$secret" ]; then
    openssl rand -hex 32 >"/etc/rt-cluster/$secret"
  fi
  chown rt-cluster:rt-cluster "/etc/rt-cluster/$secret"
  chmod 600 "/etc/rt-cluster/$secret"
done
if [ ! -f /etc/rt-cluster/client.key ]; then
  openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 \
    -out /etc/rt-cluster/client.key 2>/dev/null
fi
openssl req -new -key /etc/rt-cluster/client.key -subj "/CN=rt-$address" \
  -out /etc/rt-cluster/client.csr 2>/dev/null
chown rt-cluster:rt-cluster /etc/rt-cluster/client.key
if [ ! -f /etc/rt-cluster/rt.toml ]; then
  cat >/etc/rt-cluster/rt.toml <<EOF
[node]
data_dir = "/var/lib/rt-cluster"
[listeners]
public = "$address:80"
control = "127.0.0.1:18081"
internal = "unix:/var/lib/rt-cluster/rt.sock"
metrics = "127.0.0.1:19090"
[tls]
enabled = true
# Keep HTTP functional until the operator enrolls public host certificates.
http_redirect = false
listen = "$address:443"
[cluster]
enabled = true
peer_listen = "$address:7946"
advertise_addr = "$address:7946"
[security]
require_v8_sandbox = false
EOF
fi
chmod 640 /etc/rt-cluster/rt.toml
chown root:rt-cluster /etc/rt-cluster/rt.toml
if [ ! -f /etc/systemd/system/rt-cluster.service ]; then
  cat >/etc/systemd/system/rt-cluster.service <<'EOF'
[Unit]
Description=21 Cloud isolated runtime cluster node
After=network-online.target
Wants=network-online.target
[Service]
User=rt-cluster
Group=rt-cluster
ExecStart=/opt/rt-cluster/bin/rt --config /etc/rt-cluster/rt.toml serve
Environment=RT_ROOT_TOKEN_FILE=/etc/rt-cluster/root-token
Environment=RT_MASTER_KEY_FILE=/etc/rt-cluster/master-key
Environment=RT_INGRESS_CONFIG=/etc/rt-cluster/ingress/config.json
Restart=on-failure
RestartSec=2
StateDirectory=rt-cluster
WorkingDirectory=/var/lib/rt-cluster
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true
ReadWritePaths=/var/lib/rt-cluster /etc/rt-cluster/ingress
CapabilityBoundingSet=CAP_NET_BIND_SERVICE
AmbientCapabilities=CAP_NET_BIND_SERVICE
UMask=0077
LimitNOFILE=65536
[Install]
WantedBy=multi-user.target
EOF
fi
install -d -m 700 -o rt-cluster -g rt-cluster /etc/rt-cluster/ingress
# API credentials never enter argv, logs, or the network outside loopback.
cat >/opt/rt-cluster/bin/api <<'EOF'
#!/bin/sh
set -eu
set +x
umask 077
header=$(mktemp /etc/rt-cluster/.header.XXXXXX)
trap 'rm -f "$header"' EXIT HUP INT TERM
printf 'Authorization: Bearer %s\n' "$(cat /etc/rt-cluster/root-token)" >"$header"
method=$1
path=$2
set --
if [ "$method" = GET ]; then
  # Retrying a read is safe during startup; cluster mutations are never replayed.
  set -- --retry 8 --retry-connrefused --retry-delay 1 --retry-max-time 15
fi
curl --fail --silent --show-error --connect-timeout 5 --max-time 30 \
  -H "@$header" -H 'Content-Type: application/json' -X "$method" \
  --data-binary @- "$@" "http://127.0.0.1:18081$path"
EOF
chmod 700 /opt/rt-cluster/bin/api
# The ingress file must exist before systemd evaluates ReadWritePaths.
[ -f /etc/rt-cluster/ingress/config.json ] ||
  printf '{"instances":[],"targets":[]}\n' >/etc/rt-cluster/ingress/config.json
chown rt-cluster:rt-cluster /etc/rt-cluster/ingress/config.json
systemctl daemon-reload
systemctl enable rt-cluster.service >/dev/null
systemctl restart rt-cluster.service
systemctl is-active --quiet rt-cluster.service
NODE
  for node in $NODES; do
    host_run "$node" sh -s -- "$node" <"$tmp/node.sh"
  done
  # Build the dedicated Community binary, never install/replace a distro HAProxy
  # service. Dependencies must be provisioned by the operator before preflight.
  cat >"$tmp/haproxy.sh" <<'PROXY'
set -eu
set +x
umask 077
address=$1
id rt-ingress >/dev/null 2>&1 || useradd --system --home-dir /var/lib/rt-dataplane --shell /usr/sbin/nologin rt-ingress
mkdir -p /etc/rt-cluster /opt/rt-cluster/bin /var/lib/rt-dataplane
chown root:rt-ingress /etc/rt-cluster
chmod 750 /etc/rt-cluster
touch /etc/rt-cluster/installer-owned
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT HUP INT TERM
cd "$work"
get() { curl --proto '=https' --tlsv1.2 -fsSL --retry 3 "$1" -o "$2"; }
if [ ! -x /opt/rt-cluster/bin/haproxy ]; then
  get https://www.haproxy.org/download/3.4/src/haproxy-3.4.10.tar.gz haproxy.tar.gz
  printf '%s  haproxy.tar.gz\n' ee156db85b0fb409453ba8aa0bcca2330dfede50e855e64a562dae4d35f17d06 | sha256sum -c - >/dev/null
  tar -xzf haproxy.tar.gz
  cd haproxy-3.4.10
  make -s TARGET=linux-glibc USE_OPENSSL=1 USE_ZLIB=1 USE_THREAD=1 >&2
  install -m 755 haproxy /opt/rt-cluster/bin/haproxy
  cd "$work"
fi
if [ ! -x /opt/rt-cluster/bin/dataplaneapi ]; then
  case "$(uname -m)" in x86_64) arch=x86_64;; aarch64) arch=arm64;; *) exit 1;; esac
  base=https://github.com/haproxytech/dataplaneapi/releases/download/v3.5.0
  file="dataplaneapi_3.5.0_linux_$arch.tar.gz"
  get "$base/checksums.txt" checksums.txt
  printf '%s  checksums.txt\n' 41ffc998922f068f98adf7585c9eae42c93fe7440bfde81e4d4bef6fa0ffbd6a | sha256sum -c - >/dev/null
  get "$base/$file" "$file"
  awk -v f="$file" '$2==f {print}' checksums.txt >selected
  [ -s selected ]
  sha256sum -c selected >/dev/null
  tar -xzf "$file" dataplaneapi
  install -m 755 dataplaneapi /opt/rt-cluster/bin/dataplaneapi
fi
if [ ! -f /etc/rt-cluster/ca.key ]; then
  openssl req -x509 -newkey rsa:3072 -nodes -days 3650 \
    -subj /CN=rt-ingress-ca -keyout /etc/rt-cluster/ca.key \
    -out /etc/rt-cluster/ca.crt >/dev/null 2>&1
fi
if [ ! -f /etc/rt-cluster/server.key ]; then
  openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 \
    -out /etc/rt-cluster/server.key 2>/dev/null
fi
# Rerunning the installer renews certificates before their 30-day safety margin.
# Never silently replace the trust root.
openssl x509 -checkend 31536000 -noout -in /etc/rt-cluster/ca.crt >/dev/null ||
  { printf '%s\n' 'Ingress CA expires within one year; explicit trust rotation required' >&2; exit 1; }
if [ ! -f /etc/rt-cluster/server.crt ] ||
   ! openssl x509 -checkend 2592000 -noout -in /etc/rt-cluster/server.crt >/dev/null; then
  openssl req -new -key /etc/rt-cluster/server.key -subj /CN=rt-dataplane -out server.csr
  printf 'subjectAltName=IP:%s\nextendedKeyUsage=serverAuth\n' "$address" >extensions
  openssl x509 -req -in server.csr -CA /etc/rt-cluster/ca.crt -CAkey /etc/rt-cluster/ca.key \
    -set_serial "0x$(openssl rand -hex 16)" -days 365 -extfile extensions \
    -out /etc/rt-cluster/server.crt.next >/dev/null 2>&1
  mv /etc/rt-cluster/server.crt.next /etc/rt-cluster/server.crt
fi
if [ ! -f /etc/rt-cluster/haproxy.cfg ]; then
  cat >/etc/rt-cluster/haproxy.cfg <<'EOF'
global
  stats socket /run/rt-haproxy/admin.sock mode 600 level admin
defaults
  mode tcp
  timeout connect 5s
  timeout client 60s
  timeout server 60s
frontend rt_tls
  bind :443
  default_backend rt_nodes
frontend rt_plain
  bind :80
  default_backend rt_http
backend rt_nodes
  mode tcp
  balance roundrobin
backend rt_http
  mode tcp
  balance roundrobin
EOF
fi
chown root:rt-ingress /etc/rt-cluster/haproxy.cfg
chmod 640 /etc/rt-cluster/haproxy.cfg
if [ ! -f /etc/systemd/system/rt-haproxy.service ]; then
  cat >/etc/systemd/system/rt-haproxy.service <<'EOF'
[Unit]
Description=21 Cloud HAProxy Community ingress
After=network-online.target
[Service]
User=rt-ingress
Group=rt-ingress
CapabilityBoundingSet=CAP_NET_BIND_SERVICE
AmbientCapabilities=CAP_NET_BIND_SERVICE
ProtectSystem=strict
ReadWritePaths=/run/rt-haproxy
PrivateDevices=true
ProtectKernelTunables=true
ProtectKernelModules=true
ProtectControlGroups=true
RestrictSUIDSGID=true
LockPersonality=true
ExecStart=/opt/rt-cluster/bin/haproxy -Ws -f /etc/rt-cluster/haproxy.cfg -p /run/rt-haproxy/pid
ExecReload=/bin/kill -USR2 $MAINPID
RuntimeDirectory=rt-haproxy
Restart=on-failure
NoNewPrivileges=true
ProtectHome=true
PrivateTmp=true
UMask=0077
[Install]
WantedBy=multi-user.target
EOF
fi
if [ ! -f /etc/rt-cluster/dataplane.yaml ]; then
  cat >/etc/rt-cluster/dataplane.yaml <<EOF
config_version: 2
dataplaneapi:
  scheme: [https]
  tls:
    tls_host: "$address"
    tls_port: 5556
    tls_certificate: /etc/rt-cluster/server.crt
    tls_key: /etc/rt-cluster/server.key
    tls_ca: /etc/rt-cluster/ca.crt
  transaction:
    transaction_dir: /var/lib/rt-dataplane/transactions
    backups_dir: /var/lib/rt-dataplane/backups
  resources:
    dataplane_storage_dir: /var/lib/rt-dataplane/storage
haproxy:
  config_file: /etc/rt-cluster/haproxy.cfg
  haproxy_bin: /opt/rt-cluster/bin/haproxy
  reload:
    reload_strategy: custom
    reload_cmd: systemctl reload rt-haproxy.service
    restart_cmd: systemctl restart rt-haproxy.service
    reload_delay: 1
log_targets:
- log_to: stdout
  log_level: warning
  log_types: [app]
EOF
fi
if [ ! -f /etc/systemd/system/rt-dataplane.service ]; then
  cat >/etc/systemd/system/rt-dataplane.service <<'EOF'
[Unit]
Description=21 Cloud private mTLS Data Plane API v3
After=rt-haproxy.service
Requires=rt-haproxy.service
[Service]
# Root is needed only for systemd reload authorization; no Linux capabilities.
Group=rt-ingress
CapabilityBoundingSet=
ProtectSystem=strict
ReadWritePaths=/etc/rt-cluster /var/lib/rt-dataplane /run/rt-haproxy
InaccessiblePaths=/etc/rt-cluster/ca.key
PrivateDevices=true
ProtectKernelTunables=true
ProtectKernelModules=true
ProtectControlGroups=true
RestrictSUIDSGID=true
RestrictNamespaces=true
LockPersonality=true
ExecStart=/opt/rt-cluster/bin/dataplaneapi -f /etc/rt-cluster/dataplane.yaml
Restart=on-failure
NoNewPrivileges=true
ProtectHome=true
PrivateTmp=true
# Newly written HAProxy configs remain readable by the unprivileged ingress group.
UMask=0027
[Install]
WantedBy=multi-user.target
EOF
fi
mkdir -p /var/lib/rt-dataplane/transactions /var/lib/rt-dataplane/backups /var/lib/rt-dataplane/storage
/opt/rt-cluster/bin/haproxy -c -f /etc/rt-cluster/haproxy.cfg >/dev/null
systemctl daemon-reload
systemctl enable --now rt-haproxy.service rt-dataplane.service >/dev/null
# A renewed leaf certificate must be loaded by the listener immediately.
systemctl restart rt-dataplane.service
systemctl is-active --quiet rt-haproxy.service rt-dataplane.service
PROXY
  host_run "$HAPROXY" sh -s -- "$HAPROXY" <"$tmp/haproxy.sh"
  # CSRs and certificates only cross hosts; all private keys stay on their host.
  host_run "$HAPROXY" cat /etc/rt-cluster/ca.crt >"$tmp/ca.crt"
  for node in $NODES; do
    host_run "$node" cat /etc/rt-cluster/client.csr >"$tmp/client.csr"
    host_run "$HAPROXY" sh -c '
      set -eu; umask 077
      work=$(mktemp -d); trap '\''rm -rf "$work"'\'' EXIT HUP INT TERM
      cat >"$work/client.csr"
      printf "extendedKeyUsage=clientAuth\n" >"$work/extensions"
      openssl x509 -req -in "$work/client.csr" -CA /etc/rt-cluster/ca.crt \
        -CAkey /etc/rt-cluster/ca.key -set_serial "0x$(openssl rand -hex 16)" \
        -days 365 -extfile "$work/extensions" 2>/dev/null
    ' <"$tmp/client.csr" >"$tmp/client.crt"
    host_run "$node" sh -c 'cat >/etc/rt-cluster/ca.crt; chmod 644 /etc/rt-cluster/ca.crt' <"$tmp/ca.crt"
    host_run "$node" sh -c 'cat >/etc/rt-cluster/client.crt; chmod 644 /etc/rt-cluster/client.crt' <"$tmp/client.crt"
  done
  # API readiness is bounded by systemd startup, not a blind retry of mutations.
  for node in $NODES; do
    host_run "$node" sh -c '
      set -eu
      systemctl is-active --quiet rt-cluster.service
      /opt/rt-cluster/bin/api GET /v1/cluster </dev/null
    ' >"$tmp/view-$node.json"
  done
  leader=""
  for node in $NODES; do
    if [ -z "$leader" ]; then
      leader=$node
      if ! jq -e '.cluster_id != null' "$tmp/view-$node.json" >/dev/null; then
        printf '{"name":"runtime","advertise_addr":"%s:7946"}\n' "$node" >"$tmp/request"
        host_run "$node" /opt/rt-cluster/bin/api POST /v1/cluster <"$tmp/request" >"$tmp/view-$node.json"
      fi
      cluster_id=$(jq -er '.cluster_id' "$tmp/view-$node.json")
    elif jq -e '.cluster_id != null' "$tmp/view-$node.json" >/dev/null; then
      [ "$(jq -er '.cluster_id' "$tmp/view-$node.json")" = "$cluster_id" ] ||
        die "node already belongs to another cluster"
    else
      printf '{"role":"voter","ttl_secs":120}\n' >"$tmp/request"
      host_run "$leader" /opt/rt-cluster/bin/api POST /v1/cluster/join-tokens <"$tmp/request" >"$tmp/token"
      jq --arg advertise "$node:7946" '{token:.token,advertise_addr:$advertise}' "$tmp/token" >"$tmp/request"
      host_run "$node" /opt/rt-cluster/bin/api POST /v1/cluster/join <"$tmp/request" >"$tmp/view-$node.json"
      # Remove one-time credentials immediately, including the request body.
      rm -f "$tmp/token" "$tmp/request"
    fi
  done
  printf '[]\n' >"$tmp/instances"
  for node in $NODES; do
    id=$(jq -er '.node_id | select(type=="string" and length>0)' "$tmp/view-$node.json")
    jq --arg id "$id" --arg address "$node" \
      '. + [{node_id:$id,address:$address,enabled:true}]' "$tmp/instances" >"$tmp/next"
    mv "$tmp/next" "$tmp/instances"
  done
  jq --arg url "https://$HAPROXY:5556" \
    '{instances:.,targets:[{name:"primary",url:$url,ca:"/etc/rt-cluster/ca.crt",cert:"/etc/rt-cluster/client.crt",key:"/etc/rt-cluster/client.key"}]}' \
    "$tmp/instances" >"$tmp/ingress.json"
  for node in $NODES; do
    if [ "$node" = "$leader" ]; then
      cp "$tmp/ingress.json" "$tmp/deploy-ingress.json"
    else
      jq '.targets=[]' "$tmp/ingress.json" >"$tmp/deploy-ingress.json"
    fi
    host_run "$node" sh -c '
      set -eu; umask 077
      cat >/etc/rt-cluster/ingress/config.json.next
      chown rt-cluster:rt-cluster /etc/rt-cluster/ingress/config.json.next
      mv /etc/rt-cluster/ingress/config.json.next /etc/rt-cluster/ingress/config.json
      systemctl restart rt-cluster.service
      systemctl is-active --quiet rt-cluster.service
    ' <"$tmp/deploy-ingress.json"
    host_run "$node" curl --fail --silent --show-error --connect-timeout 5 --max-time 15 \
      --retry 5 --retry-connrefused --retry-delay 1 --retry-max-time 15 \
      --cacert /etc/rt-cluster/ca.crt --cert /etc/rt-cluster/client.crt \
      --key /etc/rt-cluster/client.key "https://$HAPROXY:5556/v3/info" >"$tmp/dpa-health"
    # Fail closed if a future DPA release/config accidentally allows no client identity.
    if host_run "$node" curl --fail --silent --connect-timeout 5 --max-time 10 \
      --cacert /etc/rt-cluster/ca.crt "https://$HAPROXY:5556/v3/info" >"$tmp/no-client-health" 2>/dev/null; then
      die "DPA accepted a request without a client certificate"
    fi
    http_status=$(host_run "$node" curl --silent --show-error --connect-timeout 5 --max-time 10 \
      --output /dev/null --write-out '%{http_code}' "http://$node/")
    case "$http_status" in
      000 | 30[0-9]) die "public HTTP is unavailable or redirects before certificate enrollment" ;;
    esac
  done
  say "Cluster provisioned. Private operator API: SSH to $leader, then use /opt/rt-cluster/bin/api."
  say "Root credentials remain on their respective hosts; no private keys were transferred."
  say "Ingress writer: $leader only. Promotion requires fencing it and transferring its adjacent ownership state."
  say "Public HTTP is active; HTTPS requires operator certificate enrollment (HTTP redirects are disabled)."
  say "mTLS leaf certificates expire after 365 days. Rerun this exact topology at least every 11 months to renew."
}
# --- platform ------------------------------------------------------------------------------------------------------
if [ "$CLUSTER" = yes ]; then
  cluster_install
  exit 0
fi
os=$(uname -s)
arch=$(uname -m)
case "$arch" in
  x86_64 | amd64) arch=x86_64 ;;
  aarch64 | arm64) arch=aarch64 ;;
  *) die "unsupported CPU architecture: $arch (release builds: x86_64, aarch64)" ;;
esac

libc=gnu
case "$os" in
  Linux)
    if [ -e /etc/alpine-release ] || { command -v ldd >/dev/null 2>&1 && ldd --version 2>&1 | grep -qi musl; }; then
      libc=musl
    fi
    ;;
  Darwin) ;;
  *) die "unsupported OS: $os (release builds: Linux, macOS). On Windows use WSL2 or the container image." ;;
esac

target_for() {
  # $1 = rt | 21ci
  case "$os" in
    Darwin) echo "$arch-apple-darwin" ;;
    Linux)
      if [ "$1" = 21ci ]; then
        # 21ci is a static musl binary on Linux: runs on any distribution.
        echo "$arch-unknown-linux-musl"
      else
        echo "$arch-unknown-linux-gnu"
      fi
      ;;
  esac
}

if [ -n "$ONLY" ]; then
  bins=$ONLY
elif [ "$libc" = musl ]; then
  say "musl libc detected: rt needs glibc (the prebuilt V8 does), installing only 21ci; run rt as the image ghcr.io/21-ci/rt"
  bins=21ci
else
  bins="rt 21ci"
fi
if [ "$libc" = musl ] && [ "$ONLY" = rt ]; then
  die "rt needs glibc; on Alpine/musl run the container image ghcr.io/21-ci/rt instead"
fi

# --- version -------------------------------------------------------------------------------------------------------
if [ -z "$VERSION" ]; then
  VERSION=$(fetch_stdout "https://api.github.com/repos/$REPO/releases/latest" |
    sed -n 's/.*"tag_name": *"v\{0,1\}\([^"]*\)".*/\1/p' | head -n 1)
  [ -n "$VERSION" ] || die "could not find the latest release of $REPO (set --version, or GITHUB_TOKEN if rate-limited)"
fi
case "$VERSION" in
  *[!0-9A-Za-z.+-]*) die "invalid version: $VERSION" ;;
esac

# --- install dir ---------------------------------------------------------------------------------------------------
if [ -z "$BIN_DIR" ]; then
  if [ "$(id -u)" -eq 0 ]; then
    BIN_DIR=/usr/local/bin
  else
    BIN_DIR=$HOME/.local/bin
  fi
fi
mkdir -p "$BIN_DIR" || die "cannot create $BIN_DIR"
[ -w "$BIN_DIR" ] || die "$BIN_DIR is not writable (use --bin-dir, or run as root)"

tmp=$(mktemp -d 2>/dev/null || mktemp -d -t rt-install)
trap 'rm -rf "$tmp"' EXIT INT TERM

# --- checksums (and their signature) -------------------------------------------------------------------------------
url="$BASE_URL/v$VERSION"
say "release v$VERSION from $url"
fetch "$url/SHA256SUMS" "$tmp/SHA256SUMS" || die "download failed: $url/SHA256SUMS"

if [ "$VERIFY_SIG" != no ]; then
  if command -v cosign >/dev/null 2>&1; then
    fetch "$url/SHA256SUMS.sigstore.json" "$tmp/SHA256SUMS.sigstore.json" ||
      die "download failed: $url/SHA256SUMS.sigstore.json"
    cosign verify-blob \
      --bundle "$tmp/SHA256SUMS.sigstore.json" \
      --certificate-identity-regexp "^https://github.com/$REPO/\.github/workflows/release\.yml@refs/tags/v" \
      --certificate-oidc-issuer https://token.actions.githubusercontent.com \
      "$tmp/SHA256SUMS" >/dev/null 2>&1 || die "cosign could not verify SHA256SUMS: refusing to install"
    say "SHA256SUMS signature verified (Sigstore, $REPO release workflow)"
  elif [ "$VERIFY_SIG" = yes ]; then
    die "--verify-signature needs cosign on PATH (https://docs.sigstore.dev/cosign/system_config/installation/)"
  else
    say "cosign not found: verifying checksums only (install cosign to also verify the signature)"
  fi
fi

# --- binaries ------------------------------------------------------------------------------------------------------
for bin in $bins; do
  target=$(target_for "$bin")
  name="$bin-$VERSION-$target"
  file="$name.tar.gz"
  fetch "$url/$file" "$tmp/$file" || die "download failed: $url/$file (no build for $target?)"

  want=$(awk -v f="$file" '$2 == f || $2 == "*" f { print $1 }' "$tmp/SHA256SUMS")
  [ -n "$want" ] || die "$file is not listed in SHA256SUMS"
  got=$(sha256 "$tmp/$file")
  [ "$want" = "$got" ] || die "checksum mismatch for $file (expected $want, got $got)"

  tar -xzf "$tmp/$file" -C "$tmp"
  [ -f "$tmp/$name/$bin" ] || die "$file does not contain $name/$bin"
  chmod 0755 "$tmp/$name/$bin"
  mv -f "$tmp/$name/$bin" "$BIN_DIR/$bin"
  say "installed $BIN_DIR/$bin ($VERSION, $target)"
done

case ":$PATH:" in
  *":$BIN_DIR:"*) ;;
  *) say "add $BIN_DIR to your PATH, e.g.: export PATH=\"$BIN_DIR:\$PATH\"" ;;
esac

cat >&2 <<EOF

Next steps:
  Installed:    $bins (check with --version)
  Run a node:   https://21-ci.github.io/runtime/ (quickstart; production config: deploy/rt.toml in the repository)
  Deploy:       21ci config set-context local --api http://127.0.0.1:8081 --token <root token>

Telemetry: 21 Cloud Runtime sends one anonymous report a day: request, project, service, organization
and user counts, plus the version and a random id. No IP addresses are stored. See the exact payload
with: rt telemetry show. Opt out with telemetry.enabled = false or DO_NOT_TRACK=1. The first report
is sent 24 hours after the first start.
EOF
