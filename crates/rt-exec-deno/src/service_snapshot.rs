//! Per-service V8 snapshots (B4.3 / D-A5), built and verified in isolated subprocesses.
//!
//! **Base-derived snapshots.** Services use the unchanged base extension set and evaluate their
//! bundle as an ordinary ESM module before snapshotting. The pinned deno_core patch retains
//! inherited external strings across this second serialization. Admission requires byte-identical
//! read-only heap data to the embedded base: V8 release builds otherwise silently reuse an
//! incompatible process-wide heap. Child probes keep a base isolate alive while restoring the
//! service, then restore another base, matching production.
//!
//! **Trust.** Snapshots are native-code-adjacent data: a hostile blob must never reach V8.
//! - Artifacts are authenticated with the node's artifact MAC (`rt_sec::mac`), bound to the key and
//!   file name, verified *before* the payload is used.
//! - A blob is only produced by this binary's child process and, before it is cached, restored by a
//!   second child (a crash/timeout/failure marks the key `.bad` and callers use the base snapshot).
//! - Children run with a cleared environment, no config/secrets, no host state (the real ops need
//!   state that does not exist there), rlimits (core off, file size, CPU, descriptors) and a
//!   wall-clock timeout. **Limitation:** the bundle's top level runs as untrusted JS; ops that need
//!   no host state require OS confinement: Linux children must enter an empty user/network
//!   namespace; macOS builders must install a Seatbelt profile denying network and subprocesses.
//!   If confinement cannot be established, the build fails closed.
//!
//! **Bounds.** Restored blobs must be `'static` for V8, so they are leaked, but admission is
//! process-wide: at most `max_artifacts` blobs and `max_total_bytes` bytes ever, each charged to the
//! memory governor for the life of the process, identical payloads deduplicated, one build per key
//! at a time and at most `max_concurrent_builds` children at once.
//!
//! The server binary must call [`child_main`] first thing in `main`: the executable is the child.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

use rt_mem::{MemCategory, MemoryGovernor, Owner, Reservation};
use rt_sec::mac::{ArtifactMac, Mac};
use rt_types::{Digest, PreparedKey, RuntimeKind};
use sha2::{Digest as _, Sha256};

/// First argument of the executable when it runs as snapshot builder/prober.
pub const CHILD_FLAG: &str = "__rt-snapshot-child";

const MAGIC: &[u8; 8] = b"RTSNAP02";
/// `MAGIC | key digest | MAC | payload len`.
const HEADER_LEN: usize = 8 + 32 + 32 + 8;
/// MAC file-name binding.
const MAC_FILE: &str = "service.rtsnap";

/// A restored, authenticated, process-resident service snapshot. Cheap to copy; valid forever.
#[derive(Clone, Copy)]
pub struct ServiceLayer {
    blob: &'static [u8],
}

impl std::fmt::Debug for ServiceLayer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ServiceLayer({} bytes)", self.blob.len())
    }
}

impl ServiceLayer {
    pub(crate) fn blob(self) -> &'static [u8] {
        self.blob
    }

    /// Only for blobs that came out of the MAC-verified cache or a successful child probe.
    pub(crate) fn from_verified(blob: &'static [u8]) -> Self {
        Self { blob }
    }
}

/// Identity of one service snapshot: anything that changes the bytes or their restorability.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ServiceSnapshotKey {
    pub service: String,
    /// Digest of the service bundle (version-specific).
    pub bundle_sha256: [u8; 32],
    /// Digest of the runtime build: V8 version, base snapshot, V8 flags.
    pub runtime_id: [u8; 32],
}

impl ServiceSnapshotKey {
    pub fn new(service: &str, bundle: &[u8], runtime_id: [u8; 32]) -> Self {
        Self {
            service: service.to_string(),
            bundle_sha256: Sha256::digest(bundle).into(),
            runtime_id,
        }
    }

    pub fn digest(&self) -> [u8; 32] {
        let mut h = Sha256::new();
        h.update(b"rt-service-snapshot-key-v2\0");
        h.update((self.service.len() as u64).to_le_bytes());
        h.update(self.service.as_bytes());
        h.update(self.bundle_sha256);
        h.update(self.runtime_id);
        h.finalize().into()
    }

    fn stem(&self) -> String {
        hex::encode(&self.digest()[..16])
    }

    fn prepared_key(&self) -> PreparedKey {
        PreparedKey {
            digest: Digest(self.digest()),
            kind: RuntimeKind::Deno,
            engine_fp: u64::from_le_bytes(self.runtime_id[..8].try_into().unwrap_or([0; 8])),
        }
    }
}

/// Runtime-build identity of the snapshot ABI: V8 version, the base snapshot blob and V8 flags.
pub fn runtime_id(v8_flags: &[String]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(b"rt-runtime-id-v5\0");
    // The restored module's public specifier is part of the service snapshot ABI, not present
    // in the base blob. Never reuse artifacts made with the old privileged ext: specifier.
    h.update(crate::snapshot::SERVICE_SPEC.as_bytes());
    h.update(b"\0");
    h.update(deno_core::v8::V8::get_version().as_bytes());
    h.update(crate::snapshot::base_fingerprint());
    for f in v8_flags {
        h.update((f.len() as u64).to_le_bytes());
        h.update(f.as_bytes());
    }
    h.finalize().into()
}

/// `MAGIC | key digest | MAC(payload) | payload len | payload`.
pub fn encode_artifact(key: &ServiceSnapshotKey, mac: &dyn ArtifactMac, payload: &[u8]) -> Vec<u8> {
    let tag = mac.sign(&key.prepared_key(), MAC_FILE, payload);
    let mut out = Vec::with_capacity(HEADER_LEN + payload.len());
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&key.digest());
    out.extend_from_slice(&tag.0);
    out.extend_from_slice(&(payload.len() as u64).to_le_bytes());
    out.extend_from_slice(payload);
    out
}

/// The payload of `bytes` if it is a complete artifact of exactly `key` whose MAC verifies. Nothing
/// of the payload is interpreted before that.
pub fn decode_artifact<'a>(
    key: &ServiceSnapshotKey,
    mac: &dyn ArtifactMac,
    bytes: &'a [u8],
) -> Result<&'a [u8], String> {
    if bytes.len() < HEADER_LEN || &bytes[..8] != MAGIC {
        return Err("not a service snapshot artifact".into());
    }
    if bytes[8..40] != key.digest() {
        return Err("artifact belongs to a different key".into());
    }
    let len = u64::from_le_bytes(bytes[72..80].try_into().map_err(|_| "bad header")?);
    let payload = &bytes[HEADER_LEN..];
    if payload.len() as u64 != len {
        return Err("artifact is truncated or has trailing bytes".into());
    }
    let tag: [u8; 32] = bytes[40..72].try_into().map_err(|_| "bad header")?;
    if !mac.verify(&key.prepared_key(), MAC_FILE, payload, &Mac(tag)) {
        return Err("artifact authentication failed".into());
    }
    Ok(payload)
}

/// How a child ended.
#[derive(Debug, PartialEq, Eq)]
pub enum ChildOutcome {
    Ok,
    Failed(String),
    Crashed(String),
    TimedOut,
}

/// Limits of the children and of the resident set.
#[derive(Clone, Debug)]
pub struct ServiceSnapshotConfig {
    pub dir: PathBuf,
    pub exe: PathBuf,
    /// V8 flags of the server: children run with the same, they are part of snapshot identity.
    pub v8_flags: Vec<String>,
    pub child_timeout: Duration,
    /// Process-wide ceiling of resident (leaked) snapshot bytes.
    pub max_total_bytes: u64,
    /// Process-wide ceiling of resident snapshots.
    pub max_artifacts: usize,
    pub max_artifact_bytes: u64,
    pub max_bundle_bytes: usize,
    pub max_concurrent_builds: usize,
}

impl ServiceSnapshotConfig {
    pub fn new(dir: PathBuf, exe: PathBuf) -> Self {
        Self {
            dir,
            exe,
            v8_flags: crate::config::BASE_V8_FLAGS.iter().map(|s| s.to_string()).collect(),
            child_timeout: Duration::from_secs(60),
            max_total_bytes: 256 << 20,
            max_artifacts: 64,
            max_artifact_bytes: 64 << 20,
            max_bundle_bytes: 8 << 20,
            max_concurrent_builds: 1,
        }
    }
}

/// Runs `exe` with `args` in isolation: cleared environment, `stdin_data` as stdin, stdout dropped,
/// stderr captured (bounded), rlimits, killed after `timeout`.
pub fn run_isolated(
    exe: &Path,
    args: &[&std::ffi::OsStr],
    stdin_data: &[u8],
    timeout: Duration,
    max_file_bytes: u64,
) -> ChildOutcome {
    let mut cmd = Command::new(exe);
    cmd.args(args)
        .env_clear()
        .current_dir(std::env::temp_dir())
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        let cpu = timeout.as_secs().saturating_add(5);
        // SAFETY: only async-signal-safe libc calls (`setrlimit`, `unshare`) between fork and exec.
        unsafe {
            cmd.pre_exec(move || {
                let set = |res, v: u64| {
                    let l = libc::rlimit {
                        rlim_cur: v as libc::rlim_t,
                        rlim_max: v as libc::rlim_t,
                    };
                    if libc::setrlimit(res, &l) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    Ok(())
                };
                set(libc::RLIMIT_CORE, 0)?;
                set(libc::RLIMIT_FSIZE, max_file_bytes)?;
                set(libc::RLIMIT_CPU, cpu)?;
                set(libc::RLIMIT_NOFILE, 256)?;
                #[cfg(target_os = "linux")]
                {
                    // Fail closed: no network namespace, no child. (The new namespace has only a
                    // down loopback, so the bundle's top level cannot reach any host or service.)
                    if libc::unshare(libc::CLONE_NEWUSER | libc::CLONE_NEWNET) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                }
                Ok(())
            });
        }
    }
    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => return ChildOutcome::Failed(format!("cannot spawn snapshot child: {e}")),
    };
    if let Some(mut stdin) = child.stdin.take() {
        let data = stdin_data.to_vec();
        // A child that dies before reading must not block us: write from a thread.
        std::thread::spawn(move || {
            let _ = stdin.write_all(&data);
        });
    }
    let mut stderr = child.stderr.take();
    let err_reader = std::thread::spawn(move || {
        let mut buf = Vec::new();
        if let Some(s) = stderr.as_mut() {
            let _ = s.take(8192).read_to_end(&mut buf);
            let _ = std::io::copy(s, &mut std::io::sink());
        }
        String::from_utf8_lossy(&buf).into_owned()
    });
    let deadline = Instant::now() + timeout;
    let status = loop {
        match child.try_wait() {
            Ok(Some(s)) => break s,
            Ok(None) if Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                return ChildOutcome::TimedOut;
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(10)),
            Err(e) => return ChildOutcome::Failed(format!("cannot wait for snapshot child: {e}")),
        }
    };
    let stderr = err_reader.join().unwrap_or_default();
    if status.success() {
        return ChildOutcome::Ok;
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(sig) = status.signal() {
            return ChildOutcome::Crashed(format!("killed by signal {sig}"));
        }
    }
    ChildOutcome::Failed(format!("{status}: {}", stderr.trim()))
}

/// Process-wide admission and residency state.
#[derive(Default)]
struct Residency {
    /// Key digest -> outcome (negative results included: nothing is retried in-process).
    keys: HashMap<[u8; 32], Option<ServiceLayer>>,
    /// Payload digest -> resident blob (dedup).
    blobs: HashMap<[u8; 32], &'static [u8]>,
    bytes: u64,
    /// Held for the life of the process: the leaked blobs are never freed.
    charges: Vec<Reservation>,
    building: HashSet<[u8; 32]>,
    children: usize,
}

struct Shared {
    state: Mutex<Residency>,
    cv: Condvar,
}

fn process_shared() -> Arc<Shared> {
    static SHARED: OnceLock<Arc<Shared>> = OnceLock::new();
    SHARED
        .get_or_init(|| {
            Arc::new(Shared {
                state: Mutex::new(Residency::default()),
                cv: Condvar::new(),
            })
        })
        .clone()
}

impl std::fmt::Debug for ServiceSnapshots {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServiceSnapshots")
            .field("dir", &self.cfg.dir)
            .finish_non_exhaustive()
    }
}

/// Authenticated cache, child orchestration and resident set of service snapshots.
pub struct ServiceSnapshots {
    cfg: ServiceSnapshotConfig,
    mac: Arc<dyn ArtifactMac>,
    mem: Arc<dyn MemoryGovernor>,
    shared: Arc<Shared>,
    runtime_id: [u8; 32],
}

impl ServiceSnapshots {
    /// Residency limits are process-wide: every instance shares one resident set.
    pub fn new(cfg: ServiceSnapshotConfig, mac: Arc<dyn ArtifactMac>, mem: Arc<dyn MemoryGovernor>) -> Self {
        Self::with_shared(cfg, mac, mem, process_shared())
    }

    fn with_shared(
        cfg: ServiceSnapshotConfig,
        mac: Arc<dyn ArtifactMac>,
        mem: Arc<dyn MemoryGovernor>,
        shared: Arc<Shared>,
    ) -> Self {
        let runtime_id = runtime_id(&cfg.v8_flags);
        Self {
            cfg,
            mac,
            mem,
            shared,
            runtime_id,
        }
    }

    fn artifact_path(&self, key: &ServiceSnapshotKey) -> PathBuf {
        self.cfg.dir.join(format!("{}.rtsnap", key.stem()))
    }

    fn bad_path(&self, key: &ServiceSnapshotKey) -> PathBuf {
        self.cfg.dir.join(format!("{}.bad", key.stem()))
    }

    /// A verified snapshot for this service version, or `None` (use the base snapshot). Blocking
    /// (may wait for a build slot and run children): call from a blocking context. Never crashes
    /// the caller; every refusal (bad bundle, capacity, child failure) is `None`.
    pub fn get_or_build(&self, service: &str, bundle_source: &str) -> Option<ServiceLayer> {
        if bundle_source.len() > self.cfg.max_bundle_bytes {
            return None;
        }
        let key = ServiceSnapshotKey::new(service, bundle_source.as_bytes(), self.runtime_id);
        let digest = key.digest();
        {
            let mut st = self.shared.state.lock().ok()?;
            loop {
                if let Some(hit) = st.keys.get(&digest) {
                    return *hit;
                }
                if st.building.insert(digest) {
                    break;
                }
                st = self.shared.cv.wait(st).ok()?;
            }
        }
        let result = self.load_or_build(&key, bundle_source);
        if let Ok(mut st) = self.shared.state.lock() {
            st.building.remove(&digest);
            st.keys.insert(digest, result);
        }
        self.shared.cv.notify_all();
        result
    }

    fn load_or_build(&self, key: &ServiceSnapshotKey, bundle_source: &str) -> Option<ServiceLayer> {
        if self.bad_path(key).exists() {
            return None;
        }
        let path = self.artifact_path(key);
        let cached = fs::File::open(&path).and_then(|file| {
            let mut bytes = Vec::new();
            file.take(
                self.cfg
                    .max_artifact_bytes
                    .saturating_add(HEADER_LEN as u64)
                    .saturating_add(1),
            )
            .read_to_end(&mut bytes)?;
            Ok(bytes)
        });
        if let Ok(bytes) = cached {
            match decode_artifact(key, self.mac.as_ref(), &bytes).and_then(|payload| {
                if payload.len() as u64 > self.cfg.max_artifact_bytes {
                    Err("cached snapshot exceeds the artifact limit".into())
                } else {
                    Ok(payload)
                }
            }) {
                Ok(payload) => return self.admit(payload),
                Err(_) => {
                    let _ = fs::remove_file(&path);
                }
            }
        }
        let payload = match self.build_and_probe(bundle_source) {
            Ok(p) => p,
            Err(reason) => {
                let _ = fs::create_dir_all(&self.cfg.dir);
                let _ = fs::write(self.bad_path(key), reason);
                return None;
            }
        };
        let _ = self.store(key, &payload);
        self.admit(&payload)
    }

    /// Makes `payload` resident under the process-wide caps (dedup first), charging the governor.
    fn admit(&self, payload: &[u8]) -> Option<ServiceLayer> {
        let len = payload.len() as u64;
        if len == 0 || len > self.cfg.max_artifact_bytes {
            return None;
        }
        crate::snapshot::verify_read_only_compatibility(payload).ok()?;
        let sha: [u8; 32] = Sha256::digest(payload).into();
        let mut st = self.shared.state.lock().ok()?;
        if let Some(blob) = st.blobs.get(&sha) {
            return Some(ServiceLayer::from_verified(blob));
        }
        if st.blobs.len() >= self.cfg.max_artifacts || st.bytes.saturating_add(len) > self.cfg.max_total_bytes {
            return None;
        }
        let charge = self.mem.reserve(MemCategory::Other, len, Owner::NONE).ok()?;
        let blob: &'static [u8] = Box::leak(payload.to_vec().into_boxed_slice());
        st.bytes += len;
        st.charges.push(charge);
        st.blobs.insert(sha, blob);
        Some(ServiceLayer::from_verified(blob))
    }

    fn acquire_child_slot(&self) -> bool {
        let deadline = Instant::now() + self.cfg.child_timeout;
        let Ok(mut st) = self.shared.state.lock() else {
            return false;
        };
        while st.children >= self.cfg.max_concurrent_builds.max(1) {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return false;
            }
            match self.shared.cv.wait_timeout(st, left) {
                Ok((g, _)) => st = g,
                Err(_) => return false,
            }
        }
        st.children += 1;
        true
    }

    fn release_child_slot(&self) {
        if let Ok(mut st) = self.shared.state.lock() {
            st.children -= 1;
        }
        self.shared.cv.notify_all();
    }

    fn build_and_probe(&self, bundle_source: &str) -> Result<Vec<u8>, String> {
        if !self.acquire_child_slot() {
            return Err("no child slot within the timeout".into());
        }
        let r = self.run_children(bundle_source);
        self.release_child_slot();
        r
    }

    fn run_children(&self, bundle_source: &str) -> Result<Vec<u8>, String> {
        fs::create_dir_all(&self.cfg.dir).map_err(|e| format!("cannot create {}: {e}", self.cfg.dir.display()))?;
        let work = tempfile::Builder::new()
            .prefix("build-")
            .tempdir_in(&self.cfg.dir)
            .map_err(|e| format!("cannot create a build directory: {e}"))?;
        // The child changes cwd before exec; an artifact directory supplied as a relative path
        // must not turn into a different output/probe path there.
        let out = fs::canonicalize(work.path())
            .map_err(|e| format!("cannot resolve the build directory: {e}"))?
            .join("service.bin");
        let flag = std::ffi::OsStr::new(CHILD_FLAG);
        let flags: Vec<&std::ffi::OsStr> = self.cfg.v8_flags.iter().map(|f| f.as_ref()).collect();
        let mut build: Vec<&std::ffi::OsStr> = vec![flag, "build".as_ref(), out.as_os_str()];
        build.extend(&flags);
        let limit = self.cfg.max_artifact_bytes;
        match run_isolated(
            &self.cfg.exe,
            &build,
            bundle_source.as_bytes(),
            self.cfg.child_timeout,
            limit,
        ) {
            ChildOutcome::Ok => {}
            other => return Err(format!("build child: {other:?}")),
        }
        let payload = fs::read(&out).map_err(|e| format!("build child wrote no snapshot: {e}"))?;
        if payload.is_empty() || payload.len() as u64 > limit {
            return Err("build child wrote an empty or oversized snapshot".into());
        }
        let mut probe: Vec<&std::ffi::OsStr> = vec![flag, "probe".as_ref(), out.as_os_str()];
        probe.extend(&flags);
        match run_isolated(&self.cfg.exe, &probe, &[], self.cfg.child_timeout, 1 << 20) {
            ChildOutcome::Ok => Ok(payload),
            other => Err(format!("probe child: {other:?}")),
        }
    }

    fn store(&self, key: &ServiceSnapshotKey, payload: &[u8]) -> std::io::Result<()> {
        let mut tmp = tempfile::NamedTempFile::new_in(&self.cfg.dir)?;
        tmp.write_all(&encode_artifact(key, self.mac.as_ref(), payload))?;
        tmp.as_file().sync_all()?;
        tmp.persist(self.artifact_path(key)).map(drop).map_err(|e| e.error)
    }
}

/// Builds the snapshot of a self-contained ESM `bundle` in this process (the child's work; public
/// for the end-to-end regression test).
pub fn build_in_process(bundle: &str) -> Result<Vec<u8>, String> {
    crate::snapshot::build_service_snapshot(bundle)
}

/// Restores `blob` and runs `script` (throw = error). The blob must come from [`build_in_process`]
/// of this binary: V8 does not validate snapshots against hostile input.
pub fn restore_and_run(blob: &'static [u8], script: &str) -> Result<(), String> {
    crate::snapshot::restore_and_run(blob, script)
}

/// Verify coexistence with the production base heap: base, every service, then another base,
/// keeping all isolates alive and executing the corresponding assertions.
pub fn restore_coexisting_and_run(services: &[(&'static [u8], &str)], base_script: &str) -> Result<(), String> {
    crate::snapshot::restore_coexisting_and_run(services, base_script)
}

/// Restore `blob`, load the entry shim for `bundle_source` as the task loader does, evaluate it,
/// then run `script` (for the regression test: the bundle's top level must have run only once).
pub fn restore_load_entry_and_run(blob: &'static [u8], bundle_source: &str, script: &str) -> Result<(), String> {
    crate::snapshot::restore_load_entry_and_run(blob, bundle_source, script)
}

/// Entry point of the child: `Some(exit code)` when `args` (without argv[0]) address it, else `None`
/// and the executable carries on as the server. Call before any other initialization (config,
/// logging, secrets, runtime): the child must not read any of them.
pub fn child_main(args: &[String]) -> Option<i32> {
    if args.first().map(String::as_str) != Some(CHILD_FLAG) {
        return None;
    }
    let code = match (args.get(1).map(String::as_str), args.get(2)) {
        (Some(mode @ ("build" | "probe")), Some(path)) => {
            let flags: Vec<String> = args[3..].to_vec();
            let _unrecognized = deno_core::v8_set_flags(std::iter::once("rt".to_string()).chain(flags).collect());
            let r = if mode == "build" {
                let mut src = String::new();
                canonical_output_path(Path::new(path)).and_then(|output| {
                    let output_text = output.to_str().ok_or("snapshot output path is not UTF-8")?;
                    confine_build_child(output_text)?;
                    std::io::stdin()
                        .read_to_string(&mut src)
                        .map_err(|e| format!("cannot read bundle: {e}"))?;
                    let blob = build_in_process(&src)?;
                    fs::write(&output, blob).map_err(|e| format!("cannot write snapshot {}: {e}", output.display()))
                })
            } else {
                fs::read(path)
                    .map_err(|e| e.to_string())
                    .and_then(|blob| restore_and_run(Box::leak(blob.into_boxed_slice()), "void 0"))
            };
            match r {
                Ok(()) => 0,
                Err(e) => fail(&e),
            }
        }
        _ => fail("usage: build <out> [v8 flags] | probe <file> [v8 flags]"),
    };
    Some(code)
}

/// Seatbelt matches resolved filesystem names (`/private/var`, not macOS's `/var` alias).
/// Resolve the existing parent before installing the profile and use that exact path for writes.
fn canonical_output_path(path: &Path) -> Result<PathBuf, String> {
    let name = path.file_name().ok_or("snapshot output has no file name")?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let parent = fs::canonicalize(parent).map_err(|e| format!("cannot resolve snapshot output parent: {e}"))?;
    Ok(parent.join(name))
}

/// Child side of the fail-closed isolation, applied before any bundle code exists in the
/// process. Linux: [`run_isolated`] already put the child in an empty network namespace (the
/// spawn fails otherwise); here we also verify it. macOS: Seatbelt denies the network, process
/// creation and every file write except the one output file. Anything else cannot be made safe:
/// refuse to build.
fn confine_build_child(out: &str) -> Result<(), String> {
    #[cfg(target_os = "linux")]
    {
        let _ = out;
        let dir = fs::read_dir("/sys/class/net").map_err(|e| format!("cannot verify the network namespace: {e}"))?;
        for entry in dir.flatten() {
            if entry.file_name() != "lo" {
                return Err("the build child has a network interface: refusing to run guest code".into());
            }
        }
        Ok(())
    }
    #[cfg(target_os = "macos")]
    {
        use std::ffi::{c_char, c_int, CStr, CString};
        extern "C" {
            fn sandbox_init(profile: *const c_char, flags: u64, errorbuf: *mut *mut c_char) -> c_int;
        }
        if out.contains(['"', '\\']) {
            return Err("unsafe output path".into());
        }
        let profile = format!(
            "(version 1)(allow default)(deny network*)(deny process-fork)(deny process-exec*)\
             (deny file-write*)(allow file-write* (literal \"{out}\"))"
        );
        let profile = CString::new(profile).map_err(|e| e.to_string())?;
        let mut err: *mut c_char = std::ptr::null_mut();
        // SAFETY: plain FFI call with a valid NUL-terminated profile and error out-pointer.
        let rc = unsafe { sandbox_init(profile.as_ptr(), 0, &mut err) };
        if rc != 0 {
            let msg = if err.is_null() {
                "unknown".to_string()
            } else {
                // SAFETY: sandbox_init returned a NUL-terminated message.
                unsafe { CStr::from_ptr(err).to_string_lossy().into_owned() }
            };
            return Err(format!("cannot apply the build sandbox: {msg}"));
        }
        Ok(())
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = out;
        Err("no network confinement available on this platform: refusing to run guest code".into())
    }
}

fn fail(msg: &str) -> i32 {
    eprintln!("{msg}");
    1
}

#[cfg(test)]
mod tests {
    use rt_mem::{Governor, GovernorConfig};
    use rt_sec::mac::HkdfArtifactMac;
    use rt_sec::master::MasterKey;

    use super::*;

    fn mac() -> Arc<dyn ArtifactMac> {
        Arc::new(HkdfArtifactMac::new(&MasterKey::from_bytes([9; 32])))
    }

    fn mem(budget: u64) -> Arc<dyn MemoryGovernor> {
        Governor::new(GovernorConfig::balanced(budget))
    }

    fn key(service: &str, bundle: &[u8]) -> ServiceSnapshotKey {
        ServiceSnapshotKey::new(service, bundle, [7; 32])
    }

    fn compatible_payload(tag: u8) -> Vec<u8> {
        let mut blob = include_bytes!(concat!(env!("OUT_DIR"), "/RT_SNAPSHOT.bin")).to_vec();
        // Change only sidecar bytes: these fixtures exercise authenticated admission, never V8.
        let trailer = blob.len() - std::mem::size_of::<usize>();
        let sidecar = usize::from_le_bytes(blob[trailer..].try_into().unwrap());
        blob[sidecar] ^= tag;
        blob
    }

    fn private_shared() -> Arc<Shared> {
        Arc::new(Shared {
            state: Mutex::new(Residency::default()),
            cv: Condvar::new(),
        })
    }

    fn fresh(dir: &Path, exe: &str, budget: u64) -> ServiceSnapshots {
        let cfg = ServiceSnapshotConfig::new(dir.to_path_buf(), exe.into());
        ServiceSnapshots::with_shared(cfg, mac(), mem(budget), private_shared())
    }

    #[test]
    fn a_key_changes_with_service_bundle_runtime_and_flags() {
        let base = key("svc", b"a").digest();
        assert_ne!(base, key("svc2", b"a").digest());
        assert_ne!(base, key("svc", b"b").digest());
        assert_ne!(base, ServiceSnapshotKey::new("svc", b"a", [8; 32]).digest());
        assert_eq!(base, key("svc", b"a").digest());
        assert_ne!(runtime_id(&["--a".into()]), runtime_id(&["--b".into()]));
    }

    #[test]
    fn an_artifact_round_trips_and_every_corruption_or_forgery_is_refused() {
        let k = key("svc", b"a");
        let m = mac();
        let art = encode_artifact(&k, m.as_ref(), b"payload");
        assert_eq!(decode_artifact(&k, m.as_ref(), &art).unwrap(), b"payload");
        assert!(
            decode_artifact(&key("svc", b"b"), m.as_ref(), &art).is_err(),
            "foreign key"
        );
        assert!(
            decode_artifact(&k, m.as_ref(), &art[..art.len() - 1]).is_err(),
            "truncated"
        );
        let mut flipped = art.clone();
        *flipped.last_mut().unwrap() ^= 1;
        assert!(decode_artifact(&k, m.as_ref(), &flipped).is_err(), "bit flip");
        let other = HkdfArtifactMac::new(&MasterKey::from_bytes([1; 32]));
        assert!(decode_artifact(&k, &other, &art).is_err(), "signed by another node key");
        assert!(decode_artifact(&k, m.as_ref(), b"junk").is_err());
    }

    #[test]
    fn child_main_ignores_ordinary_server_arguments() {
        assert_eq!(child_main(&["serve".into()]), None);
        assert_eq!(child_main(&[]), None);
        assert_eq!(child_main(&[CHILD_FLAG.into(), "bogus".into()]), Some(1));
    }

    #[cfg(unix)]
    #[test]
    fn a_crashing_child_is_contained_and_reported_as_a_crash() {
        let out = run_isolated(
            Path::new("/bin/sh"),
            &["-c".as_ref(), "kill -SEGV $$".as_ref()],
            &[],
            Duration::from_secs(10),
            1 << 20,
        );
        assert!(matches!(out, ChildOutcome::Crashed(_)), "{out:?}");
    }

    #[cfg(unix)]
    #[test]
    fn a_child_sees_no_inherited_environment_and_a_hung_child_is_killed() {
        std::env::set_var("RT_SNAPSHOT_TEST_SECRET", "x");
        let out = run_isolated(
            Path::new("/bin/sh"),
            &["-c".as_ref(), r#"test -z "$RT_SNAPSHOT_TEST_SECRET""#.as_ref()],
            &[],
            Duration::from_secs(10),
            1 << 20,
        );
        assert_eq!(out, ChildOutcome::Ok);
        let out = run_isolated(
            Path::new("/bin/sh"),
            &["-c".as_ref(), "sleep 30".as_ref()],
            &[],
            Duration::from_millis(100),
            1 << 20,
        );
        assert_eq!(out, ChildOutcome::TimedOut);
    }

    #[cfg(unix)]
    #[test]
    fn a_failing_builder_falls_back_to_the_base_snapshot_and_is_not_retried() {
        let dir = tempfile::tempdir().unwrap();
        let s = fresh(dir.path(), "/bin/sh", 1 << 30);
        assert!(s.get_or_build("svc", "export {}").is_none());
        let k = ServiceSnapshotKey::new("svc", b"export {}", s.runtime_id);
        assert!(s.bad_path(&k).exists(), "the failure is remembered across processes");
        let again = fresh(dir.path(), "/nonexistent", 1 << 30);
        assert!(again.get_or_build("svc", "export {}").is_none());
    }

    #[test]
    fn a_cached_artifact_is_used_only_when_authentic_and_a_forged_one_is_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let s = fresh(dir.path(), "/nonexistent", 1 << 30);
        let k = ServiceSnapshotKey::new("svc", b"a", s.runtime_id);
        let payload = compatible_payload(0);
        s.store(&k, &payload).unwrap();
        assert_eq!(s.get_or_build("svc", "a").unwrap().blob(), payload);

        let k2 = ServiceSnapshotKey::new("svc", b"b", s.runtime_id);
        let forged = encode_artifact(&k2, &HkdfArtifactMac::new(&MasterKey::from_bytes([2; 32])), b"evil");
        fs::write(s.artifact_path(&k2), forged).unwrap();
        assert!(
            s.get_or_build("svc", "b").is_none(),
            "no builder available: base snapshot"
        );
        assert!(!s.artifact_path(&k2).exists(), "forged artifact removed");
    }

    #[test]
    fn residency_is_capped_deduplicated_and_charged() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = ServiceSnapshotConfig::new(dir.path().to_path_buf(), "/nonexistent".into());
        let payload = compatible_payload(1);
        let size = payload.len() as u64;
        cfg.max_artifacts = 3;
        cfg.max_total_bytes = size * 2;
        cfg.max_artifact_bytes = size;
        let shared = private_shared();
        let mut s = ServiceSnapshots::with_shared(cfg, mac(), mem(1 << 30), shared.clone());
        let a = s.admit(&payload).unwrap();
        let again = s.admit(&payload).unwrap();
        assert!(
            std::ptr::eq(a.blob(), again.blob()),
            "identical payloads share one blob"
        );
        let mut oversized = payload.clone();
        oversized.push(0);
        assert!(s.admit(&oversized).is_none(), "over the per-artifact limit");
        assert!(s.admit(&compatible_payload(2)).is_some());
        assert!(s.admit(&compatible_payload(3)).is_none(), "over the total byte cap");
        s.cfg.max_artifacts = 2;
        s.cfg.max_total_bytes = size * 3;
        assert!(s.admit(&compatible_payload(3)).is_none(), "over the artifact count cap");
        assert_eq!(shared.state.lock().unwrap().bytes, size * 2);

        let tiny = ServiceSnapshots::with_shared(
            ServiceSnapshotConfig::new(dir.path().to_path_buf(), "/nonexistent".into()),
            mac(),
            mem(10),
            private_shared(),
        );
        assert!(tiny.admit(&payload).is_none(), "the memory governor refuses the charge");
    }
}
