//! Machine-local migration operations. The scheduler must drain admission before export/import.
use super::*;

const STATE_LIMIT: usize = 1024 * 1024;
const HOOK_TIMEOUT: Duration = Duration::from_millis(200);

/// Interrupts synchronous JavaScript too: a Tokio timeout alone cannot interrupt a V8 poll.
struct Deadline {
    cancel: std::sync::mpsc::Sender<()>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Deadline {
    fn new(handle: v8::IsolateHandle) -> Self {
        let (cancel, rx) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            if matches!(
                rx.recv_timeout(HOOK_TIMEOUT),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout)
            ) {
                handle.terminate_execution();
            }
        });
        Self {
            cancel,
            thread: Some(thread),
        }
    }
}

impl Drop for Deadline {
    fn drop(&mut self) {
        let _ = self.cancel.send(());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl DenoExecutor {
    /// Register the destination's current artifact without admitting a request.
    pub fn prepare_migration(&self, spec: &TaskSpec, prepared: &Arc<DenoPrepared>) {
        self.note_template(spec, prepared);
    }

    fn migration_template(&self, service: ServiceRef) -> Result<Template, String> {
        self.shared
            .borrow()
            .templates
            .get(&(service.tenant, service.service))
            .filter(|t| t.id.service == service)
            .cloned()
            .ok_or_else(|| "migration service version is not prepared".to_string())
    }

    /// Evaluate at least `n` reusable isolates for the registered service version.
    pub async fn prewarm(&self, service: ServiceRef, n: usize) -> Result<(), String> {
        let template = self.migration_template(service)?;
        if n > self.cfg.reuse_max_idle_total as usize || n > self.cfg.reuse_max_idle as usize {
            return Err("migration prewarm exceeds isolate capacity".to_string());
        }
        self.shared
            .borrow_mut()
            .migration_services
            .entry(service)
            .and_modify(|floor| *floor = (*floor).max(n))
            .or_insert(n);
        if self.shared.borrow().warm.len_of(&template.id) == 0 {
            // Establish the current version marker and retire any previous version.
            let _ = self.migration_take(&template);
        }
        while self.shared.borrow().warm.len_of(&template.id) < n {
            let mut iso = self.migration_isolate(&template).await?;
            self.migration_call(&mut iso, &template, None, None).await?;
            self.migration_park(&template, iso);
        }
        Ok(())
    }

    /// Export one live module's state; no hook is different from a hook returning JSON null.
    /// The opaque envelope is capped at 1 MiB and execution at 200 ms.
    pub async fn migrate_out(&self, service: ServiceRef) -> Result<Option<Vec<u8>>, String> {
        self.migrate_out_ranked(service).await.map(|(_, state)| state)
    }

    /// Like [`Self::migrate_out`], also returning the use count of the exported isolate. Module
    /// state is per isolate: a freshly prewarmed isolate holds only initial state, so the
    /// isolate that served the most requests is the one whose state is the service's live state.
    pub async fn migrate_out_ranked(&self, service: ServiceRef) -> Result<(u32, Option<Vec<u8>>), String> {
        let template = self.migration_template(service)?;
        self.prewarm(service, 1).await?;
        let mut isolates = Vec::new();
        while let Some(iso) = self.migration_take(&template) {
            isolates.push(iso);
        }
        if isolates.is_empty() {
            return Err("migration isolate unavailable".to_string());
        }
        // First maximum in warmest-first order: ties keep the most recently used isolate.
        let mut best = 0;
        for (i, iso) in isolates.iter().enumerate() {
            if iso.reuse.uses > isolates[best].reuse.uses {
                best = i;
            }
        }
        let uses = isolates[best].reuse.uses;
        let result = self
            .migration_call(&mut isolates[best], &template, Some("out"), None)
            .await;
        let failed = result.is_err();
        // Park coldest first so the warmest isolate stays the next one a task takes.
        let dropped = if failed { Some(isolates.swap_remove(best)) } else { None };
        for iso in isolates.into_iter().rev() {
            self.migration_park(&template, iso);
        }
        drop(dropped);
        result.map(|state| (uses, state))
    }

    /// Restore each destination isolate once, before reopening service admission.
    pub async fn migrate_in(&self, service: ServiceRef, state: Vec<u8>) -> Result<(), String> {
        if state.len() > STATE_LIMIT {
            return Err("migration state exceeds 1 MiB".to_string());
        }
        if !matches!(state.first(), Some(0 | 1)) {
            return Err("invalid migration state envelope".to_string());
        }
        let template = self.migration_template(service)?;
        let n = (template.knobs.min_instances as usize).max(1);
        self.prewarm(service, n).await?;
        let mut isolates = Vec::new();
        while let Some(iso) = self.migration_take(&template) {
            isolates.push(iso);
        }
        // Do not publish partially restored isolates if any import fails.
        for iso in &mut isolates {
            self.migration_call(iso, &template, Some("in"), Some(&state)).await?;
        }
        for iso in isolates {
            self.migration_park(&template, iso);
        }
        Ok(())
    }

    fn migration_take(&self, template: &Template) -> Option<Isolate> {
        let mut s = self.shared.borrow_mut();
        let mut expired = Vec::new();
        let protected = s.migration_services.get(&template.id.service).copied().unwrap_or(0);
        let kept = s.warm.take(&template.id, Instant::now(), protected, &mut expired);
        s.dispose.extend(expired);
        kept.map(|k| k.iso)
    }

    fn migration_park(&self, template: &Template, mut iso: Isolate) {
        close_task_resources(&mut iso);
        let state = iso.runtime.op_state();
        if let Some(ops) = state.borrow_mut().try_take::<TaskOps>() {
            if ops.env_read {
                iso.reuse.env_seen = ops
                    .env
                    .as_ref()
                    .and_then(|env| env.as_ref().ok())
                    .map(|env| env_hash(env));
            }
            ops.host.release_locks();
        }
        let now = Instant::now();
        let expires = now + self.cfg.reuse_idle_ttl;
        let mut s = self.shared.borrow_mut();
        let out = s.warm.park(
            &template.id,
            iso,
            now,
            expires,
            false,
            self.cfg.reuse_max_idle as usize,
            self.cfg.reuse_max_idle_total as usize,
            |id| target_of(&self.cfg, id),
        );
        s.dispose.extend(out);
        s.note_expiry(expires);
    }

    async fn migration_isolate(&self, template: &Template) -> Result<Isolate, String> {
        let reservation = self
            .host
            .deps()
            .mem
            .reserve(
                MemCategory::DenoHeap,
                u64::from(self.cfg.isolate_base_mb) * MIB,
                Owner::NONE,
            )
            .map_err(|_| "migration isolate memory unavailable".to_string())?;
        let mut iso = fresh_isolate(&self.cfg, &self.shared, self.metrics.as_deref(), &template.prepared)?;
        iso.attach(reservation, template.limits.memory_mb, ClockState::new(self.cfg.clock))
            .map_err(|_| "migration isolate memory unavailable".to_string())?;
        iso.loader.attach(template.prepared.clone());
        Ok(iso)
    }

    async fn migration_call(
        &self,
        iso: &mut Isolate,
        template: &Template,
        operation: Option<&str>,
        state: Option<&[u8]>,
    ) -> Result<Option<Vec<u8>>, String> {
        let deadline = Instant::now() + HOOK_TIMEOUT;
        let task = {
            let mut s = self.shared.borrow_mut();
            s.warmups += 1;
            TaskId(u64::MAX - s.warmups)
        };
        let spec = TaskSpec {
            kind: TaskKind::DENO,
            service: template.id.service,
            trigger: Trigger::Http,
            limits: template.limits,
            knobs: template.knobs,
            payload: Payload::None,
            trace: None,
            slug: template.slug.clone(),
            caller: None,
            object: None,
            reentrant: false,
        };
        let config = self.host.config_for(&spec).await;
        let host = self.host.handle_for(&spec, task, deadline, config);
        let env = if template.prepared.may_read_env() {
            Some(
                tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), host.env())
                    .await
                    .map_err(|_| "migration hook timed out".to_string())?
                    .map_err(|_| ()),
            )
        } else {
            None
        };
        iso.runtime.op_state().borrow_mut().put(TaskOps {
            host,
            task,
            env,
            env_read: false,
            deadline,
            head_tx: None,
            body_tx: None,
            streamed: 0,
            max_stream: template.limits.max_response_stream_bytes,
            handles: Default::default(),
        });
        if let Some(state) = state {
            let _entered = iso.enter();
            deno_core::scope!(scope, &mut iso.runtime);
            let backing = v8::ArrayBuffer::new_backing_store_from_vec(state.to_vec()).make_shared();
            let buffer = v8::ArrayBuffer::with_backing_store(scope, &backing);
            let bytes = v8::Uint8Array::new(scope, buffer, 0, state.len()).ok_or("invalid migration state")?;
            let global = scope.get_current_context().global(scope);
            let key = v8::String::new(scope, "__rtMigrationState").ok_or("migration state allocation failed")?;
            global.set(scope, key.into(), bytes.into());
        }
        let entry = serde_json::to_string(&template.prepared.bundle.entry).map_err(|e| e.to_string())?;
        let body = match operation {
            Some("out") => {
                r#"
                if (typeof m.onMigrateOut !== 'function') return null;
                const value = await m.onMigrateOut();
                let data, tag;
                if (value instanceof Uint8Array) { data = value; tag = 1; }
                else {
                    const text = JSON.stringify(value);
                    if (text === undefined) throw new Error('migration state is not JSON serialisable');
                    if (text.length > 1048575) throw new Error('migration state exceeds 1 MiB');
                    data = new TextEncoder().encode(text); tag = 0;
                }
                if (data.byteLength > 1048575) throw new Error('migration state exceeds 1 MiB');
                const out = new Uint8Array(data.byteLength + 1); out[0] = tag; out.set(data, 1);
                return out;
            "#
            }
            Some("in") => {
                r#"
                const bytes = globalThis.__rtMigrationState;
                delete globalThis.__rtMigrationState;
                if (typeof m.onMigrateIn === 'function') {
                    const state = bytes[0] === 1 ? bytes.slice(1) : JSON.parse(new TextDecoder().decode(bytes.subarray(1)));
                    await m.onMigrateIn(state);
                }
                return null;
            "#
            }
            _ => "return null;",
        };
        let script = format!("(async () => {{ const m = await import({entry}); {body} }})()");
        let _watchdog = Deadline::new(iso.handle.clone());
        let promise = {
            let _entered = iso.enter();
            iso.runtime
                .execute_script("[rt:migration]", script)
                .map_err(|e| e.to_string())?
        };
        let mut resolved = {
            let _entered = iso.enter();
            Box::pin(iso.runtime.resolve(promise))
        };
        let op_state = iso.runtime.op_state();
        let result = tokio::time::timeout_at(
            tokio::time::Instant::from_std(deadline),
            poll_fn(|cx| {
                let _entered = iso.enter();
                advance_clock(&op_state);
                iso.tasks.0.set_waker(cx.waker());
                iso.tasks.0.run_pending();
                let loop_result = iso.runtime.poll_event_loop(cx, PollEventLoopOptions::default());
                crate::ops_sqlite::settle_transactions();
                if iso.handle.is_execution_terminating() {
                    return Poll::Ready(Err("migration hook timed out".to_string()));
                }
                match loop_result {
                    Poll::Ready(Err(e)) => Poll::Ready(Err(e.to_string())),
                    _ => resolved.poll_unpin(cx).map(|r| r.map_err(|e| e.to_string())),
                }
            }),
        )
        .await
        .map_err(|_| "migration hook timed out".to_string())?;
        drop(resolved);
        if Instant::now() >= deadline {
            return Err("migration hook timed out".to_string());
        }
        let value = result?;
        let _entered = iso.enter();
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        if !matches!(
            iso.runtime.poll_event_loop(&mut cx, PollEventLoopOptions::default()),
            Poll::Ready(Ok(()))
        ) || iso.tasks.0.has_pending()
        {
            return Err("migration hook left pending work".to_string());
        }
        deno_core::scope!(scope, &mut iso.runtime);
        let value = v8::Local::new(scope, value);
        if value.is_null() {
            return Ok(None);
        }
        let bytes = v8::Local::<v8::Uint8Array>::try_from(value).map_err(|_| "invalid migration state result")?;
        if bytes.byte_length() > STATE_LIMIT {
            return Err("migration state exceeds 1 MiB".to_string());
        }
        let mut out = vec![0; bytes.byte_length()];
        bytes.copy_contents(&mut out);
        Ok(Some(out))
    }
}
