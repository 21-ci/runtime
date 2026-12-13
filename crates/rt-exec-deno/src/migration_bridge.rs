//! Send facade over the Deno executors pinned to scheduler Machine threads.
use std::sync::{Arc, Mutex};

use rt_types::{ServiceId, ServiceRef, TaskSpec};
use tokio::sync::{mpsc, oneshot};

use crate::{DenoExecutor, DenoPrepared};

type Reply<T> = oneshot::Sender<Result<T, String>>;
enum Command {
    Warm(Box<TaskSpec>, Arc<DenoPrepared>, usize, Reply<()>),
    Export(ServiceRef, Reply<(u32, Option<Vec<u8>>)>),
    Import(ServiceRef, Arc<[u8]>, Reply<()>),
}

/// Register through `DenoExecutor::with_migration_bridge` in the scheduler factory.
/// Commands execute on the existing Machine LocalSet, never on a new V8 thread.
#[derive(Clone, Default)]
pub struct DenoMigrationBridge {
    machines: Arc<Mutex<Vec<mpsc::UnboundedSender<Command>>>>,
    readiness: crate::warm::WarmReadiness,
    expected: Arc<std::sync::atomic::AtomicUsize>,
    registered: Arc<tokio::sync::Notify>,
}

impl DenoMigrationBridge {
    /// True only while this node holds an evaluated, idle isolate of the service.
    pub fn is_warm(&self, service: ServiceId) -> bool {
        self.readiness
            .lock()
            .is_ok_and(|counts| counts.get(&service).is_some_and(|n| *n > 0))
    }

    /// Set after scheduler startup; preparation waits for every Machine to register.
    pub fn expect_machines(&self, n: usize) {
        self.expected.store(n, std::sync::atomic::Ordering::Release);
    }

    async fn machines(&self) -> Result<Vec<mpsc::UnboundedSender<Command>>, String> {
        loop {
            let registered = self.registered.notified();
            {
                let mut machines = self.machines.lock().map_err(|_| "migration bridge unavailable")?;
                machines.retain(|m| !m.is_closed());
                let expected = self.expected.load(std::sync::atomic::Ordering::Acquire);
                if machines.len() >= expected.max(1) {
                    return Ok(machines.clone());
                }
                if expected == 0 {
                    return Err("no Deno Machines registered".to_string());
                }
            }
            tokio::time::timeout(std::time::Duration::from_secs(5), registered)
                .await
                .map_err(|_| "Deno Machines did not register")?;
        }
    }

    /// Warm the current version on every Machine that can subsequently admit its requests.
    pub async fn prewarm(&self, spec: TaskSpec, prepared: Arc<DenoPrepared>, n: usize) -> Result<(), String> {
        let mut replies = Vec::new();
        for machine in self.machines().await? {
            let (tx, rx) = oneshot::channel();
            let warm_spec = TaskSpec::new(rt_types::TaskKind::DENO, spec.service, rt_types::Trigger::Http)
                .with_limits(spec.limits)
                .with_knobs(spec.knobs)
                .with_slug(&*spec.slug);
            machine
                .send(Command::Warm(Box::new(warm_spec), prepared.clone(), n, tx))
                .map_err(|_| "Deno Machine stopped")?;
            replies.push(rx);
        }
        for reply in replies {
            reply.await.map_err(|_| "Deno Machine stopped")??;
        }
        Ok(())
    }

    /// Export the state of the isolate that served the most requests on any Machine; an
    /// untouched service has no state. Module state is per isolate, so a Machine's idle
    /// prewarmed isolate must not shadow the one that handled the traffic.
    pub async fn migrate_out(&self, service: ServiceRef) -> Result<Option<Vec<u8>>, String> {
        let mut replies = Vec::new();
        for machine in self.machines().await? {
            let (tx, rx) = oneshot::channel();
            machine
                .send(Command::Export(service, tx))
                .map_err(|_| "Deno Machine stopped")?;
            replies.push(rx);
        }
        let mut best: Option<(u32, Option<Vec<u8>>)> = None;
        for reply in replies {
            let (uses, state) = reply.await.map_err(|_| "Deno Machine stopped")??;
            if state.is_some() && best.as_ref().is_none_or(|(u, _)| uses > *u) {
                best = Some((uses, state));
            }
        }
        Ok(best.and_then(|(_, state)| state))
    }

    /// All destination Machines restore before this future succeeds and admission reopens.
    pub async fn migrate_in(&self, service: ServiceRef, state: Vec<u8>) -> Result<(), String> {
        let state: Arc<[u8]> = state.into();
        let mut replies = Vec::new();
        for machine in self.machines().await? {
            let (tx, rx) = oneshot::channel();
            machine
                .send(Command::Import(service, state.clone(), tx))
                .map_err(|_| "Deno Machine stopped")?;
            replies.push(rx);
        }
        for reply in replies {
            reply.await.map_err(|_| "Deno Machine stopped")??;
        }
        Ok(())
    }
}

impl DenoExecutor {
    /// Attach the Send command facade while constructing this Machine's executor.
    pub fn with_migration_bridge(self, bridge: DenoMigrationBridge) -> Self {
        let (tx, mut rx) = mpsc::unbounded_channel();
        self.shared.borrow_mut().warm.readiness = Some(bridge.readiness.clone());
        bridge.machines.lock().expect("migration bridge lock").push(tx);
        bridge.registered.notify_one();
        let executor = Self {
            cfg: self.cfg.clone(),
            host: self.host.clone(),
            interrupter: self.interrupter.clone(),
            shared: self.shared.clone(),
            metrics: self.metrics.clone(),
        };
        tokio::task::spawn_local(async move {
            while let Some(command) = rx.recv().await {
                match command {
                    Command::Warm(spec, prepared, n, reply) => {
                        executor.prepare_migration(&spec, &prepared);
                        let _ = reply.send(executor.prewarm(spec.service, n).await);
                    }
                    Command::Export(service, reply) => {
                        let known = executor
                            .shared
                            .borrow()
                            .templates
                            .get(&(service.tenant, service.service))
                            .is_some_and(|t| t.id.service == service);
                        let result = if known {
                            executor.migrate_out_ranked(service).await
                        } else {
                            Ok((0, None))
                        };
                        let _ = reply.send(result);
                    }
                    Command::Import(service, state, reply) => {
                        let _ = reply.send(executor.migrate_in(service, state.to_vec()).await);
                    }
                }
            }
        });
        self
    }
}
