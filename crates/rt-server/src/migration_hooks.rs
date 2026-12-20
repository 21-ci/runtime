//! Server-to-Machine migration bridge. No tenant request is submitted during preparation.
use super::*;
use crate::engines::{DenoMigrationBridge, DenoPrepared};
use rt_cache::Loader;
use std::future::Future;
use std::pin::Pin;

pub(super) fn install(
    runtime: &crate::cluster::migration::MigrationRuntime,
    node: Arc<NodeImpl>,
    bridge: DenoMigrationBridge,
    t2: Arc<T2Store>,
) {
    let warm = {
        let node = node.clone();
        let bridge = bridge.clone();
        Arc::new(move |service| {
            let node = node.clone();
            let bridge = bridge.clone();
            let t2 = t2.clone();
            Box::pin(async move {
                let (entry, svc) = node.specs.lookup(service).ok_or("migration service is not routable")?;
                if entry.runtime == RuntimeKind::Wasm {
                    return Ok(());
                }
                let spec = node
                    .specs
                    .spec(&entry, &svc, rt_types::Trigger::Http, rt_types::Payload::None, None);
                let n = spec.knobs.min_instances.max(1) as usize;
                let key = node.key_of(&entry);
                let prepared = load(&node, t2, spec.service, key).await?;
                bridge.prewarm(spec, prepared, n).await
            }) as Pin<Box<dyn Future<Output = Result<(), String>> + Send>>
        })
    };
    let export = {
        let node = node.clone();
        let bridge = bridge.clone();
        Arc::new(move |service| {
            let node = node.clone();
            let bridge = bridge.clone();
            Box::pin(async move {
                let (entry, svc) = node.specs.lookup(service).ok_or("migration service is not routable")?;
                if entry.runtime == RuntimeKind::Wasm {
                    return Ok(None);
                }
                let spec = node
                    .specs
                    .spec(&entry, &svc, rt_types::Trigger::Http, rt_types::Payload::None, None);
                bridge.migrate_out(spec.service).await
            }) as Pin<Box<dyn Future<Output = Result<Option<Vec<u8>>, String>> + Send>>
        })
    };
    let import = Arc::new(move |service, state| {
        let node = node.clone();
        let bridge = bridge.clone();
        Box::pin(async move {
            let (entry, svc) = node.specs.lookup(service).ok_or("migration service is not routable")?;
            if entry.runtime == RuntimeKind::Wasm {
                return Ok(());
            }
            let spec = node
                .specs
                .spec(&entry, &svc, rt_types::Trigger::Http, rt_types::Payload::None, None);
            bridge.migrate_in(spec.service, state).await
        }) as Pin<Box<dyn Future<Output = Result<(), String>> + Send>>
    });
    let _ = runtime
        .hooks
        .set(crate::cluster::migration::MigrationHooks { warm, export, import });
}

async fn load(
    node: &NodeImpl,
    t2: Arc<T2Store>,
    service: ServiceRef,
    key: PreparedKey,
) -> Result<Arc<DenoPrepared>, String> {
    // T2 reads are MAC-verified and blocking; never perform disk I/O on a Machine thread.
    let read = |t2: Arc<T2Store>| async move {
        tokio::task::spawn_blocking(move || {
            DenoLoader::new(
                t2,
                Arc::new(|key| {
                    TaskSpec::build(
                        ServiceRef {
                            tenant: TenantId::from_u128(0),
                            service: ServiceId::from_u128(0),
                            version: VersionNo(0),
                            digest: key.digest,
                        },
                        *key,
                    )
                }),
            )
            .load_t2(&key)
        })
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())
    };
    if let Some((prepared, _)) = read(t2.clone()).await? {
        return Ok(Arc::new(prepared));
    }
    // A cold destination may have only the replicated source artifact. Build through the
    // existing build executor, not by admitting a synthetic tenant invocation.
    let handle = node
        .scheduler
        .submit(TaskSpec::build(service, key))
        .map_err(|reason| format!("migration build rejected: {}", reason.reason()))?;
    match handle.await {
        Outcome::Ok(_) => {}
        outcome => return Err(format!("migration build failed: {outcome:?}")),
    }
    read(t2)
        .await?
        .map(|(prepared, _)| Arc::new(prepared))
        .ok_or_else(|| "migration prepared artifact is missing after build".to_string())
}
