//! rt-types (L0): IDs, `TaskSpec`, `Outcome`, `Limits`, `PreparedKey`, reason codes, the
//! shared domain model and the `ControlPlane` trait.
//!
//! Everything here is plain data (serde) or a small trait; no I/O, no runtime dependencies
//! beyond `tokio::sync` for body channels. Every other crate depends on this one.

pub mod body;
pub mod challenge;
pub mod cluster;
pub mod codes;
pub mod compat;
pub mod control;
pub mod digest;
pub mod events;
pub mod ids;
pub mod kinds;
pub mod limits;
pub mod migration;
pub mod migrations;
pub mod mime;
pub mod model;
pub mod outcome;
pub mod path_pattern;
pub mod plan;
pub mod project;
pub mod sched;
pub mod sdk;
pub mod sockets;
pub mod task;
pub mod upload;

pub use body::{body_channel, Body, BodyError, BodySender};
pub use challenge::ChallengeSink;
pub use compat::{
    check_compat_date, node_module, parse_compat_flags, valid_compat_date, CompatError, CompatFlag, NodeModule,
    MAX_COMPAT_DATE, MAX_COMPAT_FLAGS, NODE_BUILTINS, NODE_UNSUPPORTED,
};
pub use control::{
    BuildReport, ConfigDelta, ConfigEvent, ConfigSnapshot, ConfigStream, ControlPlane, CpError, CONTROL_PLANE_VERSION,
};
pub use digest::{Digest, DigestError};
pub use events::{Namespace, PubsubMessage, StreamBatch, StreamRecord};
pub use ids::{
    EventId, IdError, InvocationId, KeyId, MachineId, MsgId, ProcId, ProjectId, ScheduleId, SecretsVersion, ServiceId,
    SwitchId, TaskId, TenantId, TopicId, UploadId, VersionNo,
};
pub use kinds::{DegradationMode, Listener, Profile, RuntimeKind, TaskKind};
pub use limits::{CompileMode, Limits, ScalingKnobs, ServiceKnobs, MAX_CALL_DEPTH};
pub use migrations::{
    build_migrations, file_of, plan_migrations, AppliedMigration, MigrationEntry, MigrationFailure, MigrationFile,
    MigrationSetError, MAX_MIGRATION_BYTES, MAX_MIGRATION_FILES,
};
pub use mime::{content_type_for, DEFAULT_CONTENT_TYPE};
pub use model::PENDING_FETCHING;
pub use model::{
    default_environment, scope_admits, valid_environment, valid_service_slug, Access, ApiKey, BuildState, CallAccess,
    CallTarget, Caller, DenoServiceConfig, EgressRules, EnvBundle, Etag, HostMapping, HostStatus, IngressRules,
    KeySecret, LimitsConfig, NewKey, NewSchedule, NewService, NewSwitch, NewTenant, NewVersion, NodeEvent, RateLimit,
    RouteEntry, RouteSnapshot, ScalingConfig, Schedule, ScheduleKind, Scope, Scopes, ScratchConfig, ScratchKind,
    Service, ServiceConfig, ServicePatch, Switch, SwitchKind, SwitchPatch, SwitchState, Tenant, TriggerSwitches,
    UnixMs, UsageBatch, UsageDelta, Version, VersionOrigin, WasmServiceConfig, WsServiceConfig, DEFAULT_ENVIRONMENT,
    MAX_ALLOWED_CALLERS, MAX_ENVIRONMENT_LEN, NO_EGRESS_HOST,
};
pub use model::{validate_rate_rules, RateBy, RateRule, MAX_RATE_RULES, MAX_RATE_RULE_VALUE};
pub use model::{BlockLevel, PublicBlock};
pub use outcome::{BuildFailReason, BuildFailure, Diagnostic, KillReason, Outcome, RejectReason, Reply, TaskTimings};
pub use plan::{EgressDefault, Plan, PlanLimitsMax, TriggerKind};
pub use project::{
    check_project_environments, default_project, default_project_environments, default_project_id, valid_project_slug,
    NewProject, Project, ProjectPatch, DEFAULT_PROJECT, MAX_PROJECTS_PER_TENANT, MAX_PROJECT_ENVIRONMENTS,
    MAX_PROJECT_NAME_LEN,
};
pub use sched::{GrqLens, MachineSnapshot, ProcSnapshot, ProcStatus, SchedSnapshot};
pub use sdk::{
    is_system_tenant, sdk_service_slug, system_tenant, valid_channel, valid_sdk_name, EffectiveGrant, GrantEffect,
    GrantScope, NewSdkRelease, Sdk, SdkCaller, SdkChannel, SdkDenial, SdkGrant, SdkRelease, SdkSnapshot, SdkState,
    SdkTarget, DEFAULT_CHANNEL, SYSTEM_PLAN, SYSTEM_SLUG_PREFIX, SYSTEM_TENANT_NAME,
};
pub use sockets::{
    valid_app_close_code, valid_object_name, valid_socket_id, valid_tag, ObjectRef, SocketEvent, SocketEventKind,
    SocketInfo, WsData, DEFAULT_OBJECT, MAX_ATTACHMENT_BYTES, MAX_CLOSE_REASON_BYTES, MAX_OBJECT_NAME_BYTES,
    MAX_SOCKET_TAGS, MAX_TAG_BYTES, TICKET_HEADER,
};
pub use task::{
    CallerStamp, DelayedEvent, HttpRequest, Payload, PreparedKey, QueueMessage, ScheduledEvent, SdkStamp, ServiceRef,
    TaskSpec, TraceCtx, Trigger,
};
pub use upload::{
    ArchiveShape, ContractTarget, HandlerForm, RpcContractText, UploadValidator, ValidatedUpload, ValidationError,
};
