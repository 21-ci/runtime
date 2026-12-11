-- Project config (docs/design/project-config.md): compat columns, apply markers, static assets,
-- TLS certificates, hosted DNS.

ALTER TABLE services ADD COLUMN compatibility_date TEXT;                  -- YYYY-MM-DD, NULL = unset
ALTER TABLE services ADD COLUMN compatibility_flags TEXT NOT NULL DEFAULT '[]' CHECK (json_valid(compatibility_flags));

-- `managed_by = 'apply'`: created by declarative apply, pruned by it; NULL = created by hand.
ALTER TABLE schedules ADD COLUMN managed_by TEXT;
ALTER TABLE hosts ADD COLUMN managed_by TEXT;
ALTER TABLE hosts ADD COLUMN redirect_to TEXT;                             -- redirect-only host (308)

-- Queue consumers live in streams.db; apply's ownership marker for them lives here.
CREATE TABLE managed_consumers (
  service_id TEXT NOT NULL REFERENCES services(id) ON DELETE CASCADE,
  topic      TEXT NOT NULL,
  group_name TEXT NOT NULL,
  managed_by TEXT NOT NULL,
  PRIMARY KEY (service_id, topic, group_name)
) STRICT, WITHOUT ROWID;

-- Content-addressed asset blobs, per tenant (no cross-tenant dedup). `refs` counts manifest rows.
CREATE TABLE asset_blobs (
  tenant_id  TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  sha256     TEXT NOT NULL CHECK (length(sha256) = 64),
  size       INTEGER NOT NULL CHECK (size >= 0),
  refs       INTEGER NOT NULL DEFAULT 0 CHECK (refs >= 0),
  created_at INTEGER NOT NULL,                              -- last (re)upload; GC grace starts here
  PRIMARY KEY (tenant_id, sha256)
) STRICT, WITHOUT ROWID;
CREATE INDEX asset_blobs_unref ON asset_blobs(created_at) WHERE refs = 0;

CREATE TABLE asset_uploads (
  id            TEXT PRIMARY KEY,                           -- aup_<ulid>
  service_id    TEXT NOT NULL REFERENCES services(id) ON DELETE CASCADE,
  tenant_id     TEXT NOT NULL,
  manifest_json TEXT NOT NULL CHECK (json_valid(manifest_json)),   -- {path: {sha256, size}}
  config_json   TEXT NOT NULL CHECK (json_valid(config_json)),
  rules_json    TEXT NOT NULL CHECK (json_valid(rules_json)),
  expires_at    INTEGER NOT NULL
) STRICT;
CREATE INDEX asset_uploads_expires ON asset_uploads(expires_at);

CREATE TABLE asset_manifests (
  service_id   TEXT NOT NULL,
  version      INTEGER NOT NULL,
  path         TEXT NOT NULL,
  tenant_id    TEXT NOT NULL,                               -- blob owner, for the refcount triggers
  sha256       TEXT NOT NULL,
  size         INTEGER NOT NULL,
  content_type TEXT NOT NULL,
  PRIMARY KEY (service_id, version, path),
  FOREIGN KEY (service_id, version) REFERENCES versions(service_id, number) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE asset_configs (
  service_id  TEXT NOT NULL,
  version     INTEGER NOT NULL,
  config_json TEXT NOT NULL CHECK (json_valid(config_json)),
  rules_json  TEXT NOT NULL CHECK (json_valid(rules_json)),
  PRIMARY KEY (service_id, version),
  FOREIGN KEY (service_id, version) REFERENCES versions(service_id, number) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

-- Refcounts follow manifest rows, including rows a version, service or tenant delete cascades.
CREATE TRIGGER asset_manifests_ref AFTER INSERT ON asset_manifests BEGIN
  UPDATE asset_blobs SET refs = refs + 1 WHERE tenant_id = NEW.tenant_id AND sha256 = NEW.sha256;
END;
CREATE TRIGGER asset_manifests_unref AFTER DELETE ON asset_manifests BEGIN
  UPDATE asset_blobs SET refs = refs - 1, created_at = CAST(unixepoch('subsec') * 1000 AS INTEGER)
   WHERE tenant_id = OLD.tenant_id AND sha256 = OLD.sha256 AND refs > 0;
END;

CREATE TABLE tls_certs (
  host        TEXT PRIMARY KEY,
  tenant_id   TEXT NOT NULL,                                -- operator certs use the system tenant
  chain_pem   TEXT,
  key_sealed  BLOB,                                         -- private key sealed with the master key
  not_before  INTEGER,
  not_after   INTEGER,
  status      TEXT NOT NULL CHECK (status IN ('none', 'pending', 'issued', 'renewing', 'failed')),
  last_error  TEXT,
  updated_at  INTEGER NOT NULL
) STRICT;
CREATE INDEX tls_certs_tenant ON tls_certs(tenant_id);
CREATE INDEX tls_certs_not_after ON tls_certs(not_after);

-- Node-wide sealed secrets (`acme_account`).
CREATE TABLE node_secrets (
  name       TEXT PRIMARY KEY,
  sealed     BLOB NOT NULL,
  updated_at INTEGER NOT NULL
) STRICT;

CREATE TABLE dns_zones (
  zone        TEXT PRIMARY KEY,                             -- lowercase apex, no trailing dot
  tenant_id   TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  status      TEXT NOT NULL CHECK (status IN ('pending_delegation', 'active')),
  created_at  INTEGER NOT NULL,
  verified_at INTEGER,
  serial      INTEGER NOT NULL DEFAULT 1
) STRICT;
CREATE INDEX dns_zones_tenant ON dns_zones(tenant_id);

CREATE TABLE dns_records (
  id         TEXT PRIMARY KEY,                              -- rec_<ulid>
  zone       TEXT NOT NULL REFERENCES dns_zones(zone) ON DELETE CASCADE,
  name       TEXT NOT NULL,                                 -- lowercase FQDN without trailing dot
  type       TEXT NOT NULL CHECK (type IN ('A', 'AAAA', 'CNAME', 'TXT', 'MX', 'CAA', 'SRV', 'NS')),
  ttl        INTEGER NOT NULL CHECK (ttl > 0),
  value_json TEXT NOT NULL CHECK (json_valid(value_json)),
  managed_by TEXT
) STRICT;
CREATE INDEX dns_records_zone ON dns_records(zone, name);
