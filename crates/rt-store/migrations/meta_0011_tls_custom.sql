-- Uploaded certificates: `tls_certs.status` gains 'custom' (never ordered or renewed by the node).
CREATE TABLE tls_certs_new (
  host        TEXT PRIMARY KEY,
  tenant_id   TEXT NOT NULL,
  chain_pem   TEXT,
  key_sealed  BLOB,
  not_before  INTEGER,
  not_after   INTEGER,
  status      TEXT NOT NULL CHECK (status IN ('none', 'pending', 'issued', 'renewing', 'failed', 'custom')),
  last_error  TEXT,
  updated_at  INTEGER NOT NULL
) STRICT;
INSERT INTO tls_certs_new SELECT host, tenant_id, chain_pem, key_sealed, not_before, not_after, status, last_error, updated_at FROM tls_certs;
DROP TABLE tls_certs;
ALTER TABLE tls_certs_new RENAME TO tls_certs;
CREATE INDEX tls_certs_tenant ON tls_certs(tenant_id);
CREATE INDEX tls_certs_not_after ON tls_certs(not_after);
