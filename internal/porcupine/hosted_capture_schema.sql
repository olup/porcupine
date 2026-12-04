CREATE TABLE hosted_capture_version (
 id INTEGER PRIMARY KEY CHECK(id=1),
 version BIGINT NOT NULL,
 changed_by XID8
);
INSERT INTO hosted_capture_version(id,version) VALUES(1,0);

-- Defer the version update until commit, after the authority changes have
-- acquired their normal locks. Advance the version once per transaction.
CREATE FUNCTION invalidate_hosted_capture() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 UPDATE hosted_capture_version SET version=version+1,changed_by=pg_current_xact_id()
 WHERE id=1 AND changed_by IS DISTINCT FROM pg_current_xact_id();
 RETURN NULL;
END $$;

CREATE CONSTRAINT TRIGGER hosted_capture_access_key
AFTER UPDATE OF id,token_hash,permissions,projects,source_id,revoked_at,kind OR DELETE ON access_keys
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION invalidate_hosted_capture();

CREATE CONSTRAINT TRIGGER hosted_capture_oauth_client
AFTER UPDATE OF client_id,grant_types,redirect_uris,token_endpoint_auth_method OR DELETE ON oauth_clients
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION invalidate_hosted_capture();

CREATE CONSTRAINT TRIGGER hosted_capture_service_key
AFTER INSERT OR UPDATE OR DELETE ON service_api_keys
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION invalidate_hosted_capture();

CREATE CONSTRAINT TRIGGER hosted_capture_tenant_credential
AFTER INSERT OR UPDATE OR DELETE ON tenant_credentials
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION invalidate_hosted_capture();

CREATE CONSTRAINT TRIGGER hosted_capture_oauth_token_change
AFTER UPDATE ON oauth_tokens
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION invalidate_hosted_capture();

CREATE CONSTRAINT TRIGGER hosted_capture_oauth_token_revocation
AFTER DELETE ON oauth_tokens
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION invalidate_hosted_capture();

CREATE CONSTRAINT TRIGGER hosted_capture_interactive_grant
AFTER INSERT OR UPDATE OR DELETE ON oauth_interactive_grants
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION invalidate_hosted_capture();

CREATE CONSTRAINT TRIGGER hosted_capture_interactive_tenant
AFTER INSERT OR UPDATE OR DELETE ON oauth_grant_tenants
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION invalidate_hosted_capture();

CREATE CONSTRAINT TRIGGER hosted_capture_email_human
AFTER INSERT OR UPDATE OF principal_id,project_grants,deployment_admin OR DELETE ON email_humans
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION invalidate_hosted_capture();

CREATE CONSTRAINT TRIGGER hosted_capture_tenant_membership
AFTER INSERT OR UPDATE OF tenant_id,human_id,role,project_scope,permissions,project_grants,revoked_at OR DELETE ON tenant_memberships
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION invalidate_hosted_capture();

CREATE CONSTRAINT TRIGGER hosted_capture_project_lifecycle
AFTER INSERT OR DELETE ON projects
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION invalidate_hosted_capture();

CREATE CONSTRAINT TRIGGER hosted_capture_project_policy
AFTER UPDATE OF id,tenant_id,ingestion_mode ON projects
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
WHEN (OLD.id IS DISTINCT FROM NEW.id OR OLD.tenant_id IS DISTINCT FROM NEW.tenant_id OR OLD.ingestion_mode IS DISTINCT FROM NEW.ingestion_mode)
EXECUTE FUNCTION invalidate_hosted_capture();

CREATE CONSTRAINT TRIGGER hosted_capture_tenant_policy
AFTER UPDATE OF id,ingestion_allowed,ingestion_monthly_events,ingestion_monthly_exceptions OR DELETE ON tenants
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION invalidate_hosted_capture();

CREATE CONSTRAINT TRIGGER hosted_capture_project_deletion
AFTER INSERT OR UPDATE OF project_id OR DELETE ON project_deletions
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION invalidate_hosted_capture();

CREATE CONSTRAINT TRIGGER hosted_capture_tenant_deletion
AFTER INSERT OR UPDATE OF tenant_id OR DELETE ON tenant_deletions
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION invalidate_hosted_capture();

CREATE CONSTRAINT TRIGGER hosted_capture_quarantine_insert
AFTER INSERT ON hosted_recovery_pending
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.quarantine_code IS NOT NULL)
EXECUTE FUNCTION invalidate_hosted_capture();

CREATE CONSTRAINT TRIGGER hosted_capture_quarantine_change
AFTER UPDATE OF quarantine_code ON hosted_recovery_pending
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN ((OLD.quarantine_code IS NULL) <> (NEW.quarantine_code IS NULL))
EXECUTE FUNCTION invalidate_hosted_capture();

CREATE CONSTRAINT TRIGGER hosted_capture_quarantine_delete
AFTER DELETE ON hosted_recovery_pending
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (OLD.quarantine_code IS NOT NULL)
EXECUTE FUNCTION invalidate_hosted_capture();

-- Rotate lazily on the first cookieless request of the new UTC day. Keep
-- lookup, rotation, and pruning under the existing cross-worker lock.
CREATE FUNCTION hosted_cookieless_key(key_day TEXT, candidate BYTEA) RETURNS BYTEA LANGUAGE plpgsql AS $$
DECLARE
 current_secret BYTEA;
BEGIN
 PERFORM pg_advisory_xact_lock(1886352211,3);
 IF EXISTS(SELECT 1 FROM shared_cookieless_keys WHERE day>key_day) THEN
  RETURN NULL;
 END IF;
 INSERT INTO shared_cookieless_keys(day,secret) VALUES(key_day,candidate) ON CONFLICT DO NOTHING;
 SELECT secret INTO current_secret FROM shared_cookieless_keys WHERE day=key_day;
 DELETE FROM shared_cookieless_keys WHERE day<key_day;
 RETURN current_secret;
END $$;
