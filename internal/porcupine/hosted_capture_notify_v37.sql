CREATE OR REPLACE FUNCTION invalidate_hosted_capture() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE next_version BIGINT;
BEGIN
 UPDATE hosted_capture_version SET version=version+1,changed_by=pg_current_xact_id()
 WHERE id=1 AND changed_by IS DISTINCT FROM pg_current_xact_id()
 RETURNING version INTO next_version;
 IF FOUND THEN
  PERFORM pg_notify('hosted_capture_changed',next_version::text);
 END IF;
 RETURN NULL;
END $$;

CREATE FUNCTION notify_hosted_cookieless_key() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 PERFORM pg_notify('hosted_capture_changed','cookieless');
 RETURN NULL;
END $$;

CREATE TRIGGER hosted_capture_cookieless_key AFTER INSERT ON shared_cookieless_keys
FOR EACH ROW EXECUTE FUNCTION notify_hosted_cookieless_key();
