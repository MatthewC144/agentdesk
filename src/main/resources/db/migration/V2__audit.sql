CREATE TABLE ad_audit (
    run_id text PRIMARY KEY REFERENCES ad_run(run_id) ON DELETE CASCADE,
    due_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    checked_at timestamptz,
    status text CHECK (status IN ('VALID', 'INVALID', 'ERROR')),
    checked_cursor integer,
    generation bigint NOT NULL DEFAULT 0
);

CREATE INDEX ad_audit_due ON ad_audit (due_at, run_id);
CREATE INDEX ad_audit_latest ON ad_audit (checked_at DESC, run_id) WHERE checked_at IS NOT NULL;

CREATE FUNCTION ad_schedule_run() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO ad_audit(run_id) VALUES (NEW.run_id);
    RETURN NEW;
END
$$;

CREATE TRIGGER ad_run_created AFTER INSERT ON ad_run
    FOR EACH ROW EXECUTE FUNCTION ad_schedule_run();

INSERT INTO ad_audit(run_id) SELECT run_id FROM ad_run;
