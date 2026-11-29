DO $$
DECLARE
    constraint_name text;
BEGIN
    SELECT conname INTO constraint_name
    FROM pg_constraint
    WHERE conrelid = 'events'::regclass
      AND contype = 'c'
      AND pg_get_constraintdef(oid) LIKE '%octet_length(payload)%';
    IF constraint_name IS NOT NULL THEN
        EXECUTE format('ALTER TABLE events DROP CONSTRAINT %I', constraint_name);
    END IF;
END
$$;

ALTER TABLE events ADD CONSTRAINT events_payload_size CHECK (octet_length(payload) <= 10485760);
