DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'motte_app') THEN
    CREATE ROLE motte_app NOLOGIN;
  END IF;
END
$$;
GRANT USAGE, CREATE ON SCHEMA public TO motte_app;
