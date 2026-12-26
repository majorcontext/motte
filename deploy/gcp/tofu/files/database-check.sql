DO $$
BEGIN
  IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'motte' AND (rolcreatedb OR rolcreaterole)) THEN
    ALTER ROLE motte NOCREATEDB NOCREATEROLE;
  END IF;
  IF EXISTS (
    SELECT FROM pg_roles
    WHERE pg_has_role('motte', oid, 'MEMBER')
      AND (rolname = 'cloudsqlsuperuser' OR rolsuper OR rolcreatedb OR rolcreaterole)
  ) THEN
    RAISE EXCEPTION 'the user motte is an administrator of the instance';
  END IF;
  IF NOT has_schema_privilege('motte', 'public', 'CREATE') THEN
    RAISE EXCEPTION 'the user motte cannot make tables: give it the role motte_app';
  END IF;
END
$$;
