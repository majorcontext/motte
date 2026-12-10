DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM small_bodies) THEN
        RAISE EXCEPTION 'small_bodies is not empty: its rows have no commit order, so drain them before this migration';
    END IF;
END
$$;
ALTER TABLE small_bodies ADD COLUMN seq bigint GENERATED ALWAYS AS IDENTITY;
DROP INDEX small_bodies_repo;
CREATE INDEX small_bodies_repo_seq ON small_bodies (repo, seq);
