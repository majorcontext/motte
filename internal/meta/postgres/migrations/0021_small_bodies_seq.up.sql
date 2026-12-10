ALTER TABLE small_bodies ADD COLUMN seq bigint GENERATED ALWAYS AS IDENTITY;
DROP INDEX small_bodies_repo;
CREATE INDEX small_bodies_repo_seq ON small_bodies (repo, seq);
