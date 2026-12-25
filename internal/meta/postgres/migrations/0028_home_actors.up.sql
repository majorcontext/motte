ALTER TABLE workspaces ADD COLUMN creator text NOT NULL DEFAULT '';
CREATE TABLE home_actors (
    id text PRIMARY KEY,
    home text NOT NULL,
    creator text NOT NULL,
    workspace text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (home, creator, workspace)
);
