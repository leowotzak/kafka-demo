-- One row per Wikipedia edit. Runs once, when the Postgres container starts
-- with an empty database.
CREATE TABLE edits (
    -- Wikimedia's event ID (meta.id). The primary key is what makes writes
    -- idempotent: a record delivered twice can't create a second row.
    event_id   TEXT PRIMARY KEY,
    wiki       TEXT        NOT NULL, -- e.g. en.wikipedia.org
    type       TEXT        NOT NULL, -- edit, new, log or categorize
    title      TEXT        NOT NULL,
    user_name  TEXT        NOT NULL,
    bot        BOOLEAN     NOT NULL,
    edited_at  TIMESTAMPTZ NOT NULL
);
