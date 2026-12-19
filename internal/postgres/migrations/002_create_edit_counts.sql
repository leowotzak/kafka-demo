-- State for cmd/counter: edits per wiki per minute.

-- Event IDs the counter has already counted. Checked in the same transaction
-- that updates edit_counts, so a record delivered twice is counted once.
CREATE TABLE counted_edits (
    event_id   TEXT PRIMARY KEY,
    counted_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per wiki per minute of edit time (meta.dt, not arrival time).
CREATE TABLE edit_counts (
    wiki   TEXT        NOT NULL,
    minute TIMESTAMPTZ NOT NULL, -- start of the minute, e.g. 10:42:00
    edits  INTEGER     NOT NULL,
    PRIMARY KEY (wiki, minute)
);

---- create above / drop below ----

DROP TABLE edit_counts;
DROP TABLE counted_edits;
