-- Items a job was processing when the inference worker died, and did not
-- finish. The next job for the same model runs them last, so files that crash
-- the model cannot keep it from the rest of the library.
CREATE TABLE worker_deaths (
    item_id   INTEGER NOT NULL REFERENCES items(id)   ON DELETE CASCADE,
    setter_id INTEGER NOT NULL REFERENCES setters(id) ON DELETE CASCADE,
    -- How often it happened.
    deaths    INTEGER NOT NULL,
    PRIMARY KEY (item_id, setter_id)
) WITHOUT ROWID;
CREATE INDEX idx_worker_deaths_setter ON worker_deaths(setter_id);
