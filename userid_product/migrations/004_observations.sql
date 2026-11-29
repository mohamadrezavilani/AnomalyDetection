-- Observable post-commit receipts. Missing receipt means unknown latency.
CREATE TABLE userid.commit_observations (
    source_scope text NOT NULL,
    start_ns bigint NOT NULL,
    window_revision integer NOT NULL,
    kind text NOT NULL CHECK(kind IN ('PUBLICATION','ANALYSIS')),
    analysis_revision integer NOT NULL,
    observed_at_ns bigint NOT NULL,
    PRIMARY KEY(source_scope,start_ns,window_revision,kind,analysis_revision),
    FOREIGN KEY(source_scope,start_ns) REFERENCES userid.windows,
    CHECK((kind='PUBLICATION' AND analysis_revision=0) OR (kind='ANALYSIS' AND analysis_revision>0))
);
CREATE INDEX userid_observed_recent ON userid.commit_observations(source_scope,kind,observed_at_ns DESC);
ALTER TABLE userid.case_projection_windows ADD COLUMN projection_version integer NOT NULL DEFAULT 1;
ALTER TABLE userid.windows ADD COLUMN dirty_since_ns bigint;
