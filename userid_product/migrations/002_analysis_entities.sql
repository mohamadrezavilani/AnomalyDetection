-- Immutable per-analysis summary shards. Window manifest binds all row hashes.
CREATE TABLE userid.analysis_entities (
    source_scope text NOT NULL,
    start_ns bigint NOT NULL,
    entity_id text NOT NULL CHECK (length(entity_id) BETWEEN 3 AND 200),
    summary_revision integer NOT NULL CHECK (summary_revision > 0),
    body json NOT NULL,
    body_hash text NOT NULL CHECK (body_hash ~ '^[a-f0-9]{64}$'),
    PRIMARY KEY (source_scope,start_ns,entity_id),
    FOREIGN KEY (source_scope,start_ns) REFERENCES userid.analysis_windows(source_scope,start_ns)
);

CREATE TABLE userid.analysis_entity_history (
    source_scope text NOT NULL,
    start_ns bigint NOT NULL,
    summary_revision integer NOT NULL CHECK (summary_revision > 0),
    entity_id text NOT NULL,
    body json NOT NULL,
    body_hash text NOT NULL CHECK (body_hash ~ '^[a-f0-9]{64}$'),
    PRIMARY KEY (source_scope,start_ns,summary_revision,entity_id),
    FOREIGN KEY (source_scope,start_ns) REFERENCES userid.analysis_windows(source_scope,start_ns)
);
