-- Additive, rebuildable projections. No detector/baseline/version relabeling.
CREATE TABLE userid.read_epochs (
    source_scope text PRIMARY KEY REFERENCES userid.sources,
    epoch bigint NOT NULL CHECK (epoch >= 0)
);
CREATE TABLE userid.case_index (
    source_scope text NOT NULL,
    case_key text NOT NULL CHECK (case_key ~ '^[a-f0-9]{64}$'),
    window_ns bigint NOT NULL,
    entity_type text NOT NULL CHECK (entity_type IN ('ACTOR','SERVICE','NETWORK')),
    entity_key text NOT NULL,
    actor_key text,
    model_version text NOT NULL,
    analysis_revision integer NOT NULL,
    current_count integer NOT NULL CHECK (current_count >= 0),
    total_count integer NOT NULL CHECK (total_count > 0),
    confirmed_count integer NOT NULL CHECK (confirmed_count >= 0),
    dismissed_count integer NOT NULL CHECK (dismissed_count >= 0),
    review_state text NOT NULL CHECK (review_state IN ('ACTIVE','ACKNOWLEDGED','RESOLVED','ARCHIVED')),
    preview json NOT NULL,
    identity json NOT NULL,
    services text[] NOT NULL,
    updated_at_ns bigint NOT NULL,
    PRIMARY KEY (source_scope,case_key),
    FOREIGN KEY (source_scope,window_ns) REFERENCES userid.analysis_windows(source_scope,start_ns),
    CHECK (confirmed_count+dismissed_count <= current_count)
);
CREATE INDEX userid_cases_time ON userid.case_index(source_scope,window_ns DESC,case_key DESC);
CREATE INDEX userid_cases_review ON userid.case_index(source_scope,review_state,window_ns DESC,case_key DESC);
CREATE INDEX userid_cases_actor ON userid.case_index(source_scope,actor_key,window_ns DESC,case_key DESC)
    WHERE actor_key IS NOT NULL;
CREATE TABLE userid.case_findings (
    source_scope text NOT NULL,
    case_key text NOT NULL,
    finding_key text NOT NULL,
    PRIMARY KEY (source_scope,case_key,finding_key),
    UNIQUE (source_scope,finding_key),
    FOREIGN KEY (source_scope,case_key) REFERENCES userid.case_index,
    FOREIGN KEY (source_scope,finding_key) REFERENCES userid.findings
);
CREATE TABLE userid.case_services (
    source_scope text NOT NULL,
    service_key text NOT NULL,
    window_ns bigint NOT NULL,
    case_key text NOT NULL,
    PRIMARY KEY (source_scope,service_key,window_ns,case_key),
    FOREIGN KEY (source_scope,case_key) REFERENCES userid.case_index
);
CREATE TABLE userid.case_projection_windows (
    source_scope text NOT NULL,
    window_ns bigint NOT NULL,
    analysis_revision integer NOT NULL,
    PRIMARY KEY (source_scope,window_ns),
    FOREIGN KEY (source_scope,window_ns) REFERENCES userid.analysis_windows(source_scope,start_ns)
);
CREATE INDEX userid_all_findings_window ON userid.findings(source_scope,window_ns,finding_key);
CREATE INDEX userid_feedback_pin ON userid.feedback(source_scope,finding_key,finding_revision,feedback_id DESC);
CREATE TABLE userid.review_submissions (
    source_scope text NOT NULL REFERENCES userid.sources,
    submission_id text NOT NULL CHECK (submission_id ~ '^[a-f0-9]{32}$'),
    content_hash text NOT NULL CHECK (content_hash ~ '^[a-f0-9]{64}$'),
    feedback_id bigint NOT NULL REFERENCES userid.feedback,
    PRIMARY KEY (source_scope,submission_id)
);
