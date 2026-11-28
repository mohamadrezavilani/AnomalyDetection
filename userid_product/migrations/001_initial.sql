CREATE SCHEMA userid;

CREATE TABLE userid.instance (
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
    instance_id text NOT NULL,
    storage_version text NOT NULL,
    contract_version text NOT NULL,
    identity_policy_version text NOT NULL,
    feature_version text NOT NULL
);
CREATE TABLE userid.schema_migrations (
    version integer PRIMARY KEY CHECK(version > 0),
    sha256 text NOT NULL CHECK(sha256 ~ '^[a-f0-9]{64}$'),
    applied_at_ns bigint NOT NULL CHECK(applied_at_ns >= 0)
);
CREATE TABLE userid.sources (
    source_scope text PRIMARY KEY,
    start_ns bigint NOT NULL CHECK(start_ns >= 0 AND start_ns % 300000000000 = 0),
    next_ns bigint NOT NULL CHECK(next_ns >= start_ns AND next_ns % 300000000000 = 0),
    publication_epoch integer NOT NULL DEFAULT 0 CHECK(publication_epoch >= 0),
    source_epoch integer NOT NULL DEFAULT 0 CHECK(source_epoch >= 0),
    reference_epoch integer NOT NULL DEFAULT 0 CHECK(reference_epoch >= 0),
    pending_wait_windows integer NOT NULL CHECK(pending_wait_windows BETWEEN 1 AND 24),
    overlap_windows integer NOT NULL CHECK(overlap_windows BETWEEN 0 AND 6),
    extractor_version text NOT NULL,
    contract_version text NOT NULL,
    feature_version text NOT NULL,
    identity_policy_version text NOT NULL
);
CREATE TABLE userid.windows (
    source_scope text NOT NULL REFERENCES userid.sources,
    start_ns bigint NOT NULL CHECK(start_ns >= 0 AND start_ns % 300000000000 = 0),
    end_ns bigint NOT NULL CHECK(end_ns = start_ns + 300000000000),
    certificate jsonb NOT NULL,
    document_digest text NOT NULL,
    quarantine jsonb NOT NULL,
    capture_revision integer NOT NULL CHECK(capture_revision > 0),
    revision integer NOT NULL DEFAULT 0 CHECK(revision >= 0),
    dirty_version bigint NOT NULL DEFAULT 0 CHECK(dirty_version >= 0),
    acked_version bigint NOT NULL DEFAULT 0 CHECK(acked_version BETWEEN 0 AND dirty_version),
    published_at_ns bigint NOT NULL,
    PRIMARY KEY(source_scope, start_ns)
);
CREATE INDEX userid_work_ready ON userid.windows(source_scope, start_ns)
    WHERE dirty_version > acked_version;
CREATE TABLE userid.window_history (
    source_scope text NOT NULL,
    start_ns bigint NOT NULL,
    capture_revision integer NOT NULL,
    certificate jsonb NOT NULL,
    published_at_ns bigint NOT NULL,
    PRIMARY KEY(source_scope, start_ns, capture_revision),
    FOREIGN KEY(source_scope, start_ns) REFERENCES userid.windows
);
CREATE TABLE userid.source_documents (
    source_scope text NOT NULL,
    window_ns bigint NOT NULL,
    document_key text NOT NULL CHECK(document_key ~ '^[a-f0-9]{64}$'),
    content_hash text NOT NULL CHECK(content_hash ~ '^[a-f0-9]{64}$'),
    PRIMARY KEY(source_scope, document_key),
    FOREIGN KEY(source_scope, window_ns) REFERENCES userid.windows(source_scope, start_ns)
);
CREATE INDEX userid_documents_window ON userid.source_documents(source_scope, window_ns, document_key);
CREATE TABLE userid.request_fragments (
    source_scope text NOT NULL,
    window_ns bigint NOT NULL,
    request_id text NOT NULL CHECK(request_id ~ '^[a-f0-9]{32}$'),
    fragment_hash text NOT NULL,
    PRIMARY KEY(source_scope, window_ns, request_id),
    FOREIGN KEY(source_scope, window_ns) REFERENCES userid.windows(source_scope, start_ns)
);
CREATE TABLE userid.requests (
    source_scope text NOT NULL REFERENCES userid.sources,
    request_id text NOT NULL CHECK(request_id ~ '^[a-f0-9]{32}$'),
    behavior_key text NOT NULL CHECK(behavior_key ~ '^[a-f0-9]{64}$'),
    state json,
    state_hash text NOT NULL,
    behavior_hash text NOT NULL,
    revision integer NOT NULL CHECK(revision > 0),
    logical_window_ns bigint NOT NULL,
    first_window_ns bigint NOT NULL,
    deadline_ns bigint NOT NULL,
    lifecycle text NOT NULL CHECK(lifecycle IN ('OPEN', 'SEALED', 'EXPIRED')),
    PRIMARY KEY(source_scope, request_id),
    UNIQUE(source_scope, behavior_key),
    CHECK(deadline_ns > first_window_ns),
    CHECK((lifecycle = 'OPEN') = (state IS NOT NULL)),
    FOREIGN KEY(source_scope, logical_window_ns) REFERENCES userid.windows(source_scope, start_ns)
);
CREATE INDEX userid_requests_due ON userid.requests(source_scope, deadline_ns, request_id)
    WHERE lifecycle = 'OPEN';
CREATE INDEX userid_requests_window ON userid.requests(source_scope, logical_window_ns, behavior_key);
CREATE TABLE userid.behaviors (
    source_scope text NOT NULL,
    behavior_key text NOT NULL,
    body json NOT NULL,
    actor_key text,
    occurred_at_ns bigint,
    PRIMARY KEY(source_scope, behavior_key),
    FOREIGN KEY(source_scope, behavior_key) REFERENCES userid.requests(source_scope, behavior_key)
);
CREATE INDEX userid_actor_time ON userid.behaviors(source_scope, actor_key, occurred_at_ns, behavior_key)
    WHERE actor_key IS NOT NULL;
CREATE TABLE userid.behavior_history (
    source_scope text NOT NULL,
    behavior_key text NOT NULL,
    revision integer NOT NULL,
    body json NOT NULL,
    recorded_at_ns bigint NOT NULL,
    PRIMARY KEY(source_scope, behavior_key, revision),
    FOREIGN KEY(source_scope, behavior_key) REFERENCES userid.behaviors
);
CREATE TABLE userid.late_evidence (
    source_scope text NOT NULL,
    window_ns bigint NOT NULL,
    request_id text NOT NULL,
    fragment_hash text NOT NULL,
    reason text NOT NULL CHECK(reason = 'REQUEST_HORIZON_CLOSED'),
    detected_at_ns bigint NOT NULL,
    PRIMARY KEY(source_scope, window_ns, request_id, fragment_hash),
    FOREIGN KEY(source_scope, window_ns) REFERENCES userid.windows(source_scope, start_ns)
);
CREATE TABLE userid.late_windows (
    source_scope text NOT NULL,
    window_ns bigint NOT NULL,
    document_digest text NOT NULL,
    source_records bigint NOT NULL,
    detected_at_ns bigint NOT NULL,
    PRIMARY KEY(source_scope, window_ns, document_digest),
    FOREIGN KEY(source_scope, window_ns) REFERENCES userid.windows(source_scope, start_ns)
);
CREATE TABLE userid.behavior_changes (
    source_scope text NOT NULL,
    behavior_key text NOT NULL,
    revision integer NOT NULL,
    old_actor_key text,
    new_actor_key text,
    old_actor_eligible boolean NOT NULL,
    new_actor_eligible boolean NOT NULL,
    old_window_ns bigint,
    new_window_ns bigint NOT NULL,
    PRIMARY KEY(source_scope, behavior_key, revision),
    FOREIGN KEY(source_scope, behavior_key, revision) REFERENCES userid.behavior_history
);
CREATE TABLE userid.analysis_windows (
    source_scope text NOT NULL,
    start_ns bigint NOT NULL,
    revision integer NOT NULL CHECK(revision > 0),
    summary_revision integer NOT NULL CHECK(summary_revision > 0),
    summary_hash text NOT NULL,
    summary json NOT NULL,
    summary_version text NOT NULL,
    model_version text NOT NULL,
    source_epoch integer NOT NULL,
    reference_epoch integer NOT NULL,
    source_window_revision integer NOT NULL,
    analyzed_at_ns bigint NOT NULL,
    PRIMARY KEY(source_scope, start_ns),
    FOREIGN KEY(source_scope, start_ns) REFERENCES userid.windows
);
CREATE TABLE userid.analysis_history (
    source_scope text NOT NULL,
    start_ns bigint NOT NULL,
    revision integer NOT NULL,
    body json NOT NULL,
    PRIMARY KEY(source_scope, start_ns, revision),
    FOREIGN KEY(source_scope, start_ns) REFERENCES userid.analysis_windows
);
CREATE TABLE userid.analysis_dependencies (
    source_scope text NOT NULL,
    consumer_window_ns bigint NOT NULL,
    reference_window_ns bigint NOT NULL,
    summary_revision integer,
    PRIMARY KEY(source_scope, consumer_window_ns, reference_window_ns),
    CHECK(reference_window_ns < consumer_window_ns),
    FOREIGN KEY(source_scope, consumer_window_ns) REFERENCES userid.windows,
    FOREIGN KEY(source_scope, reference_window_ns) REFERENCES userid.windows
);
CREATE INDEX userid_reverse_dependencies ON userid.analysis_dependencies(source_scope, reference_window_ns, consumer_window_ns);
CREATE TABLE userid.findings (
    source_scope text NOT NULL,
    finding_key text NOT NULL,
    window_ns bigint NOT NULL,
    revision integer NOT NULL,
    content_hash text NOT NULL,
    body json NOT NULL,
    is_current boolean NOT NULL,
    PRIMARY KEY(source_scope, finding_key),
    FOREIGN KEY(source_scope, window_ns) REFERENCES userid.windows(source_scope, start_ns)
);
CREATE INDEX userid_findings_window ON userid.findings(source_scope, window_ns, finding_key) WHERE is_current;
CREATE TABLE userid.finding_history (
    source_scope text NOT NULL,
    finding_key text NOT NULL,
    revision integer NOT NULL,
    body json NOT NULL,
    PRIMARY KEY(source_scope, finding_key, revision),
    FOREIGN KEY(source_scope, finding_key) REFERENCES userid.findings
);
CREATE TABLE userid.feedback (
    feedback_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_scope text NOT NULL,
    finding_key text NOT NULL,
    finding_revision integer NOT NULL,
    verdict text NOT NULL CHECK(verdict IN ('CONFIRMED', 'DISMISSED', 'NEEDS_REVIEW')),
    note text NOT NULL CHECK(length(note) <= 4000),
    reviewer text NOT NULL CHECK(length(reviewer) BETWEEN 1 AND 128),
    recorded_at_ns bigint NOT NULL,
    FOREIGN KEY(source_scope, finding_key, finding_revision) REFERENCES userid.finding_history(source_scope, finding_key, revision)
);
CREATE INDEX userid_feedback_finding ON userid.feedback(source_scope, finding_key, feedback_id);
