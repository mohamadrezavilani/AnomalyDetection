"""Bind a completed computation to its actual input and complete output bundle."""
from compact_behavior.extract import digest
from userid_product.storage.analysis import behavior_manifest,reference_fingerprint


def input_digest(work):
    # Derive from the actual input, never copy a caller-supplied manifest.
    # Scheduler versions and global epochs are deliberately not semantic input.
    from userid_product.storage.projection import seal
    return digest(["userid-analysis-input-1",work.source_scope,work.start_ns,work.end_ns,
        work.model_version,work.summary_version,work.source_window_revision,work.capture_revision,
        work.source_window,work.quarantined_records,behavior_manifest(work.behaviors),reference_fingerprint(work),
        seal(work) if work.projection_digest is not None else None])


def certificate(work,summary,entities,findings):
    return dict(version="userid-analysis-receipt-1",input_sha256=input_digest(work),
        summary_sha256=digest({k:v for k,v in summary.items() if k!="analysis_receipt"}),
        entities_sha256=digest(entities),findings_sha256=digest([{k:v for k,v in f.items()
            if k not in ("analyzed_at_ns","source_epoch","reference_epoch")} for f in findings]))
