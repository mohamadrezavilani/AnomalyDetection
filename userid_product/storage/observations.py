"""Durable observation after a commit; never infer a missing success receipt."""
import time


def record(repository,source_scope,starts,*,analysis_revision=0):
    at=time.time_ns()
    try:
        with repository.transaction():
            repository.database.guard()
            for start,revision in starts:
                repository.conn.execute("""INSERT INTO userid.commit_observations
                    VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                    (source_scope,start,revision,"ANALYSIS" if analysis_revision else "PUBLICATION",analysis_revision,at))
        return at
    except Exception:
        # The product commit has already succeeded. Retrying it as a failed
        # transaction would lie about its ACK. Status reports absent receipts.
        return None
