# Current owner assignment 2026-11-28

WP00 architecture and WP01 source/identity/extraction were integrated in PRs 91 and 93.
The WP00 contract review includes compatibility with the real WP01 producer.
The owner's next request assigns **WP02 independent PostgreSQL storage** to this
conversation, including native tests and merge. The integrated WP00 review in
c68f306 is the current baseline; preserve its identity and feature policy v2.
Read `Pishkhan24_Project_Roadmap.md` and `docs/userid/MASTER_PLAN_FA.md`,
then the assigned work package. The UserID rebuild contracts live in
`contracts/userid/v2/`; schema, semantic validator and examples are one contract.

- WP02 may implement `userid_product/storage`, initial migrations, an explicit
  database CLI, native qualification and their tests/documentation. Coordinate
  the certified document manifest through CR-003 (contract p24-userid-2.1).
  Test and merge the reviewed result to main under the owner's authorization.
- WP03-WP06 are not automatically assigned. Do not implement detectors, UI,
  production collectors or deployment implicitly.
- Preserve the current Compact runtime bytes and its manifests in WP02.
  The current version must remain available for presentation. Do not start or
  stop collectors, change production DBs or deploy this phase. Disposable local
  p24_userid_test_* databases are authorized for native WP02 verification.
- New identity is metadata UserID, namespaced by source scope. Never put it in
  the legacy session_id field or manufacture an account from masked Session/IP.
- Missing identity, invalid/conflicting identity, and unknown guest/account kind
  are distinct. Preserve logical RequestID, late evidence, revisions and human
  feedback. Keep real evidence and configuration private.
- Use independent branches/worktrees and the shared contract change protocol.
  A merge is not a deployment. Report actual CI results and NOT_RUN separately.
- Current documents below apply to the preserved legacy Viewer/Compact scope;
  their historical Session-based phase does not redefine the new UserID design.

# Preserved legacy instructions

# Current Viewer phase override

Follow Pishkhan24_Project_Roadmap.md and VIEWER_README_FA.md. The current deliverable excludes detector, incident, collector and production cutover. Keep all evidence private, unknown semantics unknown, and guarded p24_design_* database. All native/browser tests not actually run MUST be NOT_RUN.

# Project execution rules

- Read the current roadmap, then only the assigned milestone/work package and relevant code/tests. Do not read archived checkpoints by default.
- Work toward the four milestone gates. Do not invent small checklist items, UI polish or documentation batches to substitute for collector integration, detectors, operator workflows or operational qualification.
- Default assignment is Luna Medium for bounded implementation against fixed contracts. Sol 6.1 Medium reviews architecture, identity/evidence meaning, detector design, transaction/concurrency changes and release gates. A model switch requires actual selection; do not claim it happened automatically.
- Continue authorized isolated development. A missing environment or contract blocks only affected work. Request one exact user action when genuinely necessary; otherwise continue unblocked work. Do not start collectors or modify production implicitly.
- Preserve authoritative Session continuity, logical RequestID counts, cross-window/late evidence, historical pins, causal cutoffs, separated outcomes, privacy and human state. Unknown semantics remain unknown. Keep existing database/namespace guards.
- Test changed behavior and concrete integration risks. Keep verbose logs outside model context; use compact machine results and reuse matching prior evidence for docs-only edits.
- Maintain the single current roadmap in place. No per-turn release/versioned Markdown copies or routine ZIPs. User-facing messages are needed for an actionable dependency, major milestone or final delivery; keep any platform-required progress signals minimal.
- Before cutover, require current native/browser/recovery/capacity results, preservation reconciliation, verified restore and explicit approval of the concrete plan. No evidence/database deletion is authorized.
