# Current owner assignment 2026-11-29

WP00 architecture and WP01 source/identity/extraction were integrated in PRs 91 and 93.
The WP00 contract review includes compatibility with the real WP01 producer.
WP02 was integrated in PR 94 (c927446), WP03 in PR 95 (d51765d), and WP04
in PR 96 (39242835). The owner explicitly assigns **WP05 independent runtime,
installation/recovery and preserved read-only legacy presentation** next.
Preserve the reviewed detector and web contracts; CR-006 adds only the deployment
envelope and lifecycle. The manager's independent review continues.
Read `Pishkhan24_Project_Roadmap.md` and `docs/userid/MASTER_PLAN_FA.md`,
then the assigned work package. The UserID rebuild contracts live in
`contracts/userid/v3/`; schema, semantic validator and examples are one contract.

- WP05 may implement `userid_product/runtime`, bounded source/analysis/web/history
  scheduling, scoped Tasks, archive presentation, inventory, backup/restore and tests.
  Test and merge the reviewed result to main under the owner's authorization.
- WP06 is not automatically assigned. Actual server cutover follows a concrete,
  reviewed inventory/plan and the existing native/browser/recovery/capacity/restore
  gate below. Build and verify operational commands before asking for that
  final decision. No production operation has been executed by this assignment.
- Preserve current Compact runtime bytes/manifests and the existing detector/UI
  contracts. The preserved web remains independently available. Disposable
  p24_userid_test_* databases, synthetic workers/ports and scoped CI Tasks are
  authorized for verification; no production evidence/database deletion is authorized.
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
