# Current owner assignment 2026-12-02

WP00 through WP05 and the first R01–R17 repairs were integrated in PRs 91–100.
The independent recheck accepted CR-011 on
bf170c4479c8899a0cb39d5611826e67e1a51312, but found historical rolling
censoring lowering the fitted baseline and stale actor membership in the
offline profiler. The owner authorizes CR-012 repairs, original evaluator
reproductions, full/projected fit parity, current-only population tests and
preparation of real accuracy candidates through bounded read-only exports.
The owner subsequently assigned completion of remaining offline WP06 work before final review. CR-013 adds concurrent capture/analysis/HTTP qualification and a reproduced source-lock timeout repair. The independent recheck of 757ada1 accepted CR-014 source-lock recovery and current-revision timing. CR-015 now assigns publication-fence conflict recovery in both source roles: known PUBLICATION_FENCE_CHANGED after rollback must restore the prior source attempt, preserve history coverage, and re-read current fences. Three real source failures and unknown crash attempts remain bounded. Run both original evaluator suites and permanent real-process regressions. Read MASTER_PLAN_FA 1.19 and CR-015. Keep real
capacity, labelled accuracy, eight-hour pilot and production operations separate
from synthetic/CI evidence. The existing presentation site and its temporary
local timeout adjustment are outside this branch; preserve legacy repository bytes.

- Implement and test in an independent branch; publish and merge after passing
  CI under the existing owner authorization. Keep the schema, validator, synthetic
  examples and producer/consumer changes together. Preserve legacy runtime bytes.
- WP06 offline qualification is assigned; real-data, labels and eight-hour pilot gates remain evidence-bound. Actual server cutover follows a concrete,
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
