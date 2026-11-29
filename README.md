# Pishkhan24 AnomalyDetection

The active project is an independent **UserID-based rebuild**. The existing
Compact product remains the legacy presentation version; its code, models,
data and operational runbook are retained. No automatic migration or production
activation is introduced by these development packages.

Start with the [current roadmap](Pishkhan24_Project_Roadmap.md) and the
[shared master plan](docs/userid/MASTER_PLAN_FA.md). WP00 architecture was merged
first; WP01 now supplies an independent offline source/identity/extraction path.
WP02 supplies guarded independent PostgreSQL storage. WP03 supplies causal
UserID analysis and atomic publication of summaries, findings and health.
WP04 supplies an independent Persian web UI, versioned HTTP API and atomic case
read projection. WP05 deployment and WP06 acceptance remain separate; importing
starts no service or connection.

| Read | Purpose |
|---|---|
| [Architecture audit](docs/userid/ARCHITECTURE_FA.md) | Existing dependencies, new module boundaries and lifecycle |
| [Data contracts](docs/userid/DATA_CONTRACT_FA.md) | UserID meaning, precision, versioning and integration DTOs |
| [Coordination](docs/userid/COORDINATION_FA.md) | Ownership, decisions, integration order and handoff |
| [WP01 implementation and handoff](docs/userid/EXTRACTION_FA.md) | Source completeness, identity, replay, budgets and WP02 interface |
| [WP02 storage and handoff](docs/userid/STORAGE_FA.md) | Migration, publication/recovery, revisions, retention and the WP03 interface |
| [WP03 detectors and handoff](docs/userid/DETECTORS_FA.md) | Methods, evidence, readiness, budgets, retention and qualification |
| [WP04 web and handoff](docs/userid/WEB_FA.md) | HTTP contract, indexed cases, pinned witnesses, feedback and browser checks |
| [WP05 operations](docs/userid/OPERATIONS_FA.md) | Independent runtime, scoped Tasks, archive presentation, explicit cutover and verified restore |
| [30-criterion mapping](docs/userid/CRITERIA_STATUS.csv) | Historical criteria mapped to explicit UserID semantics and limits |
| [JSON schema](contracts/userid/v3/schema.json) | Normalized boundary structure |
| [Synthetic examples](contracts/userid/v3/examples.json) | Shared fixtures without private captures |
| [Legacy Compact runbook](compact_product/README_FA.md) | Existing installation and its historical behavior |

The new web will use port **5022** and an independent database. The old web
keeps its current presentation port. Stopping its writers, making archive
presentation independent of freshness, and deploying either installation are
WP05 work, not effects of this commit.

Contract conformance checks:

```text
python -m pip install -r requirements-userid-web.txt
python -B -m unittest -v tests.test_userid_contracts tests.test_userid_extraction tests.test_userid_storage_contracts tests.test_userid_analysis tests.test_userid_web
python -B -m contracts.userid.validate
```

The validator performs no network or database initialization. WP01 provides pure
source adapters and an explicit offline replay command; it starts no collector.
Native PostgreSQL storage tests require an explicit isolated p24_userid_test_*
database; missing configuration is an error, not a successful skip. See the WP02
handoff. Detectors are implemented in WP03; the web factory is implemented in WP04; WP05 supplies the independent runtime and preserved archive; production cutover remains explicitly gated.
The existing Compact manifest is checked separately with
`python -B -m compact_product version`.
