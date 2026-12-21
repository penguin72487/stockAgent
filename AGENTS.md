# StockAgent

Reply in Traditional Chinese unless requested otherwise. The latest user-selected
scope and config govern the task. Topic contracts below apply to the behavior
being changed. Historical experiments, installed hardware and skills supply
evidence, not universal design constraints. Paths are repo-relative.

Use the [node roles and paper admission](docs/agents/runtime.md#node-roles-and-paper-admission)
for research and simulation. End each conversation with a ready-to-paste
next prompt grounded in verified progress, remaining work and current authority.

## Acceptance

- Inspect Git state before editing. Preserve unrelated and overlapping work.
  Use `rg` for discovery and `apply_patch` for manual edits. Destructive Git
  operations need explicit authorization. [Git](docs/agents/git.md) covers
  staged-content audit, generated/private files and recovery.
- Multi-step work must be resumable from the [task record](docs/agents/runtime.md#agent-workflow)
  with current scope, owner, evidence and next action. Validate through the
  affected entry point. Report remaining gaps separately from verified results.
- Use `source scripts/runtime_env.sh` and `run_fintech_python`. Expensive GPU
  work requires `run_fintech_python scripts/check_environment.py --require-cuda --strict`.
  Never silently fall back to CPU when `runner.require_cuda` is true.
- Keep observation availability, decision, eligibility, submission, fill and
  settlement distinct. Preserve original data, clocks, units, masks and receipts.
  Never fabricate executions or backdate evidence. Label research exceptions
  by ABI, separate from broker fills. Research does not authorize live orders.
- Reuse the authoritative collectors, account simulators, training lifecycle
  and publication paths. Preserve product-specific fees, taxes, funding,
  recurrent state, whole units, absorbing ruin and numerical stability.
  Version source, action and optimizer changes. Reject incompatible resume,
  isolate new results and refresh report identities when their meaning changes.
- Open research may compare any architecture or decision rule. Freeze data,
  cost, budget, stopping and selection criteria before fitting. Keep final
  tests out of selection. Compare complete workflows and preserve requested
  curves, validation, test and checkpoints. Distinguish proxy timing, strategy
  utility and deployment acceptance.
- Publication, delivery, restore, local readiness and public readback require
  separate evidence. Process activity or HTTP 200 alone proves none of them.
  Deletion requires inventory, dry run, verified exact recovery and reference
  checks under the [storage contract](docs/agents/storage.md#destructive-migration-and-retirement).

## Read by task

Use the affected sections, including cross-cutting contracts. For an old run,
apply its selected version. A topic link alone does not trigger a deployment,
full suite, transfer or GPU run.

| Scope | Authority |
|---|---|
| Environment, tests, supervisors, recovery | [Runtime](docs/agents/runtime.md) |
| Data placement, leases, cold copies | [Storage](docs/agents/storage.md) |
| Broker simulation, Discord, TAIFEX, public views | [Services](docs/agents/services.md) |
| Input timing, panel and provider ownership | [Data](docs/agents/data.md) · [TW rules](docs/agents/tw_public.md) |
| Actions, real costs, settlement and loss | [Execution](docs/agents/execution.md) |
| Split ownership, benchmarks, stitching | [Walk-forward](docs/agents/walk_forward.md) |
| Model and output policy, resume, DDP | [Models](docs/agents/models.md) · [Training](docs/agents/training.md) |
| Timing, compilation, memory | [Performance](docs/agents/performance.md) |
| Attribution, feature assessment, reports | [Explainability](docs/agents/explainability.md) |
| Named historical reproductions | [Transformer](docs/agents/transformer_reference.md) · [08:45 futures](docs/agents/futures_history.md) |

Keep new rules with their owning contract or dated evidence. A checkout must
remain usable without personal memory. Update personal memory only on request.
