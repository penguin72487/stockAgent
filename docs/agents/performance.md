# Full-workflow performance and measured observations

## Numerical and optimizer experiments

Declare the timed boundary, comparator, resource budget and tolerance. At
fixed inputs and actions, preserve trade legality, integer quantities, fees,
funding, marks, settlement, masks, carried balances and absorbing default.
Check continuous values and useful finite gradients against a reference,
including zero activity, binding capacity, sign reversal and ruin. An
intentional numerical or gradient experiment gets a new identity and
compatible artifact root. Its learned trades can differ from the comparator.
Never transfer incompatible optimizer state.

## Remote node selection

Choose against the effective CPU affinity and cgroup limits, memory and I/O
pressure, GPU model, VRAM, runtime, prior leases and active processes.
Measure the requested workload on the actual node. Preserve verification,
outputs and operator time. Record peak memory, CPU time and retries. Samples
on another host or shape are starting points. Use the enrolled launcher and
GPU preflight. See [remote builds](../remote_build_workflow.md).

## Penguin paper simulation

Compare on the [simulation host](runtime.md#node-roles-and-paper-admission)
under the intended service load. Keep three measurements distinct.

- `scripts/switch_tw_day_trade_strategy.py status` reads the recorded operation.
  A fresh process should not load replay, data collection or account execution.
  Verify byte-identical output and rejection of invalid options.
- For durable publication, use an isolated, ACK-matched copy of the paper
  state with [the existing benchmark](../../scripts/benchmark_day_trade_persistence.py).
  Compare `--ledger-codec` and `--mode-snapshots` in separate runs. Record
  first writes, reuse, CPU and slower samples alongside medians. Require
  equal decoded results, file and directory sync, commit ACK and applicable
  recovery checks. Do not conflate a smaller manifest with fewer total bytes.
- For operating latency, match the original session, account set and signal
  revisions to [engine and browser evidence](services.md#tw-day-trade-engine-responsiveness).
  Missing observations remain unverified. Neither timing above proves opening
  execution latency or authority to replace the active writer.

## Epoch-Level Timing And Throughput

- New searches should identify which computations the training entry actually
  shares. A frozen scorer's delta buffer cannot stand in for trainable RMS or
  backward. For causal windows, compare rolling differences to direct sums on
  masked prefixes. Time the complete final-fold workflow with independent
  ledgers, reload, source checks, slow samples and CPU cost. The
  [inventory study](../rsi_inventory_2026-12-21.md) separates shared decoding
  from source verification and account parallelism.
- Match fold, observations, cost, updates, precision, batch and required
  validation, test, curves, plots and checkpoints. Disclose intentional axes.
  Use the selected fold for speed probes, the final fold for current TW
  research unless explicitly changed.
- Pair `epoch_curve.jsonl` with `epoch_workflow_timing.jsonl`. Prefer
  `complete_epoch_wall_s_max_rank` across ranks, including lifecycle and
  plotting. Keep cold start, warm samples from epoch 3, slow tails, failed
  attempts and complete wall time through final plot flush and replay.
  Distinguish convergence speed from time per update. Compare repeated
  finalists in balanced order. Report uncertainty when ranges overlap.
- Attribute time across input preparation, transfer, compute, accounting,
  gradients, synchronization, evaluation and persistence. A faster component,
  GPU utilization or VRAM occupancy cannot establish a hardware bound.
  Identify the remaining measured limit and any untested path.
- The TW day-trade ablation runner gives each sequential variant the full
  within-fold GPU and thread allocation. Show only its actual running case.
  Preserve DDP collective order, date-weighted gradients, T+2 state, FIFO
  continuity, collateral and authoritative integer forward values. Results
  spanning a rank rendezvous need evidence from every participating rank.
- Use the [measured executor notes](performance_evidence.md) for a matching
  replay, runtime compatibility or named optimization. No architecture,
  kernel, preset batch, compile or cache policy is required for an open study.
