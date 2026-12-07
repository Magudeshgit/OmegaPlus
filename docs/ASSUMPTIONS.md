# OmegaPlus Assumptions & Specification Ledger

Statuses: `PAPER`, `SCALA-REF` (cite reference file), `ASSUMPTION`, `DEVIATION`, `TBD`.

| ID | Item | Status | Value / Note |
|---|---|---|---|
| A01 | Decision time model | PAPER §4 | `t_decision = t_job + t_task * unscheduled_tasks` (`CoreClusterSimulation.scala:612-617`) |
| A02 | Default `t_job`, `t_task` | PAPER §4 | `t_job = 0.1 s`, `t_task = 0.005 s` (`Simulation.scala:381-384`) |
| A03 | Job wait time definition | PAPER §4 | `first_attempt_start - submit_time` (`CoreClusterSimulation.scala:1011-1013`) |
| A04 | Scheduler busyness | PAPER §4 | `(busy_time) / bucket_length` (`ExperimentRunner.scala:438-450`) |
| A05 | Conflict fraction | PAPER §4 + SCALA-REF | Scala: `num_failed_txns / num_successful_txns` (`generate-plots-from-protobuff.py:490-494`); §9.2 also tracks per-fully-scheduled-job conflicted txns |
| A06 | Job wait SLO | PAPER §4 | `30.0 s` |
| A07 | Max scheduling attempts | PAPER §4 | `1,000` attempts then abandon (Scala also checks `>100` with `0` placed, `OmegaSimulation.scala:262-264`; we follow paper `1,000` per PLAN §5) |
| A08 | Initial cell utilization | PAPER §4 | `≈ 60%` (`Simulation.scala:391`, `prefillCpuLimits = 0.6`) |
| A09 | Machines & placement | PAPER Table 2 | Homogeneous machines; randomized first-fit (`CoreClusterSimulation.scala:485-549`); constraints ignored |
| A10 | Workload split | PAPER §2.1 | Batch vs service: >80% jobs batch; 55–80% resource-seconds service; service runs longer with fewer tasks |
| A11 | Simulated duration | DEVIATION | Paper: 7 simulated days (1 day Mesos; `Simulation.scala:220`); ours: shorter `demo`/`full` profiles per `docs/BENCH.md` |
| A12 | Metric buckets | DEVIATION | Paper: daily medians + MAD; ours: `bucket_seconds` (`900–1800 s`, default `900 s` for `demo` => `>= 6` buckets; `3600 s` for `full`) |
| A13 | Machine capacity | ASSUMPTION | Fallback `16 cores / 64 GB` per PLAN §5 (Scala `Workloads.scala:41-43` uses fabricated example `4 cores / 16 GB`; no real A/B/C configs in repo) |
| A14 | Fits-nowhere retry behaviour | SCALA-REF | When 0 tasks fit on local view, submit no transaction, credit `t_decision` to `capacity_work` (§9.1), and backoff `1.0 s` before re-enqueue (`OmegaSimulation.scala:250-281`) |
| A15 | Partial/conflict retry queue | PLAN §7.3 | Requeue at front of scheduler queue when unplaced tasks remain after commit (`OmegaSimulation.scala:279` uses 1 s delay + back enqueue; PLAN §7.3 front requeue used for partial commits) |
| A16 | Cluster A/B/C distributions | ASSUMPTION | Empirical traces absent from Scala repo (`cluster-scheduler-simulator/README.md:63`); M2 fits parametric distributions to Paper Figs. 2–4 & §4.3 |
| A17 | Residual lifetimes (initial) | ASSUMPTION | Sampled from task-duration distribution (uniform residual) |
| A18 | Authoritative sync latency | ASSUMPTION | `0.0 s` (instantaneous, matching `OmegaSimulation.scala:308-311`) |
| A19 | Gang rollback `seq` handling | DEVIATION | Rejected gang txns roll back `free_*` and do not increment master `seq` (fixes Scala `CoreClusterSimulation.scala:877-884` `unApply` bug) |
| A20 | Event horizon boundary | ASSUMPTION | `EventEngine.run(until)` stops before popping events with `t > until` (cleaner than Scala `Simulator.scala:104` popping one post-horizon item) |
| A21 | RNG SeedSequence encoding | ASSUMPTION | `SeedSequence([master_seed, op_type_id, sched_key, job_key, attempt_no, sub_index])` with fixed integer maps (`core/rng.py`, no Python `hash()`) |
| A22 | Gossip & repair cost defaults | ASSUMPTION | PLAN §7.6 defaults (`k=3`, `fanout=2`, `gossip_interval=0.1 s`, `ttl=6`, `latency_median=0.002 s`, `sigma=0.5`, `loss_prob=0`, `repair_alpha=1.0`, `release_notify_latency=0`) |
| A23 | Same-time event priority | ASSUMPTION | PLAN §7.0: `0 TASK_END` → `1 COMMIT` → `2 GOSSIP_DELIVER` → `3 JOB_ARRIVAL` → `4 GOSSIP_SEND` → `5 SYNC_PERIODIC` → `9 METRICS_BUCKET`, tie-broken by `(source_id, per_source_counter)` |
| A24 | Work accounting refinements | PLAN §9.1 | Productive `t_job` = first attempt with `>=1` accepted claim (even if `after_conflict`/`after_abort`); all other attempts' `t_job` follow trigger; aborted attempts' elapsed time → `reaction_waste` |
| A25 | Gossip mutation boundary | PLAN §7.2, §7.6 | Gossip may mutate ONLY a scheduler's own `view` and own `tentative` claims; never master `CellState`, commit/validation logic, `txn_base`, or core/placement RNG substreams |
| A26 | Batch scheduler load balance | PAPER §4.3 + PLAN M2 | `job_id % N_batch` (Scala `CoreClusterSimulation.scala:247-256` uses round-robin) |
| A27 | `slot_aware` repair timing | DEVIATION/ASSUMPTION | Sequential task-slot timing (`k(tau) = clamp(floor((tau-t0-t_job)/t_task), 0, n)`) for `repair` only; extensions appended at end, slot times do not shift. Omega and `no_reaction` stay lumped (`PLAN_AMENDMENT_A1.md` §2 WP4) |
| A28 | Per-attempt repair overhead | ASSUMPTION | Charge `alpha * t_job` once per attempt on first `i < k` repair (`repair_overhead=per_attempt`, default `alpha=1.0`, swept `{0, 0.25, 0.5, 1}`) |
| A29 | Connected topology & RNG | ASSUMPTION | Pairing model (50 retries, connected simple graph) else ring + `(k-2)` max-cardinality random matchings (`deg in [k-1, k]`, odd `n*k` leaves <=1 node at `k-1`); `OpType.GOSSIP_TOPOLOGY` substream from `master_seed`; default `auto_ttl=True` sets `effective_ttl = max(configured ttl, topology_diameter)` (recorded in `manifest.json`) |
| A30 | Interval-paced probe path | ASSUMPTION | Probes enqueue into outbox and send at `gossip_interval` boundaries sharing peer/fanout/TTL/latency/loss mechanics with deltas (separate dedup/accounting; never touch `view`) |
| A31 | Censored wait & saturation | DEVIATION | `wait_*_mean_censored` includes unstarted window arrivals at `(window_end - submit)` alongside paper `wait_*_mean`; saturation flagged for batch when `not_started/arrivals > 0.01`, and for service when `not_started/arrivals > 0.01` or `queue_len_end > 10` |
| A32 | Repair caps | ASSUMPTION | `max_repairs_per_attempt=8`, `max_extension_factor=2.0` (`0` disables); excess detections behave as `no_reaction` and increment `cap_hits_repairs` or `cap_hits_extension` (`repair_cap_hits` sum) |
| A33 | Companion waste denominators | ASSUMPTION | Report `stale_seconds_per_job` and `stale_fraction_excl_capacity = stale / (productive + stale)` alongside `stale_waste_fraction` |
