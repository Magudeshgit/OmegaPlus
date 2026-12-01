# OmegaPlus (OmegaPlus) Simulator — Agent Implementation Plan (Phases 1–2) — FINAL

> **Audience:** one autonomous coding agent (Antigravity) working alone, across multiple sessions.
> **Deliverable:** a Python package `omegaplus` with a CLI that (1) re-implements the scheduling architectures of the Omega paper (Phase 1), then (2) adds our Gossip-based state-dissemination layer on top of Omega (Phase 2), and produces the paper's graphs plus new graphs showing the reduction in wasted scheduling work.
> **Phase 3 (web UI) is NOT part of this plan**, but this plan reserves hooks for it (Section 13).
> **Revision v3 (FINAL):** incorporates two external reviews (disposition in Appendix D). This is the specification to implement; the research architecture is unchanged. **Naming:** *OmegaPlus* = Omega + Gossip dissemination + a reaction policy; *Omega* = the faithful baseline.

---

## 0. How to use this document

1. Read Sections 1–6 fully before writing code. Skim the rest, then read each milestone's section when you reach it.
2. Work **strictly milestone by milestone** (Section 8). Do not start a milestone before the previous gate passes.
3. After each milestone, update `docs/PROGRESS.md` (Section 15). Your context may reset between sessions; `PROGRESS.md` is your memory.
4. When something is ambiguous: (a) check the Omega paper, (b) check the Scala reference simulator, (c) choose the simplest option, record it in `docs/ASSUMPTIONS.md` tagged `[ASSUMPTION]`, and continue. Stop and ask the human only for the **blocking** cases listed in Section 15.3.
5. **Never invent results.** Every number or graph must come from a simulation run you executed.

**Workspace layout.** The workspace contains two folders: `reference/` (provided, read-only) and `omegaplus/` (**everything you write lives here**). All paths in this plan are relative to `omegaplus/` unless they start with `../reference/`.

**Inputs the human places in the workspace before you start**

| Path | Content |
|---|---|
| `../reference/omega_paper.pdf` | The Omega paper (EuroSys'13, Schwarzkopf et al.) |
| `../reference/cluster-scheduler-simulator/` | Open-source Scala "lightweight simulator" by the Omega authors (read-only semantics reference) |

---

## 1. Objective and success criteria

### 1.1 Objective
Build a discrete-event simulator that lets us test one research hypothesis:

> **H:** OmegaPlus — supplementary Gossip dissemination of version-stamped cell-state changes **plus an early reaction policy (repair)** — reduces scheduling work wasted on stale optimistic views, without changing Omega's OCC safety guarantees.

### 1.2 Success criteria (testable)
- **S1.** Phase 1 reproduces the *qualitative trends* of the Omega paper's lightweight-simulator figures (Section 10.1, Table P) for the architectures we implement.
- **S2.** OCC safety holds in every run: no machine is ever over-committed in the authoritative state (asserted continuously in debug mode, and by tests).
- **S3.** With Gossip disabled, enabled with `fanout=0`, or enabled with `loss_prob=1.0` (each tested separately), the **core event trace** and per-job records are identical to Phase 1 Omega for the same config and seed.
- **S4.** A single CLI command reproduces any experiment from a config file and seed; outputs are deterministic.
- **S5.** The workload layer accepts user-supplied synthetic data through one documented plug-in interface (Section 7.5).
- **S6.** Project graphs (Section 10.2) are produced by the CLI and each uses the same wasted-work definition (Section 9).
- **S7.** Every assumption not stated in the paper is listed in `docs/ASSUMPTIONS.md`.

---

## 2. Context and background

### 2.1 What Omega is (paper §3.4, §4)
- Many schedulers run **in parallel**. There is **no central resource allocator**.
- A **resilient master copy** of resource allocations, the **cell state**, is kept by the system.
- Each scheduler has a **private local copy** of cell state. It **syncs** the local copy when it starts looking at a job, makes decisions on the local copy for the duration of its decision time, then issues an **atomic commit (transaction)** to the master.
- **Optimistic concurrency control (OCC):** conflicting transactions are detected at commit time; at most one of two conflicting claims succeeds. Whether or not the transaction succeeds, the scheduler **resyncs** its local copy afterwards and, if tasks remain unplaced, retries.
- **Incremental transactions** (default): accept all non-conflicting changes, reject only conflicting ones. **All-or-nothing** (gang) transactions: the whole transaction is rejected if any claim conflicts.
- **Conflict detection granularity:** *fine-grained* (default) rejects a claim only if it would over-commit the machine; *coarse-grained* rejects a claim if **any** change happened to the target machine since sync (implemented with a per-machine sequence number).
- **Wasted work** arises because a scheduler may spend its decision time on a stale view, then lose the commit and redo the work.

### 2.2 Our research contribution (decisions already made — do not revisit)
1. **Gossip complements OCC; it never replaces it.** The authoritative cell state remains the only source of truth and the only place where allocation is validated. Gossip messages are *hints* that refresh a scheduler's local copy.
2. **No trust scoring, no scheduler reputation/profiling, no Paxos, no consensus.** Freshness and precedence come from **authoritative version stamps** (per-machine sequence numbers issued by the cell state). A received delta is applied only if its version is newer than the local one. This is a per-machine "highest version wins" rule, so duplicates and out-of-order messages are harmless.
3. **Where the benefit comes from:** Omega syncs at the start of a job, then works on a frozen local copy for the whole decision time (up to seconds for service jobs). Gossip lets a scheduler learn about other schedulers' commits **during** its decision window and react early (abort or repair) instead of discovering the conflict at commit time.
4. **Honest claim:** Gossip *reduces* staleness; it does not eliminate conflicts (simultaneous commits cannot be prevented by propagation).
5. **Baselines to compare:** (A) monolithic, (B) Omega, (C) OmegaPlus. An optional (D) Omega + centralized push (dissemination only) is included but **off by default** (Section 8, M7).
6. **Scope of OmegaPlus (decision).** It targets **stale optimistic views**: a scheduler claims capacity that another scheduler already took, so the claim is rejected and scheduling time is wasted. **Stale pessimistic views** (retrying previously no-fit tasks when capacity is freed) are out of scope (future work). OmegaPlus runs only with Omega's defaults, `conflict_mode=fine` and `txn_mode=incremental`; coarse and gang remain plain-Omega replication experiments (P-F14). The **primary hypothesis concerns Gossip plus an effective reaction policy**, not dissemination alone.

### 2.3 Canonical conflict example (use as a unit test)
Machine M1 has 8 free cores. Scheduler A claims 6 cores, scheduler B claims 5 cores, both on stale-free views. If A commits first: A succeeds (2 cores remain); B's claim is rejected (conflict); B resyncs and retries.

---

## 3. Scope and non-goals

**In scope:** the lightweight-simulator fidelity level of the paper (its Table 2): homogeneous machines, sampled workloads, scheduling constraints ignored, randomized first-fit placement; monolithic (single-path, multi-path), Omega (fine/coarse, incremental/gang, multiple batch schedulers); Gossip layer; metrics; experiments; plots; CLI.

**Out of scope (do NOT build):**
- The Mesos-style two-level scheduler (Figure 7 and Figure 10(c) are therefore not reproduced).
- The paper's high-fidelity simulator, production traces, the §6 MapReduce scheduler, Figures 11, 15, 16.
- Preemption, placement constraints, machine heterogeneity, machine failures, overcommit mechanisms.
- Machine scoring model, job rebalancing/migration, checkpointing (from the earlier project report) — **not part of this prototype**.
- Real networking, sockets, Paxos/Raft, Kubernetes, GCP APIs.
- Any UI beyond CLI and static files (Phase 3 is separate).

**Scope tiers (Anna University final-year project).**

| Tier | Contents |
|---|---|
| **Must-have** | Omega core + monolithic scheduler; workload plug-in; Tier A paper figures (Section 10.1); OmegaPlus with `repair` and the `no_reaction` control; experiments G0, G0b, G1, G2, G3, G4, G5, G6; docs, tests, CLI |
| **Should-have** | Tier B paper figures (P-F5(a,b), P-F6(a,b), P-F10); `abort_restart` policy |
| **Optional (only if quota remains)** | G7, G8, G9 (periodic sync), G10 / M7 (central push), `disconnect_windows` |

---

## 4. Ground rules and constraints

1. **Language/stack:** Python ≥ 3.11. Allowed dependencies: `numpy`, `pandas`, `matplotlib`, `pyyaml`, `pydantic` (v2), `networkx`, `pytest`, `hypothesis`. Avoid others without recording the reason in `docs/DESIGN.md`. Use `argparse` for the CLI.
2. **Determinism:** same config + seed ⇒ identical outputs. Random draws come from **substreams keyed by stable identifiers** (Section 7.0), not from shared sequential streams, so control-flow differences (repairs, aborts, Gossip events) cannot shift unrelated draws. Same-time events follow the fixed class priority in Section 7.0.
3. **No hardcoded results.** No pre-baked numbers, no copying values from the paper into plots as data. Paper values may appear only as labelled *reference/target annotations* in calibration docs.
4. **OCC semantics are frozen after Gate 2.** Phase 2 code must not modify transaction validation, conflict detection, or master-state update logic. Gossip only touches *scheduler-local* state.
5. **Master state is never modified by Gossip.** Add an assertion/test for this.
6. **Config-driven:** every parameter in YAML validated by pydantic models; no magic constants in code (defaults live in config models).
7. **Time model:** all times are **virtual (simulated) seconds** as floats. Wall-clock time is never used for simulated behaviour.
8. **Performance (Python):** struct-of-arrays machine state in NumPy; `heapq` event queue with tuple events; no per-event heavy objects; no logging in hot loops; parallelize at **experiment-point level** with `ProcessPoolExecutor`; set `OMP_NUM_THREADS=1`. **Correctness and reference-model equivalence come first:** do not optimize before Gate 2 unless the benchmark shows the demo profile is unworkable (Section 15.3). After Gate 2, profile (`cProfile`) and optimize only measured hotspots. Any optimization must keep semantics and be covered by an equivalence test against the straightforward reference implementation on small instances.
9. **Token/quota discipline** (Section 15.2) applies throughout.
10. **Licensing/attribution:** the Scala simulator is a *semantics reference only*. Write the Python independently and cite the paper and repo in `README.md`.

---

## 5. Paper-specified vs assumed ledger

Create `docs/ASSUMPTIONS.md` at M0 with this table and extend it continuously. Status values: `PAPER`, `SCALA-REF` (taken from reference repo; cite file), `ASSUMPTION`, `DEVIATION`, `TBD`.

| Item | Status | Value / note |
|---|---|---|
| Decision time model | PAPER §4 | `t_decision = t_job + t_task × tasks_per_job` |
| Default `t_job`, `t_task` | PAPER §4 | 0.1 s, 5 ms |
| Job wait time definition | PAPER §4 | submission time → beginning of the job's first scheduling attempt |
| Scheduler busyness | PAPER §4 | fraction of time busy making scheduling decisions |
| Conflict fraction | PAPER §4 + TBD | avg number of conflicts per successful transaction (a value of 3 ⇒ 4 attempts); confirm exact counting in Scala code |
| Job wait SLO | PAPER §4 | 30 s |
| Max scheduling attempts per job | PAPER §4 | 1,000, then abandon |
| Initial cell utilization | PAPER §4 | ≈ 60% |
| Machines | PAPER Table 2 | homogeneous |
| Placement algorithm | PAPER Table 2 | randomized first-fit |
| Constraints | PAPER Table 2 | ignored |
| Workload split | PAPER §2.1 | batch vs service; >80% of jobs are batch; service jobs hold 55–80% of resources, run longer, have fewer tasks |
| Simulated duration | DEVIATION | paper: 7 simulated days; ours: shorter (profiles in Section 11.2) |
| Metric buckets | DEVIATION | paper: daily medians + MAD; ours: `bucket_seconds` (default 3600) |
| Machine capacity (cores, GB) | TBD → SCALA-REF else ASSUMPTION | default fallback 16 cores / 64 GB |
| Behaviour when tasks fit nowhere on the local copy | TBD → SCALA-REF | mirror Scala repo (backoff vs requeue); record file reference |
| Residual lifetimes of initial tasks | ASSUMPTION | sampled from task-duration distribution (uniform residual) |
| Authoritative sync latency | ASSUMPTION | 0 (instantaneous, as in the paper's simulator) |
| All Gossip parameters | ASSUMPTION (project design) | Section 7.6 defaults |
| Repair cost model | ASSUMPTION | `repair_alpha × t_job + t_task × n_invalid`; default `repair_alpha = 1.0` (conservative); swept {0,1} |
| Release-delta origin | ASSUMPTION | the scheduler that placed the task; `release_notify_latency = 0` |
| Same-time event priority | ASSUMPTION | Section 7.0 (task end → commit → gossip delivery …) |

---

## 6. Repository layout and interface freeze

```
omegaplus/
├─ pyproject.toml
├─ README.md
├─ docs/
│  ├─ PROGRESS.md            # session log (Section 15)
│  ├─ ASSUMPTIONS.md         # ledger (Section 5)
│  ├─ REFERENCE_NOTES.md     # semantics extracted from the Scala repo, with file pointers
│  ├─ DESIGN.md              # decisions, module diagrams (keep short)
│  ├─ CALIBRATION.md         # Section 8 / M4
│  ├─ PHASE1_REPORT.md       # Gate 2 report
│  └─ PHASE3_HOOKS.md        # Section 13
├─ configs/
│  ├─ profiles/{demo,full}.yaml
│  ├─ clusters/{a,b,c}.yaml  # workload parameter profiles
│  └─ experiments/*.yaml
├─ data/{uploads,samples}/
├─ src/omegaplus/
│  ├─ api.py                 # run_experiment(), list_experiments()  <-- frozen interface
│  ├─ cli.py
│  ├─ core/    engine.py, types.py, rng.py, cellstate.py, transaction.py
│  ├─ schedulers/  base.py, omega.py, monolithic.py
│  ├─ workload/    base.py, synthetic.py, csv_trace.py, distributions.py, profiles.py
│  ├─ gossip/      topology.py, messages.py, protocol.py, policies.py, network.py, central_push.py (optional)
│  ├─ metrics/     collectors.py, wasted_work.py, aggregate.py
│  ├─ experiments/ registry.py, paper.py, project.py, runner.py
│  └─ plots/       style.py, paper.py, project.py
└─ tests/  unit/ property/ regression/ calibration/
```

**Interfaces to freeze at Gate 1 (changing them later requires a note in `DESIGN.md`):**
`WorkloadSource` (Section 7.5), `SchedulerConfig`/`ExperimentConfig` pydantic models, the results folder layout (Section 11), and `api.run_experiment`.

---

## 7. Domain model and algorithms

### 7.0 Event ordering and RNG substreams (apply from M0)

**Same-time event priority (lower runs first):** `0 TASK_END` (release) → `1 COMMIT` → `2 GOSSIP_DELIVER` → `3 JOB_ARRIVAL` → `4 GOSSIP_SEND` → `5 SYNC_PERIODIC` → `9 METRICS_BUCKET`. Within a class, order by `(source_id, per-source counter)` — **not** by a global insertion counter, so extra Gossip events can never reorder core events. Consequences (tests required): a task ending at time *t* has released its resources before a commit at *t* is validated; a commit at *t* is processed before a Gossip delivery at *t*. Events invalidated by an abort/repair are cancelled lazily via an attempt token.

**RNG substreams keyed by stable identifiers.** Derive each draw group from `SeedSequence([master_seed, op_type, scheduler_id, job_id, attempt_no, sub_index])` with `op_type ∈ {workload, place_initial, place_retry, place_repair, gossip_neighbors, gossip_select, net_latency, net_loss, fault}`. Create one generator per (job, attempt, op) — not per task. Repair placement never consumes ordinary-placement draws; enabling Gossip cannot shift workload or placement draws. Record the derivation scheme in `manifest.json`.

### 7.1 Cell state (authoritative)
Struct-of-arrays, length `N` machines:
- `free_cpu[N]`, `free_mem[N]` (float64), `seq[N]` (int64, per-machine version, incremented on every change to that machine: task placement or task completion).
- `last_change_time[N]` (for staleness metrics).
- A global `change_counter` (for provenance/debug only).

Operations: `snapshot()` (copy arrays, returns a `LocalView`), `apply_claims(claims, mode)` (Section 7.3), `release(task)` on task end (increments `seq`).

**Two kinds of authoritative update (kept distinct).** A `ChangeNotice(machine, seq, free_cpu, free_mem, time)` is emitted by the cell state whenever authoritative state *actually changes* — an accepted claim or a task release; each increments `seq[m]`. A `StateHint(machine, seq, free_cpu, free_mem)` is returned by `apply_claims` for machines where a claim was *rejected*: nothing changed, but the current authoritative value is a useful refresh. Both are read-only information from the authority; consuming them never writes to the master. Gossip (7.6) turns both into the same `Delta` format.

### 7.2 Scheduler state: known state, transaction base, tentative claims

Each scheduler keeps three distinct structures:
1. **`view`** — latest *known* authoritative state: `free_cpu[N]`, `free_mem[N]`, `seq[N]`, `view_time[N]`. Mutable by authoritative sync and by Gossip. It **never** includes this attempt's tentative claims.
2. **`txn_base`** — `base_seq[N]` captured at the attempt's snapshot; **genuinely immutable** for the attempt. Used only by coarse validation in plain Omega. (OmegaPlus never uses coarse or gang, so no claim ever reinterprets a base version; the config validator must reject OmegaPlus + coarse/gang.)
3. **`tentative`** — the attempt's claims `{task, machine, cpu, mem, status}` with `status ∈ {ACTIVE, REPLACED}`. `tentative_load[m]` sums **ACTIVE** claims only. Placement of further or repaired tasks uses `available[m] = max(0, view.free[m] − tentative_load[m])`.

**Exact state transitions**
- Placement creates ACTIVE claims.
- A delta updates `view` only. *Detection step:* after applying a delta to machine *m*, while `tentative_load[m] > view.free[m]` (cpu or mem), mark the most recently placed ACTIVE claim on *m* as **infeasible** (a transient mark, not a state).
- `no_reaction`: infeasible claims **stay ACTIVE and stay counted** in `tentative_load`; they go to commit and are rejected there exactly as in Omega. Nothing else changes.
- `repair`: each infeasible claim becomes **REPLACED** (removed from `tentative_load`); a new ACTIVE claim for the same task is created by first-fit on `available`; if nothing fits, the task becomes *unplaced in this attempt* (not committed now; stays in the job's unplaced set for the normal retry).
- `abort_restart` (optional): all claims are discarded and the attempt is cancelled; a new attempt is started through the **standard Omega attempt path**, which begins with a fresh authoritative snapshot.
- Commit submits **ACTIVE claims only**.

Views are **never** shared by reference.

### 7.3 Omega scheduler and transaction (paper §3.4, §4.3, §5.2)

```text
Scheduler S (one job at a time, FIFO queue):
 when idle and queue non-empty:
   job := queue.pop();  record first-attempt start if first attempt (job wait time)
   attempt(job)

attempt(job):
   view := cell.snapshot()                     # sync at start
   base_seq := view.seq.copy()                 # txn_base: immutable for this attempt (used by coarse mode only)
   tentative := randomized_first_fit(view, job.unplaced_tasks)   # each claim stores base_seq[m]; own claims tracked in tentative_load
   d := t_job + t_task * len(job.unplaced_tasks)                 # decision time (this scheduler is BUSY for d)
   schedule COMMIT event at now + d  (scheduler busy until then)

on COMMIT:
   if tentative is empty: no transaction (count attempt; handle "fits nowhere" per Scala ref); 
   result := cell.apply_claims(tentative, conflict_mode, txn_mode)
   record per-attempt data (accepted, conflicted, busy time)
   accepted tasks -> start; schedule TASK_END at now + task.duration; update master (free--, seq++)
   view := cell.snapshot()                     # resync regardless of success
   if job has unplaced tasks and attempts < 1000: requeue at the FRONT of this scheduler's queue
   else if unplaced remain: abandon job (record)
```

`apply_claims(claims, conflict_mode, txn_mode)`:
- `conflict_mode = fine`: process claims in order; accept claim iff master `free_cpu/free_mem` on that machine still fits (after earlier accepted claims in the same txn).
- `conflict_mode = coarse` (plain Omega only): reject any claim whose machine's master `seq` differs from that claim's `base_seq` captured at the attempt's snapshot (even if capacity remains).
- `txn_mode = incremental`: accept non-conflicting claims, reject the rest.
- `txn_mode = gang` (all-or-nothing): if any claim is rejected, reject **all** claims.
- Accepted claims: decrement master free resources, `seq[m] += 1`, `last_change_time[m] = now`.
- Returns per-claim accept/reject plus post-commit `(machine, seq, free_cpu, free_mem)` for every machine touched (used by Gossip in Phase 2).

**Invariant (assert in debug runs):** `0 <= free_* <= capacity` for all machines at all times.

### 7.4 Monolithic schedulers (paper §4.1)
Reuse the same scheduler class with **one** scheduler instance handling **all** jobs, one job at a time (FIFO), no concurrency:
- **single-path:** decision time uses the same `t_job` for all jobs (swept variable = `t_job`).
- **multi-path:** batch jobs use default `t_job`/`t_task`; service jobs use `t_job(service)` (swept) and `t_task(service)`.
Conflicts cannot occur (task completions only free resources), which must be asserted in tests.

### 7.5 Workload plug-in interface (S5)

```python
class WorkloadSource(Protocol):
    name: str
    def initial_tasks(self, cell_capacity, target_util: float, rng) -> Iterable[InitialTask]: ...
    def jobs(self, t_start: float, t_end: float, rng) -> Iterator[JobSpec]: ...   # sorted by submit_time
    def describe(self) -> dict: ...                                              # recorded in manifest

@dataclass(slots=True)
class JobSpec:
    job_id: int; kind: Literal["batch","service"]; submit_time: float
    n_tasks: int; cpu: float; mem: float; duration: float   # identical tasks per job (paper: most jobs have identical tasks)
```

Implementations to provide:
1. `SyntheticWorkload(profile)` — per workload kind (`batch`, `service`): inter-arrival, tasks-per-job, task duration, cpu, mem. Each is a distribution spec: `exponential | lognormal | pareto | empirical_cdf(file)`. Cluster profiles A, B, C are YAML files in `configs/clusters/`. **First look in the Scala repo for the empirical distributions/parameters for clusters A, B, C** and use them if present (record in ledger as `SCALA-REF`); otherwise fit parametric families to the qualitative facts in paper Figures 2–4 and mark each value `ASSUMPTION`.
2. `CsvTraceWorkload(path, column_map)` — job-level CSV loaded through a YAML column mapping (so the human's own synthetic data can be plugged in without code changes). Provide `data/samples/example_jobs.csv` and a `validate_workload_file()` function that returns a list of human-readable errors (used by CLI and, later, Phase 3 UI).
3. Optional `ScalaDistributionWorkload` adapter if the Scala repo's distribution files are easy to load.

### 7.6 Gossip layer and OmegaPlus (Phase 2) — design is fixed

**Nature:** best-effort dissemination of authoritative, version-stamped updates between schedulers. Gossip gives *hints*; it never allocates, validates, or writes authoritative state, and it makes **no delivery guarantee**. OmegaPlus = Omega + this layer + a reaction policy; scope as in Section 2.2 item 6 (fine + incremental only).

**What is gossiped:** `Delta(machine_id, seq, free_cpu, free_mem, origin_scheduler, hops)`, built from `ChangeNotice`s and `StateHint`s (7.1). Both kinds share the same outbox, forwarding, network model and seq-based apply rule, so they are interchangeable.

**Delta origins**
- *Commit-side:* the committing scheduler enqueues a delta for every machine touched by the transaction: accepted-claim machines (from the `ChangeNotice` values) and rejected-claim machines (from the `StateHint`).
- *Release-side:* when a task ends, the cell state emits a `ChangeNotice`; the scheduler that **placed** the task is the origin (`release_origin: placing_scheduler`, `release_notify_latency` default 0 s; ASSUMPTION, ledger).
- `gossip_content` ∈ `{commit+release (default), commit_only (ablation)}`. Under per-job sync, release deltas are *supporting infrastructure*: they keep views accurate for repair placement and add overhead; the ablation measures their net value.

**Outbox.** At most one delta per machine — the highest `seq` (coalescing). Cleared when a message is sent (fire-and-forget). **`fanout=0` is the explicit no-delivery mode:** at a send boundary the outbox is discarded without creating messages, nothing is forwarded, and no further sends are scheduled; the core event trace must equal Omega's.

**Apply rule (receiver).** If `delta.seq > view.seq[m]`: update `view` (`free_*`, `seq`, `view_time`); run the detection step and the policy of Section 7.2; and if `hops < ttl`, add the delta to the outbox with `hops+1` (forward once, on first application). Otherwise discard. Duplicates and out-of-order arrivals are harmless; an older delta never overwrites newer state.

**Reaction policies (`conflict_policy`) — transitions defined in Section 7.2**
- `no_reaction` (**control**): Gossip delivers information but the scheduler does not act on it. Under per-job sync this is expected to behave ≈ Omega.
- `repair` (**primary policy**): re-place only the infeasible claims on `available` (substream `place_repair`) and extend the pending COMMIT by `repair_alpha × t_job + t_task × n_infeasible`. **`repair_alpha` default 1.0** (conservative: a repair pays the same per-job overhead as a fresh attempt); sweep {0, 1} in G6. Fine-grained validation reads only master capacity, so repaired claims need no version bookkeeping.
- `abort_restart` (optional): cancel the attempt (its elapsed busy time is waste) and start a new attempt via the standard Omega path with a fresh authoritative snapshot. Cap with `max_aborts_per_job` (default 20), then behave as `no_reaction` for that job.

**Dissemination mechanics.** When the outbox becomes non-empty and no send is pending, schedule a send at the next `gossip_interval` boundary (no perpetual ticks). At send time pick `fanout` distinct neighbors uniformly at random (substream `gossip_select`) and send one message with up to `max_deltas_per_msg` deltas (newest first; the rest stay in the outbox).

**Delivery semantics.** *Best-effort: no acknowledgements, no retransmission.* A dropped message is not re-sent; those deltas stop propagating and affected schedulers recover only at their next authoritative sync. Random fanout does **not** guarantee coverage even with `loss_prob=0`, so dissemination is **measured** (Section 9.3), never assumed. (Optional: during a `disconnect_window` all messages to/from a scheduler are dropped; nothing is replayed on reconnect.)

**Probes (measurement only; for G3).** A `Probe(probe_id, origin, hops)` has its **own forwarding and de-duplication path**: it never touches any `view`, is de-duplicated per scheduler by `probe_id` (independent of machine `seq`), is recorded on receipt, and is forwarded on first receipt using the same fanout, TTL, latency and loss rules as deltas. Probe traffic is counted separately and excluded from overhead metrics.

**Network model:** latency `~ lognormal(median=latency_median, sigma=latency_sigma)`; Bernoulli loss `loss_prob`.

**Topology:** over all schedulers (batch **and** service): `random_regular(k)` (default), `ring`, or `complete`; connected graph guaranteed.

**Defaults (all ASSUMPTION; sweepable):** `k=3`, `fanout=2`, `gossip_interval=0.1 s`, `ttl=6`, `latency_median=0.002 s`, `latency_sigma=0.5`, `loss_prob=0`, `max_deltas_per_msg=200`, `apply_cost_per_delta=0 s`, `repair_alpha=1.0`. `apply_cost_per_delta=0` means the *model* charges no virtual time; real Python runtime is reported separately (9.5).

**Authoritative sync modes (`sync_mode`):** `per_job` (Omega default; used for all primary claims) and `periodic(interval)` (**optional**, experiment G9 only; not part of the core claim).

**Safety rules:** Gossip mutates only scheduler-local `view` and the scheduler's own tentative claims (per 7.2). Commit logic is shared, unchanged code. With `gossip.enabled=false` there are no Gossip events and no Gossip RNG draws.

### 7.7 Optional centralized push — a dissemination baseline only (off by default)
A hub **only forwards**: it receives every `ChangeNotice` and `StateHint` (commit-side and release-side; latency `hub_latency`) and pushes each to **all** schedulers, one message per scheduler with per-message service time `hub_per_msg_cost` (default 0.05 ms, modelling fan-out cost). It must **not** schedule jobs, validate claims, or modify the master cell state: it is *centralized dissemination*, not centralized allocation. Receivers use the same apply rule, reconciliation and `conflict_policy`. Optional `hub_failure_windows` drop all pushes. Enable only via `--arm central_push`.

---

## 8. Milestones, tasks and gates

### M0 — Scaffolding and benchmark
**Tasks**
1. Create repo layout, `pyproject.toml`, pytest config, `docs/` skeletons, ledger (Section 5).
2. Read the paper's §3.4, §4, §5.2 and Table 2; read **selectively** in the Scala repo (scheduler, cell state, transaction/commit, metrics, experiment drivers, workload/distribution files). Write `docs/REFERENCE_NOTES.md` (≤ 2 pages): commit semantics, conflict counting, retry/backoff behaviour, how workloads and λ are parameterized, default values; with file paths.
3. Implement the event engine (`heapq`, deterministic same-time ordering by event-class priority (Section 7.0)), RNG stream manager, and a **micro-benchmark** `omegaplus bench` that runs a placeholder workload and reports events/sec and simulated-seconds per wall-second for N ∈ {1,000; 5,000; 12,500} machines.
**Gate 0:** `bench` runs; `docs/BENCH.md` records measured speeds and **proposes final `demo`/`full` profile sizes** (Section 11.2). Tests for the engine pass.

### M1 — Omega core
**Tasks:** `CellState`, `LocalView`, claim/commit logic (all four conflict/txn mode combinations), `OmegaScheduler` per Section 7.3, task start/end handling, scheduler busy-time and attempt accounting, metrics collectors for per-job and per-attempt data (fields in Section 11.3), debug-mode invariant assertions.
**Tests (must pass):**
- Canonical example (Section 2.3): A=6, B=5 on 8 cores ⇒ exactly one succeeds.
- Property tests (hypothesis): random claim sets never over-commit; incremental accepts exactly the non-conflicting claims; gang rejects all if any conflicts; coarse rejects when `seq` changed even if capacity remains.
- Determinism: same seed ⇒ identical `jobs.csv` hash.
- **Same-time ordering (M6):** a task end and a commit at the same virtual time ⇒ the release is visible to the commit; a commit precedes a Gossip delivery at equal time; results do not depend on insertion order.
- **Immutable base (C2):** coarse validation (plain Omega) uses the attempt's immutable `base_seq`; mutating `view.seq` after the snapshot does not change the outcome.
**Gate 1a:** tests green; a `cProfile` summary recorded in `docs/BENCH.md` (informational only — optimization is deferred until after Gate 2); interfaces frozen (Section 6).

### M2 — Monolithic baselines and workload layer
**Tasks:** single-path and multi-path configurations (Section 7.4); `WorkloadSource` protocol, `SyntheticWorkload`, `CsvTraceWorkload`, distributions, cluster profiles A/B/C, initial cell population to ≈ 60% utilization, warm-up handling, batch/service scheduler wiring, hash-based load balancing across N batch schedulers (`job_id % N`).
**Tests:** monolithic runs produce zero conflicts; workload generation reproducible per seed; CSV loader accepts the sample file and rejects malformed files with clear messages; generated workload statistics roughly match the paper's qualitative facts (>80% batch jobs; service share of resources 55–80%) — report actual numbers in `CALIBRATION.md`.
**Gate 1b:** all above pass.

### M3 — Metrics, runner, CLI
**Tasks:** metric definitions (Section 9 and 11.3), bucketed aggregation (median ± MAD), parallel runner (one process per experiment point × seed), results writer + `manifest.json`, `api.run_experiment`, CLI (Section 12), static HTML report generator (`omegaplus report <run_dir>`, an `index.html` linking the PNG/PDF figures and a summary table).
**Gate 1c:** `omegaplus exp run P-F5 --profile demo --seeds 1` works end-to-end and writes figures; the work-accounting identity (Σ buckets = total busy time, Section 9.1) holds on random small runs.

### M4 — Phase 1 experiments, calibration, Gate 2 (human review)
**Tasks:** implement the **Tier A** paper-replication experiments (Section 10.1; Tier B may follow Phase 2, in M8, if quota is short); calibrate cluster profiles (below); run the no-contention control G0b(i) (single scheduler) to validate the work accounting; generate the Tier A figure set with the demo profile; write `docs/CALIBRATION.md` and `docs/PHASE1_REPORT.md` (what matches, what deviates, why).

**Calibration targets (soft; read from the paper; ±50% tolerance; do not overfit — document deviations instead):**
- Omega batch-scheduler busyness at default decision times: ≈ 0.15–0.2 for clusters B and C, ≈ 0.03 for cluster A (paper Fig. 6c / Fig. 8b at 1×).
- Batch-scheduler saturation near **≈ 2.5× (A), 6× (B), 9.5× (C)** the baseline batch arrival rate (paper §4.3, Fig. 8).
- Single-path monolithic: wait time rises steeply and exceeds the 30 s SLO somewhere around `t_job` ≈ 5–10 s (Fig. 5a).
- Multi-path monolithic: lower busyness than single-path, but head-of-line blocking still limits scale (Figs. 5b, 6b).
- Omega: batch and service wait-time lines independent; no head-of-line blocking (Fig. 5c).
- With 1→32 batch schedulers: conflict fraction **increases**, per-scheduler busyness **decreases**, up to ≈ 32 schedulers (Fig. 9).
- Gang scheduling raises conflict fraction by roughly 2×; coarse-grained conflict detection raises conflict fraction/busyness by roughly 2–3× (paper §5.2, Fig. 14).
- Note: the paper reports that the *lightweight* simulator sees **less** interference than the high-fidelity one; lower conflict fractions than the paper's Fig. 12 are expected.

**Gate 2 (HARD STOP):** the work accounting (Section 9.1) is frozen and validated by the no-contention control; coarse/fine OCC regression tests and event-level determinism pass. After writing `PHASE1_REPORT.md`, **stop and ask the human to review** before starting Phase 2. Do not start M5 without an explicit go-ahead.

### M5 — Gossip layer (Phase 2)
**Tasks:** config validation (OmegaPlus ⇒ fine + incremental only), topology generation, delta/probe message types, network model, `ChangeNotice` and `StateHint` paths (commit-side and release-side), outbox with per-machine coalescing and the `fanout=0` no-delivery mode, apply rule, claim-state transitions of Section 7.2, `conflict_policy` (`no_reaction`, `repair`; `abort_restart` optional) with `repair_alpha`, sampled-delta lifecycle records, probes, dissemination and overhead metrics (Section 9.3), conflict-knowledge labels (Section 9.4). Keep all of this behind `gossip.enabled`.
**Tests (must pass):**
- **Equivalence (S3), tested separately** for (a) `gossip.enabled=false`, (b) enabled with `fanout=0` (no-delivery mode), (c) enabled with `loss_prob=1.0`: the **core event trace** (all non-Gossip events: time, class, source, payload) and per-job records must equal Omega's for the same seed; an aggregate hash alone is insufficient. Explain any expected difference.
- Apply rule: stale/duplicate deltas ignored; newer applied; monotone `seq` per machine in every view.
- **Flood mechanics (not a delivery guarantee):** with `fanout = k` (flood), `loss_prob=0`, `ttl ≥ diameter`, one delta reaches every scheduler. Default random-fanout dissemination is **measured** (G3), never asserted to converge (C3).
- Master never modified by gossip code (spy/assertion test).
- **Release path (C1):** a task completion increments `seq`; the release delta enters the placing scheduler's outbox; a receiver applies a newer release delta; an older placement delta arriving later cannot overwrite it.
- **Config validation:** OmegaPlus combined with `coarse` or `gang` is rejected with a clear error (keeps Omega's OCC semantics frozen).
- **Claim-state transitions (Section 7.2):** under `no_reaction` an infeasible claim stays ACTIVE and counted; under `repair` it becomes REPLACED, leaves `tentative_load`, and a new ACTIVE claim is created or the task is marked unplaced-in-attempt; commit submits ACTIVE claims only; no resource is double-counted (assert `tentative_load` equals the sum of ACTIVE claims).
- **StateHint:** a rejected claim produces a hint delta that neighbors apply by the same seq rule.
- **Probes:** a probe propagates multi-hop (fanout/TTL/latency/loss as deltas), is de-duplicated by `probe_id`, and never changes any `view`.
- Invalidation logic: constructed scenario where a delta makes a tentative claim infeasible ⇒ each policy behaves as specified (cost accounting checked by hand-computed expected numbers).
- Seeds: workload stream identical between gossip off/on (paired runs).
**Gate 3a:** all tests pass; short demo run shows gossip on vs. off.

### M6 — Wasted-work accounting and project experiments
**Tasks:** `wasted_work.py` per Section 9.1; implement the **must-have** experiments G0, G0b, G1–G6 first (Section 3 tiers), then the optional ones if quota remains; write `docs/PHASE2_REPORT.md` with an **honest** summary: where OmegaPlus helps, where it does not, overhead, and the parameter regimes involved.
**Gate 3b:** every must-have G-figure generated by the CLI from config; paired-seed comparison tables saved; no manual editing of results.

### M7 — Optional centralized push (off by default)
Implement Section 7.7 and arm `central_push` in G1, G3, G4, G8 only. Skip the entire milestone if quota is short; record that in `PROGRESS.md`.

### M8 — Hardening and hand-off
README (install, quick start, config guide, how to plug in data), final `PROGRESS.md`, ledger complete, tests green, `omegaplus exp run all --profile demo` documented with measured runtime, Phase 3 hooks verified (Section 13).
**Definition of done:** Section 16.

---

## 9. Work accounting, staleness and dissemination metrics (single source of truth)

### 9.1 Scheduling work — exclusive time buckets by cause, plus outcome labels
Paper cost model: an attempt costs `t_job + t_task × n` (plus repair extras; an aborted attempt costs its elapsed time). Every second of busy time of a **completed attempt** is assigned to **exactly one** bucket by the rules below. Buckets are **causes**; job outcomes are **labels** and never move time between buckets.

**Rules (applied in this order of precedence)**
1. *Aborted attempt:* its entire elapsed busy time → `reaction_waste`.
2. *Repair extra* (`repair_alpha × t_job + t_task × n_infeasible`) → `reaction_waste`.
3. *`t_task` of each task slot in the attempt:* claim accepted → `productive` (once per task); claim rejected at commit → `conflict_waste` (plain Omega with coarse validation and capacity still available → `conflict_spurious` instead); claim REPLACED by repair or dropped → `reaction_waste`; task found no machine in the view → `capacity_work`.
4. *`t_job` of an attempt:* the **first attempt of the job that has ≥ 1 accepted claim** → `productive` (exactly one per job that ever places a task). Every other attempt's `t_job` follows its *trigger/outcome*: `after_conflict` or a `first` attempt whose claims were all rejected → `conflict_waste`; `after_nofit` or a `first` attempt where nothing fit → `capacity_work`; `after_abort` → `reaction_waste`.
5. *Gang transactions (plain Omega only):* all claims of a rejected gang transaction are rejected claims under rule 3.
6. *In-flight attempts* at the end of the measurement window are excluded from **both** numerator and denominator.

`total_work = Σ buckets` over completed attempts (identity asserted in tests).

**Outcome labels** (assigned at job end / window close, used only for filtering and reporting): `fully_placed`, `partially_placed`, `unplaced`, `abandoned`.

**Headline quantity — stale-state waste:** `stale_waste = conflict_waste + reaction_waste`, in seconds and as `stale_waste_fraction = stale_waste / total_work`. Always report `conflict_spurious` and `capacity_work` separately, and the cause breakdown (conflicts, aborts, repairs, retry `t_job`s). Identical accounting applies to Omega and OmegaPlus.

**Assumption-free companions (guard against cost-model bias):** `placements_per_task` (task-placement computations ÷ tasks placed), `attempts_per_job`, `aborts_per_job`, `repairs_per_job`. A claim of reduced waste must also hold on these count-based measures, and time-based results must be shown at `repair_alpha ∈ {0, 1}`.

**Controls:** in the strict no-contention control (G0b(i), single scheduler) `conflict_waste = reaction_waste = 0`. Conflict count alone is never used as a proxy for waste.

### 9.2 Paper metrics
- **Job wait time:** submit → first attempt start (mean; 90th percentile where the paper shows it).
- **Scheduler busyness:** busy time / bucket length.
- **Conflict fraction:** for each fully scheduled job, the number of its transactions with ≥ 1 rejected claim; average over jobs (confirm against the Scala counting; record in ledger).
- **Abandoned jobs:** jobs that reach 1,000 attempts. Extra: **time-to-fully-scheduled** per job.
- **`busyness_no_conflict`** = `(busy_time − stale_waste) / bucket_length` (the paper's "no conflicts" curve, Fig. 12c).

### 9.3 Staleness and dissemination metrics
- **base_lag** (per attempt, at commit): number of target machines whose master `seq` > `base_seq`. **view_lag**: number whose master `seq` > the scheduler's `view.seq` at commit (what Gossip delivered in time). **staleness_age:** `now − view_time[m]` for target machines with unseen changes, else 0 (mean and max).
- **Sampled-delta lifecycle** (1 in `delta_sample_rate`, default 20): record timestamps of authoritative change, enqueue, send, deliver and apply (per scheduler), plus the commit times of attempts that targeted that machine. This distinguishes *never generated / waiting in outbox / dropped / in transit / delivered-but-not-applied / applied-but-too-late*.
- **Dissemination via probes** (≥ 200 probe trials per configuration, random origins): fraction of schedulers reached vs time; fraction still uninformed at 10/50/100/500 ms; time to 50%, 90%, 100% where achieved (count "not achieved"); propagation-delay distribution; **delivery failure rate**; sensitivity to topology, fanout, TTL and loss.
- **Overhead (excluding probe traffic):** messages and deltas per simulated second, redundant deltas (received, not applied), coalesced deltas, authoritative syncs, virtual apply cost; **wall-clock runtime reported separately**.
- **Policy counters:** repairs, aborts, infeasible claims.

### 9.4 Conflict-knowledge labels (exact, cheap)
Each claim rejected at commit gets one label by comparing two arrays at commit time:
- `UNKNOWN_AT_COMMIT` — `view.seq[m] < master.seq[m]`: the scheduler had not learned the change (information late, lost, or never forwarded).
- `KNOWN_NOT_ACTED` — `view.seq[m] == master.seq[m]`: the scheduler knew the latest state yet the claim was rejected (`no_reaction`, or repair could not fix it, or same-time ordering).
- `COARSE_SPURIOUS` — plain Omega only: coarse validation rejected a claim although capacity remained.
Finer causal analysis uses the sampled-delta lifecycle records (9.3), not guesses about timing.

### 9.5 Reporting rules
- **Primary claim:** OmegaPlus = Gossip *plus* an effective reaction policy reduces stale-state waste. `no_reaction` is a **control** (expected ≈ Omega under per-job sync), not a dissemination-only result.
- Report **conflict reduction and stale-waste reduction separately**; include operating points where OmegaPlus *increases* waste.
- Report overhead next to every headline benefit; never conflate virtual-time costs with wall-clock simulator runtime.
- G9 (periodic sync) is a separate, optional, exploratory question.
---

## 10. Experiment catalogue

Each experiment has an ID, a YAML in `configs/experiments/`, a function in `experiments/`, outputs to `results/<id>/<run_id>/`, and figures styled like the paper (Section 10.3). Sweeps use paper axes: `t_job(service)` ∈ {10 ms … 100 s} log-spaced (demo: ~9 points; full: ~13), `λ_jobs(batch)` ∈ {1×,…,10×}, batch scheduler counts {1,2,4,8,16,32}.

### 10.1 Table P — paper replication (clusters A, B, C unless noted)

| ID | Paper fig. | Experiment | Plot |
|---|---|---|---|
| P-F2 | Fig. 2 | Batch vs service share of jobs, tasks, CPU-core-seconds, RAM-GB-seconds per cluster profile (from generated workloads) | stacked/striped bars |
| P-F3 | Fig. 3 | CDFs of job runtime and inter-arrival (batch solid, service dashed) | 2 CDF panels |
| P-F4 | Fig. 4 | CDF of tasks per job, plus tail panel (≥ 95th percentile) | 2 CDF panels |
| P-F5 | Fig. 5 (a,b,c) | Mean job wait time vs `t_job` (single-path) / `t_job(service)` (multi-path, Omega); SLO line at 30 s | 3 panels, log axes |
| P-F6 | Fig. 6 (a,b,c) | Scheduler busyness for the same sweeps; median ± MAD error bars | 3 panels |
| P-F8 | Fig. 8 | Omega: vary `λ_jobs(batch)` (1–10×), cluster B (also A, C to find saturation); wait time and busyness; mark saturation points (partial scheduling) | 2 panels |
| P-F9 | Fig. 9 | Omega: N batch schedulers ∈ {1,…,32} vs relative `λ`; mean conflict fraction and mean busyness (cluster B) | 2 panels |
| P-F10 | Fig. 10 (a,b,d,e) | Busyness surface over `t_job(service)` × `t_task(service)` for: monolithic single-path, monolithic multi-path, Omega, Omega coarse+gang (cluster B). Mesos panel (c) intentionally omitted. Red shading where part of workload remained unscheduled | 3-D surfaces |
| P-F12 | Fig. 12 | Omega (lightweight approximation): batch/service wait (avg and 90th pct), conflict fraction, busyness incl. `no_conflict` curve vs `t_job(service)` (cluster B profile) | 3 panels |
| P-F13 | Fig. 13 | 3 batch schedulers + 1 service: busyness and wait time vs `t_job(batch)` (cluster C profile), with single-scheduler approximation curve | 2 panels |
| P-F14 | Fig. 14 | Conflict fraction and busyness vs `t_job(service)` for Coarse/Gang, Coarse/Incr, Fine/Gang, Fine/Incr (cluster C) | 2 panels |

Figures 12–14 used the high-fidelity simulator in the paper. Label them **"lightweight-simulator approximation"** in titles/captions.

**Priority tiers for Table P (amendment H1).** *Tier A (required for Gate 2, Omega-centric):* P-F2–P-F4 (cheap workload checks), the Omega panels P-F5(c) and P-F6(c), P-F8, P-F9, P-F12, P-F13, P-F14. *Tier B (should-have; after Phase 2, in M8, only if quota allows):* monolithic panels P-F5(a,b), P-F6(a,b) and P-F10 (3-D grids, the most expensive). The monolithic **scheduler** is still built at M2 (cheap; doubles as the strict no-contention control).

### 10.2 Table G — project experiments (Omega vs OmegaPlus; paired seeds)

| ID | Question | Sweep / arms | Primary plots |
|---|---|---|---|
| G0 | Sanity: equivalence and safety | gossip off vs `fanout=0` (no-delivery mode) vs `loss=1.0`, each separately | table: core-event-trace equality (or explained differences); invariant-check summary |
| G0b | No-contention and low-contention controls | (i) **strict:** single scheduler for all jobs; (ii) **low-contention:** Omega with 1 batch + 1 service at ≈ 0.05× arrival rate | (i) `conflict_waste = reaction_waste = 0` (assert); (ii) report observed conflicts, not asserted zero; residual work classified as capacity/other |
| G1 | **Headline:** does OmegaPlus (Gossip + `repair`) reduce stale-state waste? | arms: `omega`; `omegaplus` (`repair`, `repair_alpha=1`); `omegaplus_no_reaction` (control, expected ≈ Omega); sweep `t_job(service)`; cluster B profile at a high batch load (e.g. 3× — pick a load where Omega's conflict fraction is clearly > 0.1) | `stale_waste` (s and fraction) with cause-breakdown bars; conflict count/fraction **reported separately**; job wait; overhead per simulated second; wall-clock runtime separately; paired % change with min–max over seeds; mark points where OmegaPlus increases waste |
| G2 | Why do residual conflicts remain? | G1's operating points | CDFs of `base_lag`, `view_lag`, `staleness_age`; conflict-knowledge label counts (9.4); sampled-delta lifecycle summary |
| G3 | How does information spread (measured via probes)? | `k` ∈ {2,3,4,6}, fanout ∈ {1,2,3,k}, interval ∈ {10,50,100,500 ms}, `ttl`, `loss_prob`, scheduler counts; ≥ 200 probe trials per point | fraction reached vs time; time to 50/90/100% (and "not achieved" counts); propagation-delay CDF; delivery failure rate |
| G4 | What does it cost? | schedulers ∈ {2,5,10,20,33}; `apply_cost_per_delta` ∈ {0, 1 µs, 10 µs, 100 µs} | messages/deltas per simulated second vs `stale_waste_fraction` reduction (trade-off curve) |
| G5 | Does it scale with schedulers? | batch schedulers ∈ {1,2,4,8,16,32} | conflict fraction and stale_waste_fraction, off vs on (extends P-F9) |
| G6 | Which reaction policy matters, and how sensitive is it to the cost model? | `no_reaction`, `repair`, (optional) `abort_restart` × `repair_alpha` ∈ {0,1} | grouped bars of `stale_waste_fraction`, `placements_per_task`, wait time; counters of repairs/aborts |
| G7 | Parameter sensitivity | interval × fanout (and `ttl`) | heatmap of % wasted-work reduction |
| G8 | Robustness | `loss_prob` ∈ {0, 0.1, 0.3, 0.5}; disconnect window for one scheduler | degradation curves relative to Omega baseline (must show where Gossip stops helping) |
| G9 (optional) | Can Gossip reduce authoritative syncs? | `sync_mode` per_job vs periodic(interval ∈ {1,5,30 s}) with Gossip | authoritative sync count vs stale_waste_fraction |
| G10 (optional, M7) | Is Gossip better than central push? | arm `central_push` added to G1, G3, G4, G8 (include hub-failure window) | same plots with a third arm |

**Interpretation note.** The primary hypothesis is about Gossip **plus** an effective reaction policy. Under per-job sync, `no_reaction` is expected to behave ≈ Omega, because fresh information is overwritten at the next sync and the in-flight placement is untouched — it is a control, not a dissemination-only result. G9 (optional) separately asks whether fresher views help when synchronization is periodic. Results from `repair` / `abort_restart` demonstrate the combined dissemination-plus-reaction strategy and must be described that way.

### 10.3 Plot style and rigor
- Match the paper's look: log axes where the paper uses them, colours A = dark red, B = blue, C = orange; batch = solid lines, service = dashed; 30 s SLO horizontal line where applicable; error bars = MAD across seeds of per-seed bucket medians.
- Every figure: title with experiment ID, profile name, seeds, and any "approximation" label; axis labels with units; save **PNG (150 dpi)** and **PDF**.
- Paired comparisons: use the **same workload seed** for all arms in a comparison. Report per-seed values and mean/min/max; never report a single-run improvement as a finding.
- Plotting functions are **pure**: they read saved CSV/JSON from a results folder and write figures. Re-plotting must not re-run simulations (`omegaplus plot <run_dir>`).

---

## 11. Outputs, profiles, run manifest

### 11.1 Results layout
```
results/<experiment_id>/<run_id>/
  config.yaml            # fully resolved config
  manifest.json          # git hash, python/package versions, seeds, wall time, sim_sec_per_wall_sec, workload.describe(), ledger hash
  progress.json          # heartbeat: {state, completed_points, total_points, updated_at}  (for Phase 3)
  data/summary.csv       # one row per (point, seed, arm): all aggregate metrics
  data/buckets.csv       # per bucket metrics
  data/jobs.csv(.gz)     # optional per-job records (flag --per-job)
  data/gossip_samples.csv
  figures/*.png, *.pdf
  report/index.html      # static report
```

### 11.2 Profiles (final numbers come from the M0 benchmark; the agent records the chosen values and measured speeds)
| Profile | Machines | Warm-up | Measured period | Seeds | Purpose |
|---|---|---|---|---|---|
| `demo` | ≈ 1,000 | 1 h virtual | ≈ 3 h virtual | 3 | fast runs for development and viva demos |
| `full` | ≈ 5,000 (configurable up to ≈ 12,500) | 1 h virtual | 24 h virtual (configurable) | 5 | thesis-quality runs (may take hours; parallelize) |

Scale `λ`, initial task count and scheduler workloads **proportionally** to machine count. Soft runtime targets (adjust to measured reality and record): one experiment point in `demo` ≤ 60 s; `omegaplus exp run all --profile demo` ≤ ~1 h on a typical 4–8 core laptop. If targets are missed, reduce grid sizes/durations first, and record the reduction.

### 11.3 Per-job / per-attempt fields to record
Per job: `job_id, kind, n_tasks, submit_time, first_attempt_time, fully_scheduled_time, attempts, conflicts, aborts, repairs, work_productive, work_conflict, work_conflict_spurious, work_reaction, work_capacity, outcome, scheduler_id`.
Per attempt (debug flag only): `start, end, tasks_attempted, accepted, rejected, version_lag, staleness_age_mean, staleness_age_max`.

---

## 12. CLI specification

```text
omegaplus bench                                   # M0 micro-benchmark
omegaplus exp list                                # IDs, descriptions, parameter schema
omegaplus exp run <ID|all> --profile demo|full [--seeds N] [--jobs N_PROCS] [--out DIR]
                          [--arm omega|omegaplus|central_push|all] [--set key=value ...]
omegaplus run --config path.yaml                  # single configurable run
omegaplus plot <run_dir> [--fig ID]               # re-plot from saved data only
omegaplus report <run_dir>                        # static HTML report
omegaplus workload validate <file> --map map.yaml # plug-in data check (human-readable errors)
omegaplus workload preview <file|profile>         # prints summary statistics and writes quick CDFs
```
CLI must be a **thin wrapper** over `omegaplus.api` (Section 13). Non-zero exit codes on failure; logging via `logging`, not `print`.

---

## 13. Phase 3 hooks (build now, even though the UI comes later)

These are interface conventions that keep a future Streamlit **or** React/API front-end cheap to add. **Implement no UI-specific code in Phases 1–2.**
1. **Single entry point:** `api.run_experiment(config: ExperimentConfig, *, on_progress=None, cancel_flag_path=None) -> RunResult` and `api.list_experiments() -> list[ExperimentInfo]` (id, title, description, pydantic JSON-schema of parameters). The CLI only calls these.
2. **Config as data:** all configs are pydantic models, JSON/YAML serializable, with defaults and field descriptions (so a UI can auto-generate forms).
3. **Progress and cancel:** runners write `progress.json` regularly and stop cleanly when `cancel.flag` appears in the run folder.
4. **No stdout dependence;** use `logging` and structured results.
5. **Pure plotting:** functions take a results folder and an output folder; figure files are saved to `figures/`; the same functions can return `matplotlib.Figure` objects.
6. **Uploads:** user data goes to `data/uploads/`; all loading goes through `validate_workload_file()` + `CsvTraceWorkload` with a YAML column map.
7. *(Optional, low priority)* **Run discovery:** `api.list_runs()` and `api.load_run(run_dir)` return metadata and file paths from `manifest.json`/`summary.csv`.
8. **No global mutable state;** every run is self-contained and process-safe.
Document these in `docs/PHASE3_HOOKS.md` with a short usage example and a smoke test (`tests/unit/test_api.py`) that runs a tiny experiment via the API, polls `progress.json`, and loads results.

---

## 14. Testing strategy and gates (summary)

| Level | What | When |
|---|---|---|
| Unit | cell state, claim validation (fine/coarse, incremental/gang), engine ordering, distributions, CSV validation | M1–M3 |
| Property (hypothesis) | no over-commit; incremental/gang semantics; monotone `seq`; apply-rule idempotence | M1, M5 |
| Scenario | canonical A=6/B=5 conflict; `repair` / `no_reaction` claim-state scenarios with hand-computed costs | M1, M5 |
| Regression | determinism hash; gossip-off ≡ Omega (S3); paired workload streams | M1, M5 |
| Calibration | soft checks against Section 8/M4 targets, reported (not asserted) in `CALIBRATION.md` | M4 |
| Smoke | `omegaplus exp run <ID> --profile demo --seeds 1` for every experiment | M4, M6, M8 |

Run the full test suite before each gate; run only relevant tests while iterating.

---

## 15. Agent working protocol

### 15.1 Reporting
After each milestone append to `docs/PROGRESS.md`: date, milestone, what was done, test status, measured speeds, assumptions added (IDs), open issues, next step. Keep entries short (≤ 15 lines).

### 15.2 Token and quota discipline
- Read large files selectively (grep/targeted ranges); never paste whole PDFs or the Scala repo into context.
- Write files once; prefer small, targeted edits over regenerating whole files.
- Run long experiments in the background and read only `summary.csv`/log tails, not full outputs.
- Keep docs concise; prefer tables over prose.
- Do not refactor working code without a measured reason.
- If quota is running low: finish the current milestone's gate, update `PROGRESS.md`, and stop cleanly with a "resume here" note.

### 15.3 When to stop and ask the human (blocking cases only)
- Gate 2 (mandatory hard stop).
- The reference files in Section 0 are missing.
- A required behaviour contradicts between the paper and the Scala repo and cannot be resolved by choosing the simpler option.
- Benchmark shows the `demo` profile cannot meet even 10× the soft runtime targets (propose alternatives: smaller grids, PyPy/Numba on hotspots; do **not** switch language without approval).
- A safety invariant fails and you cannot find the cause.

---

## 16. Definition of done

- [ ] All gates 0–3b passed (M7 optional).
- [ ] `pytest` green, including S3 equivalence (event-level), S2 safety, release-path (C1), immutable-base (C2) and same-time-ordering (M6) tests.
- [ ] Review amendments (Appendix D) implemented; stale-waste accounting identity and no-contention control pass.
- [ ] `omegaplus exp run all --profile demo` completes for the **must-have** set (Section 3): Tier A of Table P and G0, G0b, G1–G6, each with PNG + PDF figures. Tier B and optional G experiments are delivered only if quota allows, and their status is recorded in `PROGRESS.md`.
- [ ] `docs/ASSUMPTIONS.md`, `CALIBRATION.md`, `PHASE1_REPORT.md`, `PHASE2_REPORT.md`, `PHASE3_HOOKS.md`, `PROGRESS.md` complete and consistent.
- [ ] README explains install, quick start, configs, plugging in workload data, and reproducing every figure.
- [ ] A human can reproduce any figure from a config and seed; outputs are deterministic.
- [ ] Reports state results honestly, including regimes where Gossip does **not** help and its measured overhead.

---

## Appendix A — Key pseudocode

**Commit validation (fine + incremental):**
```python
def apply_claims(self, claims, now):
    accepted, rejected, touched = [], [], set()
    for c in claims:                       # claims in placement order
        m = c.machine
        if self.free_cpu[m] >= c.cpu and self.free_mem[m] >= c.mem:
            self.free_cpu[m] -= c.cpu; self.free_mem[m] -= c.mem
            self.seq[m] += 1; self.last_change_time[m] = now
            accepted.append(c); touched.add(m)
        else:
            rejected.append(c); touched.add(m)
    # gang: if rejected: roll back accepted changes and reject all
    # coarse (plain Omega only): reject claim if self.seq[m] != txn_base[m]   # immutable base, never view.seq
    post = [(m, self.seq[m], self.free_cpu[m], self.free_mem[m]) for m in touched]
    return accepted, rejected, post
```

**Gossip apply (receiver) and mid-decision reaction:**
```python
def on_message(self, msg, now):
    for d in msg.deltas:
        if d.seq > self.view.seq[d.machine]:
            self.view.update(d, now)                       # free_cpu, free_mem, seq, view_time
            if d.hops < cfg.ttl: self.outbox.add(d.with_hops(d.hops + 1))
            touched_machines.add(d.machine)
    if self.busy and touched_machines:
        invalid = self.tentative.find_infeasible(self.view, touched_machines)
        if invalid:
            policy.react(self, invalid, now)               # ignore | abort_restart | repair
    self.schedule_send_if_needed(now)
```

**Repair policy:**
```python
def repair(sched, invalid, now):
    new = randomized_first_fit(sched.view, invalid)        # re-place only invalid tasks
    sched.tentative.replace(invalid, new)
    sched.pending_commit_time += cfg.repair_alpha * cfg.t_job + cfg.t_task * len(invalid)   # counted as reaction_waste
```

## Appendix B — Example experiment config (G1)

```yaml
id: G1
profile: demo
cluster: configs/clusters/b.yaml
schedulers: {batch: 1, service: 1}
load: {batch_lambda_scale: 3.0}
sweep: {t_job_service: [0.01, 0.03, 0.1, 0.3, 1, 3, 10, 30, 100]}
conflict_mode: fine
txn_mode: incremental
arms:
  - {name: omega, gossip: {enabled: false}}
  - {name: omegaplus_no_reaction, gossip: {enabled: true, k: 3, fanout: 2, interval: 0.1, ttl: 6,
                                          conflict_policy: no_reaction, gossip_content: commit+release}}
  - {name: omegaplus, gossip: {enabled: true, k: 3, fanout: 2, interval: 0.1, ttl: 6,
                                          conflict_policy: repair, repair_alpha: 1.0,
                                          gossip_content: commit+release}}
seeds: 3
outputs: [stale_waste_fraction, stale_waste, conflict_fraction, job_wait, version_lag]
```

## Appendix C — Glossary
**Cell state:** authoritative master record of allocations. **Local view:** scheduler's private copy. **Sync:** copy master → local view. **Transaction/commit:** atomic attempt to apply a scheduler's claims to the master. **Conflict:** claim rejected because it would over-commit (fine) or because the machine changed since sync (coarse). **Delta:** a version-stamped machine-state change. **Busyness:** fraction of time a scheduler spends making decisions. **Stale-state waste:** scheduler busy time lost to conflicts and Gossip-triggered aborts/repairs, per the bucket accounting in Section 9.1.

## Appendix D — Review disposition (v3, final)

**First review (v2):** all critical and major concerns incorporated (release-side deltas, immutable transaction base, measured dissemination, decomposed accounting, substreams, event ordering, tiers).

**Second review — triage against the research principle (reduce wasted work) and the final-year scope**

| Concern | Disposition | Where |
|---|---|---|
| C1 repair vs coarse-OCC semantics | **Resolved by scope:** OmegaPlus runs only with fine + incremental (validator rejects coarse/gang), so no claim reinterprets base versions; `txn_base` is now truly immutable and used by plain-Omega coarse mode only | 2.2, 7.2 |
| C2 tentative-claim contradiction | **Accepted, simplified:** two claim states (ACTIVE, REPLACED) with exact transitions per policy; `no_reaction` leaves claims ACTIVE and counted | 7.2 |
| C3 accounting overlap | **Accepted:** exclusive cause buckets with precedence rules; outcome labels are separate; in-flight excluded from numerator and denominator; spurious-coarse reported separately | 9.1 |
| C4 probe propagation | **Accepted:** probes have their own forwarding/dedup path and never touch views | 7.6, 9.3 |
| C5 ChangeNotice vs StateHint | **Accepted:** two distinct concepts, one outbox/format | 7.1, 7.6 |
| M1 `ignore` naming | **Accepted:** renamed `no_reaction`; primary claim framed as Gossip + reaction | 7.6, 9.5, 10.2 |
| M2 `abort_restart` snapshot | **Accepted:** uses the standard Omega attempt path with a fresh snapshot; policy made optional | 7.2, 7.6 |
| M3 stale pessimistic views | **Decided out of scope** (future work); release deltas kept as supporting infrastructure with an ablation | 2.2, 7.6 |
| M4 no-contention control | **Accepted:** strict (single scheduler) vs low-contention (observed, not asserted) | G0b |
| M5 classification precision | **Replaced** the approximate timing classes by exact two-array labels plus sampled-delta lifecycle records | 9.3, 9.4 |
| M6 `fanout=0` | **Accepted:** explicit no-delivery mode, outbox discarded, no further sends | 7.6 |
| Tier B in definition of done | **Accepted:** Tier B and G7–G10 are optional/should-have, recorded in `PROGRESS.md` | 3, 10, 16 |
