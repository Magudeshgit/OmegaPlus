# G0 Resource Exhaustion RCA — Implementation Handoff

**Date:** 2026-12-03  
**Purpose:** Fix the G0 run’s resource behavior in code while preserving its simulation configuration.

## Preserve the experiment configuration

Do not reduce or alter the saved G0 workload, duration, machine count, seeds, arms, scheduler counts, arrival rate, Gossip parameters, or worker count to make this pass. In particular, retain the settings in `results/G0/20261203_040745/config.yaml`: 1,000 machines, 1 hour warm-up + 3 measured hours, 3 seeds, batch load 4×, all three G0 arms, `n_jobs: 6`, and `delta_sample_rate: 20`.

The fix belongs in Gossip lifecycle bookkeeping. Do not bypass or simplify the `fanout=0` and `loss_prob=1.0` arms: G0 must continue exercising those modes while checking equivalence.

## Incident evidence

- `results/G0/20261203_040745/progress.json` remains `running`, with 3 of 9 points complete.
- The run directory has no `manifest.json` or summary output, so this run did not complete and provides no G0 result.
- The configured 9 points are 3 arms × 3 seeds. `n_jobs: 6` runs up to six independent simulations concurrently through `ProcessPoolExecutor` in `experiments/runner.py`.
- The user observed high CPU and memory use before VS Code and parts of Windows became unresponsive.

## Likely simulator root cause

Gossip lifecycle diagnostics accumulate and do more work as a run progresses, even when the experiment does not request lifecycle CSV output:

1. `gossip/protocol.py::_maybe_sample_change` stores one `DeltaLifecycleSample` per `delta_sample_rate` change notices. The function is called on commit and release notices whenever Gossip is enabled.
2. `schedulers/omega.py` calls `record_commit_on_machines` on every Gossip-enabled commit.
3. `gossip/protocol.py::record_commit_on_machines` scans the entire historical `delta_samples` dictionary on each call. For matching machines it appends `(scheduler_id, time)` to each sample’s `target_commits` list.
4. Samples and their commit lists are retained for the whole simulation. With `C` commits and `S` accumulated samples, the repeated scans grow toward `O(C × S)` work; the duplicated commit annotations can also consume increasing memory.

Both G0 Gossip arms trigger this path. `fanout=0` clears outgoing messages, and `loss_prob=1.0` drops deliveries, but neither prevents sample creation or commit annotation. In this configuration, `gossip_samples_csv: false` only skips CSV row export in the runner; it does not disable sampling. `track_staleness: false` controls the separate metrics collector.

The six concurrent workers multiply per-simulation memory and CPU pressure. This is the most likely explanation for the resource trend and long stall. The available run artifacts do not prove the precise Windows-side cause.

The reported VS Code exit code `-36863` maps to Chromium’s `Crashpad_HandlerDidNotRespond`. It is not itself an out-of-memory diagnosis; Chromium lists `-536870904` as its out-of-memory exception code. The code therefore fits a crash handler failing under load, but does not identify why it failed. See the [Chromium exit-code enum](https://chromium.googlesource.com/chromium/src/%2B/0790fc36080736e793a4b19c278aca19479cfb1d/tools/metrics/histograms/metadata/stability/enums.xml).

## Recommended code changes

### 1. Make lifecycle collection explicitly opt-in

Add or derive a runtime lifecycle-collection flag and pass it into `GossipProtocol`. When it is off, do not create `DeltaLifecycleSample` objects or record sampled commit annotations. Enable it only for experiments that consume lifecycle diagnostics, such as G2. G0 has no need for those records.

Do not change simulated arrivals, Gossip message/send/drop behavior, random streams, event priorities, authoritative state, or core scheduling decisions. A diagnostics flag must affect only retained measurement data and wall-clock overhead.

### 2. Remove the historical all-samples scan and duplicated commit lists

The current exported `n_target_commits` value is derived from `len(sample.target_commits)`. For that output, replace per-sample tuples with a per-machine cumulative commit count and save each sample’s count baseline when it is created. Increment the count once per commit per unique target machine. At aggregation time, compute each sample’s count from the machine counter minus its baseline. Since samples are created before the current commit is recorded, this preserves the current same-commit inclusion behavior.

If lifecycle output must include each target commit’s scheduler and timestamp to meet the fuller PLAN requirement, keep one append-only commit timeline per machine and store a baseline index in each sample. Query or serialize the timeline range on demand; do not duplicate each commit tuple into every historical sample.

In either representation, a commit must not scan samples for unrelated machines, and the implementation must not retain a growing copy of every later commit on every sample.

### 3. Preserve exact simulation semantics and outputs

- G0 must still run all three configured arms at their current settings.
- G0’s baseline and non-delivering Gossip arms must retain identical core results.
- Lifecycle CSV/count fields that are requested by lifecycle-reporting experiments must remain accurate.
- Disabled diagnostics may produce empty/zero lifecycle fields, but must not change simulation outputs or RNG behavior.

## Tests and acceptance criteria

1. Add a unit test proving that disabled lifecycle collection creates no samples and no target-commit annotations.
2. Add enabled-path tests verifying sampled delivery records and `n_target_commits` (or timeline-derived equivalents), including a commit at the sample’s creation time.
3. Add a deterministic scaling test based on operation counts, not a fragile wall-clock threshold, showing that commit bookkeeping no longer scans the full historical sample set or duplicates commit history per sample.
4. Keep the existing small G0/S3 event-trace and job-record equivalence test green.
5. Run the unchanged saved G0 configuration as acceptance: all 9 points complete and produce summary/manifest artifacts while preserving equivalence. Check worker RSS during the run to confirm memory remains bounded. Do not “fix” the acceptance run by lowering its configured workload or concurrency.

## Principle assessment

The identified path is measurement bookkeeping; it does not itself mutate authoritative machine state or choose placements. This is an implementation scalability defect, not evidence against the OmegaPlus principle. However, the interrupted G0 run is incomplete and cannot be reported as a successful full-profile equivalence result. The existing S3 event-trace regression uses a small workload, so keep it as the direct semantic check and use the unchanged G0 configuration to confirm the optimized implementation completes at the intended scale.
