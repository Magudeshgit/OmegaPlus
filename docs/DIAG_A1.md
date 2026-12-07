## diag_topology (full, 2026-12-06T12:14:24.727165+00:00)

| n | k | n*k parity | components | diameter | min_reach@ttl=6 | deg_hist (seed0) | seed_independent_edges |
|---|---|---|---|---|---|---|---|
| 2 | 1 | even | 1 | 1 | 2/2 | `{1: 2}` | False |
| 3 | 2 | even | 1 | 1 | 3/3 | `{2: 3}` | False |
| 5 | 2 | even | 1 | 2 | 5/5 | `{2: 5}` | False |
| 5 | 3 | odd | 1 | 2 | 5/5 | `{2: 1, 3: 4}` | False |
| 5 | 4 | even | 1 | 1 | 5/5 | `{4: 5}` | False |
| 9 | 2 | even | 1 | 4 | 9/9 | `{2: 9}` | False |
| 9 | 3 | odd | 1 | 4 | 9/9 | `{2: 1, 3: 8}` | False |
| 9 | 4 | even | 1 | 2 | 9/9 | `{4: 9}` | False |
| 9 | 6 | even | 1 | 2 | 9/9 | `{6: 9}` | False |
| 10 | 2 | even | 1 | 5 | 10/10 | `{2: 10}` | False |
| 10 | 3 | even | 1 | 3 | 10/10 | `{3: 10}` | False |
| 10 | 4 | even | 1 | 3 | 10/10 | `{4: 10}` | False |
| 10 | 6 | even | 1 | 2 | 10/10 | `{6: 10}` | False |
| 17 | 2 | even | 1 | 8 | 13/17 | `{2: 17}` | False |
| 17 | 3 | odd | 1 | 5 | 17/17 | `{2: 1, 3: 16}` | False |
| 17 | 4 | even | 1 | 4 | 17/17 | `{4: 17}` | False |
| 17 | 6 | even | 1 | 3 | 17/17 | `{6: 17}` | False |
| 20 | 2 | even | 1 | 10 | 13/20 | `{2: 20}` | False |
| 20 | 3 | even | 1 | 6 | 20/20 | `{3: 20}` | False |
| 20 | 4 | even | 1 | 4 | 20/20 | `{4: 20}` | False |
| 20 | 6 | even | 1 | 3 | 20/20 | `{6: 20}` | False |
| 33 | 2 | even | 1 | 16 | 13/33 | `{2: 33}` | False |
| 33 | 3 | odd | 1 | 7 | 32/33 | `{2: 1, 3: 32}` | False |
| 33 | 4 | even | 1 | 6 | 33/33 | `{4: 33}` | False |
| 33 | 6 | even | 1 | 3 | 33/33 | `{6: 33}` | False |
| 64 | 2 | even | 1 | 32 | 13/64 | `{2: 64}` | False |
| 64 | 3 | even | 1 | 9 | 42/64 | `{3: 64}` | False |
| 64 | 4 | even | 1 | 6 | 64/64 | `{4: 64}` | False |
| 64 | 6 | even | 1 | 4 | 64/64 | `{6: 64}` | False |

- Summary: configs_with_incomplete_reach_or_components=6, seed_independent_configs=0

## diag_probe_vs_delta (full, n=20, interval=0.1s, 2026-12-06T12:15:01.406690+00:00)

- Probes (trials=200): first_hop=[mean=68.61ms, med=52.17ms, p90=101.97ms], T50=[mean=369.63ms, med=352.72ms, p90=501.65ms], T90=[mean=532.93ms, med=551.62ms, p90=602.15ms]
- Sampled deltas (n=827): first_send_wait=[mean=50.72ms, med=49.96ms, p90=90.77ms], first_delivery=[mean=52.32ms, med=51.55ms, p90=92.30ms], T50=[mean=325.33ms, med=319.21ms, p90=429.26ms], T90=[mean=539.56ms, med=541.07ms, p90=666.95ms]

## diag_service_wait (full, 2026-12-06T12:29:35.140982+00:00)

| arm | seed | t_job(svc) | arrived | started | not_started | queue_end | wait_mean | wait_censored | svc_repairs (per_att) | svc_ext_max_s | inflight_end (repairs) |
|---|---|---|---|---|---|---|---|---|---|---|---|
| omegaplus | 42 | 30.0 | 19 | 19 | 0 | 0 | 22.687 | 22.687 | 0 (0.000) | 0.000 | True (0) |
| omega | 43 | 100.0 | 17 | 0 | 17 | 21 | 0.000 | 5624.119 | 0 (0.000) | 0.000 | True (0) |

## diag_topology (tiny, 2026-12-07T15:58:52.409283+00:00)

| n | k | n*k parity | components | diameter | min_reach@ttl=6 | deg_hist (seed0) | seed_independent_edges |
|---|---|---|---|---|---|---|---|
| 5 | 2 | even | 1 | 2 | 5/5 | `{2: 5}` | False |
| 5 | 3 | odd | 1 | 2 | 5/5 | `{2: 1, 3: 4}` | False |
| 10 | 2 | even | 1 | 5 | 10/10 | `{2: 10}` | False |
| 10 | 3 | even | 1 | 3 | 10/10 | `{3: 10}` | False |

- Summary: configs_with_incomplete_reach_or_components=0, seed_independent_configs=0

## diag_probe_vs_delta (tiny, n=20, interval=0.1s, 2026-12-07T15:58:58.553522+00:00)

- Probes (trials=40): first_hop=[mean=101.78ms, med=101.73ms, p90=103.09ms], T50=[mean=405.08ms, med=401.85ms, p90=503.33ms], T90=[mean=564.02ms, med=601.12ms, p90=603.44ms]
- Sampled deltas (n=44): first_send_wait=[mean=56.59ms, med=53.37ms, p90=81.60ms], first_delivery=[mean=58.16ms, med=55.13ms, p90=83.20ms], T50=[mean=372.92ms, med=354.53ms, p90=463.80ms], T90=[mean=658.58ms, med=658.58ms, p90=658.58ms]

## diag_service_wait (tiny, 2026-12-07T15:59:04.821308+00:00)

| arm | seed | t_job(svc) | arrived | started | not_started | queue_end | wait_mean | wait_censored | svc_repairs (per_att) | svc_ext_max_s | inflight_end (repairs) |
|---|---|---|---|---|---|---|---|---|---|---|---|
| omegaplus | 42 | 10.0 | 0 | 0 | 0 | 0 | 0.000 | 0.000 | 0 (0.000) | 0.000 | False (0) |
| omega | 43 | 10.0 | 0 | 0 | 0 | 0 | 0.000 | 0.000 | 0 (0.000) | 0.000 | False (0) |

