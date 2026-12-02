# Topology state: roadmap in small PRs

This is the delivery plan for [topology-state.md](topology-state.md). The stage PRs (#120, #121, #122) proved
the design, but #121 and #122 are too big to review: about 3.2k and 1.9k non-test lines. This plan lands the
same result as a stack of small PRs, starting from #124. It also drops the parts that measured no gain.

## Where the win comes from
We measured #124, S1, the group index (S7), the lazy universe (S3, with and without the group index), #121 and
#122's index against each other. The benchmarks ran interleaved, 6 rounds. B/op and allocs are exact; time
differences under about 10% are noise.

| benchmark | main → full overlay engine (#121) | of which the lazy universe alone (S3) |
|---|---|---|
| `NewTopology`, 50 NodePools | 2.07 s → 4.4 ms | 100% |
| `NewTopologyCached`, 1000 existing pods | 31.2 → 5.6 ms | 91% |
| `TopologyAndNewScheduler`, 1000 nodes | 552 → 34.6 ms | 95% |
| `Scheduling1000` (Solve) | flat | flat |

- **The lazy universe does most of the work.** Main rebuilds the domain universe for every topology key,
  NodePool and instance type in every simulation (`buildDomainGroups`). That is 14% of drift CPU on KWOK at 3k
  pods. Building it per key, on demand, is about 200 lines, ungated, and gives almost the whole win.
- **What's left is listing existing pods.** The rest of #121's cached-build gain (−29% vs the lazy universe
  alone) is, by profile, listing each count key once (S6). The index (Stage 3) then takes it from 5.6 to 1.4 ms (−75%).
- **The overlay's dictionaries, dense groups and hostname overlay** didn't move any benchmark, so they are parked
  (Stage 2b). The same goes for the group index.
- **The index doesn't need the overlay engine.** It needs only the count key and the count-source seam from S6.
- **Order follows from that.** Ungated Stage 2 steps come first, because every user gets them. The index is gated
  (Alpha, off by default) and builds on S6.

## Rules for every PR
- **Lint and suites pass on every PR alone.** It builds, passes the suites, and gets 0 issues from the repo
  golangci-lint. Each piece is wired in by the PR that adds it, so the linter never sees unused building blocks.
- **No behaviour change**, except in a PR labelled as one. That PR carries its own failing test first.
- **The group hash doesn't change.** The topology group hash stays bit-for-bit equal to main's.
- **The API only grows.** #124's public API gains things; nothing is changed or removed.
- **Shadowed from S2 on.** Every simulation in the suites is compared against today's engine
  (`//go:build topologyshadow`, CI job `topology-shadow`), with 0 mismatches.
- **Small:** about 400 non-test lines or fewer.

## Sequence

### 0. The seam (#124)
- `topology.Simulate(ctx, kubeClient, cluster, Input)` returns a `Simulation` with `Update`, `AddRequirements`,
  `Register`, `Place` and `GetTopologyZoneConstraints`. Those are main's method names, called from main's call sites.
- `Place` is `Record`, with its arguments bundled into a `Target{Taints, Requirements}`.
- Today's engine moves nearly verbatim into `internal/engine`.
- +240/−75 non-test lines (`git diff -M` against main 748b37cd5).

### Stage 2: faster engine, ungated (each step checked against a frozen copy of today's engine)
| # | PR | non-test size (approx.) |
|---|---|---|
| S1 | `refactor`: simulations run on a copy of the engine in `pkg/state/topology`; `internal/engine` becomes the tagged oracle | +121/−159 (`git diff -C --find-copies-harder`) |
| S2 | `test`: shadow every `Simulate` against the oracle. Adds the CI job, a Makefile target, golangci linting with the tag, differential and adversarial tests, `BenchmarkNewTopologyCached` and `BenchmarkTopologyAndNewScheduler` | ~30 production, ~450 tagged |
| S3 | `perf`: build the domain universe lazily, per topology key. **Most of the win** (see above) | +201/−83 (scratch, on top of the group index) |
| S4 | `perf`: build and seed a topology group only for a new group identity (hash = main's) | ~+200/−110 |
| S5 | `perf`: `Simulation.Close`; a `Scheduler` becomes single-use | small |
| S6 | `perf`: list each count key once per simulation; one pass over the state nodes per key; the count-source seam | ~330 |

### Stage 3: index mode, behind the `TopologyState` feature gate
The index raises the throughput of the serial disruption loop. It doesn't lower CPU per simulation: drift and
blocked passes simulate their candidates one after another, so a faster build lets more of them through. KWOK
results, one run per cell (Stage 2 is #122's image with the gate off, i.e. #121's list mode):

| case | main | Stage 2 (#121) | Stage 3 (#122) | Stage 3 vs Stage 2 |
|---|---|---|---|---|
| 10k pods: drift commands in 80 min | 684 | 919 | 1135 | **+23%** |
| 10k pods: topology build, drift mean | 827 ms | 159 ms | 35 ms | −78% |
| 10k pods: drift CPU per simulation | 2477 ms | 1538 ms | 1566 ms | ≈ |
| blocked drift (3k pods): simulations in 600 s | 980 | 1695 | 2086 | **+23%** |
| blocked drift: CPU per simulation | 1019 ms | 530 ms | 469 ms | −11.5% |

Stage 3's graduation criteria are disruption throughput and latency on large clusters.

| # | PR | non-test size (approx.) |
|---|---|---|
| P1 | `refactor`: a long-lived `topology.State` with `State.Simulate`, passed to `NewProvisioner` as a positional parameter; list mode only. The package-level `Simulate` stays | ~110 |
| P2 | `refactor`: count the initial groups after one snapshot pin (a no-op in list mode) | small |
| P3 | `feat`: an internal copy-on-write map and label-set interning | ~300 |
| P4 | `feat`: an index of pod and node topology facts, fed by `State` write verbs; `WithIndex` and `SetSynced`/`Synced`, with no production caller yet | ~400 |
| P5 | `feat`: in index mode, a simulation counts from one pinned snapshot (by scan); suites in index mode; CI job | ~400 |
| P6 | `perf`: keep used count keys up to date incrementally; TTL/LRU eviction | ~360 |
| P7 | `feat`: `karpenter_topology_state_*` metrics | ~175 |
| P8 | `feat`: the gate, with Pod/Node informer handlers feeding the State and the wiring in `NewControllers` | ~175 |

### Stage 2b: parked until a measurement shows a gain
| # | PR | why parked |
|---|---|---|
| S7 | Index topology groups by owner and selector | No benchmark moved here, and Solve is under 1% of KWOK CPU (at most 0.88%). It helps provisioning with hundreds of groups. |
| S8 | Per-simulation domain dictionaries and masks | No measured gain. |
| S9 | Dense groups for keys other than hostname | No measured gain. Changes tie order (random per (simulation, group) instead of per call). |
| S10 | Hostname groups overlay shared counts | No measured gain. Changes hostname tie order (by rank). Carries a known allocation trap (`BenchmarkScheduling1000` B/op ×5 if done naively). |

What would settle Stage 2b: a KWOK drift run of the S6 tip with the gate off, compared with #121's 727 ms CPU per
simulation at 3k pods.

### Behaviour changes (each its own PR, validated with the shadow set to expect that one difference)
| # | change |
|---|---|
| B1 | Topology groups created mid-solve (by preference relaxation) replay the solve's earlier placements. This is a bug on main today: two pods with a `DoNotSchedule` zone spread (maxSkew 1) can land in one zone. Can land any time after S2. |
| B2 | Forward `AllowUndefinedWellKnownLabels` for planned NodeClaims. `TopologyNodeFilter.Matches` has dropped it since #852. |
| B3 | Seed pod anti-affinity and inverse anti-affinity groups with every domain, not only the domains the creating pod tolerates. Inverse seeding on main also depends on `sync.Map` iteration order. |
| B4 | The group identity hash includes node-filter values, `minDomains` and pod-affinity tolerations (#24). Needs B1 first. |
| B5 | Take the hostname fast path only for `In` with one value, not `NotIn` with one value (#20). |
| B6 | Optional: drop hostname registration. It changes no decision today, only the `counts = …` text in topology errors. |
| B7 | A spread constraint with `matchLabelKeys` and a nil `labelSelector` panics. One-line fix. |

### Stage 4 (later)
- A per-pod plan (`Prepare`).
- An optional per-pass snapshot pin.
- Inverse anti-affinity fed by informers.
- The gate to beta and GA, then deleting the oracle.

## How we know each step is right
- **Stage 2:** S2's shadow compares every simulation in the suites with the oracle, alongside a differential test
  and fuzzing. Each perf PR carries an interleaved benchstat against its parent.
- **Stage 3:** an index-vs-list differential under churn, the shadow running on the index, a real-informer
  relist/tombstone test, and a KWOK A/B against main.
- **The proven reference implementations** are #121 and #122. The split's code is taken from them file by file.
  The differences are the ones listed above: parked steps, no #119 replay until B1, and #124's API.

## Open questions
1. Should `Register` stay hostname-only, as all of main's callers are, or accept any key?
2. Should Stage 2b stay parked after the KWOK check of the S6 tip?
3. Should the informer handlers run only on the leader, instead of keeping a warm index on standbys?
4. Stage 4 scope: `Prepare`, a per-pass pin, and inverse anti-affinity fed by informers (see the RFC).
