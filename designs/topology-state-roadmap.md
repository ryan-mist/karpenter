# Topology state: roadmap in small PRs

This is the delivery plan for [topology-state.md](topology-state.md). The stage PRs (#120, #121, #122) proved
the design, but #121 and #122 are about 3.2k and 1.9k non-test lines, which is too big to review. This plan
re-lands the same end state as a stack of small PRs, starting from #124.

## Rules for every PR
- It builds, passes the suites, and gets 0 issues from the repo golangci-lint on its own. Each piece is wired in
  the PR that adds it, so the linter never sees unused building blocks.
- **No behaviour change**, except where a PR is labelled as one. Behaviour changes get their own PR with a
  failing test first.
- The topology group hash stays bit-for-bit equal to main's.
- #124's public API only grows; nothing is changed or removed.
- From S2 on, every simulation in the suites is shadowed against today's engine (`//go:build topologyshadow`,
  CI job `topology-shadow`), and must show 0 mismatches.
- About 400 non-test lines or fewer per PR.

## Sequence

### 0. The seam (#124)
`topology.Simulate(ctx, kubeClient, cluster, Input)` returns a `Simulation` with
`Update`, `AddRequirements`, `Register`, `Place` and `GetTopologyZoneConstraints`. Those are main's method names
and main's call sites. `Place` is `Record` with its arguments bundled into a `Target{Taints, Requirements}`.
Today's engine moves verbatim into `internal/engine`. The PR is +238/−73 non-test lines.

### Stage 2: overlay engine (replaces #121), rewritten in place
Each step rewrites one part of the engine and is checked against a frozen copy of today's engine.

| # | PR | non-test size (approx.) |
|---|---|---|
| S1 | `refactor`: simulations run on a copy of the engine in `pkg/state/topology`; `internal/engine` becomes the tagged oracle | +121/−159 (`git diff -C --find-copies-harder`) |
| S2 | `test`: shadow every `Simulate` against the oracle; CI job, Makefile target, golangci linting with the tag, differential and adversarial tests | ~30 production, ~450 tagged |
| S3 | `perf`: index topology groups by owner and selector, so placing a pod no longer scans every group | +148/−29 |
| S4 | `perf`: build the domain universe lazily, per topology key. This is most of the `NewTopology` win (50 NodePools: 2.15 s → 4.9 ms, 108 M → 140 k allocs) | +201/−83 |
| S5 | `perf`: build and seed a group only for a new group identity (hash = main's) | ~+200/−110 |
| S6 | `perf`: add `Simulation.Close`; a `Scheduler` becomes single-use | small |
| S7 | `perf`: list each count key once per simulation (replaces per-group `countDomains`) | ~330 |
| S8 | `perf`: per-simulation domain dictionaries and masks | ~270 |
| S9 | `perf`: dense groups for keys other than hostname. **Tie order changes here**: random per (simulation, group) instead of per call | ~250 |
| S10 | `perf`: hostname groups overlay shared counts, with ties by rank. Must keep `BenchmarkScheduling1000` B/op flat | ~200 |

### Behaviour changes (each its own PR, validated with the shadow set to expect that one difference)
| # | change |
|---|---|
| B1 | Topology groups created mid-solve (by preference relaxation) replay the solve's earlier placements. This is a bug on main today: two pods with a `DoNotSchedule` zone spread (maxSkew 1) can land in one zone. |
| B2 | Forward `AllowUndefinedWellKnownLabels` for planned NodeClaims. `TopologyNodeFilter.Matches` has dropped it since #852. |
| B3 | Seed pod anti-affinity and inverse anti-affinity groups with every domain, not just the domains the creating pod tolerates. Inverse seeding on main also depends on `sync.Map` iteration order. |
| B4 | The group identity hash includes node-filter values, `minDomains` and pod-affinity tolerations (#24). Needs B1 first. |
| B5 | Take the hostname fast path only for `In` with one value, not for `NotIn` with one value (#20). |
| B6 | Optional: drop hostname registration. It changes no decision today, only the `counts = …` text in topology errors. |
| B7 | A spread constraint with `matchLabelKeys` and a nil `labelSelector` panics. One-line fix. |

### Stage 3: index mode (replaces #122), behind feature gate `TopologyState`
Comes right after Stage 2. The index lowers latency and raises throughput of the serial disruption loop; it does
not lower CPU per simulation. Drift and blocked passes simulate their candidates one after another, so a faster
topology build lets more of them through. KWOK, n=1 per cell:

| case | main | Stage 2 | Stage 3 | Stage 3 vs Stage 2 |
|---|---|---|---|---|
| 10k pods: drift commands in 80 min | 684 | 919 | 1135 | **+23%** |
| 10k pods: topology build, drift mean | 827 ms | 159 ms | 35 ms | −78% |
| 10k pods: drift CPU per simulation | 2477 ms | 1538 ms | 1566 ms | ≈ |
| blocked drift (3k pods): simulations in 600 s | 980 | 1695 | 2086 | **+23%** |
| blocked drift: CPU per simulation | 1019 ms | 530 ms | 469 ms | −11.5% |

Stage 2 carries the CPU and memory win (−37% drift CPU per simulation at 10k pods). Stage 3's graduation criteria
are disruption throughput and latency on large clusters.

| # | PR | non-test size (approx.) |
|---|---|---|
| P1 | `refactor`: a long-lived `topology.State` with `State.Simulate`; `NewProvisioner` takes it as a positional parameter; list mode only | ~110 |
| P2 | `refactor`: a count-source seam; initial groups are counted after one pin, which is a no-op in list mode | ~110 |
| P3 | `feat`: internal copy-on-write map and label-set interning | ~300 |
| P4 | `feat`: an index of pod and node topology facts, fed by `State` write verbs | ~400 |
| P5 | `feat`: in index mode, a simulation counts from one pinned snapshot (by scan); suites in index mode; CI job | ~400 |
| P6 | `perf`: keep used count keys up to date incrementally; TTL/LRU eviction | ~360 |
| P7 | `feat`: `karpenter_topology_state_*` metrics | ~175 |
| P8 | `feat`: the gate; Pod/Node informer handlers feed the State; wiring in `NewControllers` | ~175 |

### Stage 4 (later)
A per-pod plan (`Prepare`), an optional per-pass snapshot pin, inverse anti-affinity fed by informers, the gate to
beta/GA, and deleting the oracle.

## How we know the split equals the stage PRs
- **Stage 2's tip vs #121**, limited to `pkg/state/topology` and with #121's method names mapped to #124's: every
  remaining difference must be one of these.
  - No B1 replay.
  - No `State`.
  - `Register` is a verb, instead of `Target.Hostname` and `Planned`.
  - The field is named `Input.PodsToSchedule`.
  - Tests for those are dropped.
- **The oracle (`internal/engine`)** changes only by the test hooks #121 adds.
- **Allocations** (B/op, allocs/op) are within 1% of #121's on the same benchmarks.
- **Stage 3:** an index-vs-list differential under churn, the shadow running on the index, a real-informer
  relist/tombstone test, and a KWOK A/B against main.

## Open questions
1. Should `Register` stay hostname-only, as all of main's callers are, or accept any key?
2. When does B1 land? The proposal is right after S10. Landing it earlier means the oracle and every step carry
   the replay.
