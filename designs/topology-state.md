# Scheduling Topology State

Make scheduling topology its own component in `pkg/state/topology`: a per-simulation `topology.Simulation` that the
scheduler calls, and later a long-lived `topology.State` that keeps existing pods' topology up to date. The component
sits beside `state.Cluster`, not inside it.

> **Implementation.** The delivery plan is [topology-state-roadmap.md](topology-state-roadmap.md): the seam
> [#124](https://github.com/ryan-mist/karpenter/pull/124), then Stage 2 (faster engine, ungated), then Stage 3 (index
> mode, gated), with behaviour changes as separate PRs. The stage PRs
> [#120](https://github.com/ryan-mist/karpenter/pull/120), [#121](https://github.com/ryan-mist/karpenter/pull/121) and
> [#122](https://github.com/ryan-mist/karpenter/pull/122) proved the design end to end and remain the reference
> implementation; the roadmap's PRs take their code file by file. The bug fix
> [#119](https://github.com/ryan-mist/karpenter/pull/119) becomes behaviour PR B1.
>
> Earlier iteration, for history: RFC [#40](https://github.com/ryan-mist/karpenter/pull/40) and its two PR stacks,
> scheduler side [#29](https://github.com/ryan-mist/karpenter/pull/29)→[#47](https://github.com/ryan-mist/karpenter/pull/47) and cluster-state index [#27](https://github.com/ryan-mist/karpenter/pull/27)→[#46](https://github.com/ryan-mist/karpenter/pull/46) ("r211"),
> attached a topology index to `state.Cluster`. This design replaces that approach (see Alternatives).
> Related tier-1 PRs on today's engine: [#19](https://github.com/ryan-mist/karpenter/pull/19)–[#26](https://github.com/ryan-mist/karpenter/pull/26)
> (#21 merged upstream as [kubernetes-sigs/karpenter#3458](https://github.com/kubernetes-sigs/karpenter/pull/3458)).

## Motivation

Every scheduling simulation builds topology from scratch. `Provisioner.NewScheduler` calls `scheduler.NewTopology` once
per provisioning batch, and disruption calls it once per candidate simulation: every single-node candidate, every
multi-node binary-search step, every validation. Each build:
1. intersects every NodePool's requirements with every instance type to learn which zones and hosts are possible
   (`buildDomainGroups`);
2. lists and deep-copies the matching pods for every topology group, and `Get`s each pod's node (`countDomains`);
3. then throws all of it away.

Between two simulations only the candidate set changes. The NodePools, instance types and existing pods are the same.

**Evidence:**
- On KWOK (AWS provider, 10 tainted NodePools, 100 Deployments with zone/hostname spread and anti-affinity, 3000 pods),
  `NewTopology` is **25% of controller CPU during drift** and 16% during consolidation.
- One `NewTopology` call costs about **30 ms per NodePool**: 100 NodePools take about 3 s per call (p99 4 s), and the
  provisioner's p99 is 8.4 s. Cluster size is the second factor: 10k pods roughly doubles the cost.
- Simulations per disruption pass multiply this. A new metric measures it: drift averages 4 simulations per pass (p90
  10) on a healthy cluster, and 42 (p90 195) when candidates are blocked. Single-node consolidation averages 12–27 (p90
  up to 89).

**Today** (orange: the per-simulation cost centers):

![Today: scheduling topology rebuilt for every simulation](./images/topology-state/today.png)

**Related issues:**
- [#2972](https://github.com/kubernetes-sigs/karpenter/issues/2972): high CPU during consolidation at scale. A contributor
  calls recomputing topology per consolidation candidate "particularly painful".
- [#3197](https://github.com/kubernetes-sigs/karpenter/issues/3197): drift is a bottleneck in large clusters.
  Suggestion: "reuse scheduling-simulation state across candidates".
- [#2954](https://github.com/kubernetes-sigs/karpenter/issues/2954) / [#2958](https://github.com/kubernetes-sigs/karpenter/issues/2958):
  a v1.11.0 CPU regression scaling with NodePool count, traced to `buildDomainGroups`.
- [#2779](https://github.com/kubernetes-sigs/karpenter/issues/2779): a v1.8.4 memory regression in topology domain
  construction.
- [#2997](https://github.com/kubernetes-sigs/karpenter/issues/2997): perf regressions escape single-run benchmarks.

### Use Cases
1. A drift rollout over hundreds of nodes, where each pass tries several candidates and each candidate rebuilds
   topology.
2. Consolidation on a large cluster, which evaluates dozens of candidates per pass.
3. Clusters with many NodePools (tens to hundreds), where building the domain universe dominates each simulation.

### Non-Goals
- Changing scheduling decisions. Every stage keeps today's decisions; known quirks become separate behavior-change PRs
  (B1–B7 in the roadmap).
- The other per-simulation costs in `NewScheduler` (instance-type filtering, daemon overhead, reservations). They're
  out of scope here, though they're the next hot spot after this change.
- Changes to `state.Cluster`.

## Proposal

The scheduler stops owning topology. Each scheduling simulation opens a `topology.Simulation` and calls five verbs, with
main's names at main's call sites. Everything else (groups, counts, the domain universe) is internal to
`pkg/state/topology`. That package sits next to the other standalone stores in `pkg/state` (`cost`, `nodepoolbackoff`,
`nodepoolhealth`, `prediction`, `virtualpods`). A long-lived `topology.State` is added only when there is something to
keep between simulations: the index (Stage 3).

![Proposed: topology.State and topology.Simulation in pkg/state/topology](./images/topology-state/proposed.png)

_The end state, after Stage 3. Blue: new and staying. Grey: unchanged. Dashed amber: test-only. Purple: inputs and the
informer cache._

### Proposed Spec

The API as of #124:

```go
// package sigs.k8s.io/karpenter/pkg/state/topology

// Simulate opens a topology simulation. kubeClient is the cached client that pods, nodes and namespaces are listed
// from; cluster supplies existing pods' required anti-affinity terms and is only read.
func Simulate(ctx context.Context, kubeClient client.Client, cluster *state.Cluster, in Input) (Simulation, error)

type Input struct {
	PodsToSchedule    []*corev1.Pod // not counted where they run now; their constraints are registered
	StateNodes        []*state.StateNode
	NodePools         []*v1.NodePool
	InstanceTypes     map[string][]*cloudprovider.InstanceType // NodePool name -> instance types
	IgnorePreferences bool
}

// Target is a node a pod may be placed on: an existing node, an in-flight NodeClaim, or a NodeClaim being planned.
type Target struct {
	Taints       []corev1.Taint
	Requirements scheduling.Requirements // node ∩ pod ∩ volume (∩ DRA for NodeClaims)
}

// Simulation is one scheduling simulation's view of topology. It is not safe for concurrent use, except that
// AddRequirements may run concurrently with itself (the scheduler checks candidate nodes in parallel).
type Simulation interface {
	Update(ctx context.Context, pod *corev1.Pod) error // re-derive the pod's constraints (after relaxing)
	AddRequirements(pod *corev1.Pod, podRequirements scheduling.Requirements, target Target) (scheduling.Requirements, error)
	Register(topologyKey, domain string) // add an empty domain; called from NewExistingNode and NodeClaim.Add, as on main
	Place(pod *corev1.Pod, target Target) // main's Record, with its arguments bundled into a Target
	GetTopologyZoneConstraints(pod *corev1.Pod, podRequirements scheduling.Requirements) (sets.Set[string], bool)
}
```

`scheduling.NewTopology` keeps its parameters and returns the `Simulation`, which `NewScheduler` takes in place of
`*Topology`. Today's engine moves into `pkg/state/topology/internal/engine` nearly verbatim (its preference policy
becomes a bool, and `TopologyListOptions`/`IgnoredForTopology` move to `pkg/utils/pod`).

Added later; the API only grows (roadmap rules):

```go
// Stage 2, S5: a Scheduler becomes single-use and closes its Simulation at the end of Solve.
Close() // on Simulation: releases the simulation (and, in index mode, its pinned snapshot); idempotent

// Stage 3, P1: a long-lived State (one per process, safe for concurrent use), list mode only at first.
type State struct{ /* ... */ }
func NewState(clk clock.Clock, kubeClient client.Client, cluster *state.Cluster, opts ...option.Function[Options]) *State
func (s *State) Simulate(ctx context.Context, in Input) (Simulation, error)

// Stage 3, P4: the write path and the index option. Nothing in production calls them until P8, where the
// TopologyState gate sets WithIndex and Pod/Node informer handlers call the write verbs and SetSynced.
func (s *State) UpdatePod(*corev1.Pod)
func (s *State) DeletePod(types.UID)
func (s *State) UpdateNode(*corev1.Node)
func (s *State) DeleteNode(name string)
func (s *State) SetSynced(func() bool)
func (s *State) Synced() bool
func WithIndex(enabled bool) option.Function[Options]
```

With P1, `provisioning.NewProvisioner` takes the `*topology.State` as a positional parameter, so a caller that misses
it fails to compile instead of silently falling back. `NewControllers` builds the State and passes it to both the
provisioner and static provisioning; its own signature doesn't change. The package-level `Simulate` stays (the API only
grows) and always runs in list mode. From P5, `pkg/state/topology/topologytest` provides `NewState` and `Sync`
(feeding the State in suites that don't run informers).

### How It Works

**The seam (#124).** `Simulate` wraps today's engine. Each call is one `NewTopology`; the verbs forward to main's
methods. Decisions, counts and error text are main's.

**Domain universe (Stage 2, S3).** Built lazily, only for the topology keys a simulation uses, from per-NodePool domain
sources. This removes the NodePool × instance-type × key work (`buildDomainGroups`) from every simulation, and is most
of the win (see Results).

**Group identity vs count key (S4, S6).** A *group* is one topology rule as the scheduler sees it: type, key, selector,
namespaces, node filter, maxSkew, minDomains. Its identity hash stays bit-for-bit mainline's `TopologyGroup.Hash()`
(which leaves out minDomains and the node filter's values until B4), and a group is built and seeded only for a new
identity. A *count key* is the subset that determines the existing-pod counts: key, namespaces, selector and node
filter. Groups that differ only in maxSkew or type share their counts.

**Count sources (S6 seam, Stage 3).** `Simulate` picks one internally; the scheduler can't tell which:
- *List mode* (default, and the fallback while the index is unsynced): each count key is listed once per simulation
  from the informer cache, with one pass over the state nodes per key.
- *Index mode* (gate on and synced): the State keeps per-count-key counts up to date from informer events, using
  copy-on-write maps, interned label sets, and pod facts partitioned by namespace. Each Simulation pins one immutable
  snapshot. A simulation's initial count keys are registered in one batch before the pin. A key first needed later is
  counted from the pinned snapshot, so a simulation never mixes generations. Pods being rescheduled are subtracted
  from the pinned counts. Unused groups are dropped by TTL/LRU.

The index needs only the count key and the count-source seam, not the overlay engine's group representation.

**Parked (Stage 2b).** #121 also has per-simulation domain dictionaries and masks, dense groups, a hostname overlay over
shared counts, and a group index. None moved a benchmark, so they land only if a measurement shows a gain.

Inverse anti-affinity (existing pods' required anti-affinity terms) is read from `Cluster.ForPodsWithAntiAffinity`
once per `Simulate`, exactly as today.

### Interaction with Existing Features
- **Provisioning and disruption** (drift, consolidation, repair, validation) all reach topology through
  `Provisioner.NewScheduler`. Disruption code doesn't change.
- **Static provisioning** shares the one State (Stage 3) and never simulates.
- **Scheduling decisions:** unchanged through Stages 2 and 3. The only planned difference is tie order between
  equal-count domains (random per call today, random per (simulation, group) with dense groups), and it comes only with
  Stage 2b's S9 and S10. Mid-solve groups don't replay earlier placements until B1, as on main.
- **`state.Cluster`** is untouched, and nothing in it imports the new package.

### Observability
- `karpenter_topology_state_simulations_total{source=disabled|unsynced|index}` (Stage 3, P7): shows which count source
  each simulation used, so a silent fallback to list mode is visible.
- Index metrics (P7): pods, label sets and registered groups (gauges); `group_lookups_total{result=hit|registered|scanned}`,
  `group_scan_duration_seconds`, `group_registrations_total`, `group_registration_duration_seconds`,
  `group_evictions_total`, `events_total{kind,result}` and `event_duration_seconds`.
- `karpenter_voluntary_disruption_scheduling_simulations_per_pass{reason,consolidation_type}`: simulations per
  disruption pass. Proposed separately; it's how this design was measured.
- `karpenter_scheduler_topology_build_duration_seconds` (already upstream) is unchanged.

### Edge Cases
- **Relaxation mid-solve** changes a group's hash, so a new group is created mid-simulation. On main it ignores the
  solve's earlier placements (two pods with a `DoNotSchedule` zone spread, maxSkew 1, can land in one zone). Every
  stage keeps that; B1 fixes it.
- **Rescheduled pods** (disruption candidates' pods) aren't counted where they currently run, in either mode.
- **Index not synced** (startup, or a new leader) uses list mode, recorded as `source=unsynced`.
- **Informer relist and tombstones** (`DeletedFinalStateUnknown`, a same-name pod with a new UID) are covered by a test
  with a real client-go informer.
- **Memory (index mode):** about 320 B/pod when pods share label sets, about 1 KB/pod with per-pod labels
  (StatefulSets). Pods that can't count (unscheduled, terminal, terminating) get no stored facts. Informer handlers
  run on every replica, so standbys hold a warm index.

## Rollout

The stage PRs (#120, #121, #122) proved the design, but #121 and #122 are too big to review. The same end state lands
as a stack of small PRs, each building, linting and passing the suites on its own. The PR list, sizes and rules are in
[topology-state-roadmap.md](topology-state-roadmap.md).

```mermaid
flowchart LR
  P0["#124 seam<br/>topology.Simulate,<br/>today's engine inside"] --> S2["Stage 2, ungated<br/>copy + shadow · lazy universe ·<br/>identity · Close · list-once"]
  S2 --> S3["Stage 3, gate TopologyState<br/>State · index · metrics · gate"]
  S3 --> S4["Stage 4 (later)<br/>Prepare · per-pass pin ·<br/>informer-fed inverse terms · beta/GA"]
  S2 -.-> S2b["Stage 2b (parked)<br/>group index · dicts · dense ·<br/>hostname overlay"]
  S2 -.-> B["Behaviour changes B1–B7<br/>(B1 = #119, any time after S2)"]
```

- **#124, the seam:** `topology.Simulate` and the five verbs, today's engine moved nearly verbatim. No behaviour change.
- **Stage 2 (S1–S6), ungated:** simulations run on a working copy of the engine, shadowed against a frozen copy of
  today's engine (the oracle, behind `//go:build topologyshadow`); then the lazy universe, build-once group identity,
  `Close`, and list-once with the count-source seam. Every user gets these.
- **Stage 3 (P1–P8), behind the `TopologyState` gate (Alpha, off by default):** `State` and the positional
  `NewProvisioner` parameter, then the index, metrics and the gate.
- **Stage 2b, parked** until a measurement shows a gain (see Open Questions).
- **Behaviour changes B1–B7,** each its own PR, validated with the shadow set to expect that one difference.

The reference implementation's stages (#120–#122) are pictured below. The roadmap reaches the same end state in a
different order (no `State` until Stage 3, the overlay's representation parked), so the intermediate pictures don't
match the roadmap's PRs one to one. Green: new in that stage, amber: changed, faded: not yet.

<table>
<tr><td><b>Stage 0</b>: cheap wins on today's engine (tier-1 PRs, deep-copy skip, sims-per-pass metric)<br><img src="./images/topology-state/stage0.png" width="100%"></td>
<td><b>Stage 1</b> (#120): the box, today's engine inside, list mode<br><img src="./images/topology-state/stage1.png" width="100%"></td></tr>
<tr><td><b>Stage 2</b> (#121): overlay engine inside, old engine as a test oracle<br><img src="./images/topology-state/stage2.png" width="100%"></td>
<td><b>Stage 3</b> (#122): index fed by the informer, behind the gate<br><img src="./images/topology-state/stage3.png" width="100%"></td></tr>
</table>

| step | behavior change | how it's proven |
|---|---|---|
| #124 seam | none | lint 0 issues on every commit; suites match main (only the 7 pre-existing DRA failures); property seeds 1–5 pass; interleaved benchmarks all within noise |
| Stage 2 | none | every simulation in the suites shadowed against the oracle (CI job `topology-shadow`), 0 mismatches; differential and fuzz tests; a benchstat against its parent per perf PR. Reference #121: 0 mismatches, plus mutation testing |
| Stage 3 | none, gate off by default | index-vs-list differential under churn (reference #122: 7.5k comparisons, 0 mismatches); the shadow running on the index; real-informer relist test; KWOK A/B against main |

## Results

### Where the win comes from (microbenchmarks, 6 interleaved rounds)
#124 (main's engine), S1, the group index (S7), the lazy universe (S3, with and without the group index), the full
overlay engine (#121) and #122's index were measured in one interleaved run. B/op and allocs are exact; time
differences under about 10% are noise. The per-benchmark table is in the
[roadmap](topology-state-roadmap.md#where-the-win-comes-from).
- **The lazy universe (S3) gives 91–100% of the full overlay engine's build win:** 100% of `NewTopology` at 50
  NodePools (2.07 s → 4.4 ms with #121), 91% of `NewTopologyCached` with 1000 existing pods (31.2 → 5.6 ms), and 95%
  of `TopologyAndNewScheduler` with 1000 nodes (552 → 34.6 ms).
- **What's left is listing existing pods.** The rest of #121's cached-build gain (−29% vs the lazy universe alone) is,
  by profile, listing each count key once (S6); the index then takes it from 5.6 to 1.4 ms (−75%).
- **Solve is flat** in every variant (`Scheduling1000`), and the group index, dictionaries, dense groups and hostname
  overlay moved no benchmark. That is why they are parked.
- On KWOK (main, 3k pods), `buildDomainGroups` is 14.4% of drift CPU and `countDomains` 10.5%. KWOK has thousands of
  existing pods, so listing is a larger part of the real cost than in the fake-client benchmarks: by profile shares,
  the lazy universe alone would capture roughly 55–60% of the KWOK build-time win (estimated, not measured).

### KWOK, config T (AWS provider in KWOK mode, config above, two clusters, each pair run at the same time)
| metric | main (n=3) | Stage 3, gate on (n=2) | Stage 2 only, gate off (n=1) |
|---|---|---|---|
| drift CPU ms per simulation | 1303 | 681 (**−48%**) | 727 (−44%) |
| drift alloc MB per simulation | 408 | 173 (**−58%**) | 182 (−55%) |
| consolidation CPU ms per simulation | 1384 | 908 (−34%) | 914 |
| consolidation alloc MB per simulation | 316 | 165 (−48%) | 163 |
| topology build, drift mean | 498 ms | 16 ms | 81 ms |
| `NewTopology` share of drift CPU | 25.1% | 1.7% | 9.0% |
| drift heap median | 938 MB | 839 MB | 781 MB |

Builds are the reference implementation: #122 (commit aebceaf40, whose only non-test difference from the reviewed
head is an equivalent reorder) with the gate on, and the same image with the gate off, which runs #121's
list-mode engine. Decisions, node counts and topology-constraint checks match. There were no errors or restarts, the
index never fell back to scanning, and the gate was verified live. At 3k pods, **Stage 2 gets most of the CPU and
memory win**; the index cuts Stage 2's drift CPU per simulation by another 6%.

### KWOK, scale and blocked drift (n=1 per cell)
| case | metric | main | Stage 2, gate off | Stage 3, index | index vs Stage 2 |
|---|---|---|---|---|---|
| 10k pods | drift commands in 80 min | 684 | 919 | 1135 | **+23%** |
| | topology build, drift mean | 827 ms | 159 ms | 35 ms | −78% |
| | drift CPU ms per simulation | 2477 | 1538 | 1566 | ≈ |
| blocked drift (3k pods) | simulations in 600 s | 980 | 1695 | 2086 | **+23%** |
| | CPU ms per simulation | 1019 | 530 | 469 | −11.5% |

- **The index's gain over Stage 2 is throughput of the disruption loop, not CPU per simulation.** Drift and blocked
  passes simulate their candidates one after another, so a faster topology build lets more of them through in the
  same wall time.
- At 10k pods, index mode vs main: drift CPU per simulation −37% and alloc −38%, with 66% more nodes replaced in 80
  min. Topology checks were clean, with no errors. The index counted 13.8k pods with 0 scanned lookups and about 1 s of
  event handling; its memory wasn't visible above node-count noise.
- **Drift simulations per pass (settled).** Faster builds ran more drift simulations per pass at 3k (overlay engine
  median 6.0 over 6 runs, main 4.25 over 11; rank-sum p ≈ 0.06). It isn't a speed effect: a build slowed below main's
  speed still ran 6.6. It isn't a decision change: shadowing the overlay against mainline on 2,381 live drift
  simulations (1,161 + 1,220 in two 3k runs, plus 16 provisioning) gave **0 mismatches**. At most it's a weak
  tie-order effect at 3k, absent at 10k.
- Not run: 20k–30k pods.

## Alternatives Considered

### Alternative 1: index attached to `state.Cluster` (the earlier "r211" iteration)

![r211: index attached to state.Cluster](./images/topology-state/r211.png)

_Red: abstractions an independent review flagged. Dashed amber: production verification flags._

An informer-fed index hung off `state.Cluster`, with inverse anti-affinity mirrored from `cluster.go` binding hooks, a
shared leaf package (`CountSource`, `CountKey`, …), and production shadow and differential flags. It worked (KWOK: drift
−44% CPU/sim, −58% alloc/sim), but:
- it added about 85 lines of hooks to `cluster.go`, with lock nesting `c.mu → ix.mu`;
- a reviewer would meet about 95 new names, with two vocabularies for the same concepts and about six hash schemes;
- the count source was hard-wired inside the scheduler.

Making topology its own component gets the same result with `cluster.go` untouched and about 10 exported names.
Separately, both r211 engines missed the #119 bug, so its 0/4369 parity result only showed that the two engines agreed.

### Alternative 2: a per-disruption-pass cache only
Share counts across the simulations of one pass, with no long-lived state. It's much smaller, but a healthy drift pass
runs about 4 simulations, so it captures little for drift. The Simulation interface allows a per-pass pin later
without API changes.

### Alternative 3: counts inside `state.Cluster`
One writer and one node view, but it grows the most central file. Cluster reconciles also lag the informer cache, which
breaks exact parity with today's behavior.

### Alternative 4: expose counts, not actions
The scheduler would keep the engine and read counts through an injected source. That leaves a cross-package contract
that every future parity fix would have to change. With actions, all of it stays inside one package.

### Alternative 5: land the stage PRs as they are (#120 → #121 → #122)
#121 and #122 are about 3.2k and 1.9k non-test lines, too big to review. #120 also introduced `State` and the
positional `NewProvisioner` parameter before anything is kept between simulations. The roadmap adds
`State` at the start of Stage 3 (P1), just before the index, and starts from a package-level `Simulate`, which stays.

### Alternative 6: the index first, the faster engine later
The index needs only the count key and the count-source seam (S6), so it could come earlier. But it is gated (Alpha,
off by default), so default users would get nothing, and without the lazy universe most of the build time stays. The
ungated Stage 2 goes first.

## Backward Compatibility
- No user-facing API change. The `TopologyState` gate (Stage 3) is off by default.
- Go API, #124: the engine's exported types in `pkg/controllers/provisioning/scheduling` (`Topology`, `TopologyGroup`,
  `TopologyDomainGroup`, `TopologyType`, …) become internal; `TopologyListOptions` and `IgnoredForTopology` move to
  `pkg/utils/pod`; `NewTopology` returns a `topology.Simulation`, and `NewScheduler` and `NewExistingNode` take one.
- Go API, Stage 3 (P1): `NewProvisioner` gains a positional parameter. Provider repos' test call sites add `nil`, which
  builds a list-mode State. `NewControllers` is unchanged.

## Graduation Criteria
- **Stage 2** is ungated and has no graduation: each PR lands with the shadow at 0 mismatches and a benchstat against
  its parent.
- **Stage 3, Alpha** (gate off): differential and shadowed suites are green, and KWOK shows no decision differences.
- **Stage 3, Beta** (gate on by default), judged on disruption throughput and latency on large clusters, not CPU per
  simulation:
  - KWOK at 10k+ pods and under blocked drift shows more drift commands (or simulations) per wall time and a lower
    topology build latency than Stage 2, with no regression in CPU or alloc per simulation;
  - the fallback (`source=unsynced`) is near zero after startup;
  - the scan path (`group_lookups_total{result=scanned}`) is rare;
  - index memory is within the documented range.
- **GA:** remove the gate, keep list mode only as the unsynced fallback, and delete the build-tagged oracle.

## Open Questions
1. **`Register`'s scope.** Should it stay hostname-only, as all of main's callers are, or accept any key? (Hostname
   registration itself changes no decision today, only the `counts = …` text in topology errors; dropping it is
   optional behaviour PR B6.)
2. **Stage 2b.** Should it stay parked after a KWOK drift run of the S6 tip with the gate off, compared with #121's
   727 ms CPU per simulation at 3k pods?
3. **Standby replicas.** Informer handlers run on every replica, so standbys keep a warm index at the cost of its
   memory there. Is that acceptable, or should the handlers be registered only on the leader?
4. **Stage 4 scope:** a per-pod plan (`Prepare`), a per-pass snapshot pin, and feeding inverse anti-affinity from
   informers. The last one drops the Cluster read but changes behavior slightly right after a leader failover.
