# Scheduling Topology State

Make scheduling topology its own component: a long-lived `topology.State` that keeps track of existing pods' topology,
and a per-simulation `topology.Simulation` that the scheduler calls. The component sits beside `state.Cluster`, not
inside it.

> **Implementation PRs** (fork, stacked in order). Each PR builds and passes on its own and was reviewed independently
> before it was opened.
> | # | PR | stage | what |
> |---|---|---|---|
> | — | [#119](https://github.com/ryan-mist/karpenter/pull/119) | fix | Topology groups created mid-solve replay the solve's earlier placements (bug on main) |
> | 1 | [#120](https://github.com/ryan-mist/karpenter/pull/120) | refactor | `topology.State` + `topology.Simulation`, today's engine moved behind it, no behavior change |
> | 2 | [#121](https://github.com/ryan-mist/karpenter/pull/121) | perf | Overlay engine inside the package (list mode), oracle and shadow behind a build tag |
> | 3 | [#122](https://github.com/ryan-mist/karpenter/pull/122) | feat | Index mode: counts kept between simulations, behind the `TopologyState` feature gate |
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
- [#2972](https://github.com/kubernetes-sigs/karpenter/issues/2972): high CPU during consolidation at scale. A maintainer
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
  (see Open Questions).
- The other per-simulation costs in `NewScheduler` (instance-type filtering, daemon overhead, reservations). They're
  out of scope here, though they're the next hot spot after this change.
- Changes to `state.Cluster`.

## Proposal

The scheduler stops owning topology. It gets a `topology.Simulation` from a long-lived `topology.State` and calls six
verbs. Everything else (groups, counts, the domain universe, hostname registration) is internal to
`pkg/state/topology`. That package sits next to the other standalone stores in `pkg/state` (`cost`, `nodepoolhealth`,
`prediction`, `virtualpods`).

![Proposed: topology.State and topology.Simulation in pkg/state/topology](./images/topology-state/proposed.png)

_Blue: new and staying. Grey: unchanged. Dashed amber: test-only. Purple: inputs and the informer cache._

### Proposed Spec

```go
// package sigs.k8s.io/karpenter/pkg/state/topology

// State is the topology of existing pods; one per process, safe for concurrent use.
type State struct{ /* ... */ }
func NewState(clk clock.Clock, kubeClient client.Client, cluster *state.Cluster, opts ...option.Function[Options]) *State
func WithIndex(enabled bool) option.Function[Options] // feature gate TopologyState

// Write path (informer controller; no-ops in list mode).
func (s *State) UpdatePod(*corev1.Pod)
func (s *State) DeletePod(types.UID)
func (s *State) UpdateNode(*corev1.Node)
func (s *State) DeleteNode(name string)
func (s *State) SetSynced(func() bool)
func (s *State) Synced() bool

// Read path: one Simulation per scheduling simulation.
func (s *State) Simulate(ctx context.Context, in Input) (Simulation, error)

type Input struct {
	Pods              []*corev1.Pod                            // being scheduled; not counted where they run now
	StateNodes        []*state.StateNode                       // nodes the pods may land on; registers hostname domains
	NodePools         []*v1.NodePool                           // with InstanceTypes: the domains a new node can be in
	InstanceTypes     map[string][]*cloudprovider.InstanceType
	IgnorePreferences bool
}

type Target struct {
	Hostname     string                  // planned NodeClaims: registered as a hostname domain on Place
	Taints       []corev1.Taint
	Requirements scheduling.Requirements
	Planned      bool                    // not launched yet (AllowUndefinedWellKnownLabels)
}

// Simulation is one Solve's view of topology. Requirements and ZoneConstraints may run concurrently with each other;
// the other calls are serial (the contract today's scheduler already relies on). A Scheduler is single-use and closes
// its Simulation at the end of Solve.
type Simulation interface {
	Refresh(ctx context.Context, pod *corev1.Pod) error // was Update: re-derive the pod's constraints (after relaxing)
	Requirements(pod *corev1.Pod, podRequirements scheduling.Requirements, target Target) (scheduling.Requirements, error) // was AddRequirements
	Place(pod *corev1.Pod, target Target)              // was Record (+ hostname Register for planned NodeClaims)
	ZoneConstraints(pod *corev1.Pod, podRequirements scheduling.Requirements) (sets.Set[string], bool)
	Close()                                             // releases the pinned snapshot; idempotent; later calls ignored
}
```

`provisioning.NewProvisioner` takes the `*topology.State` as a positional parameter. `NewControllers` builds the State
and passes it to both the provisioner and static provisioning, and its own signature doesn't change.
`pkg/state/topology/topologytest` provides `Unconstrained` (a fake), `NewState` and `Sync` (feeding the State in suites
that don't run informers).

### How It Works

**Group identity vs count key.** A *group* is one topology rule as the scheduler sees it: type, key, selector,
namespaces, node filter, maxSkew, minDomains. Its identity hash is bit-for-bit mainline's `TopologyGroup.Hash()`. A
*count key* is the subset that determines the existing-pod counts: key, namespaces, selector and node filter. Groups that
differ only in maxSkew or type share their counts.

**Overlay.** Each group in a simulation reads its count key's base counts, which are shared and never mutated, plus the
simulation's own placements (a dense array and masks for zones, a delta over the shared map for hostnames). A group
created mid-simulation, for example after relaxation changes a pod's hash, replays the simulation's earlier placements.
That's the rule #119 adds to today's engine.

**Domain universe.** Built lazily, only for the topology keys a simulation uses, from per-NodePool domain sources. No
more NodePool × instance-type × key work on every simulation.

**Count sources.** `Simulate` picks one internally; the scheduler can't tell which:
- *List mode* (gate off, or index not yet synced): each count key is listed once per simulation from the informer cache.
- *Index mode* (gate on and synced): the State keeps per-count-key counts up to date from informer events, using
  copy-on-write maps, interned label sets, and pod facts partitioned by namespace. Each Simulation pins one immutable
  snapshot. A simulation's initial count keys are registered in one batch before the pin. A key first needed later is
  counted from the pinned snapshot if anything changed since, so a simulation never mixes generations. Pods being
  rescheduled are subtracted from the pinned counts. Unused groups are dropped by TTL/LRU.

Inverse anti-affinity (existing pods' required anti-affinity terms) is read from `Cluster.ForPodsWithAntiAffinity`
once per `Simulate`, exactly as today.

### Interaction with Existing Features
- **Provisioning and disruption** (drift, consolidation, repair, validation) all reach topology through
  `Provisioner.NewScheduler`. Disruption code doesn't change.
- **Static provisioning** shares the one State and never simulates.
- **Scheduling decisions:** unchanged. The only difference is the tie-break between equal-count domains. Today it's Go
  map order, random per call; with the overlay it's random per (simulation, group). A scheduler-level probe found no
  outcome change.
- **`state.Cluster`** is untouched, and nothing in it imports the new package.

### Observability
- `karpenter_topology_state_simulations_total{source=disabled|unsynced|index}`: shows which count source each
  simulation used, so a silent fallback to list mode is visible.
- Index metrics: pods, label sets and registered groups (gauges); `group_lookups_total{result=hit|registered|scanned}`,
  `group_scan_duration_seconds`, `group_registrations_total`, `group_evictions_total`,
  `events_total{kind,result}` and `event_duration_seconds`.
- `karpenter_voluntary_disruption_scheduling_simulations_per_pass{reason,consolidation_type}`: simulations per
  disruption pass. Proposed separately; it's how this design was measured.
- `karpenter_scheduler_topology_build_duration_seconds` (already upstream) now also covers state-node hostname
  registration, which moved into `Simulate`.

### Edge Cases
- **Relaxation mid-solve** changes a group's hash, so a new group is created mid-simulation. It replays earlier
  placements (#119).
- **Rescheduled pods** (disruption candidates' pods) aren't counted where they currently run, in either mode.
- **Index not synced** (startup, or a new leader) uses list mode, recorded as `source=unsynced`.
- **Informer relist and tombstones** (`DeletedFinalStateUnknown`, a same-name pod with a new UID) are covered by a test
  with a real client-go informer.
- **Memory:** about 320 B/pod when pods share label sets, about 1 KB/pod with per-pod labels (StatefulSets). Pods that
  can never count (completed, pending) aren't stored. Informer handlers run on every replica, so standbys hold a warm
  index.

## Rollout: four stages, each a PR

The stage PRs below proved the design. They are re-landed as a stack of small PRs; see
[topology-state-roadmap.md](topology-state-roadmap.md).

```mermaid
flowchart LR
  F["#119 fix: replay placements<br/>(bug on main)"] --> S2
  S1["Stage 1 #120<br/>topology.State + Simulation<br/>pure refactor"] --> S2["Stage 2 #121<br/>overlay engine, list mode<br/>oracle behind build tag"]
  S2 --> S3["Stage 3 #122<br/>index mode<br/>gate TopologyState"]
  S3 --> S4["Stage 4 (later)<br/>Prepare · per-pass pin ·<br/>informer-fed inverse terms · GA"]
```

What exists after each stage (green: new in that stage, amber: changed, faded: not yet):

<table>
<tr><td><b>Stage 0</b>: cheap wins on today's engine (tier-1 PRs, deep-copy skip, sims-per-pass metric)<br><img src="./images/topology-state/stage0.png" width="100%"></td>
<td><b>Stage 1</b> (#120): the box, today's engine inside, list mode<br><img src="./images/topology-state/stage1.png" width="100%"></td></tr>
<tr><td><b>Stage 2</b> (#121): overlay engine inside, old engine as a test oracle<br><img src="./images/topology-state/stage2.png" width="100%"></td>
<td><b>Stage 3</b> (#122): index fed by the informer, behind the gate<br><img src="./images/topology-state/stage3.png" width="100%"></td></tr>
</table>

| stage | behavior change | how it's proven | result |
|---|---|---|---|
| 1 refactor (#120) | none | every call site mapped against main; suites identical; benchmarks identical allocs; KWOK 2 pairs within noise | identical |
| 2 overlay (#121) | none (tie order only) | today's engine kept as an oracle behind `//go:build topologyshadow`; the full suites run with every call shadowed, **0 mismatches**; differential and fuzz tests; mutation testing | `NewTopology` −95% (1 NodePool) to −99.8% (50 NodePools) |
| 3 index (#122) | none, gate off by default | index-vs-list differential under churn (7.5k comparisons, 0 mismatches); suites with the gate off, on, and shadowed; real-informer relist test | see KWOK |

### KWOK results (AWS provider in KWOK mode, config above, two clusters, each pair run at the same time)
| metric | main (n=3) | Stage 3, gate on (n=2) | Stage 2 only, gate off (n=1) |
|---|---|---|---|
| drift CPU ms per simulation | 1303 | 681 (**−48%**) | 727 (−44%) |
| drift alloc MB per simulation | 408 | 173 (**−58%**) | 182 (−55%) |
| consolidation CPU ms per simulation | 1384 | 908 (−34%) | 914 |
| consolidation alloc MB per simulation | 316 | 165 (−48%) | 163 |
| topology build, drift mean | 498 ms | 16 ms | 81 ms |
| `NewTopology` share of drift CPU | 25.1% | 1.7% | 9.0% |
| drift heap median | 938 MB | 839 MB | 781 MB |

Decisions, node counts and topology-constraint checks match. There were no errors or restarts, the index never fell
back to scanning, and the gate was verified live. On this workload, **Stage 2 gets most of the win**. The index adds
about 6% more drift CPU savings by removing the remaining per-simulation listing. It's expected to matter more with more
pods per count key and more simulations per pass (larger clusters, blocked drift); those runs are in progress.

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
runs about 4 simulations, so it captures little for drift. The State/Simulation interface allows a per-pass pin later
without API changes.

### Alternative 3: counts inside `state.Cluster`
One writer and one node view, but it grows the most central file. Cluster reconciles also lag the informer cache, which
breaks exact parity with today's behavior.

### Alternative 4: expose counts, not actions
The scheduler would keep the engine and read counts through an injected source. That leaves a cross-package contract
that every future parity fix would have to change. With actions, all of it stays inside one package.

## Backward Compatibility
- No user-facing API change. The `TopologyState` gate is off by default.
- Go API: `NewProvisioner` gains a positional parameter. Provider repos' test call sites add `nil`, which builds a
  list-mode State. `NewControllers` is unchanged.

## Graduation Criteria
- **Alpha** (gate off): differential and shadowed suites are green, and KWOK shows no decision differences.
- **Beta** (gate on by default):
  - KWOK at larger scale (10k+ pods) and under blocked drift;
  - the fallback (`source=unsynced`) is near zero after startup;
  - the scan path (`group_lookups_total{result=scanned}`) is rare;
  - index memory is within the documented range.
- **GA:** remove the gate, keep list mode only as the unsynced fallback, and delete the build-tagged oracle.

## Open Questions
1. **Behavior-change follow-ups.** Where r211 changed behavior on purpose, the overlay keeps mainline semantics. Each
   becomes a separate PR, validated by setting the shadow to expect that one difference:
   - anti-affinity and inverse-group seeding by tolerations (today, inverse groups depend on `sync.Map` order);
   - the group hash covering node-filter values, minDomains and tolerations (#24, which needs #119 first);
   - the hostname `NotIn` fast path (#20);
   - `AllowUndefinedWellKnownLabels`, which the node filter drops today.
2. **Faster simulations and drift's per-pass count.** Both faster builds run about 1.5× more drift simulations per pass
   (6.2–6.6 vs 4.0), with or without the index. The leading explanation is speed: a pass gets further down the
   candidate list before the previous replacement initializes. Being confirmed.
3. **Standby replicas.** Informer handlers run on every replica, so standbys keep a warm index at the cost of its
   memory there. Is that acceptable, or should the handlers be registered only on the leader?
4. **Stage 4 scope:** a per-pod plan (`Prepare`), a per-pass snapshot pin, and feeding inverse anti-affinity from
   informers. The last one drops the Cluster read but changes behavior slightly right after a leader failover.
