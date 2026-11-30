/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package topology

import (
	"context"
	"fmt"
	"math"

	"go.uber.org/multierr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/utils/pod"
	"sigs.k8s.io/karpenter/pkg/utils/pretty"
)

// antiAffinityPods is the part of state.Cluster a simulation reads: the existing pods with required anti-affinity
type antiAffinityPods interface {
	ForPodsWithAntiAffinity(func(p *corev1.Pod, n *corev1.Node) bool)
}

// simulation is the Simulation: the overlay engine. Each topology group overlays the counts of existing pods, which it
// only reads, with the simulation's placements. Its decisions are mainline's, except for how ties between domains with
// equal counts are broken (see topologyGroup.start).
type simulation struct {
	kubeClient        client.Client
	cluster           antiAffinityPods
	ignorePreferences bool
	// seed seeds the order in which groups break ties between domains
	seed uint64
	// dicts intern the domains of dense keys, for this simulation only
	dicts domainDicts
	src   countSource
	// pending are the groups created before the source is pinned (by the initial Refresh of Input.Pods), whose counts
	// and domains are filled in once it is (see newSimulation). It's nil afterwards.
	pending []pendingGroup
	// groups and inverseGroups are keyed by the group's hash, which identifies it (groupIdentity). Anti-affinity works
	// both ways (if a zone has a pod foo with anti-affinity to a pod bar, we can't schedule bar to that zone, even
	// though bar has no anti affinity terms on it), so the inverse groups track the domains of the pods with required
	// anti-affinity terms, to keep the pods they select out of those domains.
	groups        map[uint64]*topologyGroup
	inverseGroups map[uint64]*topologyGroup
	index         *topologyGroupIndex
	inverseIndex  *topologyGroupIndex
	// universes are the domains of each topology key, built on first use from the domainSources
	universes     map[string]*keyUniverse
	domainSources []domainSource
	presence      *presenceIndex
	hosts         *hostLog
	// sparseGroups are the groups of sparse keys (hostname), which registered hostnames are added to
	sparseGroups []*topologyGroup
	// placed are the simulation's placements. A group created by Refresh after pods were placed (relaxing a pod can
	// change the hash of its groups) replays them, so that it sees the same placements as the groups that already
	// existed.
	placed []placement
	// closed is set by Close, which never overlaps the concurrent readers (see the Simulation contract)
	closed bool
}

var _ Simulation = (*simulation)(nil)

// pendingGroup is a group created before the count source was pinned, with the pod that created it
type pendingGroup struct {
	tg  *topologyGroup
	pod *corev1.Pod
}

// sourceFactory returns the count source of a simulation, with the simulation's kube client and dictionaries and the
// pods it excludes (Input.Pods), as a set and as given
type sourceFactory func(kubeClient client.Client, dicts domainDicts, excluded sets.Set[types.UID], pods []*corev1.Pod) countSource

// listSources is the sourceFactory of list mode
func listSources(kubeClient client.Client, dicts domainDicts, excluded sets.Set[types.UID], _ []*corev1.Pod) countSource {
	return newListSource(kubeClient, dicts, excluded)
}

// placement is a Place call: pod was placed on a node with the taints and requirements
type placement struct {
	pod          *corev1.Pod
	taints       []corev1.Taint
	requirements scheduling.Requirements
}

// newSimulation returns the simulation. The groups of in.Pods are created first, then the count source is pinned with
// their count keys, so that an index source registers them together and reads them from one snapshot, and then the
// groups get their counts.
func newSimulation(ctx context.Context, kubeClient client.Client, cluster antiAffinityPods, in Input, seed uint64, sources sourceFactory) (*simulation, error) {
	dicts := domainDicts{}
	excluded := sets.New[types.UID]()
	for _, p := range in.Pods {
		excluded.Insert(p.UID)
	}
	t := &simulation{
		kubeClient:        kubeClient,
		cluster:           cluster,
		ignorePreferences: in.IgnorePreferences,
		seed:              seed,
		dicts:             dicts,
		src:               sources(kubeClient, dicts, excluded, in.Pods),
		pending:           []pendingGroup{},
		groups:            map[uint64]*topologyGroup{},
		inverseGroups:     map[uint64]*topologyGroup{},
		index:             newTopologyGroupIndex(),
		inverseIndex:      newTopologyGroupIndex(),
		universes:         map[string]*keyUniverse{},
		domainSources:     newDomainSources(in.NodePools, in.InstanceTypes),
		presence:          newPresenceIndex(in.StateNodes),
		hosts:             newHostLog(),
	}
	errs := t.updateInverseAffinities(ctx, excluded)
	for i := range in.Pods {
		errs = multierr.Append(errs, t.Refresh(ctx, in.Pods[i]))
	}
	if errs != nil {
		return nil, errs
	}
	if err := t.initPending(ctx); err != nil {
		return nil, err
	}
	// Every state node is a candidate host, so register its hostname as a domain, after the pods' groups exist, as
	// the scheduler did when it wrapped each state node in an ExistingNode
	for _, n := range in.StateNodes {
		t.registerHost(n.HostName())
	}
	return t, nil
}

// universe returns the universe of domains of the topology key
func (t *simulation) universe(topologyKey string) *keyUniverse {
	if u, ok := t.universes[topologyKey]; ok {
		return u
	}
	u := newKeyUniverse(topologyKey, t.domainSources, t.dicts.get(topologyKey))
	t.universes[topologyKey] = u
	return u
}

// rotation returns the rotation of a group's tie-breaking order. Groups have their own, so that groups that tie in the
// same domains don't all prefer the same one.
func (t *simulation) rotation(hash uint64) uint64 {
	// splitmix64
	z := t.seed ^ hash + 0x9e3779b97f4a7c15
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

// topologyError allows lazily generating the error string in the topology error.  If a pod fails to schedule, most often
// we are only interested in the fact that it failed to schedule and not why.
type topologyError struct {
	topology    *topologyGroup
	podDomains  *scheduling.Requirement
	nodeDomains *scheduling.Requirement
}

func (t topologyError) Error() string {
	return fmt.Sprintf("unsatisfiable topology constraint for %s, key=%s (counts = %s, podDomains = %v, nodeDomains = %v", t.topology.Type, t.topology.Key,
		pretty.Map(t.topology.domainCounts(), 25), t.podDomains, t.nodeDomains)
}

// Refresh unregisters the pod as the owner of all affinities and then creates any new topologies based on the pod spec
// registered the pod as the owner of all associated affinities, new or old.  This allows Refresh() to be called after
// relaxation of a preference to properly break the topology <-> owner relationship so that the preferred topology will
// no longer influence scheduling.
func (t *simulation) Refresh(ctx context.Context, p *corev1.Pod) error {
	if t.closed {
		return nil
	}
	t.index.removeOwner(p.UID)

	if (t.ignorePreferences && pod.HasRequiredPodAntiAffinity(p)) || (!t.ignorePreferences && pod.HasPodAntiAffinity(p)) {
		if err := t.updateInverseAntiAffinity(ctx, p); err != nil {
			return fmt.Errorf("updating inverse anti-affinities, %w", err)
		}
	}

	identities := t.newForTopologies(p)
	affinities, err := t.newForAffinities(ctx, p)
	if err != nil {
		return fmt.Errorf("updating affinities, %w", err)
	}

	for _, id := range append(identities, affinities...) {
		hash := id.Hash()
		// Avoid recomputing topology counts if we've already seen this group
		tg, ok := t.groups[hash]
		if !ok {
			if tg, err = t.newGroup(ctx, id, p); err != nil {
				return err
			}
			t.groups[hash] = tg
			t.index.add(tg)
		}
		t.index.addOwner(tg, p.UID)
	}
	return nil
}

// newGroup creates the group. Before the count source is pinned, the group is pending: initPending initializes it.
func (t *simulation) newGroup(ctx context.Context, id *groupIdentity, p *corev1.Pod) (*topologyGroup, error) {
	tg := newTopologyGroup(id, t.rotation(id.Hash()))
	if t.pending != nil {
		t.pending = append(t.pending, pendingGroup{tg: tg, pod: p})
		return tg, nil
	}
	if err := t.initGroup(ctx, tg, p); err != nil {
		return nil, err
	}
	return tg, nil
}

// initPending pins the count source with the pending groups' count keys and initializes the groups. Nothing reads a
// group's domains or counts before then: the initial Refresh calls only create groups and add owners.
func (t *simulation) initPending(ctx context.Context) error {
	pending := t.pending
	t.pending = nil
	keys := make([]*countKey, 0, len(pending))
	seen := sets.New[string]()
	for _, pg := range pending {
		if key := pg.tg.counts(); !seen.Has(key.id) {
			seen.Insert(key.id)
			keys = append(keys, key)
		}
	}
	t.src.pin(keys)
	for _, pg := range pending {
		if err := t.initGroup(ctx, pg.tg, pg.pod); err != nil {
			return err
		}
	}
	return nil
}

// initGroup initializes the group created by the pod: the universe's domains that it seeds with (filtered by the
// creating pod's tolerations unless it ignores taints), the domains of the state nodes that pass its node filter, the
// counts of the existing pods, and the simulation's earlier placements and registered hostnames.
func (t *simulation) initGroup(ctx context.Context, tg *topologyGroup, p *corev1.Pod) error {
	id := tg.groupIdentity
	key := id.counts()
	base, err := t.src.counts(ctx, key)
	if err != nil {
		return err
	}
	u := t.universe(id.Key)
	seed := u.seed(id.nodeFilter.TaintPolicy, p.Spec.Tolerations)
	presence := t.presence.get(id.Key, key.filter, t.dicts.get(id.Key))
	if u.dense {
		tg.initDense(u.dict, base, &seed.mask, &presence.mask)
	} else {
		// every hostname registered so far, as mainline replays them into a group created mid-solve
		tg.initSparse(base, seed.names, presence.names, t.hosts, 0)
		t.sparseGroups = append(t.sparseGroups, tg)
	}
	for i := range t.placed {
		record(tg, &t.placed[i])
	}
	return nil
}

// Place records the topology changes given that pod p schedules on the target with its final requirements. The
// target's hostname, if set, is registered first, as mainline's NodeClaim.Add does.
func (t *simulation) Place(p *corev1.Pod, target Target) {
	if t.closed {
		return
	}
	if target.Hostname != "" {
		t.registerHost(target.Hostname)
	}
	t.placed = append(t.placed, placement{pod: p, taints: target.Taints, requirements: target.Requirements})
	pl := &t.placed[len(t.placed)-1]
	// once we've committed to a domain, we record the usage in every topology that cares about it
	t.index.forEachCandidate(p, func(tg *topologyGroup) { record(tg, pl) })
	// for anti-affinities, we record where the pods could be, even if
	// requirements haven't collapsed to a single value.
	for _, tg := range t.inverseIndex.ownedBy(p.UID) {
		tg.Record(pl.requirements.Get(tg.Key).Values()...)
	}
}

// registerHost registers the hostname as a domain of every hostname group, as mainline's Register does
func (t *simulation) registerHost(hostname string) {
	t.hosts.register(hostname)
	for _, tg := range t.sparseGroups {
		tg.sparse.insert(hostname)
	}
}

// record records the placement in the group if the group counts it
func record(tg *topologyGroup, pl *placement) {
	if !tg.selects(pl.pod) || !tg.nodeFilter.Matches(pl.taints, pl.requirements) {
		return
	}
	domains := pl.requirements.Get(tg.Key)
	if tg.Type == groupTypePodAntiAffinity {
		// for anti-affinity topologies we need to block out all possible domains that the pod could land in
		tg.Record(domains.Values()...)
	} else if domains.Len() == 1 {
		// but for affinity & topology spread, we can only record the domain if we know the specific domain we land in
		tg.Record(domains.Values()[0])
	}
}

// Requirements tightens the target's requirements by adding additional requirements that are being enforced by
// topology spreads, affinities, anti-affinities or inverse anti-affinities. It returns these newly tightened
// requirements, or an error in the case of a set of requirements that cannot be satisfied.
func (t *simulation) Requirements(p *corev1.Pod, podRequirements scheduling.Requirements, target Target) (scheduling.Requirements, error) {
	if t.closed {
		return nil, errClosed
	}
	nodeRequirements := target.Requirements
	requirements := scheduling.NewRequirements(nodeRequirements.Values()...)
	var err error
	t.forEachEntry(p, podRequirements, func(e *planEntry) bool {
		nodeDomains := scheduling.NewRequirement(e.tg.Key, corev1.NodeSelectorOpExists)
		if nodeRequirements.Has(e.tg.Key) {
			nodeDomains = nodeRequirements.Get(e.tg.Key)
		}
		domains := e.tg.next(e, nodeDomains, nil)
		if domains.Len() == 0 {
			err = topologyError{topology: e.tg, podDomains: e.podDomains, nodeDomains: nodeDomains}
			return false
		}
		requirements.Add(domains)
		return true
	})
	if err != nil {
		return nil, err
	}
	return requirements, nil
}

// forEachEntry calls f with the plan entry of each group that either controls the scheduling of the pod, or that
// selects the pod so that its scheduling affects their counts: the groups it owns, then the inverse groups that select
// it, until f returns false. Inverse groups have no node filter, so which of them select the pod doesn't depend on
// the node.
func (t *simulation) forEachEntry(p *corev1.Pod, podRequirements scheduling.Requirements, f func(*planEntry) bool) {
	entry := func(tg *topologyGroup) *planEntry {
		podDomains := scheduling.NewRequirement(tg.Key, corev1.NodeSelectorOpExists)
		if podRequirements.Has(tg.Key) {
			podDomains = podRequirements.Get(tg.Key)
		}
		e := tg.newPlanEntry(p, podDomains)
		return &e
	}
	for _, tg := range t.index.ownedBy(p.UID) {
		if !f(entry(tg)) {
			return
		}
	}
	done := false
	t.inverseIndex.forEachCandidate(p, func(tg *topologyGroup) {
		if !done && tg.selects(p) && !f(entry(tg)) {
			done = true
		}
	})
}

// ZoneConstraints returns the set of valid zones from all topology constraints that use the zone topology key for the
// given pod, along with whether the constraints are satisfiable.
func (t *simulation) ZoneConstraints(p *corev1.Pod, podRequirements scheduling.Requirements) (sets.Set[string], bool) {
	if t.closed {
		return nil, true
	}
	var result sets.Set[string]
	for _, tg := range t.index.ownedBy(p.UID) {
		if tg.Key != corev1.LabelTopologyZone {
			continue
		}
		podDomains := scheduling.NewRequirement(tg.Key, corev1.NodeSelectorOpExists)
		if podRequirements.Has(tg.Key) {
			podDomains = podRequirements.Get(tg.Key)
		}
		nodeDomains := scheduling.NewRequirement(tg.Key, corev1.NodeSelectorOpExists)
		_, validDomains := tg.Get(p, podDomains, nodeDomains)
		if validDomains.Len() == 0 {
			return nil, false
		}
		if result == nil {
			result = validDomains
		} else {
			for zone := range result {
				if !validDomains.Has(zone) {
					delete(result, zone)
				}
			}
		}
	}
	return result, true
}

// Close ends the simulation and drops its references to what only later calls would need: the count source (its
// counts and nodes, and in index mode the pinned snapshot), the placements, the universes and the state nodes'
// presence. The groups stay, so that returned errors stay renderable; hostname groups keep sharing the snapshot's
// count maps, so a closed Simulation that's still referenced keeps those alive.
func (t *simulation) Close() {
	t.closed = true
	t.src, t.placed, t.universes, t.presence, t.domainSources = nil, nil, nil, nil, nil
}

// updateInverseAffinities tracks the topologies of the required anti-affinity terms of the existing pods, other than
// the excluded pods, so that the pods they select can't schedule into the domains the existing pods are in.
func (t *simulation) updateInverseAffinities(ctx context.Context, excluded sets.Set[types.UID]) error {
	var errs error
	t.cluster.ForPodsWithAntiAffinity(func(p *corev1.Pod, node *corev1.Node) bool {
		// don't count the pod we are excluding
		if excluded.Has(p.UID) {
			return true
		}
		if err := t.trackInverseAntiAffinity(ctx, p, node.Labels); err != nil {
			errs = multierr.Append(errs, fmt.Errorf("tracking existing pod anti-affinity, %w", err))
		}
		return true
	})
	return errs
}

// updateInverseAntiAffinity tracks the topologies of a pod's required anti-affinity terms, with the pod as an owner
// that doesn't count towards their domains.
func (t *simulation) updateInverseAntiAffinity(ctx context.Context, p *corev1.Pod) error {
	return t.trackInverseAntiAffinity(ctx, p, nil)
}

// trackInverseAntiAffinity adds the pod as an owner of the inverse groups of its required anti-affinity terms,
// counted in the domains of the node with the labels. We intentionally don't track inverse anti-affinity
// preferences. We're not required to enforce them so it just adds complexity for very little value. The problem with
// them comes from the relaxation process, the pod we are relaxing is not the pod with the anti-affinity term.
func (t *simulation) trackInverseAntiAffinity(ctx context.Context, p *corev1.Pod, domains map[string]string) error {
	for i := range p.Spec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution {
		term := &p.Spec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution[i]
		namespaces, err := t.buildNamespaceList(ctx, p.Namespace, term.Namespaces, term.NamespaceSelector)
		if err != nil {
			return err
		}
		id := newGroupIdentity(groupTypePodAntiAffinity, term.TopologyKey, p, namespaces, term.LabelSelector, math.MaxInt32, nil, nil, nil)
		tg, ok := t.inverseGroups[id.Hash()]
		if !ok {
			tg = t.newInverseGroup(id, p)
			t.inverseGroups[id.Hash()] = tg
			t.inverseIndex.add(tg)
		}
		if domain, ok := domains[tg.Key]; ok {
			tg.Record(domain)
		}
		t.inverseIndex.addOwner(tg, p.UID)
	}
	return nil
}

// newInverseGroup creates an inverse anti-affinity group, seeded with the universe's domains that the creating pod
// tolerates. Its counts come from its owners. It has the hostnames registered from now on, as mainline's groups created
// mid-solve do.
func (t *simulation) newInverseGroup(id *groupIdentity, p *corev1.Pod) *topologyGroup {
	u := t.universe(id.Key)
	seed := u.seed(id.nodeFilter.TaintPolicy, p.Spec.Tolerations)
	tg := newTopologyGroup(id, t.rotation(id.Hash()))
	if u.dense {
		tg.initDense(u.dict, nil, &seed.mask)
	} else {
		tg.initSparse(nil, seed.names, nil, t.hosts, t.hosts.n)
		t.sparseGroups = append(t.sparseGroups, tg)
	}
	return tg
}

// newForTopologies returns the identities of the topology groups for the input pod's topology spread constraints.
func (t *simulation) newForTopologies(p *corev1.Pod) []*groupIdentity {
	var identities []*groupIdentity
	for _, tsc := range p.Spec.TopologySpreadConstraints {
		if t.ignorePreferences && tsc.WhenUnsatisfiable != corev1.DoNotSchedule {
			continue
		}
		// tsc.LabelSelector points into the pod spec, which may be shared (e.g. across virtual pods) and is re-read on
		// every Refresh, so the matchLabelKeys requirements are added to a copy rather than appended in place.
		selector := tsc.LabelSelector
		for _, key := range tsc.MatchLabelKeys {
			if value, ok := p.Labels[key]; ok {
				if selector == tsc.LabelSelector {
					selector = tsc.LabelSelector.DeepCopy()
				}
				selector.MatchExpressions = append(selector.MatchExpressions, metav1.LabelSelectorRequirement{
					Key:      key,
					Operator: metav1.LabelSelectorOpIn,
					Values:   []string{value},
				})
			}
		}
		identities = append(identities, newGroupIdentity(
			groupTypeSpread,
			tsc.TopologyKey,
			p,
			sets.New(p.Namespace),
			selector,
			tsc.MaxSkew,
			tsc.MinDomains,
			tsc.NodeTaintsPolicy,
			tsc.NodeAffinityPolicy,
		))
	}
	return identities
}

// newForAffinities returns the identities of the topology groups for the input pod's required/preferred affinity terms.
func (t *simulation) newForAffinities(ctx context.Context, p *corev1.Pod) ([]*groupIdentity, error) {
	var identities []*groupIdentity
	// No affinity defined
	if p.Spec.Affinity == nil {
		return identities, nil
	}
	var affinityTerms, antiAffinityTerms []corev1.PodAffinityTerm
	// include both soft and hard affinity terms
	if p.Spec.Affinity.PodAffinity != nil {
		affinityTerms = append(affinityTerms, p.Spec.Affinity.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution...)
		if !t.ignorePreferences {
			for _, term := range p.Spec.Affinity.PodAffinity.PreferredDuringSchedulingIgnoredDuringExecution {
				affinityTerms = append(affinityTerms, term.PodAffinityTerm)
			}
		}
	}
	// include both soft and hard antiaffinity terms
	if p.Spec.Affinity.PodAntiAffinity != nil {
		antiAffinityTerms = append(antiAffinityTerms, p.Spec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution...)
		if !t.ignorePreferences {
			for _, term := range p.Spec.Affinity.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution {
				antiAffinityTerms = append(antiAffinityTerms, term.PodAffinityTerm)
			}
		}
	}
	// build topologies
	for _, terms := range []struct {
		groupType
		terms []corev1.PodAffinityTerm
	}{{groupTypePodAffinity, affinityTerms}, {groupTypePodAntiAffinity, antiAffinityTerms}} {
		for _, term := range terms.terms {
			namespaces, err := t.buildNamespaceList(ctx, p.Namespace, term.Namespaces, term.NamespaceSelector)
			if err != nil {
				return nil, err
			}
			identities = append(identities, newGroupIdentity(terms.groupType, term.TopologyKey, p, namespaces, term.LabelSelector, math.MaxInt32, nil, nil, nil))
		}
	}
	return identities, nil
}

// buildNamespaceList constructs a unique list of namespaces consisting of the pod's namespace and the optional list of
// namespaces and those selected by the namespace selector
func (t *simulation) buildNamespaceList(ctx context.Context, namespace string, namespaces []string, selector *metav1.LabelSelector) (sets.Set[string], error) {
	if len(namespaces) == 0 && selector == nil {
		return sets.New(namespace), nil
	}
	if selector == nil {
		return sets.New(namespaces...), nil
	}
	var namespaceList corev1.NamespaceList
	labelSelector, err := metav1.LabelSelectorAsSelector(selector)
	if err != nil {
		return nil, fmt.Errorf("parsing selector, %w", err)
	}
	if err := t.kubeClient.List(ctx, &namespaceList, &client.ListOptions{LabelSelector: labelSelector}); err != nil {
		return nil, fmt.Errorf("listing namespaces, %w", err)
	}
	selected := sets.New[string]()
	for _, namespace := range namespaceList.Items {
		selected.Insert(namespace.Name)
	}
	selected.Insert(namespaces...)
	return selected, nil
}
