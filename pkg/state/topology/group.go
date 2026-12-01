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
	"fmt"
	"math"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"

	"sigs.k8s.io/karpenter/pkg/scheduling"
)

// topologyGroup tracks, for one simulation, the pods that a topology spread constraint or pod (anti-)affinity term
// selects, by topology domain (e.g. SELECT COUNT(*) FROM pods GROUP BY(topology_key)). It overlays the counts of the
// existing pods, which it shares with the simulation's other groups with the same countKey and never modifies, with
// the pods the simulation places. A domain can be present with a count of 0: the universe's domains it's seeded with,
// the domains of the simulation's state nodes and registered hostnames are present even when no pod runs there.
//
// Dense keys keep their counts in an array by domainID, with masks of the present and non-zero domains. Hostname keeps
// the existing counts by name and only tracks the changes.
type topologyGroup struct {
	*groupIdentity
	owners map[types.UID]struct{}
	// rot rotates the order in which the group breaks ties between domains (see start)
	rot    uint64
	dense  *denseDomains
	sparse *sparseDomains
}

type denseDomains struct {
	dict    *domainDict
	counts  []int32 // by domainID; IDs past the end have a count of 0
	present domainMask
	nonzero domainMask
}

type sparseDomains struct {
	// base are the existing pods' counts, which may be shared with other groups, and delta the simulation's changes
	base  map[string]int32
	delta map[string]int32
	// nonzero is the number of domains with a non-zero count
	nonzero int
	// domains are the group's present domains, in the order they became present, and set the same as a set. The
	// simulation adds registered hostnames to every sparse group (registerHost).
	domains []string
	set     map[string]struct{}
	// empty are the present domains with a count of 0. Counts only grow, so a domain leaves it once.
	empty map[string]struct{}
}

// existingCounts are the counts of existing pods for a countKey, by domainID of the simulation's dictionary for a
// dense key and by name otherwise. They're read-only once built. For a sparse key, minus is subtracted from sparse:
// sparse may be shared with other simulations (the index's snapshot), and minus holds the simulation's excluded pods.
type existingCounts struct {
	dense  []int32
	sparse map[string]int32
	minus  map[string]int32
}

// hostLog records the hostnames registered with a simulation, so that registering a hostname costs O(1) instead of a
// call for every hostname group.
type hostLog struct {
	n    int
	last map[string]int // hostname -> position of its latest registration
}

func newHostLog() *hostLog {
	return &hostLog{last: map[string]int{}}
}

func (l *hostLog) register(hostname string) {
	l.last[hostname] = l.n
	l.n++
}

// since returns the hostnames registered from position from on
func (l *hostLog) since(from int) []string {
	var hosts []string
	for host, last := range l.last {
		if last >= from {
			hosts = append(hosts, host)
		}
	}
	return hosts
}

func newTopologyGroup(id *groupIdentity, rot uint64) *topologyGroup {
	id.parse()
	return &topologyGroup{groupIdentity: id, owners: map[types.UID]struct{}{}, rot: rot}
}

// initDense makes the group dense, with the existing counts (nil for none) and present domains: the domains with a
// count and the given ones.
func (t *topologyGroup) initDense(dict *domainDict, base *existingCounts, present ...*domainMask) {
	d := &denseDomains{dict: dict}
	t.dense = d
	if base != nil {
		d.counts = slices.Clone(base.dense)
	}
	for id, count := range d.counts {
		if count > 0 {
			d.nonzero.Set(domainID(id))
		}
	}
	d.present = d.nonzero.Clone()
	for _, p := range present {
		d.present.Or(p)
	}
}

// initSparse makes the group sparse, with the existing counts (nil for none) and present domains: the domains with a
// count, the seed and presence, and the hostnames registered from hostFrom on.
func (t *topologyGroup) initSparse(base *existingCounts, seed, presence sets.Set[string], hosts *hostLog, hostFrom int) {
	s := &sparseDomains{set: map[string]struct{}{}, empty: map[string]struct{}{}}
	t.sparse = s
	if base != nil {
		s.base = base.sparse
		for domain, n := range base.minus {
			if s.delta == nil {
				s.delta = map[string]int32{}
			}
			s.delta[domain] -= n
		}
	}
	for domain := range seed {
		s.insert(domain)
	}
	for domain := range presence {
		s.insert(domain)
	}
	for _, domain := range hosts.since(hostFrom) {
		s.insert(domain)
	}
	if base != nil {
		for domain := range base.sparse {
			if s.count(domain) > 0 {
				s.nonzero++
				s.insert(domain)
			}
		}
	}
}

// insert makes the domain present
func (s *sparseDomains) insert(domain string) {
	if _, ok := s.set[domain]; !ok {
		s.set[domain] = struct{}{}
		s.domains = append(s.domains, domain)
		if s.count(domain) <= 0 {
			s.empty[domain] = struct{}{}
		}
	}
}

// count returns the count of the domain
func (t *topologyGroup) count(domain string) int32 {
	if d := t.dense; d != nil {
		if id, ok := d.dict.lookup(domain); ok {
			return d.count(id)
		}
		return 0
	}
	return t.sparse.count(domain)
}

func (d *denseDomains) count(id domainID) int32 {
	if int(id) < len(d.counts) {
		return d.counts[id]
	}
	return 0
}

func (s *sparseDomains) count(domain string) int32 {
	return s.base[domain] + s.delta[domain]
}

// Record records pods scheduling to the domains, making them present
func (t *topologyGroup) Record(domains ...string) {
	for _, domain := range domains {
		t.add(domain, 1)
	}
}

// add adds n > 0 to the count of the domain, making it present
func (t *topologyGroup) add(domain string, n int32) {
	if d := t.dense; d != nil {
		id := d.dict.intern(domain)
		if int(id) >= len(d.counts) {
			d.counts = append(d.counts, make([]int32, int(id)+1-len(d.counts))...)
		}
		d.counts[id] += n
		d.present.Set(id)
		d.nonzero.Set(id)
		return
	}
	s := t.sparse
	if s.count(domain) <= 0 {
		s.nonzero++
	}
	if s.delta == nil {
		s.delta = map[string]int32{}
	}
	s.delta[domain] += n
	delete(s.empty, domain)
	s.insert(domain)
}

// present reports whether the sparse group has the domain
func (s *sparseDomains) present(domain string) bool {
	_, ok := s.set[domain]
	return ok
}

// forEach calls f once for each of the sparse group's domains, in the order they became present, until f returns
// false
func (s *sparseDomains) forEach(f func(domain string) bool) {
	for _, domain := range s.domains {
		if !f(domain) {
			return
		}
	}
}

// forEachCandidate calls f for each of the sparse group's domains that r allows, until f returns false: by r's values
// for an In requirement, else by the group's domains
func (s *sparseDomains) forEachCandidate(r *scheduling.Requirement, f func(domain string) bool) {
	if r.Operator() == corev1.NodeSelectorOpIn {
		for _, domain := range r.Values() {
			if s.present(domain) && !f(domain) {
				return
			}
		}
		return
	}
	s.forEach(func(domain string) bool { return !r.Has(domain) || f(domain) })
}

// rank is the sparse group's order of a domain: ties go to the lowest rank (then name). It's a hash of the domain
// and the group's rotation, so the order is random per simulation and group, without sorting the domains.
func (t *topologyGroup) rank(domain string) uint64 {
	h := uint64(14695981039346656037)
	for i := 0; i < len(domain); i++ {
		h ^= uint64(domain[i])
		h *= 1099511628211
	}
	z := h ^ t.rot + 0x9e3779b97f4a7c15
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

// before reports whether domain a comes before b in the sparse group's order
func (t *topologyGroup) before(a, b string) bool {
	ra, rb := t.rank(a), t.rank(b)
	return ra < rb || (ra == rb && a < b)
}

// anyNonZero reports whether a domain with a non-zero count passes f
func (s *sparseDomains) anyNonZero(f func(domain string) bool) bool {
	if s.nonzero == 0 {
		return false
	}
	for domain, count := range s.base {
		if count+s.delta[domain] > 0 && f(domain) {
			return true
		}
	}
	for domain, delta := range s.delta {
		if _, ok := s.base[domain]; !ok && delta > 0 && f(domain) {
			return true
		}
	}
	return false
}

func (t *topologyGroup) AddOwner(key types.UID) {
	t.owners[key] = struct{}{}
}

func (t *topologyGroup) RemoveOwner(key types.UID) {
	delete(t.owners, key)
}

func (t *topologyGroup) IsOwnedBy(key types.UID) bool {
	_, ok := t.owners[key]
	return ok
}

// domainCounts returns the group's domains with their counts
func (t *topologyGroup) domainCounts() map[string]int32 {
	result := map[string]int32{}
	if d := t.dense; d != nil {
		d.present.ForEach(func(id domainID) bool {
			result[d.dict.name(id)] = d.count(id)
			return true
		})
		return result
	}
	for _, domain := range t.sparse.domains {
		result[domain] = t.sparse.count(domain)
	}
	return result
}

// The group breaks ties between domains in its order. For dense keys that's its present domains by domainID, rotated to
// start at the one at position rot mod their number; for hostname it's by rank, a hash of the domain and rot. The rotation is random
// per simulation and differs between groups, so ties are broken randomly, as mainline's map iteration order does.

// start returns the domainID that the dense group's order starts at
func (t *topologyGroup) start() domainID {
	d := t.dense
	n := d.present.Count()
	if n == 0 {
		return 0
	}
	k := int(t.rot % uint64(n)) //nolint:gosec // n > 0, and the result is < n
	var start domainID
	d.present.ForEach(func(id domainID) bool {
		if k == 0 {
			start = id
			return false
		}
		k--
		return true
	})
	return start
}

// mask returns the dense group's present domains that the requirement allows
func (t *topologyGroup) mask(r *scheduling.Requirement) domainMask {
	d := t.dense
	var m domainMask
	if r.Operator() == corev1.NodeSelectorOpIn {
		for _, value := range r.Values() {
			if id, ok := d.dict.lookup(value); ok && d.present.Has(id) {
				m.Set(id)
			}
		}
		return m
	}
	d.present.ForEach(func(id domainID) bool {
		if r.Has(d.dict.name(id)) {
			m.Set(id)
		}
		return true
	})
	return m
}

// planEntry is the part of a group's decision for a pod that doesn't depend on the node the pod is placed on
type planEntry struct {
	tg         *topologyGroup
	podDomains *scheduling.Requirement
	// podMask has the group's present domains that podDomains allows, for dense keys
	podMask       domainMask
	selfSelecting bool
	// min is the global min count of a topology spread constraint's domains that the pod supports
	min int32
}

// newPlanEntry returns the group's entry for the pod and its domains
func (t *topologyGroup) newPlanEntry(pod *corev1.Pod, podDomains *scheduling.Requirement) planEntry {
	e := planEntry{tg: t, podDomains: podDomains, selfSelecting: t.selects(pod)}
	if t.dense != nil {
		e.podMask = t.mask(podDomains)
	}
	if t.Type == groupTypeSpread {
		e.min = t.domainMinCount(&e)
	}
	return e
}

// Get returns the domains the pod can schedule to, along with the domains that are valid for a topology spread
// constraint, given the pod's and the node's domains.
func (t *topologyGroup) Get(pod *corev1.Pod, podDomains, nodeDomains *scheduling.Requirement) (*scheduling.Requirement, sets.Set[string]) {
	e := t.newPlanEntry(pod, podDomains)
	validDomains := sets.New[string]()
	req := t.next(&e, nodeDomains, validDomains)
	if t.Type != groupTypeSpread {
		validDomains.Insert(req.Values()...)
	}
	return req, validDomains
}

// next returns the domains the pod of the entry can schedule to on a node with the domains. For a topology spread
// constraint, validDomains, if not nil, receives the domains that satisfy its max skew.
func (t *topologyGroup) next(e *planEntry, nodeDomains *scheduling.Requirement, validDomains sets.Set[string]) *scheduling.Requirement {
	switch t.Type {
	case groupTypeSpread:
		return t.nextDomainTopologySpread(e, nodeDomains, validDomains)
	case groupTypePodAffinity:
		return t.nextDomainAffinity(e, nodeDomains)
	case groupTypePodAntiAffinity:
		return t.nextDomainAntiAffinity(e, nodeDomains)
	default:
		panic(fmt.Sprintf("Unrecognized topology group type: %s", t.Type))
	}
}

// hostnameFastPath returns the hostname of a lookup for a single new or existing node, which skips the group's other
// domains. As on mainline, a node requirement with one value takes it whatever its operator, so a hostname NotIn
// requirement with one value takes the fast path for that hostname.
func (t *topologyGroup) hostnameFastPath(nodeDomains *scheduling.Requirement) (string, bool) {
	if t.Key != corev1.LabelHostname {
		return "", false
	}
	switch nodeDomains.Operator() {
	case corev1.NodeSelectorOpIn:
		if nodeDomains.Len() != 1 {
			return "", false
		}
	case corev1.NodeSelectorOpNotIn:
		if nodeDomains.Len() != math.MaxInt64-1 {
			return "", false
		}
	default:
		return "", false
	}
	return nodeDomains.Values()[0], true
}

// nextDomainTopologySpread returns a scheduling.Requirement that includes a node domain that a pod should be scheduled to.
// If there are multiple eligible domains, it returns the first with the lowest count in the group's order. If there
// are no eligible domains, it returns a `DoesNotExist` requirement, implying that we could not satisfy the
// topologySpread requirement.
func (t *topologyGroup) nextDomainTopologySpread(e *planEntry, nodeDomains *scheduling.Requirement, validDomains sets.Set[string]) *scheduling.Requirement {
	// We special-case kubernetes.io/hostname primarily for new NodeClaims since their domain won't be registered until we Add() them
	if hostName, ok := t.hostnameFastPath(nodeDomains); ok {
		count := t.count(hostName) // produces a 0 value for new NodeClaims
		if e.selfSelecting {
			count++
		}
		// Because Karpenter can always create a new domain for hostname, we assume the global miniumum is always zero
		// This means we can just check whether our current count is less than or equal to the skew to check if the domain is valid
		if count <= t.MaxSkew {
			if validDomains != nil {
				validDomains.Insert(hostName)
			}
			return scheduling.NewRequirement(t.Key, corev1.NodeSelectorOpIn, hostName)
		}
		return scheduling.NewRequirement(t.Key, corev1.NodeSelectorOpDoesNotExist)
	}

	minDomain := ""
	minCount := int32(math.MaxInt32)
	found := false
	// comment from kube-scheduler regarding the viable choices to schedule to based on skew is:
	// 'existing matching num' + 'if self-match (1 or 0)' - 'global min matching num' <= 'maxSkew'
	consider := func(domain string, count int32) {
		if e.selfSelecting {
			count++
		}
		if count-e.min <= t.MaxSkew {
			if validDomains != nil {
				validDomains.Insert(domain)
			}
			if count < minCount {
				minDomain = domain
				minCount = count
				found = true
			}
		}
	}
	if d := t.dense; d != nil {
		// we can only choose from the node domains
		candidates := t.mask(nodeDomains)
		candidates.ForEachFrom(t.start(), func(id domainID) bool {
			consider(d.dict.name(id), d.count(id))
			return true
		})
	} else {
		// the lowest count, ties going to the domain first in the group's order
		t.sparse.forEachCandidate(nodeDomains, func(domain string) bool {
			count := t.sparse.count(domain)
			if e.selfSelecting {
				count++
			}
			if count-e.min <= t.MaxSkew {
				if validDomains != nil {
					validDomains.Insert(domain)
				}
				if !found || count < minCount || (count == minCount && t.before(domain, minDomain)) {
					minDomain, minCount, found = domain, count, true
				}
			}
			return true
		})
	}
	if !found {
		return scheduling.NewRequirement(t.Key, corev1.NodeSelectorOpDoesNotExist)
	}
	return scheduling.NewRequirement(t.Key, corev1.NodeSelectorOpIn, minDomain)
}

// domainMinCount returns the global min count over the domains the entry's pod supports, or 0 if those are fewer than
// min domains
func (t *topologyGroup) domainMinCount(e *planEntry) int32 {
	// hostname based topologies always have a min pod count of zero since we can create one
	if t.Key == corev1.LabelHostname {
		return 0
	}

	min := int32(math.MaxInt32)
	var numPodSupportedDomains int32
	// determine our current min count
	if d := t.dense; d != nil {
		numPodSupportedDomains = int32(e.podMask.Count()) //nolint:gosec // a group has far fewer than 2^31 domains
		e.podMask.ForEach(func(id domainID) bool {
			if c := d.count(id); c < min {
				min = c
			}
			return true
		})
	} else {
		t.sparse.forEachCandidate(e.podDomains, func(domain string) bool {
			numPodSupportedDomains++
			if c := t.sparse.count(domain); c < min {
				min = c
			}
			return true
		})
	}
	if t.MinDomains != nil && numPodSupportedDomains < *t.MinDomains {
		min = 0
	}
	return min
}

// nolint:gocyclo
func (t *topologyGroup) nextDomainAffinity(e *planEntry, nodeDomains *scheduling.Requirement) *scheduling.Requirement {
	options := scheduling.NewRequirement(t.Key, corev1.NodeSelectorOpDoesNotExist)
	podDomains := e.podDomains

	// We special-case kubernetes.io/hostname primarily for new NodeClaims since their domain won't be registered until we Add() them
	if hostName, ok := t.hostnameFastPath(nodeDomains); ok {
		if !podDomains.Has(hostName) {
			return options
		}
		if t.count(hostName) > 0 { // produces a 0 value for new NodeClaims
			options.Insert(hostName)
			return options
		}
		if e.selfSelecting && !t.anyCompatiblePodDomain(e) {
			options.Insert(hostName)
			return options
		}
		return options
	}

	// the domains with a matching pod that both the pod and node allow
	if d := t.dense; d != nil {
		nodeMask := t.mask(nodeDomains)
		matching := e.podMask.And(&nodeMask)
		matching = matching.And(&d.nonzero)
		matching.ForEach(func(id domainID) bool {
			options.Insert(d.dict.name(id))
			return true
		})
	} else {
		t.sparse.forEachCandidate(nodeDomains, func(domain string) bool {
			if podDomains.Has(domain) && t.sparse.count(domain) > 0 {
				options.Insert(domain)
			}
			return true
		})
	}
	if options.Len() != 0 {
		return options
	}

	// If pod is self-selecting and no pod has been scheduled yet OR the pods that have scheduled are
	// incompatible with our podDomains, we can pick a domain to bootstrap scheduling.
	if e.selfSelecting && !t.anyCompatiblePodDomain(e) {
		// First try to find a domain that is within the intersection of pod/node domains. In the case of an in-flight node
		// this causes us to pick the domain that the existing in-flight node is already in if possible instead of picking
		// any viable domain.
		intersected := podDomains.Intersection(nodeDomains)
		if domain, ok := t.firstDomain(intersected.Has); ok {
			options.Insert(domain)
		}
		// and if there are no node domains, just return the first domain that is viable
		if domain, ok := t.firstDomain(podDomains.Has); ok {
			options.Insert(domain)
		}
	}
	return options
}

// firstDomain returns the first of the group's domains in its order for which f returns true
func (t *topologyGroup) firstDomain(f func(domain string) bool) (string, bool) {
	if d := t.dense; d != nil {
		var result string
		var found bool
		d.present.ForEachFrom(t.start(), func(id domainID) bool {
			if f(d.dict.name(id)) {
				result, found = d.dict.name(id), true
				return false
			}
			return true
		})
		return result, found
	}
	var result string
	var found bool
	t.sparse.forEach(func(domain string) bool {
		if f(domain) && (!found || t.before(domain, result)) {
			result, found = domain, true
		}
		return true
	})
	return result, found
}

// anyCompatiblePodDomain validates whether any domain with a matching pod is compatible with our podDomains
// This is only useful in affinity checking because it tells us whether we can schedule the pod
// to the current node since it is the first pod that exists in the TopologyGroup OR all other domains
// in the TopologyGroup are incompatible with the podDomains
func (t *topologyGroup) anyCompatiblePodDomain(e *planEntry) bool {
	if d := t.dense; d != nil {
		return e.podMask.Intersects(&d.nonzero)
	}
	return t.sparse.anyNonZero(e.podDomains.Has)
}

func (t *topologyGroup) nextDomainAntiAffinity(e *planEntry, nodeDomains *scheduling.Requirement) *scheduling.Requirement {
	options := scheduling.NewRequirement(t.Key, corev1.NodeSelectorOpDoesNotExist)
	// pods with anti-affinity must schedule to a domain where there are currently none of those pods (an empty
	// domain). If there are none of those domains, then the pod can't schedule.

	// We special-case kubernetes.io/hostname primarily for new NodeClaims since their domain won't be registered until we Add() them
	if hostName, ok := t.hostnameFastPath(nodeDomains); ok {
		if t.count(hostName) == 0 { // produces a 0 value for new NodeClaims
			options.Insert(hostName)
		}
		return options
	}

	if d := t.dense; d != nil {
		empty := e.podMask.AndNot(&d.nonzero)
		nodeMask := t.mask(nodeDomains)
		empty = empty.And(&nodeMask)
		empty.ForEach(func(id domainID) bool {
			options.Insert(d.dict.name(id))
			return true
		})
		return options
	}
	// the empty domains that both the node and the pod allow
	empty := t.sparse.empty
	if nodeDomains.Operator() == corev1.NodeSelectorOpIn && nodeDomains.Len() < len(empty) {
		for _, domain := range nodeDomains.Values() {
			if _, ok := empty[domain]; ok && e.podDomains.Has(domain) {
				options.Insert(domain)
			}
		}
		return options
	}
	for domain := range empty {
		if nodeDomains.Has(domain) && e.podDomains.Has(domain) {
			options.Insert(domain)
		}
	}
	return options
}
