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
	"maps"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"

	"sigs.k8s.io/karpenter/pkg/state/topology/internal/cow"
)

// countSource gives a simulation the counts of its existing pods. A source belongs to one simulation.
type countSource interface {
	// pin is called once, with the count keys of the simulation's initial groups, before counts is first called
	pin(keys []*countKey)
	// counts returns the counts of the existing pods for the key, other than the excluded pods. They're shared and
	// must not be modified.
	counts(ctx context.Context, key *countKey) (*existingCounts, error)
}

var (
	_ countSource = (*listSource)(nil)
	_ countSource = (*indexSource)(nil)
)

// pin does nothing: a listSource lists each key the first time it's asked for.
func (s *listSource) pin([]*countKey) {}

// indexSource counts a simulation's existing pods from one snapshot of the State's index, pinned when the
// simulation's initial groups are known. Every count the simulation reads comes from that snapshot's facts:
//   - the initial groups' keys are registered together before the snapshot is pinned, so the snapshot has them;
//   - a key first needed later (a Refresh after relaxation) is registered then, so later simulations have it. If no
//     pod or node fact changed since the pin, the registration's counts are the pinned facts' counts. Otherwise the key
//     is counted by scanning the pinned snapshot's pods (lookups_total{result="scanned"}), so that one simulation never
//     mixes generations;
//   - the excluded pods' contributions are taken out using the pinned snapshot's facts.
type indexSource struct {
	index  *podIndex
	pinned *snapshot
	dicts  domainDicts
	// excluded are the pods the simulation schedules, which aren't counted
	excluded []*corev1.Pod
	// countableExcluded are the excluded pods that the snapshot counts, found on first use: most pods a simulation
	// schedules are pending, so it's usually much shorter than excluded
	countableExcluded []*podFact
	excludedFound     bool
	counted           map[string]*existingCounts
}

func newIndexSource(index *podIndex, dicts domainDicts, excluded []*corev1.Pod) *indexSource {
	return &indexSource{index: index, dicts: dicts, excluded: excluded, counted: map[string]*existingCounts{}}
}

func (s *indexSource) pin(keys []*countKey) {
	s.pinned = s.index.pin(keys)
}

func (s *indexSource) counts(_ context.Context, key *countKey) (*existingCounts, error) {
	if c, ok := s.counted[key.id]; ok {
		return c, nil
	}
	if s.pinned == nil {
		s.pin(nil)
	}
	g, ok := s.pinned.counts(key)
	result := lookupHit
	if !ok {
		snap := s.index.register(key)
		if g, ok = snap.counts(key); ok && snap.factGen == s.pinned.factGen {
			result = lookupRegistered
		} else {
			g, result = s.pinned.scan(key), lookupScanned
		}
	}
	lookupsTotal.Inc(map[string]string{"result": result})
	c := s.existingCounts(g)
	s.counted[key.id] = c
	return c, nil
}

// existingCounts converts the group's counts to the simulation's form, without the excluded pods: dense keys by the
// simulation's domainIDs, and hostname by name, sharing the snapshot's map.
func (s *indexSource) existingCounts(g *groupCounts) *existingCounts {
	excluded := s.excludedDomains(g.groupSpec)
	if !isDenseKey(g.key.topologyKey) {
		c := &existingCounts{sparse: g.counts}
		for _, domain := range excluded {
			if c.minus == nil {
				c.minus = map[string]int32{}
			}
			c.minus[domain]++
		}
		return c
	}
	counts := g.counts
	if len(excluded) > 0 {
		counts = maps.Clone(counts)
		for _, domain := range excluded {
			if counts[domain]--; counts[domain] == 0 {
				delete(counts, domain)
			}
		}
	}
	// as listSource.counts builds them, so that only domains with pods are interned
	dict := s.dicts.get(g.key.topologyKey)
	c := &existingCounts{}
	for domain, count := range counts {
		id := dict.intern(domain)
		if int(id) >= len(c.dense) {
			c.dense = append(c.dense, make([]int32, int(id)+1-len(c.dense))...)
		}
		c.dense[id] = count
	}
	return c
}

// excludedDomains returns the domains the group's counts include excluded pods in, once for each pod
func (s *indexSource) excludedDomains(g *groupSpec) []string {
	if !s.excludedFound {
		s.excludedFound = true
		// most pods a simulation schedules are pending and not in the snapshot; only the ones found are deduplicated
		var found sets.Set[types.UID]
		for _, p := range s.excluded {
			f, ok := s.pinned.pod(p.Namespace, p.UID)
			if !ok || found.Has(p.UID) {
				continue
			}
			if found == nil {
				found = sets.New[types.UID]()
			}
			found.Insert(p.UID)
			s.countableExcluded = append(s.countableExcluded, f)
		}
	}
	if len(s.countableExcluded) == 0 {
		return nil
	}
	matches := memoMatches(g.key.filter)
	var domains []string
	for _, pod := range s.countableExcluded {
		if domain, ok := s.pinned.contribution(g, pod, matches); ok {
			domains = append(domains, domain)
		}
	}
	return domains
}

// The read side of the index that only simulations use.

// selects reports whether the group counts pods with the namespace and labels, if their Node takes part
func (g *groupSpec) selects(namespace string, l labels.Set) bool {
	_, ok := g.namespaces[namespace]
	if !ok {
		_, ok = g.namespaces[""]
	}
	return ok && g.key.listSelector.Matches(l)
}

// pod returns the facts of the pod, if it's countable
func (s *snapshot) pod(namespace string, uid types.UID) (*podFact, bool) {
	if facts, ok := s.pods.Get(namespace); ok {
		return facts.Get(uid)
	}
	return nil, false
}

// contribution returns the domain the group's counts include the pod in, or false if they don't include it
func (s *snapshot) contribution(g *groupSpec, pod *podFact, matches func(*indexNode) bool) (string, bool) {
	if !g.selects(pod.namespace, pod.labels) {
		return "", false
	}
	node, _ := s.nodes.Get(pod.nodeName)
	return g.domain(node, matches)
}

// scan counts the key from the snapshot's facts, as a registration at the snapshot's generation would have. It's
// O(countable pods in the key's namespaces): the snapshot has no postings by label set.
func (s *snapshot) scan(key *countKey) *groupCounts {
	start := time.Now()
	g := newGroupSpec(key)
	matches := memoMatches(key.filter)
	counts := map[string]int32{}
	visit := func(facts *cow.View[types.UID, *podFact]) {
		facts.All(func(_ types.UID, f *podFact) bool {
			if domain, ok := s.contribution(g, f, matches); ok {
				counts[domain]++
			}
			return true
		})
	}
	if _, all := g.namespaces[""]; all {
		s.pods.All(func(_ string, facts *cow.View[types.UID, *podFact]) bool {
			visit(facts)
			return true
		})
	} else {
		for _, namespace := range key.namespaces {
			if facts, ok := s.pods.Get(namespace); ok {
				visit(facts)
			}
		}
	}
	scanDurationSeconds.Observe(time.Since(start).Seconds(), map[string]string{})
	return &groupCounts{groupSpec: g, counts: counts}
}

// memoMatches returns the filter's result for a Node, memoized
func memoMatches(filter *nodePredicate) func(*indexNode) bool {
	memo := newNodePredicateMemo(filter)
	return func(n *indexNode) bool { return memo.Matches(n.labels, n.taints) }
}

// register starts maintaining counts for the key, if they aren't already, and returns the snapshot that has them
func (ix *podIndex) register(key *countKey) *snapshot {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	ix.registerLocked(key)
	return ix.publishLocked()
}
