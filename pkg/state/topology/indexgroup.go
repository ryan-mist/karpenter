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
	"cmp"
	"maps"
	"slices"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"

	"sigs.k8s.io/karpenter/pkg/state/topology/internal/cow"
)

const (
	// defaultGroupTTL is longer than the five minutes after which consolidation re-evaluates an unchanged cluster, so
	// the groups of a steady workload are never dropped
	defaultGroupTTL  = 10 * time.Minute
	defaultMaxGroups = 5000
	gcInterval       = time.Minute
)

// groupSpec is a countKey prepared for evaluation by the index. It's immutable and shared by the writer and snapshots.
type groupSpec struct {
	key *countKey
	// namespaces are the key's namespaces; "" is every namespace, as a List with an empty namespace
	namespaces map[string]struct{}
	hostname   bool
	// lastUsed is when the group's counts were last read or registered, in unix nanoseconds
	lastUsed *atomic.Int64
}

func newGroupSpec(key *countKey) *groupSpec {
	g := &groupSpec{
		key:        key,
		namespaces: map[string]struct{}{},
		hostname:   key.topologyKey == corev1.LabelHostname,
		lastUsed:   &atomic.Int64{},
	}
	for _, ns := range key.namespaces {
		g.namespaces[ns] = struct{}{}
	}
	// "" already counts every namespace; keeping others too would count their pods twice (list mode does: it lists
	// "" and each other namespace separately, but real keys never mix them: buildNamespaceList either returns the pod's
	// namespace or explicit, non-empty ones)
	if _, all := g.namespaces[""]; all {
		g.namespaces = map[string]struct{}{"": {}}
	}
	return g
}

// domain returns the domain the group counts pods on the Node in, with matches evaluating the group's node filter.
// It's listSource.counts' decision for one pod.
func (g *groupSpec) domain(node *indexNode, matches func(*indexNode) bool) (string, bool) {
	if node == nil {
		return "", false
	}
	domain, ok := node.labels[g.key.topologyKey]
	if !ok && g.hostname {
		domain, ok = node.name, true
	}
	if !ok || (g.key.filter != nil && !matches(node)) {
		return "", false
	}
	return domain, true
}

// indexGroup is the writer's state for a registered countKey
type indexGroup struct {
	*groupSpec
	// counts are the non-zero counts by domain
	counts map[string]int32
	// filter memoizes the key's node filter by the parts of a Node it reads, so it needs no invalidation and its size is
	// bounded by the number of distinct such parts
	filter *nodePredicateMemo
	// frozen is the immutable copy of counts published in the last snapshot, or nil if counts changed since
	frozen *groupCounts
}

func (g *indexGroup) matches(node *indexNode) bool {
	return g.filter.Matches(node.labels, node.taints)
}

// add adds delta to the count of the domain the group counts pods on the node in. It returns true if this is the first
// change since the group's counts were last frozen.
func (g *indexGroup) add(node *nodeRec, delta int32) bool {
	domain, ok := g.domain(node.node, g.matches)
	if !ok {
		return false
	}
	if n := g.counts[domain] + delta; n == 0 {
		delete(g.counts, domain)
	} else {
		g.counts[domain] = n
	}
	if g.frozen == nil {
		return false
	}
	g.frozen = nil
	return true
}

// freeze returns the group's published counts, copying them if they changed since the last snapshot
func (g *indexGroup) freeze() *groupCounts {
	if g.frozen == nil {
		g.frozen = &groupCounts{groupSpec: g.groupSpec, counts: maps.Clone(g.counts)}
	}
	return g.frozen
}

// groupCounts are the counts of a registered group in a snapshot, by domain name. They're immutable.
type groupCounts struct {
	*groupSpec
	counts map[string]int32
}

// snapshot is an immutable view of the index at one generation. It's safe for concurrent use, and holding it doesn't
// block the index's writers.
type snapshot struct {
	gen     uint64
	factGen uint64
	groups  *cow.View[string, *groupCounts]
	// pods are the countable pods' facts by namespace
	pods  *cow.View[string, *cow.View[types.UID, *podFact]]
	nodes *cow.View[string, *indexNode]
	clock clock.PassiveClock
}

// counts returns the counts of a registered group, or false if the group wasn't registered when the snapshot was
// taken
func (s *snapshot) counts(key *countKey) (*groupCounts, bool) {
	c, ok := s.groups.Get(key.id)
	if ok {
		c.lastUsed.Store(s.clock.Now().UnixNano())
	}
	return c, ok
}

// snapshot returns a snapshot of the index's current contents. It's lock-free when nothing changed since the last one.
func (ix *podIndex) snapshot() *snapshot {
	if s := ix.pub.Load(); s.gen == ix.genA.Load() {
		return s
	}
	ix.mu.Lock()
	defer ix.mu.Unlock()
	return ix.publishLocked()
}

// pin returns a snapshot that has the counts of every key, registering the keys it doesn't have under one lock, so
// that all of a simulation's initial groups read one generation. It's lock-free when the current snapshot has them.
func (ix *podIndex) pin(keys []*countKey) *snapshot {
	if s := ix.pub.Load(); s.gen == ix.genA.Load() && s.hasAll(keys) {
		return s
	}
	ix.mu.Lock()
	defer ix.mu.Unlock()
	for _, key := range keys {
		ix.registerLocked(key)
	}
	return ix.publishLocked()
}

func (s *snapshot) hasAll(keys []*countKey) bool {
	for _, key := range keys {
		if _, ok := s.groups.Get(key.id); !ok {
			return false
		}
	}
	return true
}

// registerLocked registers the key if it isn't, scanning the pods of its namespaces' label sets that it selects, and
// marks it used
func (ix *podIndex) registerLocked(key *countKey) {
	now := ix.clock.Now()
	g, ok := ix.groups[key.id]
	if !ok {
		g = &indexGroup{groupSpec: newGroupSpec(key), counts: map[string]int32{}, filter: newNodePredicateMemo(key.filter)}
		for ns := range g.namespaces {
			ix.nsGroups[ns] = append(ix.nsGroups[ns], g)
		}
		ix.forEachSetLocked(g.groupSpec, func(set *labelSet) {
			set.Data.groups = append(set.Data.groups, g)
			for _, rec := range set.Data.pods {
				g.add(ix.nodes[rec.nodeName], 1)
			}
		})
		ix.groups[key.id] = g
		ix.frozenGroups.Set(key.id, g.freeze())
		ix.bumpLocked()
		registrationsTotal.Inc(nil)
		registrationDurationSeconds.Observe(ix.clock.Since(now).Seconds(), nil)
	}
	g.lastUsed.Store(now.UnixNano())
}

// forEachSetLocked calls f with every label set in use that the group selects
func (ix *podIndex) forEachSetLocked(g *groupSpec, f func(*labelSet)) {
	visit := func(sets map[*labelSet]struct{}) {
		for set := range sets {
			if g.key.listSelector.Matches(set.Labels) {
				f(set)
			}
		}
	}
	if _, ok := g.namespaces[""]; ok {
		for _, sets := range ix.nsSets {
			visit(sets)
		}
		return
	}
	for ns := range g.namespaces {
		visit(ix.nsSets[ns])
	}
}

func (ix *podIndex) unregisterLocked(g *indexGroup) {
	for ns := range g.namespaces {
		ix.nsGroups[ns] = slices.DeleteFunc(ix.nsGroups[ns], func(other *indexGroup) bool { return other == g })
		if len(ix.nsGroups[ns]) == 0 {
			delete(ix.nsGroups, ns)
		}
	}
	ix.forEachSetLocked(g.groupSpec, func(set *labelSet) {
		set.Data.groups = slices.DeleteFunc(set.Data.groups, func(other *indexGroup) bool { return other == g })
	})
	delete(ix.groups, g.key.id)
	ix.frozenGroups.Delete(g.key.id)
	ix.bumpLocked()
	evictionsTotal.Inc(nil)
}

// gcLocked drops the groups that haven't been used for the TTL, and the least recently used groups over the limit. It
// runs at most once per gcInterval unless the index is over the limit. Snapshots that hold a dropped group's counts
// keep them.
func (ix *podIndex) gcLocked() {
	now := ix.clock.Now()
	if now.Sub(ix.lastGC) < gcInterval && len(ix.groups) <= ix.maxGroups {
		return
	}
	ix.lastGC = now
	for _, g := range ix.groups {
		if now.Sub(time.Unix(0, g.lastUsed.Load())) > ix.ttl {
			ix.unregisterLocked(g)
		}
	}
	if over := len(ix.groups) - ix.maxGroups; over > 0 {
		groups := slices.Collect(maps.Values(ix.groups))
		slices.SortFunc(groups, func(a, b *indexGroup) int { return cmp.Compare(a.lastUsed.Load(), b.lastUsed.Load()) })
		for _, g := range groups[:over] {
			ix.unregisterLocked(g)
		}
	}
}

// publishLocked publishes a snapshot of the current contents, reusing the last one if nothing changed. It runs the GC
// first, so the groups a caller just registered (marked used now) are kept, unless one pin registers more than
// maxGroups keys or used times tie; a simulation whose key was dropped that way counts it by scanning its snapshot.
func (ix *podIndex) publishLocked() *snapshot {
	ix.gcLocked()
	for _, g := range ix.changedGroups {
		// a group that changed and was then dropped isn't published
		if ix.groups[g.key.id] == g {
			ix.frozenGroups.Set(g.key.id, g.freeze())
		}
	}
	ix.changedGroups = ix.changedGroups[:0]
	ix.freezeNamespacesLocked()
	if last := ix.pub.Load(); last != nil && last.gen == ix.gen {
		return last
	}
	s := &snapshot{
		gen:     ix.gen,
		factGen: ix.factGen,
		groups:  ix.frozenGroups.Freeze(),
		pods:    ix.frozenNamespaces.Freeze(),
		nodes:   ix.nodeFacts.Freeze(),
		clock:   ix.clock,
	}
	ix.pub.Store(s)
	ix.recordMetricsLocked()
	return s
}
