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
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"

	"sigs.k8s.io/karpenter/pkg/state/topology/internal/cow"
	"sigs.k8s.io/karpenter/pkg/state/topology/internal/intern"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
)

const (
	// the maps grow their shards as they grow (cow.Map), so a write copies at most about 64 entries
	nodeShards      = 256
	groupShards     = 64
	namespaceShards = 16
)

// podFact is what the index knows about a countable pod: one that's scheduled, and not terminal or terminating
// (!podutils.IgnoredForTopology). The index keeps no facts for other pods: nothing counts them. Facts are immutable once
// published.
type podFact struct {
	namespace string
	// labels are shared by every pod with the same namespace and labels, and must not be modified
	labels   labels.Set
	nodeName string
}

// indexNode is what the index knows about a Node: the part of it that counting reads, as listSource.node keeps it.
// An indexNode and its fields are immutable, so snapshots share them; a changed Node gets a new indexNode.
type indexNode = topologyNode

type labelSet = intern.LabelSet[setData]

// setData is the writer's state for a label set
type setData struct {
	// pods are the countable pods with the label set
	pods []*podRec
	// groups are the registered groups that select the label set
	groups []*indexGroup
}

// podRec is the writer's record of a pod. A pod that isn't countable only has its resource version recorded.
type podRec struct {
	uid types.UID
	rv  string
	// set and nodeName are only set while the pod is countable
	set       *labelSet
	nodeName  string
	countable bool
	// setPos and nodePos are the pod's positions in set.Data.pods and in its node's pods while it's countable
	setPos, nodePos int
}

// nodeRec is the writer's record of a node name: the Node, if the informer has it, and the countable pods bound to it
type nodeRec struct {
	name string
	rv   string
	// node is nil while the Node isn't known; the record then only exists because countable pods are bound to it
	node *indexNode
	pods []*podRec
}

// podIndex is the informer-fed index of pod and node facts, with the counts of every registered countKey maintained
// incrementally. Writers (the State's write verbs) hold mu. Readers take an immutable snapshot, which only takes mu
// when something changed since the last one.
//
// gen increases when a fact changes or a group is registered; factGen only when a fact changes, so that a simulation
// can tell whether a group registered after it pinned its snapshot was counted from the same facts. Events that
// don't change a fact (resyncs, status-only updates) bump neither.
type podIndex struct {
	clock     clock.Clock
	ttl       time.Duration
	maxGroups int

	mu      sync.Mutex
	gen     uint64
	factGen uint64
	// genA mirrors gen for the lock-free check in snapshot
	genA atomic.Uint64
	pub  atomic.Pointer[snapshot]

	sets  *intern.Table[setData]
	pods  map[types.UID]*podRec
	nodes map[string]*nodeRec
	// countable is the number of countable pods
	countable int
	// podFacts are the countable pods' facts, by namespace, so that a scan visits only a key's namespaces.
	// frozenNamespaces holds the latest frozen view of each namespace's facts; dirtyNamespaces are the namespaces
	// whose facts changed since the last snapshot.
	podFacts         map[string]*cow.Map[types.UID, *podFact]
	frozenNamespaces *cow.Map[string, *cow.View[types.UID, *podFact]]
	dirtyNamespaces  map[string]struct{}
	nodeFacts        *cow.Map[string, *indexNode]
	// nsSets are the label sets in use, by namespace
	nsSets map[string]map[*labelSet]struct{}

	// groups are the registered groups, by countKey.id
	groups map[string]*indexGroup
	// nsGroups are the registered groups by each namespace they count pods in
	nsGroups map[string][]*indexGroup
	// frozenGroups are the published counts of the registered groups
	frozenGroups *cow.Map[string, *groupCounts]
	// changedGroups are the groups whose counts changed since the last snapshot
	changedGroups []*indexGroup
	lastGC        time.Time
}

func newPodIndex(clk clock.Clock, ttl time.Duration, maxGroups int) *podIndex {
	ix := &podIndex{clock: clk, ttl: ttl, maxGroups: maxGroups, lastGC: clk.Now()}
	ix.sets = intern.NewTable[setData]()
	ix.pods = map[types.UID]*podRec{}
	ix.nodes = map[string]*nodeRec{}
	ix.podFacts = map[string]*cow.Map[types.UID, *podFact]{}
	ix.frozenNamespaces = cow.NewMap[string, *cow.View[types.UID, *podFact]](namespaceShards)
	ix.dirtyNamespaces = map[string]struct{}{}
	ix.nodeFacts = cow.NewMap[string, *indexNode](nodeShards)
	ix.nsSets = map[string]map[*labelSet]struct{}{}
	ix.groups = map[string]*indexGroup{}
	ix.nsGroups = map[string][]*indexGroup{}
	ix.frozenGroups = cow.NewMap[string, *groupCounts](groupShards)
	ix.publishLocked()
	return ix
}

func (ix *podIndex) bumpLocked() {
	ix.gen++
	ix.genA.Store(ix.gen)
}

// bumpFactsLocked bumps the generation for a changed fact
func (ix *podIndex) bumpFactsLocked() {
	ix.factGen++
	ix.bumpLocked()
}

// updatePod records the pod as the informer has it.
func (ix *podIndex) updatePod(pod *corev1.Pod) {
	start := time.Now()
	ix.mu.Lock()
	defer ix.mu.Unlock()
	observeEvent(kindPod, start, ix.updatePodLocked(pod))
}

func (ix *podIndex) updatePodLocked(pod *corev1.Pod) bool {
	rec, ok := ix.pods[pod.UID]
	if ok && rec.rv == pod.ResourceVersion && pod.ResourceVersion != "" {
		return false
	}
	countable := !podutils.IgnoredForTopology(pod)
	if ok && rec.countable == countable && (!countable || rec.set.Namespace == pod.Namespace &&
		maps.Equal(rec.set.Labels, labels.Set(pod.Labels)) && rec.nodeName == pod.Spec.NodeName) {
		rec.rv = pod.ResourceVersion
		return false
	}
	wasCountable := ok && rec.countable
	if !ok {
		rec = &podRec{uid: pod.UID}
		ix.pods[pod.UID] = rec
	} else {
		ix.forgetCountableLocked(rec)
	}
	rec.rv = pod.ResourceVersion
	if !countable {
		// a pod that isn't countable has no facts: only stopping counting is a change
		if wasCountable {
			ix.bumpFactsLocked()
		}
		return wasCountable
	}
	rec.countable = true
	rec.set = ix.acquireSetLocked(pod.Namespace, pod.Labels)
	rec.nodeName = pod.Spec.NodeName
	ix.countLocked(rec)
	ix.setFactLocked(rec.set.Namespace, rec.uid, &podFact{namespace: rec.set.Namespace, labels: rec.set.Labels, nodeName: rec.nodeName})
	ix.bumpFactsLocked()
	return true
}

// forgetCountableLocked takes a countable pod out of the counts and facts and makes it not countable
func (ix *podIndex) forgetCountableLocked(rec *podRec) {
	if !rec.countable {
		return
	}
	ix.uncountLocked(rec)
	ix.deleteFactLocked(rec.set.Namespace, rec.uid)
	ix.releaseSetLocked(rec.set)
	rec.countable, rec.set, rec.nodeName = false, nil, ""
}

func (ix *podIndex) setFactLocked(namespace string, uid types.UID, f *podFact) {
	facts, ok := ix.podFacts[namespace]
	if !ok {
		facts = cow.NewMap[types.UID, *podFact](1)
		ix.podFacts[namespace] = facts
	}
	facts.Set(uid, f)
	ix.dirtyNamespaces[namespace] = struct{}{}
}

func (ix *podIndex) deleteFactLocked(namespace string, uid types.UID) {
	if facts, ok := ix.podFacts[namespace]; ok {
		facts.Delete(uid)
		ix.dirtyNamespaces[namespace] = struct{}{}
	}
}

// freezeNamespacesLocked publishes the changed namespaces' facts, dropping the namespaces without any
func (ix *podIndex) freezeNamespacesLocked() {
	for namespace := range ix.dirtyNamespaces {
		if facts := ix.podFacts[namespace]; facts == nil || facts.Len() == 0 {
			delete(ix.podFacts, namespace)
			ix.frozenNamespaces.Delete(namespace)
		} else {
			ix.frozenNamespaces.Set(namespace, facts.Freeze())
		}
	}
	clear(ix.dirtyNamespaces)
}

// deletePod removes the pod.
func (ix *podIndex) deletePod(uid types.UID) {
	start := time.Now()
	ix.mu.Lock()
	defer ix.mu.Unlock()
	observeEvent(kindPod, start, ix.deletePodLocked(uid))
}

func (ix *podIndex) deletePodLocked(uid types.UID) bool {
	rec, ok := ix.pods[uid]
	if !ok {
		return false
	}
	delete(ix.pods, uid)
	if !rec.countable {
		return false
	}
	ix.forgetCountableLocked(rec)
	ix.bumpFactsLocked()
	return true
}

func (ix *podIndex) acquireSetLocked(namespace string, l map[string]string) *labelSet {
	set, created := ix.sets.Acquire(namespace, l)
	if created {
		sets, ok := ix.nsSets[namespace]
		if !ok {
			sets = map[*labelSet]struct{}{}
			ix.nsSets[namespace] = sets
		}
		sets[set] = struct{}{}
		groups := ix.nsGroups[namespace]
		if namespace != "" {
			// groups of keys with the empty namespace count every namespace
			groups = append(slices.Clip(groups), ix.nsGroups[""]...)
		}
		for _, g := range groups {
			if g.key.listSelector.Matches(set.Labels) {
				set.Data.groups = append(set.Data.groups, g)
			}
		}
	}
	return set
}

func (ix *podIndex) releaseSetLocked(set *labelSet) {
	if !ix.sets.Release(set) {
		return
	}
	sets := ix.nsSets[set.Namespace]
	delete(sets, set)
	if len(sets) == 0 {
		delete(ix.nsSets, set.Namespace)
	}
}

// countLocked adds a countable pod to its label set's and node's postings, and to the counts of the groups that select
// it
func (ix *podIndex) countLocked(rec *podRec) {
	if !rec.countable {
		return
	}
	ix.countable++
	rec.setPos = len(rec.set.Data.pods)
	rec.set.Data.pods = append(rec.set.Data.pods, rec)
	n := ix.nodeLocked(rec.nodeName)
	rec.nodePos = len(n.pods)
	n.pods = append(n.pods, rec)
	for _, g := range rec.set.Data.groups {
		ix.addLocked(g, n, 1)
	}
}

// uncountLocked reverses countLocked
func (ix *podIndex) uncountLocked(rec *podRec) {
	if !rec.countable {
		return
	}
	ix.countable--
	n := ix.nodes[rec.nodeName]
	for _, g := range rec.set.Data.groups {
		ix.addLocked(g, n, -1)
	}
	rec.set.Data.pods = removeAt(rec.set.Data.pods, rec.setPos, func(moved *podRec) { moved.setPos = rec.setPos })
	n.pods = removeAt(n.pods, rec.nodePos, func(moved *podRec) { moved.nodePos = rec.nodePos })
	ix.gcNodeLocked(n)
}

func (ix *podIndex) addLocked(g *indexGroup, n *nodeRec, delta int32) {
	if g.add(n, delta) {
		ix.changedGroups = append(ix.changedGroups, g)
	}
}

// removeAt removes s[i] by moving the last element into its place, calling moved for the element that moved
func removeAt[T any](s []T, i int, moved func(T)) []T {
	last := len(s) - 1
	if i != last {
		s[i] = s[last]
		moved(s[i])
	}
	var zero T
	s[last] = zero
	return s[:last]
}

func (ix *podIndex) nodeLocked(name string) *nodeRec {
	n, ok := ix.nodes[name]
	if !ok {
		n = &nodeRec{name: name}
		ix.nodes[name] = n
	}
	return n
}

// gcNodeLocked drops the record of a node that isn't known once no countable pods are bound to it
func (ix *podIndex) gcNodeLocked(n *nodeRec) {
	if n.node == nil && len(n.pods) == 0 {
		delete(ix.nodes, n.name)
	}
}

// updateNode records the Node as the informer has it.
func (ix *podIndex) updateNode(node *corev1.Node) {
	start := time.Now()
	ix.mu.Lock()
	defer ix.mu.Unlock()
	observeEvent(kindNode, start, ix.updateNodeLocked(node))
}

func (ix *podIndex) updateNodeLocked(node *corev1.Node) bool {
	n := ix.nodeLocked(node.Name)
	if n.node != nil && n.rv == node.ResourceVersion && node.ResourceVersion != "" {
		return false
	}
	n.rv = node.ResourceVersion
	if n.node != nil && maps.Equal(n.node.labels, node.Labels) && taintsEqual(n.node.taints, node.Spec.Taints) {
		return false
	}
	ix.setNodeLocked(n, &indexNode{name: node.Name, labels: maps.Clone(node.Labels), taints: slices.Clone(node.Spec.Taints)})
	ix.nodeFacts.Set(n.name, n.node)
	ix.bumpFactsLocked()
	return true
}

// setNodeLocked replaces the Node of a node record, moving the counts of the pods bound to it from the old Node's
// domains to the new Node's
func (ix *podIndex) setNodeLocked(n *nodeRec, node *indexNode) {
	for _, rec := range n.pods {
		for _, g := range rec.set.Data.groups {
			ix.addLocked(g, n, -1)
		}
	}
	n.node = node
	for _, rec := range n.pods {
		for _, g := range rec.set.Data.groups {
			ix.addLocked(g, n, 1)
		}
	}
}

// taintsEqual compares the taint fields that counting reads: Taints.Tolerates only reads the key, value and effect
func taintsEqual(a, b []corev1.Taint) bool {
	return slices.EqualFunc(a, b, func(x, y corev1.Taint) bool {
		return x.Key == y.Key && x.Value == y.Value && x.Effect == y.Effect
	})
}

// deleteNode removes the Node. Pods bound to it stay, and count again if the Node comes back.
func (ix *podIndex) deleteNode(name string) {
	start := time.Now()
	ix.mu.Lock()
	defer ix.mu.Unlock()
	observeEvent(kindNode, start, ix.deleteNodeLocked(name))
}

func (ix *podIndex) deleteNodeLocked(name string) bool {
	n, ok := ix.nodes[name]
	if !ok || n.node == nil {
		return false
	}
	ix.setNodeLocked(n, nil)
	n.rv = ""
	ix.nodeFacts.Delete(name)
	ix.gcNodeLocked(n)
	ix.bumpFactsLocked()
	return true
}
