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
	"github.com/mitchellh/hashstructure/v2"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/sets"

	"sigs.k8s.io/karpenter/pkg/scheduling"
)

type groupType byte

const (
	groupTypeSpread groupType = iota
	groupTypePodAffinity
	groupTypePodAntiAffinity
)

func (t groupType) String() string {
	switch t {
	case groupTypeSpread:
		return "topology spread"
	case groupTypePodAffinity:
		return "pod affinity"
	case groupTypePodAntiAffinity:
		return "pod anti-affinity"
	}
	return ""
}

// groupIdentity is what decides which pods share a topology group (its hash) and how the group behaves. It is built
// from the pod that creates the group; pods with the same hash share the group, including its node filter and min
// domains, even where those differ (see hash). The counts the group starts from are identified separately, by its
// countKey: groups with different identities can share counts.
type groupIdentity struct {
	Type       groupType
	Key        string
	namespaces sets.Set[string]
	// rawSelector is the label selector as given, including any matchLabelKeys requirements. selector is the parsed
	// selector the group selects the pods it records with: a nil or invalid selector selects nothing.
	rawSelector *metav1.LabelSelector
	selector    labels.Selector
	MaxSkew     int32
	MinDomains  *int32
	// nodeFilter decides which nodes count towards a topology spread constraint. It's the zero value, which matches
	// every node, for pod (anti-)affinity.
	nodeFilter topologyNodeFilter
	hash       uint64
	countKey   *countKey
}

// newGroupIdentity returns the identity of the topology group that the arguments describe for the pod.
func newGroupIdentity(
	topologyType groupType,
	topologyKey string,
	pod *corev1.Pod,
	namespaces sets.Set[string],
	labelSelector *metav1.LabelSelector,
	maxSkew int32,
	minDomains *int32,
	taintPolicy *corev1.NodeInclusionPolicy,
	affinityPolicy *corev1.NodeInclusionPolicy,
) *groupIdentity {
	// the zero topologyNodeFilter always passes, which is what we need for affinity/anti-affinity
	var nodeFilter topologyNodeFilter
	if topologyType == groupTypeSpread {
		nodeTaintsPolicy := corev1.NodeInclusionPolicyIgnore
		if taintPolicy != nil {
			nodeTaintsPolicy = *taintPolicy
		}
		nodeAffinityPolicy := corev1.NodeInclusionPolicyHonor
		if affinityPolicy != nil {
			nodeAffinityPolicy = *affinityPolicy
		}
		nodeFilter = makeTopologyNodeFilter(pod, nodeTaintsPolicy, nodeAffinityPolicy)
	}
	id := &groupIdentity{
		Type:        topologyType,
		Key:         topologyKey,
		namespaces:  namespaces,
		rawSelector: labelSelector,
		MaxSkew:     maxSkew,
		MinDomains:  minDomains,
		nodeFilter:  nodeFilter,
	}
	id.hash = id.computeHash()
	return id
}

// computeHash is mainline's TopologyGroup.Hash. It doesn't include MinDomains, and hashstructure skips the unexported
// values of the node filter's requirements, so spread constraints that only differ in those share a group, with the
// filter and min domains of the pod that created it. Fixing that changes behavior, so it's left to its own change.
func (id *groupIdentity) computeHash() uint64 {
	// hashstructure hashes the names of struct types, so the filter is hashed as a type with mainline's name
	type TopologyNodeFilter topologyNodeFilter
	return lo.Must(hashstructure.Hash(struct {
		TopologyKey  string
		Type         groupType
		Namespaces   sets.Set[string]
		MaxSkew      int32
		NodeFilter   TopologyNodeFilter
		SelectorHash uint64
	}{
		TopologyKey:  id.Key,
		Type:         id.Type,
		Namespaces:   id.namespaces,
		MaxSkew:      id.MaxSkew,
		NodeFilter:   TopologyNodeFilter(id.nodeFilter),
		SelectorHash: hashSelector(id.rawSelector),
	}, hashstructure.FormatV2, &hashstructure.HashOptions{SlicesAsSets: true}))
}

// Hash identifies the group.
func (id *groupIdentity) Hash() uint64 {
	return id.hash
}

// parse parses the selector the group records pods with. It's called once the identity turns out to be a new group,
// so that identities of known groups stay cheap, and before any concurrent reader can see the group.
func (id *groupIdentity) parse() {
	if id.selector != nil {
		return
	}
	selector, err := metav1.LabelSelectorAsSelector(id.rawSelector)
	if err != nil {
		selector = labels.Nothing()
	}
	id.selector = selector
}

// selects returns true if the group selects the pod. The identity must be parsed.
func (id *groupIdentity) selects(pod *corev1.Pod) bool {
	return id.namespaces.Has(pod.Namespace) && id.selector.Matches(labels.Set(pod.Labels))
}

// counts returns the key of the group's counts of existing pods
func (id *groupIdentity) counts() *countKey {
	if id.countKey == nil {
		id.countKey = newCountKey(id.Key, sets.List(id.namespaces), id.rawSelector, newNodePredicate(id.nodeFilter))
	}
	return id.countKey
}

// hashSelector is a specialized hash function for a metav1.LabelSelector. Due to https://github.com/mitchellh/hashstructure/issues/36
// repeated requirements inside a label selector can result in hash collisions when using SlicesAsSets. This function provides the same
// behavior while avoiding that bug by storing the individual expression hashes in a set, ensuring there aren't repeated elements.
//
// NOTE: Although repeated elements typically won't occur, they can occur on k8s 1.34+ when using matchLabelKeys since both Karpenter
// and the API server inject an expression.
func hashSelector(selector *metav1.LabelSelector) uint64 {
	expressionHashes := sets.New[uint64]()
	var selectorHash uint64
	if selector != nil {
		for i := range selector.MatchExpressions {
			expressionHashes.Insert(lo.Must(hashstructure.Hash(selector.MatchExpressions[i], hashstructure.FormatV2, &hashstructure.HashOptions{SlicesAsSets: true})))
		}
		selectorHash = lo.Must(hashstructure.Hash(selector.MatchLabels, hashstructure.FormatV2, nil))
	}
	return lo.Must(hashstructure.Hash([]any{expressionHashes, selectorHash}, hashstructure.FormatV2, nil))
}

// topologyNodeFilter is used to determine if a given actual node or scheduling node matches the pod's node selectors
// and required node affinity terms.  This is used with topology spread constraints to determine if the node should be
// included for topology counting purposes. This is only used with topology spread constraints as affinities/anti-affinities
// always count across all nodes. A nil or zero-value topologyNodeFilter behaves well and the filter returns true for
// all nodes. Its fields are mainline's TopologyNodeFilter's, which is part of the group's hash.
type topologyNodeFilter struct {
	Requirements   []scheduling.Requirements
	TaintPolicy    corev1.NodeInclusionPolicy
	AffinityPolicy corev1.NodeInclusionPolicy
	Tolerations    []corev1.Toleration
}

func makeTopologyNodeFilter(p *corev1.Pod, taintPolicy corev1.NodeInclusionPolicy, affinityPolicy corev1.NodeInclusionPolicy) topologyNodeFilter {
	nodeSelectorRequirements := scheduling.NewLabelRequirements(p.Spec.NodeSelector)
	// if we only have a label selector, that's the only requirement that must match
	if p.Spec.Affinity == nil || p.Spec.Affinity.NodeAffinity == nil || p.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return topologyNodeFilter{
			Requirements:   []scheduling.Requirements{nodeSelectorRequirements},
			TaintPolicy:    taintPolicy,
			AffinityPolicy: affinityPolicy,
			Tolerations:    p.Spec.Tolerations,
		}
	}

	// otherwise, we need to match the combination of label selector and any term of the required node affinities since
	// those terms are OR'd together
	filter := topologyNodeFilter{
		TaintPolicy:    taintPolicy,
		AffinityPolicy: affinityPolicy,
		Tolerations:    p.Spec.Tolerations,
	}
	for _, term := range p.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		requirements := scheduling.NewRequirements()
		requirements.Add(nodeSelectorRequirements.Values()...)
		requirements.Add(scheduling.NewNodeSelectorRequirements(term.MatchExpressions...).Values()...)
		filter.Requirements = append(filter.Requirements, requirements)
	}

	return filter
}

// Matches returns true if the topologyNodeFilter doesn't prohibit node from the participating in the topology. Mainline
// takes compatibility options here and drops them, so a planned target's AllowUndefinedWellKnownLabels has no effect:
// the filter doesn't take them at all.
func (t topologyNodeFilter) Matches(taints []corev1.Taint, requirements scheduling.Requirements) bool {
	matchesAffinity := true
	if t.AffinityPolicy == corev1.NodeInclusionPolicyHonor {
		matchesAffinity = t.matchesRequirements(requirements)
	}
	matchesTaints := true
	if t.TaintPolicy == corev1.NodeInclusionPolicyHonor {
		if err := scheduling.Taints(taints).Tolerates(t.Tolerations); err != nil {
			matchesTaints = false
		}
	}
	return matchesAffinity && matchesTaints
}

// matchesRequirements returns true if the topologyNodeFilter doesn't prohibit a node with the requirements from
// participating in the topology. This method allows checking the requirements from a scheduling.NodeClaim to see if the
// node we will soon create participates in this topology.
func (t topologyNodeFilter) matchesRequirements(requirements scheduling.Requirements) bool {
	// no requirements, so it always matches
	if len(t.Requirements) == 0 || t.AffinityPolicy == corev1.NodeInclusionPolicyIgnore {
		return true
	}
	// these are an OR, so if any passes the filter passes
	for _, req := range t.Requirements {
		if err := requirements.Compatible(req); err == nil {
			return true
		}
	}
	return false
}
