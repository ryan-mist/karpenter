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
	"slices"
	"strings"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/util/sets"

	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/utils/pod"
)

// countKey identifies the counts of existing pods that a topology group starts from: the pods in namespaces that
// listSelector selects and that are bound to a node that passes filter, counted by the node's value for topologyKey.
// Groups that differ only in their type or max skew, or in parts of the node filter that can't change which nodes
// pass, have equal keys and share their counts. Keys are canonical strings, so equal keys always have equal counts.
type countKey struct {
	topologyKey string
	// namespaces are sorted and unique
	namespaces []string
	// listSelector selects the pods that are counted. Unlike the selector a group records pods with, a nil selector
	// selects every pod (pod.TopologyListOptions), as mainline's countDomains lists them.
	listSelector labels.Selector
	// filter is nil if every node counts
	filter *nodePredicate
	id     string
}

// newCountKey returns the countKey. namespaces must be sorted and unique.
func newCountKey(topologyKey string, namespaces []string, selector *metav1.LabelSelector, filter *nodePredicate) *countKey {
	k := &countKey{
		topologyKey:  topologyKey,
		namespaces:   namespaces,
		listSelector: pod.TopologyListOptions("", selector).LabelSelector,
		filter:       filter,
	}
	var b strings.Builder
	b.WriteString(topologyKey)
	b.WriteByte(0)
	for _, ns := range namespaces {
		b.WriteString(ns)
		b.WriteByte(1)
	}
	b.WriteByte(0)
	b.WriteString(selectorKey(k.listSelector))
	b.WriteByte(0)
	if filter != nil {
		b.WriteString(filter.canonical)
	}
	k.id = b.String()
	return k
}

// selectorKey returns a canonical string for the selector: selectors with the same key select the same labels. It
// tells labels.Nothing() from labels.Everything(), and ignores the order of requirements and values, duplicates, and
// the difference between Equals and In with one value.
func selectorKey(selector labels.Selector) string {
	requirements, selectable := selector.Requirements()
	if !selectable {
		return "\x00nothing"
	}
	keys := make([]string, 0, len(requirements))
	for i := range requirements {
		operator := requirements[i].Operator()
		switch operator {
		case selection.Equals, selection.DoubleEquals:
			operator = selection.In
		case selection.NotEquals:
			operator = selection.NotIn
		}
		values := requirements[i].ValuesUnsorted()
		slices.Sort(values)
		keys = append(keys, requirements[i].Key()+"\x00"+string(operator)+"\x00"+strings.Join(slices.Compact(values), "\x01"))
	}
	slices.Sort(keys)
	return strings.Join(slices.Compact(keys), "\x02")
}

// nodePredicate is the part of a topologyNodeFilter that decides which existing nodes count. Parts of the filter that
// can't change its result are dropped, so filters that pass the same nodes have the same canonical form: the
// tolerations if taints are ignored, and the requirements if node affinity is ignored. Unlike the group's hash, the
// canonical form has the requirements' values.
type nodePredicate struct {
	filter topologyNodeFilter
	// keys are the label keys the filter reads
	keys      []string
	canonical string
}

// newNodePredicate returns the predicate of the filter, or nil if the filter passes every node.
func newNodePredicate(filter topologyNodeFilter) *nodePredicate {
	honorAffinity := filter.AffinityPolicy == corev1.NodeInclusionPolicyHonor && len(filter.Requirements) != 0
	honorTaints := filter.TaintPolicy == corev1.NodeInclusionPolicyHonor
	if !honorAffinity && !honorTaints {
		return nil
	}
	var parts []string
	keys := sets.New[string]()
	if honorAffinity {
		terms := sets.New[string]()
		for _, requirements := range filter.Requirements {
			keys.Insert(requirements.Keys().UnsortedList()...)
			var term []string
			for _, r := range requirements.NodeSelectorRequirements() {
				term = append(term, fmt.Sprintf("%q/%s/%q/%v", r.Key, r.Operator, r.Values, lo.FromPtr(r.MinValues)))
			}
			slices.Sort(term)
			terms.Insert(strings.Join(term, ","))
		}
		parts = append(parts, "affinity", strings.Join(sets.List(terms), "|"))
	}
	if honorTaints {
		tolerations := sets.New[string]()
		for _, t := range filter.Tolerations {
			tolerations.Insert(fmt.Sprintf("%q/%s/%q/%s/%v", t.Key, t.Operator, t.Value, t.Effect, lo.FromPtr(t.TolerationSeconds)))
		}
		parts = append(parts, "taints", strings.Join(sets.List(tolerations), "|"))
	}
	return &nodePredicate{filter: filter, keys: sets.List(keys), canonical: strings.Join(parts, "\x00")}
}

// canonicalString returns the canonical form of a predicate, "" for nil
func (p *nodePredicate) canonicalString() string {
	if p == nil {
		return ""
	}
	return p.canonical
}

// nodePredicateMemo memoizes a nodePredicate across many nodes. The filter only reads a node's labels for its own
// keys (Requirements.Compatible) and the key, value and effect of its taints (Taints.Tolerates), so nodes that agree
// on those get the same result. A nil predicate passes every node.
type nodePredicateMemo struct {
	predicate *nodePredicate
	results   map[string]bool
	buf       []byte
}

func newNodePredicateMemo(predicate *nodePredicate) *nodePredicateMemo {
	return &nodePredicateMemo{predicate: predicate, results: map[string]bool{}}
}

// Matches returns predicate.filter.Matches(taints, scheduling.NewLabelRequirements(labels)).
func (m *nodePredicateMemo) Matches(labels map[string]string, taints []corev1.Taint) bool {
	if m.predicate == nil {
		return true
	}
	// label keys, values and taint fields can't contain these bytes, so the signature is unambiguous
	m.buf = m.buf[:0]
	for _, key := range m.predicate.keys {
		if value, ok := labels[key]; ok {
			m.buf = append(m.buf, 1)
			m.buf = append(m.buf, value...)
		}
		m.buf = append(m.buf, 0)
	}
	if m.predicate.filter.TaintPolicy == corev1.NodeInclusionPolicyHonor {
		for i := range taints {
			m.buf = append(m.buf, taints[i].Key...)
			m.buf = append(m.buf, 0)
			m.buf = append(m.buf, taints[i].Value...)
			m.buf = append(m.buf, 0)
			m.buf = append(m.buf, taints[i].Effect...)
			m.buf = append(m.buf, 0)
		}
	}
	if result, ok := m.results[string(m.buf)]; ok {
		return result
	}
	result := m.predicate.filter.Matches(taints, scheduling.NewLabelRequirements(labels))
	m.results[string(m.buf)] = result
	return result
}
