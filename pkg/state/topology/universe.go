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

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/scheduling"
)

// domainSource is a NodePool's contribution to the universe of domains: the domains its instance types can launch
// into, given the NodePool's requirements, along with the NodePool's taints.
type domainSource struct {
	// requirements are the NodePool's requirements and template labels
	requirements  scheduling.Requirements
	instanceTypes []*cloudprovider.InstanceType
	taints        []corev1.Taint
}

// newDomainSources returns the NodePools' domain sources, ordered by NodePool name. The order only decides the domains'
// IDs.
func newDomainSources(nodePools []*v1.NodePool, instanceTypes map[string][]*cloudprovider.InstanceType) []domainSource {
	byName := map[string]*v1.NodePool{}
	for _, np := range nodePools {
		byName[np.Name] = np
	}
	names := make([]string, 0, len(instanceTypes))
	for name := range instanceTypes {
		names = append(names, name)
	}
	slices.Sort(names)
	sources := make([]domainSource, 0, len(names))
	for _, name := range names {
		np, ok := byName[name]
		if !ok {
			continue
		}
		requirements := scheduling.NewNodeSelectorRequirementsWithMinValues(np.Spec.Template.Spec.Requirements...)
		requirements.Add(scheduling.NewLabelRequirements(np.Spec.Template.Labels).Values()...)
		sources = append(sources, domainSource{requirements: requirements, instanceTypes: instanceTypes[name], taints: np.Spec.Template.Spec.Taints})
	}
	return sources
}

// domains returns the NodePool's domains for the topology key, as mainline's buildDomainGroups finds them: for each
// instance type, the values of the instance type's requirement intersected with the NodePool's (or of whichever
// exists), and the values of a NodePool In requirement even without instance types. Values are a requirement's raw
// values, so a NotIn requirement's values are domains, as on mainline.
func (s domainSource) domains(topologyKey string) sets.Set[string] {
	requirement := s.requirements[topologyKey]
	domains := sets.New[string]()
	// A NodePool requirement without a complement bounds every instance type's values, and its own values are added
	// whether or not it has instance types (only In has values).
	if requirement != nil && requirement.Operator() != corev1.NodeSelectorOpNotIn && requirement.Operator() != corev1.NodeSelectorOpExists {
		if requirement.Operator() == corev1.NodeSelectorOpIn {
			domains.Insert(requirement.Values()...)
		}
		return domains
	}
	for _, it := range s.instanceTypes {
		itRequirement := it.Requirements[topologyKey]
		switch {
		case itRequirement == nil && requirement == nil:
			continue
		case itRequirement == nil:
			domains.Insert(requirement.Values()...)
		case requirement == nil:
			domains.Insert(itRequirement.Values()...)
		default:
			domains.Insert(itRequirement.Intersection(requirement).Values()...)
		}
	}
	return domains
}

// keyUniverse is the universe of domains of one topology key: every domain the NodePools' instance types can launch
// into, with the taints of the NodePools that can launch into it. A simulation builds it the first time a group with
// the key needs it. Groups are seeded with these domains, filtered by the creating pod's tolerations unless they
// ignore taints.
type keyUniverse struct {
	dense bool
	dict  *domainDict
	// domains are the universe's domains, with their taint sets
	domains []universeDomain
	// taintSets are the distinct taint sets of the domains, indexed by universeDomain.taintSets
	taintSets []scheduling.Taints
	// all is the seed of groups that ignore taints; seeds memoizes the seed of each toleration signature
	all   *universeSeed
	seeds map[string]*universeSeed
}

type universeDomain struct {
	name string
	id   domainID // dense keys only
	// taintSets index keyUniverse.taintSets. A pod can schedule to the domain if it tolerates any of them. A domain
	// that a NodePool without taints can launch into has only the empty set, which every pod tolerates.
	taintSets []int
}

// universeSeed is a set of the universe's domains
type universeSeed struct {
	mask  domainMask       // dense keys
	names sets.Set[string] // sparse keys
}

// newKeyUniverse builds the universe of the topology key. A domain's taint sets follow mainline's
// TopologyDomainGroup.Insert: a NodePool without taints replaces them with the empty set, and once a domain has the
// empty set no others are added. dict is the simulation's dictionary of the key, for dense keys.
func newKeyUniverse(topologyKey string, sources []domainSource, dict *domainDict) *keyUniverse {
	u := &keyUniverse{dense: isDenseKey(topologyKey), dict: dict, seeds: map[string]*universeSeed{}}
	index := map[string]int{}
	taintSetIndex := map[string]int{}
	for _, source := range sources {
		domains := source.domains(topologyKey)
		if len(domains) == 0 {
			continue
		}
		taintSet := u.internTaintSet(taintSetIndex, source.taints)
		empty := len(source.taints) == 0
		for _, name := range sets.List(domains) {
			i, ok := index[name]
			if !ok {
				i = len(u.domains)
				index[name] = i
				u.domains = append(u.domains, universeDomain{name: name, taintSets: []int{taintSet}})
				continue
			}
			switch {
			case empty:
				u.domains[i].taintSets = []int{taintSet}
			case len(u.taintSets[u.domains[i].taintSets[0]]) == 0:
			case !slices.Contains(u.domains[i].taintSets, taintSet):
				u.domains[i].taintSets = append(u.domains[i].taintSets, taintSet)
			}
		}
	}
	if u.dense {
		for i := range u.domains {
			u.domains[i].id = dict.intern(u.domains[i].name)
		}
	}
	return u
}

func (u *keyUniverse) internTaintSet(index map[string]int, taints []corev1.Taint) int {
	keys := make([]string, 0, len(taints))
	for _, t := range taints {
		// Taints.Tolerates only reads the key, value and effect
		keys = append(keys, t.Key+"\x00"+t.Value+"\x00"+string(t.Effect))
	}
	slices.Sort(keys)
	key := strings.Join(slices.Compact(keys), "\x01")
	if i, ok := index[key]; ok {
		return i
	}
	index[key] = len(u.taintSets)
	u.taintSets = append(u.taintSets, taints)
	return index[key]
}

// seed returns the domains a group seeds with: every domain if the policy ignores taints, else the domains where the
// tolerations tolerate one of the taint sets. These are the domains mainline's TopologyDomainGroup.ForEachDomain
// visits for a pod with the tolerations; every policy other than Ignore, including the empty policy of pod
// (anti-)affinity groups, filters by taints.
func (u *keyUniverse) seed(policy corev1.NodeInclusionPolicy, tolerations []corev1.Toleration) *universeSeed {
	if policy == corev1.NodeInclusionPolicyIgnore {
		if u.all == nil {
			u.all = u.newSeed(nil)
		}
		return u.all
	}
	signature := tolerationsKey(tolerations)
	if s, ok := u.seeds[signature]; ok {
		return s
	}
	tolerated := make([]bool, len(u.taintSets))
	for i, taints := range u.taintSets {
		tolerated[i] = taints.Tolerates(tolerations) == nil
	}
	s := u.newSeed(func(d universeDomain) bool {
		return slices.ContainsFunc(d.taintSets, func(i int) bool { return tolerated[i] })
	})
	u.seeds[signature] = s
	return s
}

// tolerationsKey is a canonical form of tolerations: tolerations with the same key tolerate the same taints
func tolerationsKey(tolerations []corev1.Toleration) string {
	keys := make([]string, 0, len(tolerations))
	for _, t := range tolerations {
		keys = append(keys, fmt.Sprintf("%q/%s/%q/%s", t.Key, t.Operator, t.Value, t.Effect))
	}
	slices.Sort(keys)
	return strings.Join(slices.Compact(keys), "|")
}

// newSeed returns the domains that pass the filter, or every domain for a nil filter
func (u *keyUniverse) newSeed(filter func(universeDomain) bool) *universeSeed {
	s := &universeSeed{}
	if !u.dense {
		s.names = sets.New[string]()
	}
	for _, d := range u.domains {
		if filter != nil && !filter(d) {
			continue
		}
		if u.dense {
			s.mask.Set(d.id)
		} else {
			s.names.Insert(d.name)
		}
	}
	return s
}
