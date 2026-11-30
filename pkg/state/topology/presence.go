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
	"k8s.io/apimachinery/pkg/util/sets"

	"sigs.k8s.io/karpenter/pkg/controllers/state"
)

// presenceIndex computes the domains that a simulation's state nodes give a topology group: the domains of the nodes
// that pass the group's node filter, which are present in the group even if no pod it counts runs there. They depend
// on the simulation's own state nodes (disruption leaves out its candidates), so they're computed per simulation, once
// per topology key and node filter. As in mainline's countDomains, the filter is evaluated on the Node's labels and
// taints, the domain comes from StateNode.Labels(), and state nodes without a Node (in-flight NodeClaims) are skipped.
type presenceIndex struct {
	stateNodes []*state.StateNode
	// labels is parallel to stateNodes and holds StateNode.Labels(), populated on first use
	labels    []map[string]string
	presences map[presenceKey]*universeSeed
}

type presenceKey struct {
	key, filter string
}

func newPresenceIndex(stateNodes []*state.StateNode) *presenceIndex {
	return &presenceIndex{stateNodes: stateNodes, presences: map[presenceKey]*universeSeed{}}
}

// get returns the domains of the topology key that state nodes passing the filter give, interning them in dict for a
// dense key.
func (x *presenceIndex) get(key string, filter *nodePredicate, dict *domainDict) *universeSeed {
	pk := presenceKey{key: key, filter: filter.canonicalString()}
	if p, ok := x.presences[pk]; ok {
		return p
	}
	if x.labels == nil {
		x.labels = make([]map[string]string, len(x.stateNodes))
		for i, n := range x.stateNodes {
			if n.Node != nil {
				x.labels[i] = n.Labels()
			}
		}
	}
	dense := isDenseKey(key)
	p := &universeSeed{}
	if !dense {
		p.names = sets.New[string]()
	}
	nodeFilter := newNodePredicateMemo(filter)
	for i, n := range x.stateNodes {
		// ignore state nodes which are tracking in-flight NodeClaims
		if n.Node == nil {
			continue
		}
		// ignore the node if it doesn't match the topology group
		if !nodeFilter.Matches(n.Node.Labels, n.Node.Spec.Taints) {
			continue
		}
		domain, exists := x.labels[i][key]
		if !exists {
			continue
		}
		if dense {
			p.mask.Set(dict.intern(domain))
		} else {
			p.names.Insert(domain)
		}
	}
	x.presences[pk] = p
	return p
}
