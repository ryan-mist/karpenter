//go:build topologyshadow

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

package engine

import (
	"maps"

	"k8s.io/apimachinery/pkg/types"
)

// This file is what the topology shadow needs from the legacy engine, which is only built with the topologyshadow tag.

func (t *Topology) setOrder(tg *TopologyGroup, hash uint64, inverse bool) {
	if t.order != nil {
		tg.order = t.order(hash, inverse)
	}
}

// GroupState is a group's state, for comparison
type GroupState struct {
	Type    TopologyType
	Key     string
	Domains map[string]int32
	Owners  map[types.UID]struct{}
}

// Groups returns the states of the topology groups and of the inverse anti-affinity groups, by hash
func (t *Topology) Groups() (groups, inverse map[uint64]GroupState) {
	return groupStates(t.topologyGroups), groupStates(t.inverseTopologyGroups)
}

func groupStates(groups map[uint64]*TopologyGroup) map[uint64]GroupState {
	states := make(map[uint64]GroupState, len(groups))
	for hash, tg := range groups {
		states[hash] = GroupState{Type: tg.Type, Key: tg.Key, Domains: maps.Clone(tg.domains), Owners: maps.Clone(tg.owners)}
	}
	return states
}
