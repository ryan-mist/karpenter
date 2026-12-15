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

// Package topologytest provides topology Simulations for tests.
package topologytest

import (
	"context"
	"sync"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"

	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/state/topology"
)

// Unconstrained is a Simulation without topology: Requirements returns a copy of the target's requirements and Place
// records the placement. For scheduler tests that aren't about topology. The zero value is ready to use.
type Unconstrained struct {
	mu     sync.Mutex
	placed []Placement
	closed bool
}

// Placement is a pod placed through a fake Simulation.
type Placement struct {
	Pod    *corev1.Pod
	Target topology.Target
}

var _ topology.Simulation = (*Unconstrained)(nil)

// Refresh does nothing: there are no constraints to re-derive.
func (u *Unconstrained) Refresh(context.Context, *corev1.Pod) error { return nil }

// Requirements returns a copy of the target's requirements: no topology constraint narrows them.
func (u *Unconstrained) Requirements(_ *corev1.Pod, _ scheduling.Requirements, t topology.Target) (scheduling.Requirements, error) {
	return scheduling.NewRequirements(t.Requirements.Values()...), nil
}

// Place records the placement; see Placed.
func (u *Unconstrained) Place(p *corev1.Pod, t topology.Target) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.placed = append(u.placed, Placement{Pod: p, Target: t})
}

// ZoneConstraints reports no zone constraints.
func (u *Unconstrained) ZoneConstraints(*corev1.Pod, scheduling.Requirements) (sets.Set[string], bool) {
	return nil, true
}

// Close records that the simulation was closed; see Closed.
func (u *Unconstrained) Close() {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.closed = true
}

// Placed returns the placements so far, in order.
func (u *Unconstrained) Placed() []Placement {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]Placement(nil), u.placed...)
}

// Closed reports whether Close was called.
func (u *Unconstrained) Closed() bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.closed
}
