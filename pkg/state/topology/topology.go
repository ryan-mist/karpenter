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

// Package topology tracks the topology of existing pods (which pods are in which zone, host, or other node-label
// domain) and answers the scheduler's topology spread and pod (anti-)affinity questions during a simulation.
//
// Topology is cluster state that the scheduler queries, so it lives beside the other standalone stores in pkg/state
// rather than in the scheduler. It is not part of state.Cluster, and state.Cluster must never import it.
//
// A State is long-lived and shared by every provisioning and disruption simulation in the process. Each scheduling
// simulation opens a Simulation with State.Simulate, places pods through it, and closes it. The scheduler never sees
// counts, count keys or topology groups.
//
// The State currently counts existing pods by listing them from the kube client's cache each time a simulation needs a
// new topology group, as the scheduler always has.
package topology

import (
	"context"
	"errors"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/state/topology/internal/engine"
)

// State is the topology of existing pods. One State is shared by every provisioning and disruption simulation in the
// process. All methods are safe for concurrent use.
type State struct {
	// clock is unused while the State only lists; it is part of the constructor so that callers don't change when the
	// State starts keeping counts between simulations.
	clock      clock.Clock
	kubeClient client.Client
	cluster    *state.Cluster
}

// NewState returns a State. kubeClient is the cached client the State lists pods, nodes and namespaces from. cluster
// supplies the existing pods' required anti-affinity terms (Cluster.ForPodsWithAntiAffinity); it is only read.
func NewState(clk clock.Clock, kubeClient client.Client, cluster *state.Cluster) *State {
	return &State{clock: clk, kubeClient: kubeClient, cluster: cluster}
}

// Input is what a simulation is over. Simulate and Simulation.Refresh read the pods' specs and never modify them.
type Input struct {
	// Pods are the pods to schedule. They're excluded from the existing pods' counts (they're moving), and their
	// constraints are registered as by Refresh.
	Pods []*corev1.Pod
	// StateNodes are the nodes the pods may stay on or move to (disruption leaves out the candidates). Their labels add
	// empty domains, and their hostnames are registered as hostname domains.
	StateNodes []*state.StateNode
	// NodePools (Ready, weight-ordered) and their InstanceTypes, keyed by NodePool name, are the domains that new
	// NodeClaims can launch into.
	NodePools     []*v1.NodePool
	InstanceTypes map[string][]*cloudprovider.InstanceType
	// IgnorePreferences ignores preferred pod (anti-)affinity terms and ScheduleAnyway topology spread constraints.
	IgnorePreferences bool
}

// Target is a node a pod may be placed on: an existing node, an in-flight NodeClaim, or a NodeClaim being planned.
type Target struct {
	// Hostname, if set, is registered by Place as a hostname domain before the pod is counted. Planned NodeClaims set
	// their placeholder hostname. Existing nodes and in-flight NodeClaims leave it empty: Simulate registers them from
	// Input.StateNodes.
	Hostname string
	Taints   []corev1.Taint
	// Requirements are the node's requirements intersected with the pod's (and volume and DRA alternatives). For Place,
	// they're the final requirements the pod is committed with.
	Requirements scheduling.Requirements
	// Planned is set for NodeClaims that haven't launched. Well-known labels they leave undefined are allowed
	// (scheduling.AllowUndefinedWellKnownLabels).
	Planned bool
}

// Simulation is one scheduling simulation's view of topology. It has a single writer: Requirements and
// ZoneConstraints may be called concurrently with each other, but not with Refresh, Place or Close.
type Simulation interface {
	// Refresh re-derives the pod's topology constraints from its current spec. Call it after relaxing a preference,
	// and again with the unrelaxed pod to restore its constraints. Errors come from namespace-selector or count lists;
	// the pod's other constraints still apply.
	Refresh(ctx context.Context, pod *corev1.Pod) error
	// Requirements returns target.Requirements tightened by the pod's spread constraints and (anti-)affinities and by
	// existing and placed pods' anti-affinities, or an error if they leave the pod no domain on the target. It doesn't
	// modify the simulation or its arguments.
	Requirements(pod *corev1.Pod, podRequirements scheduling.Requirements, target Target) (scheduling.Requirements, error)
	// Place commits the pod to the target, with the target's final requirements, counting it in every constraint that
	// selects it.
	Place(pod *corev1.Pod, target Target)
	// ZoneConstraints returns the zones that the pod's zone-keyed constraints allow (nil if there are none) and false
	// if they allow none.
	ZoneConstraints(pod *corev1.Pod, podRequirements scheduling.Requirements) (zones sets.Set[string], satisfiable bool)
	// Close ends the simulation and releases what it holds. Errors it returned stay renderable after Close. Close is
	// idempotent, and other calls after it are ignored: Refresh and Place do nothing, ZoneConstraints reports no
	// constraints, and Requirements returns an error.
	Close()
}

// errClosed is returned by Requirements after Close.
var errClosed = errors.New("topology simulation is closed")

// Simulate opens a topology simulation for scheduling in.Pods onto in.StateNodes and onto new NodeClaims from
// in.NodePools. It returns an error if a list it needs fails or the context is done, and then the Simulation is nil.
func (s *State) Simulate(ctx context.Context, in Input) (Simulation, error) {
	t, err := engine.NewTopology(ctx, s.kubeClient, s.cluster, in.StateNodes, in.NodePools, in.InstanceTypes, in.Pods, in.IgnorePreferences)
	if err != nil {
		return nil, err
	}
	// Every state node is a candidate host, so register its hostname as a domain. The scheduler used to do this as it
	// wrapped each state node in an ExistingNode, right after building the topology.
	for _, n := range in.StateNodes {
		t.Register(corev1.LabelHostname, n.HostName())
	}
	return &engineSimulation{topology: t}, nil
}

// engineSimulation is a Simulation over today's topology engine. closed is written only by Close, which never overlaps the
// concurrent readers (see the Simulation contract), so it needs no lock.
type engineSimulation struct {
	topology *engine.Topology
	closed   bool
}

func (s *engineSimulation) Refresh(ctx context.Context, pod *corev1.Pod) error {
	if s.closed {
		return nil
	}
	return s.topology.Update(ctx, pod)
}

func (s *engineSimulation) Requirements(pod *corev1.Pod, podRequirements scheduling.Requirements, target Target) (scheduling.Requirements, error) {
	if s.closed {
		return nil, errClosed
	}
	if target.Planned {
		return s.topology.AddRequirements(pod, target.Taints, podRequirements, target.Requirements, scheduling.AllowUndefinedWellKnownLabels)
	}
	return s.topology.AddRequirements(pod, target.Taints, podRequirements, target.Requirements)
}

func (s *engineSimulation) Place(pod *corev1.Pod, target Target) {
	if s.closed {
		return
	}
	if target.Hostname != "" {
		s.topology.Register(corev1.LabelHostname, target.Hostname)
	}
	if target.Planned {
		s.topology.Record(pod, target.Taints, target.Requirements, scheduling.AllowUndefinedWellKnownLabels)
		return
	}
	s.topology.Record(pod, target.Taints, target.Requirements)
}

func (s *engineSimulation) ZoneConstraints(pod *corev1.Pod, podRequirements scheduling.Requirements) (sets.Set[string], bool) {
	if s.closed {
		return nil, true
	}
	return s.topology.GetTopologyZoneConstraints(pod, podRequirements)
}

// Close marks the simulation closed. It holds nothing to release yet: a simulation's counts are its own.
func (s *engineSimulation) Close() {
	s.closed = true
}
