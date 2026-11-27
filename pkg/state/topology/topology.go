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

// Package topology answers the scheduler's topology spread and pod (anti-)affinity questions during a scheduling
// simulation: which pods are in which zone, host, or other node-label domain, and where a pod may go next.
//
// Each scheduling simulation opens a Simulation with Simulate and places pods through it. The scheduler never sees
// counts or topology groups. Counts are listed from the kube client's cache as the simulation needs them, as the
// scheduler always has.
package topology

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/state/topology/internal/engine"
)

// Input is what a simulation is over. Simulate and Simulation.Update never modify the pods.
type Input struct {
	PodsToSchedule    []*corev1.Pod // not counted where they run now; their constraints are registered (no Update needed)
	StateNodes        []*state.StateNode
	NodePools         []*v1.NodePool
	InstanceTypes     map[string][]*cloudprovider.InstanceType // NodePool name -> instance types
	IgnorePreferences bool
}

// Target is a node a pod may be placed on: an existing node, an in-flight NodeClaim, or a NodeClaim being planned.
type Target struct {
	Taints       []corev1.Taint
	Requirements scheduling.Requirements // node ∩ pod ∩ volume (∩ DRA for NodeClaims)
}

// Simulation is one scheduling simulation's view of topology. It is not safe for concurrent use, except that
// AddRequirements may run concurrently with itself (the scheduler checks candidate nodes in parallel).
type Simulation interface {
	// Update re-derives the pod's topology constraints from its current spec. Call it after relaxing a preference,
	// and again with the unrelaxed pod to restore its constraints. Errors come from namespace-selector or count lists;
	// the pod's other constraints still apply.
	Update(ctx context.Context, pod *corev1.Pod) error
	// AddRequirements returns a copy of target.Requirements tightened by the pod's spread constraints and (anti-)affinities and by
	// existing and placed pods' anti-affinities, or an error if they leave the pod no domain on the target. It doesn't
	// modify the simulation or its arguments.
	AddRequirements(pod *corev1.Pod, podRequirements scheduling.Requirements, target Target) (scheduling.Requirements, error)
	// Register adds domain as an empty domain of every constraint on topologyKey. The scheduler registers the hostname
	// of every node it may place pods on.
	Register(topologyKey, domain string)
	// Place commits the pod to the target, with the target's final requirements, counting it in every constraint that
	// selects it.
	Place(pod *corev1.Pod, target Target)
	// GetTopologyZoneConstraints returns the zones that the pod's zone-keyed constraints allow (nil if there are none) and false
	// if they allow none.
	GetTopologyZoneConstraints(pod *corev1.Pod, podRequirements scheduling.Requirements) (zones sets.Set[string], satisfiable bool)
}

// Simulate opens a topology simulation for scheduling in.Pods onto in.StateNodes and onto new NodeClaims from
// in.NodePools. kubeClient is the cached client that pods, nodes and namespaces are listed from. cluster supplies the
// existing pods' required anti-affinity terms (Cluster.ForPodsWithAntiAffinity); it is only read. Simulate returns an
// error if a list it needs fails or the context is done, and then the Simulation is nil.
func Simulate(ctx context.Context, kubeClient client.Client, cluster *state.Cluster, in Input) (Simulation, error) {
	t, err := engine.NewTopology(ctx, kubeClient, cluster, in.StateNodes, in.NodePools, in.InstanceTypes, in.PodsToSchedule, in.IgnorePreferences)
	if err != nil {
		return nil, err
	}
	return &simulation{topology: t}, nil
}

// simulation is a Simulation over today's topology engine.
type simulation struct {
	topology *engine.Topology
}

func (s *simulation) Update(ctx context.Context, pod *corev1.Pod) error {
	return s.topology.Update(ctx, pod)
}

func (s *simulation) AddRequirements(pod *corev1.Pod, podRequirements scheduling.Requirements, target Target) (scheduling.Requirements, error) {
	return s.topology.AddRequirements(pod, target.Taints, podRequirements, target.Requirements)
}

func (s *simulation) Register(topologyKey, domain string) {
	s.topology.Register(topologyKey, domain)
}

func (s *simulation) Place(pod *corev1.Pod, target Target) {
	s.topology.Record(pod, target.Taints, target.Requirements)
}

func (s *simulation) GetTopologyZoneConstraints(pod *corev1.Pod, podRequirements scheduling.Requirements) (sets.Set[string], bool) {
	return s.topology.GetTopologyZoneConstraints(pod, podRequirements)
}
