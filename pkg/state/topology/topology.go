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
// Each Simulation overlays the counts of existing pods with its own placements, which only it sees. Where the counts
// come from is the State's choice, invisible to the scheduler:
//   - list mode (the default, and while the index hasn't synced): each Simulation lists the pods from the kube
//     client's cache, once for each set of counts it needs (count key). Nothing is kept between simulations.
//   - index mode (WithIndex, feature gate TopologyState): the State keeps an index of pod and node facts, fed through
//     UpdatePod, DeletePod, UpdateNode and DeleteNode by the informer feed (state/informer.NewTopologyController), and
//     maintains the counts of every count key a simulation has used, incrementally, until it goes unused (GC). Each
//     Simulation reads one immutable snapshot of the index, pinned when it opens. The index trails the informer cache
//     by the event handlers' queue: for a few milliseconds a pod the cache already shows bound may not be counted yet
//     (list mode reads the cache itself). The pods a simulation schedules are excluded in both modes.
//
// In both modes the existing pods' required anti-affinity terms are read from state.Cluster once per Simulation, and
// namespace selectors are listed from the kube client.
package topology

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/awslabs/operatorpkg/option"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/scheduling"
)

// State is the topology of existing pods. One State is shared by every provisioning and disruption simulation in the
// process. All methods are safe for concurrent use.
type State struct {
	clock      clock.Clock
	kubeClient client.Client
	cluster    *state.Cluster
	// index is nil in list mode
	index  *podIndex
	synced atomic.Pointer[func() bool]
}

// Options configure a State.
type Options struct {
	index bool
	// groupTTL and maxGroups bound the index's groups (0 for the defaults); in-package tests set them
	groupTTL  time.Duration
	maxGroups int
}

// WithIndex makes the State keep an index of the existing pods' topology, fed by its write verbs, which simulations
// read once it has synced (SetSynced) instead of listing pods. Off by default (feature gate TopologyState).
func WithIndex(enabled bool) option.Function[Options] {
	return func(o *Options) { o.index = enabled }
}

// NewState returns a State. kubeClient is the cached client the State lists pods, nodes and namespaces from, and
// in index mode only namespaces once it has synced. cluster supplies the existing pods' required anti-affinity terms
// (Cluster.ForPodsWithAntiAffinity); it is only read.
func NewState(clk clock.Clock, kubeClient client.Client, cluster *state.Cluster, opts ...option.Function[Options]) *State {
	o := option.Resolve(opts...)
	s := &State{clock: clk, kubeClient: kubeClient, cluster: cluster}
	if o.index {
		ttl, maxGroups := o.groupTTL, o.maxGroups
		if ttl == 0 {
			ttl = defaultGroupTTL
		}
		if maxGroups == 0 {
			maxGroups = defaultMaxGroups
		}
		s.index = newPodIndex(clk, ttl, maxGroups)
	}
	return s
}

// UpdatePod records the pod's namespace, labels, node and whether topology counts it (it's bound to a node and not
// terminal or terminating). It's idempotent, and cheap for a pod whose resource version or recorded facts didn't
// change. It does nothing in list mode.
func (s *State) UpdatePod(pod *corev1.Pod) {
	if s.index == nil {
		return
	}
	if pod.UID == "" {
		eventsTotal.Inc(eventLabels[kindPod][resultIgnored])
		return
	}
	s.index.updatePod(pod)
}

// DeletePod forgets the pod. It does nothing in list mode.
func (s *State) DeletePod(uid types.UID) {
	if s.index != nil {
		s.index.deletePod(uid)
	}
}

// UpdateNode records the node's labels and taints, moving the counts of the pods bound to it if they changed. Pods
// bound to a node the State doesn't know aren't counted, as a pod whose node a List can't find. It does nothing in
// list mode.
func (s *State) UpdateNode(node *corev1.Node) {
	if s.index == nil {
		return
	}
	if node.Name == "" {
		eventsTotal.Inc(eventLabels[kindNode][resultIgnored])
		return
	}
	s.index.updateNode(node)
}

// DeleteNode forgets the node. The pods bound to it stop counting until it's updated again. It does nothing in list
// mode.
func (s *State) DeleteNode(name string) {
	if s.index != nil {
		s.index.deleteNode(name)
	}
}

// SetSynced sets how the State tells that its feed has delivered every pod and node (the informers' HasSynced). Until
// synced returns true, simulations list pods as in list mode. Simulate calls synced once per simulation, without
// holding any lock of the State.
func (s *State) SetSynced(synced func() bool) {
	s.synced.Store(&synced)
}

// Synced reports whether simulations read the index: the State indexes and its feed has synced.
func (s *State) Synced() bool {
	if s.index == nil {
		return false
	}
	synced := s.synced.Load()
	return synced != nil && *synced != nil && (*synced)()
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
//
// In index mode, once synced, the simulation reads one snapshot of the index for its lifetime: the counts of its
// pods' constraints are registered together and pinned when it opens, and constraints first seen later (Refresh) are
// counted from the same snapshot, so concurrent events never change its answers.
func (s *State) Simulate(ctx context.Context, in Input) (Simulation, error) {
	sources, source := s.sources()
	simulationsTotal.Inc(map[string]string{"source": source})
	if newShadowSimulation != nil {
		if sim, ok, err := newShadowSimulation(ctx, s, in, sources); ok {
			return sim, err
		}
	}
	sim, err := newSimulation(ctx, s.kubeClient, s.cluster, in, rand.Uint64(), sources) //nolint:gosec // seeds tie-breaking, not security
	if err != nil {
		return nil, err
	}
	return sim, nil
}

// sources returns where the next simulation counts existing pods from, and the simulations_total source label
func (s *State) sources() (sourceFactory, string) {
	switch {
	case s.index == nil:
		return listSources, sourceDisabled
	case !s.Synced():
		return listSources, sourceUnsynced
	}
	return func(_ client.Client, dicts domainDicts, _ sets.Set[types.UID], pods []*corev1.Pod) countSource {
		return newIndexSource(s.index, dicts, pods)
	}, sourceIndex
}

// newShadowSimulation, if set, returns a Simulation that compares the overlay engine (counting from sources) with
// mainline's engine (listing) on every call, and true, if the environment asks for it. It's only set in binaries
// built with the topologyshadow tag (shadow.go), which production binaries never are.
var newShadowSimulation func(ctx context.Context, s *State, in Input, sources sourceFactory) (Simulation, bool, error)
