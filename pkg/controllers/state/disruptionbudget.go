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

package state

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	nodeutils "sigs.k8s.io/karpenter/pkg/utils/node"
)

// DisruptionBudgetContribution is how one node counts against its NodePool's disruption budgets. It is the single
// definition of the budget counting rule; every per-NodePool disruption count derives from it.
type DisruptionBudgetContribution struct {
	// NodePool is the node's NodePool label, "" when the label is missing. It comes from the NodeClaim until the Node
	// registers, then from the Node.
	NodePool string
	// Marked is MarkedForDeletion: a disruption is already in flight, or the NodeClaim is deleting.
	Marked bool
	// Rebooting is RebootInProgress or RebootReinitializing: an in-place disruption is still in flight.
	Rebooting bool
	// NotReady is true when the Node's Ready condition isn't True, or when there is no Node.
	NotReady bool
}

// Disrupting returns true if the node is subtracted from the NodePool's allowed disruptions for reason. A node is
// disrupting when it is:
//  1. Marked for deletion (a disruption is already in flight),
//  2. Rebooting or re-initializing after a reboot (an in-place disruption is still in flight), for every reason, or
//  3. NotReady, EXCEPT for the Unhealthy (repair) budget.
//
// Repair must not count merely-unhealthy nodes: NotReady is precisely repair's trigger, so counting those nodes against
// the repair budget would let a wave of unhealthy nodes starve the very budget that repairs them (a node.health cohort
// could zero the budget and freeze repair). An in-flight repair still counts once its candidate is MarkedForDeletion.
// Other reasons keep the reason-agnostic "unhealthy nodes consume budget" semantics introduced for consolidation/drift
// (kubernetes-sigs/karpenter#981). Reboots count against every budget until the node re-initializes, otherwise other
// methods could disrupt concurrently and exceed the NodePool budget.
func (b DisruptionBudgetContribution) Disrupting(reason v1.DisruptionReason) bool {
	return b.Marked || b.Rebooting || (b.NotReady && reason != v1.DisruptionReasonUnhealthy)
}

// DisruptionBudgetContribution returns how the node counts against its NodePool's disruption budgets. counted is false
// when the node doesn't count towards its NodePool's total, in which case it isn't disrupting either.
//
// We only consider nodes that we own and are initialized towards the total. If a node is launched/registered, but not
// initialized, pods aren't scheduled to the node, and these are treated as unhealthy until they're cleaned up. This
// prevents odd roundup cases with percentages where replacement nodes that aren't initialized could be counted towards
// the total, resulting in more disruptions to active nodes than desired, where Karpenter should wait for these nodes to
// be healthy before continuing. Reboot resets Initialized at issuance, but the node still counts against the budget
// until it re-initializes after the reboot succeeds, so a stuck re-initialization keeps holding the budget.
// Additionally, NodeClaims with the InstanceTerminating condition don't count: a NodeClaim has it only once the node is
// drained and cloudprovider.Delete() succeeded on the underlying machine.
//
// It only reads the StateNode and never calls into Cluster, so it is safe on live StateNodes under Cluster.mu's read
// lock.
func (in *StateNode) DisruptionBudgetContribution() (b DisruptionBudgetContribution, counted bool) {
	if !in.Managed() {
		return DisruptionBudgetContribution{}, false
	}
	rebooting := in.RebootInProgress() || in.RebootReinitializing()
	if !in.Initialized() && !rebooting {
		return DisruptionBudgetContribution{}, false
	}
	if observedCondition(in.NodeClaim, v1.ConditionTypeInstanceTerminating).IsTrue() {
		return DisruptionBudgetContribution{}, false
	}
	return DisruptionBudgetContribution{
		NodePool:  in.Labels()[v1.NodePoolLabelKey],
		Marked:    in.MarkedForDeletion(),
		Rebooting: rebooting,
		// A NodeClaim that is rebooting or re-initializing after a reboot counts even after its Node has left cluster
		// state (e.g. the instance died); a node with no Node object is not Ready.
		NotReady: in.Node == nil || nodeutils.GetCondition(in.Node, corev1.NodeReady).Status != corev1.ConditionTrue,
	}, true
}

// DisruptionBudgetContributions returns the DisruptionBudgetContribution of every node that counts towards its
// NodePool's disruption budgets. It evaluates the rule on the live StateNodes under the read lock rather than on a deep
// copy of them. Only DisruptionBudgetContribution runs under the lock, and it neither writes nor calls back into
// Cluster. Reading live StateNodes relies on Cluster replacing, never editing in place, the Node and NodeClaim objects
// a StateNode points to (see StateNode).
func (c *Cluster) DisruptionBudgetContributions() []DisruptionBudgetContribution {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]DisruptionBudgetContribution, 0, len(c.nodes))
	for _, n := range c.nodes {
		if b, counted := n.DisruptionBudgetContribution(); counted {
			out = append(out, b)
		}
	}
	return out
}

// disruptionBudgetAggregate is the per-NodePool disruption budget count kept incrementally, so reads don't have to
// evaluate the rule on every node. It is guarded by Cluster.mu: Cluster calls update, under the write lock, wherever it
// stores, edits or removes a StateNode (the same sites that call updateNodePoolResources), and reads take the read
// lock. Its invariant is that records holds exactly DisruptionBudgetContribution of every counted StateNode in
// Cluster.nodes, keyed the same way, and pools is the sum of records.
type disruptionBudgetAggregate struct {
	records    map[string]DisruptionBudgetContribution // provider id -> contribution of a counted node
	pools      map[string]*poolDisruptionBudget        // NodePool name ("" for nodes without the label) -> counts
	generation uint64                                  // bumped on every change
}

// poolDisruptionBudget holds one NodePool's counts. The sets hold provider ids, so callers can tell which nodes are
// disrupting, not only how many.
type poolDisruptionBudget struct {
	total int
	// disrupting is |marked ∪ rebooting ∪ notReady|, the disrupting count for every reason but Unhealthy.
	disrupting int
	// disruptingExcludingNotReady is |marked ∪ rebooting|, the disrupting count for Unhealthy.
	disruptingExcludingNotReady int

	marked    sets.Set[string]
	rebooting sets.Set[string]
	notReady  sets.Set[string]
}

func newDisruptionBudgetAggregate() *disruptionBudgetAggregate {
	return &disruptionBudgetAggregate{records: map[string]DisruptionBudgetContribution{}, pools: map[string]*poolDisruptionBudget{}}
}

// reset drops every record. The generation keeps increasing, so a generation read before the reset never matches the
// state after it.
func (a *disruptionBudgetAggregate) reset() {
	a.records = map[string]DisruptionBudgetContribution{}
	a.pools = map[string]*poolDisruptionBudget{}
	a.generation++
}

// update records n as the StateNode now stored under providerID, or that the provider id was removed when n is nil.
// The previous contribution comes from the stored record rather than from the old StateNode, so this doesn't depend on
// the old StateNode still describing what was counted.
func (a *disruptionBudgetAggregate) update(providerID string, n *StateNode) {
	var next DisruptionBudgetContribution
	var counted bool
	if n != nil {
		next, counted = n.DisruptionBudgetContribution()
	}
	prev, had := a.records[providerID]
	if had == counted && prev == next {
		return
	}
	if had {
		a.remove(providerID, prev)
		delete(a.records, providerID)
	}
	if counted {
		a.add(providerID, next)
		a.records[providerID] = next
	}
	a.generation++
}

func (a *disruptionBudgetAggregate) add(providerID string, b DisruptionBudgetContribution) {
	p, ok := a.pools[b.NodePool]
	if !ok {
		p = &poolDisruptionBudget{marked: sets.New[string](), rebooting: sets.New[string](), notReady: sets.New[string]()}
		a.pools[b.NodePool] = p
	}
	p.total++
	// Disrupting is the same for every reason but Unhealthy, so two counts serve every reason.
	if b.Disrupting(v1.DisruptionReasonDrifted) {
		p.disrupting++
	}
	if b.Disrupting(v1.DisruptionReasonUnhealthy) {
		p.disruptingExcludingNotReady++
	}
	if b.Marked {
		p.marked.Insert(providerID)
	}
	if b.Rebooting {
		p.rebooting.Insert(providerID)
	}
	if b.NotReady {
		p.notReady.Insert(providerID)
	}
}

func (a *disruptionBudgetAggregate) remove(providerID string, b DisruptionBudgetContribution) {
	p := a.pools[b.NodePool]
	p.total--
	if b.Disrupting(v1.DisruptionReasonDrifted) {
		p.disrupting--
	}
	if b.Disrupting(v1.DisruptionReasonUnhealthy) {
		p.disruptingExcludingNotReady--
	}
	p.marked.Delete(providerID)
	p.rebooting.Delete(providerID)
	p.notReady.Delete(providerID)
	if p.total == 0 {
		delete(a.pools, b.NodePool)
	}
}

// DisruptionBudgetStats returns, per NodePool, the number of nodes that count towards its disruption budgets and how
// many of them are disrupting for reason, the same counts NodePoolStats and NodePoolStatsFromNodes compute from
// scratch: numNodes has an entry for every NodePool ("" included) with a counted node and disrupting only for NodePools
// with a disrupting node. It costs O(NodePools). The generation identifies the state the counts were taken from.
func (c *Cluster) DisruptionBudgetStats(reason v1.DisruptionReason) (numNodes, disrupting map[string]int, generation uint64) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	numNodes = make(map[string]int, len(c.disruptionBudget.pools))
	disrupting = map[string]int{}
	for name, p := range c.disruptionBudget.pools {
		numNodes[name] = p.total
		d := p.disrupting
		if reason == v1.DisruptionReasonUnhealthy {
			d = p.disruptingExcludingNotReady
		}
		if d > 0 {
			disrupting[name] = d
		}
	}
	return numNodes, disrupting, c.disruptionBudget.generation
}

// DisruptingNodeIDs is one NodePool's counted nodes broken down by why they are disrupting, as provider ids. A node can
// be in more than one set; Disrupting(reason) is true for the union of the three sets, or of Marked and Rebooting for
// Unhealthy.
type DisruptingNodeIDs struct {
	// Total is the number of nodes that count towards the NodePool's budgets.
	Total int
	// Marked are marked for deletion or deleting.
	Marked sets.Set[string]
	// Rebooting are rebooting or re-initializing after a reboot.
	Rebooting sets.Set[string]
	// NotReady don't have a Ready Node.
	NotReady sets.Set[string]
}

// DisruptionBudgetNodeIDs returns copies of nodePool's disrupting node sets and the generation they were taken at. It
// costs O(disrupting nodes in the NodePool).
func (c *Cluster) DisruptionBudgetNodeIDs(nodePool string) (DisruptingNodeIDs, uint64) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	p, ok := c.disruptionBudget.pools[nodePool]
	if !ok {
		return DisruptingNodeIDs{Marked: sets.New[string](), Rebooting: sets.New[string](), NotReady: sets.New[string]()}, c.disruptionBudget.generation
	}
	return DisruptingNodeIDs{Total: p.total, Marked: p.marked.Clone(), Rebooting: p.rebooting.Clone(), NotReady: p.notReady.Clone()}, c.disruptionBudget.generation
}

// DisruptionBudgetGeneration returns a counter that increases whenever a node's disruption budget contribution changes
// and on Reset, so equal generations mean equal DisruptionBudgetStats and DisruptionBudgetNodeIDs.
func (c *Cluster) DisruptionBudgetGeneration() uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.disruptionBudget.generation
}
