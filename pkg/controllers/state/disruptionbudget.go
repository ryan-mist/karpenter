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
