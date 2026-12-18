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

package disruption

import (
	"context"
	"fmt"
	"math"

	"github.com/samber/lo"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/state/nodepoolbackoff"

	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// StaticDrift is a subreconciler that replaces drifted static candidates, or reboots them in place when the cloud
// provider resolves their drift that way.
type StaticDrift struct {
	kubeClient    client.Client
	cluster       *state.Cluster
	provisioner   *provisioning.Provisioner
	cloudprovider cloudprovider.CloudProvider
	recorder      events.Recorder
	clock         clock.Clock
	backoff       *nodepoolbackoff.State
}

func NewStaticDrift(kubeClient client.Client, cluster *state.Cluster, provisioner *provisioning.Provisioner, cloudprovider cloudprovider.CloudProvider,
	recorder events.Recorder, clk clock.Clock, backoff *nodepoolbackoff.State) *StaticDrift {
	return &StaticDrift{
		kubeClient:    kubeClient,
		cluster:       cluster,
		provisioner:   provisioner,
		cloudprovider: cloudprovider,
		recorder:      recorder,
		clock:         clk,
		backoff:       backoff,
	}
}

// ShouldDisrupt is a predicate used to filter candidates
func (d *StaticDrift) ShouldDisrupt(_ context.Context, c *Candidate) bool {
	return c.OwnedByStaticNodePool() && c.NodeClaim.StatusConditions().Get(v1.ConditionTypeDrifted).IsTrue()
}

func (d *StaticDrift) ComputeCommands(ctx context.Context, disruptionBudgetMapping map[string]int, candidates ...*Candidate) ([]Command, error) {
	// Group candidates by nodepool name
	candidatesByNodePool := lo.GroupBy(candidates, func(candidate *Candidate) string {
		return candidate.NodePool.Name
	})
	initDriftBackoffMetrics(ctx, d.backoff, lo.Keys(candidatesByNodePool)...)
	var cmds []Command
	for npName, npCandidates := range candidatesByNodePool {
		np := npCandidates[0].NodePool

		budget := disruptionBudgetMapping[npName]
		if budget == 0 {
			continue
		}
		if isDriftBackedOff(ctx, d.backoff, d.recorder, np) {
			continue
		}

		limit, ok := np.Spec.Limits[resources.Node]
		nodeLimit := lo.Ternary(ok, limit.Value(), int64(math.MaxInt64))
		// Current nodes (includes in‑flight per your cluster state)
		runningNodes, _, nodesPendingDisruptionCount := d.cluster.NodePoolState.GetNodeCount(npName)

		// We dont want to disrupt nodes until scale down is complete. This holds reboots too, since scale-down may remove
		// the node anyway.
		if int64(runningNodes+nodesPendingDisruptionCount) > lo.FromPtr(np.Spec.Replicas) {
			continue
		}

		// Full reservations are checked before asking the cloud provider so candidates holding a slot in a still-offered
		// reservation, the only ones that free a slot the refill can use, are asked first. Checked only with
		// terminate-first enabled, since without it there's nothing to do but replace first.
		nct := scheduling.NewNodeClaimTemplate(np)
		reservationsFull := false
		holdsSlot := func(*Candidate) bool { return false }
		if options.FromContext(ctx).FeatureGates.TerminateFirstDrift {
			full, offered, err := staticReservations(ctx, d.cloudprovider, np, nct)
			// Other NodePools don't depend on this one, and returning here would discard their commands while keeping the
			// limits.nodes slots they reserved.
			if err != nil {
				log.FromContext(ctx).Error(err, "skipping static nodepool, failed checking capacity reservations")
				continue
			}
			if full {
				reservationsFull = true
				holdsSlot = func(c *Candidate) bool { return holdsOfferedReservation(c, offered) }
				eligible, rest := lo.FilterReject(npCandidates, func(c *Candidate, _ int) bool { return holdsSlot(c) })
				npCandidates = append(eligible, rest...)
			}
		}

		// Each candidate is resolved and acted on in order, and only those that are, or may be, disrupting take the budget,
		// so candidates that can only be reported blocked don't hold back the reboots behind them.
		pool := staticDriftPool{
			nodePool:         np,
			nct:              nct,
			nodeLimit:        nodeLimit,
			reservationsFull: reservationsFull,
			holdsSlot:        holdsSlot,
			// Taken before the pass reserves any slot, so candidates that miss out on headroom this pass's replacements
			// used up wait for a later pass instead of being terminated first.
			atLimit: d.cluster.NodePoolState.RemainingNodeCount(npName, nodeLimit) == 0,
		}
		asks, maxAsks := 0, staticDriftMaxAsks*budget
		for _, c := range npCandidates {
			if budget == 0 || asks == maxAsks {
				break
			}
			asks++
			cmd, takesBudget := d.disruptCandidate(ctx, pool, c)
			if cmd != nil {
				cmds = append(cmds, *cmd)
			}
			if takesBudget {
				budget--
			}
		}
	}
	return cmds, nil
}

// staticDriftPool is what a pass resolves a static NodePool's candidates against.
type staticDriftPool struct {
	nodePool         *v1.NodePool
	nct              *scheduling.NodeClaimTemplate
	nodeLimit        int64
	reservationsFull bool
	holdsSlot        func(*Candidate) bool
	// atLimit reports whether the NodePool was at its node limit before the pass reserved any slot.
	atLimit bool
}

// staticDriftMaxAsks bounds a NodePool's candidates resolved per pass to this many times its budget. Candidates whose
// answers can't be acted on, such as replacements at the node limit, take no budget, so without the bound one pass
// would make a synchronous cloud provider call and publish a Blocked event for every drifted candidate in the pool.
const staticDriftMaxAsks = 2

// disruptCandidate resolves a candidate's drift and returns the command acting on it, if any, and whether the candidate
// may be disrupting, which takes the NodePool's budget.
func (d *StaticDrift) disruptCandidate(ctx context.Context, pool staticDriftPool, c *Candidate) (cmd *Command, takesBudget bool) {
	np := pool.nodePool
	driftStatus, ok, inProgress := resolveDriftStatus(ctx, d.cloudprovider, c)
	if !ok {
		// Of the skipped candidates, only one with an in-place operation in progress takes the budget: the provider can't
		// yet confirm the outcome, which can outlast the node's re-initialization, so the node may still be disrupted
		// though the budget no longer counts it.
		return nil, inProgress
	}
	// A reboot keeps the node, so the limits.nodes and terminate-first gates below don't apply to it.
	if driftStatus.Action == cloudprovider.RebootNode {
		// A failed reboot deletes the node, and static provisioning won't refill it.
		if !canRefill(np) {
			d.recorder.Publish(disruptionevents.Blocked(c.Node, c.NodeClaim, "static NodePool can't refill a failed reboot while it is NotReady or deleting")...)
			return nil, false
		}
		committed, err := commitReboot(ctx, d.kubeClient, d.cluster, d.clock, c, d.Reason(),
			fmt.Sprintf("rebooting to resolve drift (%s)", driftStatus.Reason))
		// The patch may have landed, and a reboot not committed means the fresh read found the NodeClaim already
		// rebooting or deleting, so either way it may be disrupting though the budget didn't count it.
		if err != nil {
			log.FromContext(ctx).WithValues("NodeClaim", klog.KObj(c.NodeClaim)).Error(err, "skipping static drift candidate, failed committing reboot")
			return nil, true
		}
		if !committed {
			return nil, true
		}
		return lo.ToPtr(rebootCommand(c)), true
	}
	// Full reservations are handled before reserving limits.nodes so the delete-only path never takes a slot. Only a
	// reservation holder can terminate first; any other candidate can't be replaced either way.
	if pool.reservationsFull {
		return d.unreplaceable(ctx, np, c, pool.holdsSlot(c), TerminateFirstNoReservedCapacity,
			"static NodePool's capacity reservations are full and cannot stage a replacement")
	}
	// A replacement is staged first only if it fits under the NodePool's node limit. Starting the command releases the
	// slot whether or not the replacement is created.
	if d.cluster.NodePoolState.ReserveNodeCount(np.Name, pool.nodeLimit, 1) == 1 {
		result := scheduling.Results{
			NewNodeClaims: []*scheduling.NodeClaim{{NodeClaimTemplate: *pool.nct}},
		}
		return &Command{
			Candidates:          []*Candidate{c},
			Replacements:        replacementsFromNodeClaims(result.NewNodeClaims...),
			Results:             result,
			PoolDisruptionCosts: computePoolDisruptionCosts([]*Candidate{c}),
		}, true
	}
	// This pass's replacements used up the headroom the NodePool started with, so the candidate waits for a later pass
	// rather than being deleted before its replacement exists.
	if !pool.atLimit {
		return nil, false
	}
	// Terminate-first: at its node limit a pre-spun replacement would be a node the operator capped out, so the candidate
	// is deleted first and the static.provisioning controller refills the freed slot back to Spec.Replicas. The drain
	// still honors PDBs and is bounded by TGP.
	return d.unreplaceable(ctx, np, c, true, TerminateFirstStaticAtLimit,
		"static NodePool is at its node limit and cannot stage a replacement")
}

// unreplaceable handles a candidate its NodePool can't stage a replacement for: with TerminateFirstDrift, a candidate
// that canTerminateFirst gets a delete-only command; any other candidate is reported blocked.
func (d *StaticDrift) unreplaceable(ctx context.Context, np *v1.NodePool, c *Candidate, canTerminateFirst bool,
	reason TerminateFirstReason, blockedReason string) (*Command, bool) {
	if canTerminateFirst && terminateFirstAllowed(ctx, np) {
		return &Command{
			Candidates:           []*Candidate{c},
			PoolDisruptionCosts:  computePoolDisruptionCosts([]*Candidate{c}),
			TerminateFirstReason: reason,
		}, true
	}
	d.recorder.Publish(disruptionevents.Blocked(c.Node, c.NodeClaim, blockedReason)...)
	return nil, false
}

// terminateFirstAllowed reports whether a static NodePool that can't stage a replacement may delete a candidate first,
// which would strand the workload unless static provisioning refills the pool.
func terminateFirstAllowed(ctx context.Context, np *v1.NodePool) bool {
	return options.FromContext(ctx).FeatureGates.TerminateFirstDrift && canRefill(np)
}

// canRefill reports whether static provisioning would refill a static NodePool after one of its nodes is deleted.
func canRefill(np *v1.NodePool) bool {
	return np.StatusConditions().Root().IsTrue() && np.DeletionTimestamp.IsZero()
}

func (d *StaticDrift) Reason() v1.DisruptionReason {
	return v1.DisruptionReasonDrifted
}

func (d *StaticDrift) Class() string {
	return EventualDisruptionClass
}

func (d *StaticDrift) ConsolidationType() string {
	return ""
}
