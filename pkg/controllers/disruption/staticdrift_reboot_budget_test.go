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

package disruption_test

import (
	"context"
	"fmt"
	"slices"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

var replaceDriftStatus = cloudprovider.DriftStatus{Action: cloudprovider.ReplaceNode, Reason: amiDrift}

// computeStaticDriftInOrder runs StaticDrift directly with its candidates in the order of nodeClaims, so the test fixes
// which candidate the method evaluates first.
func computeStaticDriftInOrder(method disruption.Method, nodeClaims ...*v1.NodeClaim) ([]disruption.Command, error) {
	GinkgoHelper()
	budgets, err := disruption.BuildDisruptionBudgetMapping(ctx, cluster, env.Clock, env.Client, cloudProvider, recorder, method.Reason())
	Expect(err).ToNot(HaveOccurred())
	candidates, err := disruption.GetCandidates(ctx, cluster, env.Client, recorder, env.Clock, cloudProvider, method.ShouldDisrupt, method.Class(), queue)
	Expect(err).ToNot(HaveOccurred())
	order := lo.Map(nodeClaims, func(nc *v1.NodeClaim, _ int) string { return nc.Name })
	slices.SortStableFunc(candidates, func(a, b *disruption.Candidate) int {
		return lo.IndexOf(order, a.NodeClaim.Name) - lo.IndexOf(order, b.NodeClaim.Name)
	})
	Expect(candidates).To(HaveLen(len(nodeClaims)))
	return method.ComputeCommands(ctx, budgets, candidates...)
}

// blockedEventFor reports whether a DisruptionBlocked event was published for the NodeClaim.
func blockedEventFor(nodeClaim *v1.NodeClaim) bool {
	found := false
	recorder.ForEachEvent(func(evt events.Event) {
		if evt.Reason != events.DisruptionBlocked {
			return
		}
		if nc, ok := evt.InvolvedObject.(*v1.NodeClaim); ok && nc.Name == nodeClaim.Name {
			found = true
		}
	})
	return found
}

func commandsByDecision(cmds []disruption.Command, decision disruption.Decision) []disruption.Command {
	return lo.Filter(cmds, func(cmd disruption.Command, _ int) bool { return cmd.Decision() == decision })
}

// rebootPatchFailingClient fails the status patch that commits a reboot for the named NodeClaims.
type rebootPatchFailingClient struct {
	client.Client
	failFor map[string]bool
}

func (c rebootPatchFailingClient) Status() client.SubResourceWriter {
	return rebootPatchFailingStatusWriter{SubResourceWriter: c.Client.Status(), failFor: c.failFor}
}

type rebootPatchFailingStatusWriter struct {
	client.SubResourceWriter
	failFor map[string]bool
}

func (w rebootPatchFailingStatusWriter) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	if w.failFor[obj.GetName()] {
		return fmt.Errorf("injected status patch failure")
	}
	return w.SubResourceWriter.Patch(ctx, obj, patch, opts...)
}

var _ = Describe("StaticDrift Reboot Budget", func() {
	var nodePool *v1.NodePool

	BeforeEach(func() {
		enableRebootForDrift()
		nodePool = test.StaticNodePool(v1.NodePool{
			Spec: v1.NodePoolSpec{
				Replicas:   new(int64(2)),
				Disruption: v1.Disruption{Budgets: []v1.Budget{{Nodes: "1"}}},
			},
		})
	})

	newStaticDrift := func(kubeClient client.Client) disruption.Method {
		return disruption.NewStaticDrift(kubeClient, cluster, prov, cloudProvider, recorder, env.Clock, nil)
	}

	It("should commit a reboot behind a replacement that full reservations block, without the blocked candidate using the budget", func() {
		ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{ReservedCapacity: new(true), TerminateFirstDrift: new(true)}}))
		// A reserved-only template whose only reservation is full, so the NodePool can't stage a replacement.
		reservationID := "r-" + mostExpensiveInstance.Name
		mostExpensiveInstance.Requirements.Add(scheduling.NewRequirement(cloudprovider.ReservationIDLabel, corev1.NodeSelectorOpIn, reservationID))
		mostExpensiveInstance.Requirements.Get(v1.CapacityTypeLabelKey).Insert(v1.CapacityTypeReserved)
		mostExpensiveInstance.Offerings = append(mostExpensiveInstance.Offerings, &cloudprovider.Offering{
			Price:               mostExpensiveOffering.Price / 1_000_000.0,
			Available:           true,
			Compatible:          true,
			ReservationCapacity: 0,
			Requirements: scheduling.NewLabelRequirements(map[string]string{
				v1.CapacityTypeLabelKey:          v1.CapacityTypeReserved,
				corev1.LabelTopologyZone:         mostExpensiveOffering.Requirements.Get(corev1.LabelTopologyZone).Any(),
				cloudprovider.ReservationIDLabel: reservationID,
			}),
		})
		nodePool.Spec.Limits = v1.Limits{resources.Node: resource.MustParse("4")}
		nodePool.Spec.Template.Spec.Requirements = []v1.NodeSelectorRequirementWithMinValues{
			{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: []string{mostExpensiveInstance.Name}},
			{Key: v1.CapacityTypeLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{v1.CapacityTypeReserved}},
		}
		// Neither candidate holds a reservation slot, so the reservation-holder ordering leaves them as given.
		nodeClaims, nodes := driftedNodeClaimsAndNodes(2, nodePool)
		replaced, rebooted := nodeClaims[0], nodeClaims[1]
		cloudProvider.DriftStatuses[replaced.Name] = replaceDriftStatus
		cloudProvider.DriftStatuses[rebooted.Name] = rebootDriftStatus
		applyAndInitialize(nodePool, nodeClaims, nodes)
		cloudProvider.GetDriftStatusCalls = nil

		cmds, err := computeStaticDriftInOrder(newStaticDrift(env.Client), replaced, rebooted)

		Expect(err).ToNot(HaveOccurred())
		Expect(rebootingNodeClaims()).To(ConsistOf(rebooted.Name))
		Expect(cmds).To(HaveLen(1))
		Expect(cmds[0].Decision()).To(Equal(disruption.RebootDecision))
		Expect(cmds[0].Candidates[0].NodeClaim.Name).To(Equal(rebooted.Name))
		Expect(cloudProvider.GetDriftStatusCalls).To(Equal([]string{replaced.Name, rebooted.Name}))
		Expect(blockedEventFor(replaced)).To(BeTrue())
	})

	DescribeTable("should not let a candidate the provider can't resolve use the budget",
		func(setup func(nodeClaim *v1.NodeClaim)) {
			nodeClaims, nodes := driftedNodeClaimsAndNodes(2, nodePool)
			skipped, rebooted := nodeClaims[0], nodeClaims[1]
			setup(skipped)
			cloudProvider.DriftStatuses[rebooted.Name] = rebootDriftStatus
			applyAndInitialize(nodePool, nodeClaims, nodes)
			cloudProvider.GetDriftStatusCalls = nil

			cmds, err := computeStaticDriftInOrder(newStaticDrift(env.Client), skipped, rebooted)

			Expect(err).ToNot(HaveOccurred())
			Expect(rebootingNodeClaims()).To(ConsistOf(rebooted.Name))
			Expect(cmds).To(HaveLen(1))
			Expect(cmds[0].Decision()).To(Equal(disruption.RebootDecision))
			Expect(cmds[0].Candidates[0].NodeClaim.Name).To(Equal(rebooted.Name))
			Expect(cloudProvider.GetDriftStatusCalls).To(Equal([]string{skipped.Name, rebooted.Name}))
			Expect(ExpectExists(ctx, env.Client, skipped).StatusConditions().Get(v1.ConditionTypeDrifted).IsTrue()).To(BeTrue())
		},
		Entry("a provider error", func(nc *v1.NodeClaim) {
			cloudProvider.DriftStatusErrors[nc.Name] = fmt.Errorf("cloud API is unavailable")
		}),
		Entry("NoOp", func(nc *v1.NodeClaim) { cloudProvider.DriftStatuses[nc.Name] = cloudprovider.NotDrifted }),
		Entry("an invalid status", func(nc *v1.NodeClaim) {
			cloudProvider.DriftStatuses[nc.Name] = cloudprovider.DriftStatus{Action: "Teleport", Reason: amiDrift}
		}),
	)

	It("should use the budget on a reboot whose commit fails", func() {
		nodeClaims, nodes := driftedNodeClaimsAndNodes(2, nodePool)
		for _, nc := range nodeClaims {
			cloudProvider.DriftStatuses[nc.Name] = rebootDriftStatus
		}
		applyAndInitialize(nodePool, nodeClaims, nodes)
		cloudProvider.GetDriftStatusCalls = nil
		failing := rebootPatchFailingClient{Client: env.Client, failFor: map[string]bool{nodeClaims[0].Name: true}}

		cmds, err := computeStaticDriftInOrder(newStaticDrift(failing), nodeClaims[0], nodeClaims[1])

		Expect(err).ToNot(HaveOccurred())
		Expect(cmds).To(BeEmpty())
		Expect(rebootingNodeClaims()).To(BeEmpty())
		Expect(cloudProvider.GetDriftStatusCalls).ToNot(ContainElement(nodeClaims[1].Name))
	})

	It("should return the reboots committed before a later commit fails", func() {
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "2"}}
		nodeClaims, nodes := driftedNodeClaimsAndNodes(2, nodePool)
		for _, nc := range nodeClaims {
			cloudProvider.DriftStatuses[nc.Name] = rebootDriftStatus
		}
		applyAndInitialize(nodePool, nodeClaims, nodes)
		failing := rebootPatchFailingClient{Client: env.Client, failFor: map[string]bool{nodeClaims[1].Name: true}}

		cmds, err := computeStaticDriftInOrder(newStaticDrift(failing), nodeClaims[0], nodeClaims[1])

		Expect(err).ToNot(HaveOccurred())
		Expect(cmds).To(HaveLen(1))
		Expect(cmds[0].Decision()).To(Equal(disruption.RebootDecision))
		Expect(cmds[0].Candidates[0].NodeClaim.Name).To(Equal(nodeClaims[0].Name))
		Expect(rebootingNodeClaims()).To(ConsistOf(nodeClaims[0].Name))
	})

	It("should report a reboot blocked in a NodePool that can't refill, without it using the budget", func() {
		nodePool.Spec.Limits = v1.Limits{resources.Node: resource.MustParse("4")}
		nodePool.StatusConditions().SetFalse(v1.ConditionTypeValidationSucceeded, "NotReady", "NotReady")
		nodeClaims, nodes := driftedNodeClaimsAndNodes(2, nodePool)
		rebooted, replaced := nodeClaims[0], nodeClaims[1]
		cloudProvider.DriftStatuses[rebooted.Name] = rebootDriftStatus
		cloudProvider.DriftStatuses[replaced.Name] = replaceDriftStatus
		applyAndInitialize(nodePool, nodeClaims, nodes)
		cloudProvider.GetDriftStatusCalls = nil

		cmds, err := computeStaticDriftInOrder(newStaticDrift(env.Client), rebooted, replaced)

		Expect(err).ToNot(HaveOccurred())
		Expect(rebootingNodeClaims()).To(BeEmpty())
		Expect(blockedEventFor(rebooted)).To(BeTrue())
		// Replace-first stages the replacement before deleting, so it doesn't depend on the NodePool refilling.
		Expect(cmds).To(HaveLen(1))
		Expect(cmds[0].Decision()).To(Equal(disruption.ReplaceDecision))
		Expect(cmds[0].Candidates[0].NodeClaim.Name).To(Equal(replaced.Name))
	})

	It("should stop asking the provider after twice the budget when replacements are blocked at the node limit", func() {
		nodePool.Spec.Replicas = new(int64(3))
		nodePool.Spec.Limits = v1.Limits{resources.Node: resource.MustParse("3")}
		nodeClaims, nodes := driftedNodeClaimsAndNodes(3, nodePool)
		cloudProvider.DriftStatuses[nodeClaims[0].Name] = replaceDriftStatus
		cloudProvider.DriftStatuses[nodeClaims[1].Name] = replaceDriftStatus
		cloudProvider.DriftStatuses[nodeClaims[2].Name] = rebootDriftStatus
		applyAndInitialize(nodePool, nodeClaims, nodes)
		cloudProvider.GetDriftStatusCalls = nil

		cmds, err := computeStaticDriftInOrder(newStaticDrift(env.Client), nodeClaims...)

		Expect(err).ToNot(HaveOccurred())
		Expect(cloudProvider.GetDriftStatusCalls).To(Equal([]string{nodeClaims[0].Name, nodeClaims[1].Name}))
		Expect(cmds).To(BeEmpty())
		Expect(rebootingNodeClaims()).To(BeEmpty())
		Expect(recorder.Calls(events.DisruptionBlocked)).To(BeNumerically(">", 0))
	})

	DescribeTable("should leave replacements that miss the headroom this pass used up for a later pass, rather than terminating them first",
		func(terminateFirst bool) {
			ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{TerminateFirstDrift: new(terminateFirst)}}))
			nodePool.Spec.Replicas = new(int64(5))
			nodePool.Spec.Limits = v1.Limits{resources.Node: resource.MustParse("7")}
			nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "5"}}
			nodeClaims, nodes := driftedNodeClaimsAndNodes(5, nodePool)
			for _, nc := range nodeClaims {
				cloudProvider.DriftStatuses[nc.Name] = replaceDriftStatus
			}
			applyAndInitialize(nodePool, nodeClaims, nodes)

			cmds, err := computeStaticDriftInOrder(newStaticDrift(env.Client), nodeClaims...)

			Expect(err).ToNot(HaveOccurred())
			Expect(commandsByDecision(cmds, disruption.ReplaceDecision)).To(HaveLen(2))
			Expect(commandsByDecision(cmds, disruption.TerminateFirstDecision)).To(BeEmpty())
			Expect(cmds).To(HaveLen(2))
			Expect(recorder.Calls(events.DisruptionBlocked)).To(BeZero())
		},
		Entry("with terminate-first", true),
		Entry("without terminate-first", false),
	)
	It("should commit a reboot behind a replacement that misses the headroom this pass used up", func() {
		nodePool.Spec.Replicas = new(int64(3))
		nodePool.Spec.Limits = v1.Limits{resources.Node: resource.MustParse("4")}
		nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "3"}}
		nodeClaims, nodes := driftedNodeClaimsAndNodes(3, nodePool)
		cloudProvider.DriftStatuses[nodeClaims[0].Name] = replaceDriftStatus
		cloudProvider.DriftStatuses[nodeClaims[1].Name] = replaceDriftStatus
		cloudProvider.DriftStatuses[nodeClaims[2].Name] = rebootDriftStatus
		applyAndInitialize(nodePool, nodeClaims, nodes)

		cmds, err := computeStaticDriftInOrder(newStaticDrift(env.Client), nodeClaims...)

		Expect(err).ToNot(HaveOccurred())
		Expect(cmds).To(HaveLen(2))
		Expect(commandsByDecision(cmds, disruption.ReplaceDecision)).To(HaveLen(1))
		Expect(cmds[0].Candidates[0].NodeClaim.Name).To(Equal(nodeClaims[0].Name))
		Expect(rebootingNodeClaims()).To(ConsistOf(nodeClaims[2].Name))
	})

	DescribeTable("should never issue more reboots and replacements than the budget",
		func(actions ...cloudprovider.DisruptionAction) {
			nodePool.Spec.Replicas = new(int64(len(actions)))
			nodePool.Spec.Limits = v1.Limits{resources.Node: *resource.NewQuantity(int64(2*len(actions)), resource.DecimalSI)}
			nodePool.Spec.Disruption.Budgets = []v1.Budget{{Nodes: "2"}}
			nodeClaims, nodes := driftedNodeClaimsAndNodes(len(actions), nodePool)
			for i, nc := range nodeClaims {
				cloudProvider.DriftStatuses[nc.Name] = cloudprovider.DriftStatus{Action: actions[i], Reason: amiDrift}
			}
			applyAndInitialize(nodePool, nodeClaims, nodes)

			cmds, err := computeStaticDriftInOrder(newStaticDrift(env.Client), nodeClaims...)

			Expect(err).ToNot(HaveOccurred())
			Expect(cmds).To(HaveLen(2))
			reboots, replaces := commandsByDecision(cmds, disruption.RebootDecision), commandsByDecision(cmds, disruption.ReplaceDecision)
			Expect(len(reboots) + len(replaces)).To(Equal(2))
			Expect(rebootingNodeClaims()).To(ConsistOf(lo.Map(reboots, func(cmd disruption.Command, _ int) string { return cmd.Candidates[0].NodeClaim.Name })))
			for _, cmd := range cmds {
				Expect(cloudProvider.DriftStatuses[cmd.Candidates[0].NodeClaim.Name].Action).To(Equal(lo.Ternary(cmd.Reboot, cloudprovider.RebootNode, cloudprovider.ReplaceNode)))
			}
		},
		Entry("alternating, replacement first", cloudprovider.ReplaceNode, cloudprovider.RebootNode, cloudprovider.ReplaceNode, cloudprovider.RebootNode),
		Entry("alternating, reboot first", cloudprovider.RebootNode, cloudprovider.ReplaceNode, cloudprovider.RebootNode, cloudprovider.ReplaceNode),
		Entry("reboots first", cloudprovider.RebootNode, cloudprovider.RebootNode, cloudprovider.ReplaceNode, cloudprovider.ReplaceNode),
		Entry("replacements first", cloudprovider.ReplaceNode, cloudprovider.ReplaceNode, cloudprovider.RebootNode, cloudprovider.RebootNode),
	)
})
