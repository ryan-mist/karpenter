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

package state_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/test"
)

var _ = Describe("DisruptionBudgetContribution", func() {
	// stateNode builds an initialized, registered, Ready, managed StateNode in the "default" NodePool.
	stateNode := func() *state.StateNode {
		labels := map[string]string{
			v1.NodePoolLabelKey:        "default",
			v1.NodeRegisteredLabelKey:  "true",
			v1.NodeInitializedLabelKey: "true",
		}
		nc := test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{v1.NodePoolLabelKey: "default"}}})
		n := test.Node(test.NodeOptions{ObjectMeta: metav1.ObjectMeta{Labels: labels}, ReadyStatus: corev1.ConditionTrue})
		return &state.StateNode{Node: n, NodeClaim: nc}
	}
	expectContribution := func(n *state.StateNode, want state.DisruptionBudgetContribution) {
		GinkgoHelper()
		got, counted := n.DisruptionBudgetContribution()
		Expect(counted).To(BeTrue())
		Expect(got).To(Equal(want))
	}
	expectNotCounted := func(n *state.StateNode) {
		GinkgoHelper()
		got, counted := n.DisruptionBudgetContribution()
		Expect(counted).To(BeFalse())
		Expect(got).To(BeZero())
	}

	It("counts an initialized, Ready node as not disrupting", func() {
		expectContribution(stateNode(), state.DisruptionBudgetContribution{NodePool: "default"})
	})
	It("doesn't count an unmanaged node", func() {
		n := stateNode()
		n.NodeClaim = nil
		expectNotCounted(n)
	})
	It("doesn't count an uninitialized node", func() {
		n := stateNode()
		delete(n.Node.Labels, v1.NodeInitializedLabelKey)
		expectNotCounted(n)
	})
	It("doesn't count a NodeClaim without a Node", func() {
		n := stateNode()
		n.Node = nil
		expectNotCounted(n)
	})
	It("doesn't count an InstanceTerminating NodeClaim, even when it is rebooting", func() {
		n := stateNode()
		n.NodeClaim.StatusConditions().SetTrue(v1.ConditionTypeInstanceTerminating)
		expectNotCounted(n)
		n.NodeClaim.StatusConditions().SetTrueWithReason(v1.ConditionTypeRebooting, v1.RebootReasonIssued, "rebooting")
		expectNotCounted(n)
	})
	It("counts a deleting NodeClaim as marked", func() {
		n := stateNode()
		n.NodeClaim.DeletionTimestamp = &metav1.Time{Time: time.Now()}
		expectContribution(n, state.DisruptionBudgetContribution{NodePool: "default", Marked: true})
	})
	It("counts a node whose Ready condition isn't True as NotReady", func() {
		for _, status := range []corev1.ConditionStatus{corev1.ConditionFalse, corev1.ConditionUnknown} {
			n := stateNode()
			n.Node.Status.Conditions[0].Status = status
			expectContribution(n, state.DisruptionBudgetContribution{NodePool: "default", NotReady: true})
		}
		n := stateNode()
		n.Node.Status.Conditions = nil
		expectContribution(n, state.DisruptionBudgetContribution{NodePool: "default", NotReady: true})
	})
	It("counts an uninitialized node that is rebooting as rebooting", func() {
		n := stateNode()
		delete(n.Node.Labels, v1.NodeInitializedLabelKey)
		n.NodeClaim.StatusConditions().SetTrueWithReason(v1.ConditionTypeRebooting, v1.RebootReasonIssued, "rebooting")
		expectContribution(n, state.DisruptionBudgetContribution{NodePool: "default", Rebooting: true})
	})
	It("counts an uninitialized node that is re-initializing after a reboot as rebooting", func() {
		n := stateNode()
		delete(n.Node.Labels, v1.NodeInitializedLabelKey)
		n.NodeClaim.StatusConditions().SetFalse(v1.ConditionTypeRebooting, v1.RebootReasonSucceeded, "rebooted")
		expectContribution(n, state.DisruptionBudgetContribution{NodePool: "default", Rebooting: true})
	})
	It("counts a rebooting NodeClaim without a Node as rebooting and NotReady, taking the NodeClaim's NodePool", func() {
		n := stateNode()
		n.Node = nil
		n.NodeClaim.Labels[v1.NodePoolLabelKey] = "other"
		n.NodeClaim.StatusConditions().SetTrueWithReason(v1.ConditionTypeRebooting, v1.RebootReasonIssued, "rebooting")
		expectContribution(n, state.DisruptionBudgetContribution{NodePool: "other", Rebooting: true, NotReady: true})
	})
	It("takes the NodePool from the Node once registered, and is \"\" without the label", func() {
		n := stateNode()
		n.NodeClaim.Labels[v1.NodePoolLabelKey] = "other"
		expectContribution(n, state.DisruptionBudgetContribution{NodePool: "default"})
		delete(n.Node.Labels, v1.NodePoolLabelKey)
		expectContribution(n, state.DisruptionBudgetContribution{NodePool: ""})
	})
	It("doesn't write to the NodeClaim's conditions", func() {
		// StatusConditions() initializes absent root and dependent conditions, which is a write; the rule must be
		// safe on live StateNodes under cluster state's read lock.
		for _, initialized := range []bool{true, false} {
			n := stateNode()
			if !initialized {
				delete(n.Node.Labels, v1.NodeInitializedLabelKey)
			}
			n.NodeClaim.Status.Conditions = nil
			_, _ = n.DisruptionBudgetContribution()
			_ = n.RebootInProgress()
			_ = n.RebootReinitializing()
			_ = n.Deleted()
			Expect(n.NodeClaim.Status.Conditions).To(BeNil(), "initialized %t", initialized)
		}
	})
	DescribeTable("Disrupting",
		func(b state.DisruptionBudgetContribution, disrupting, disruptingUnhealthy bool) {
			for _, reason := range []v1.DisruptionReason{v1.DisruptionReasonUnderutilized, v1.DisruptionReasonEmpty, v1.DisruptionReasonDrifted} {
				Expect(b.Disrupting(reason)).To(Equal(disrupting), "reason %s", reason)
			}
			Expect(b.Disrupting(v1.DisruptionReasonUnhealthy)).To(Equal(disruptingUnhealthy))
		},
		Entry("healthy", state.DisruptionBudgetContribution{}, false, false),
		Entry("marked", state.DisruptionBudgetContribution{Marked: true}, true, true),
		Entry("rebooting", state.DisruptionBudgetContribution{Rebooting: true}, true, true),
		Entry("NotReady, except for Unhealthy", state.DisruptionBudgetContribution{NotReady: true}, true, false),
		Entry("marked and NotReady", state.DisruptionBudgetContribution{Marked: true, NotReady: true}, true, true),
	)
})
