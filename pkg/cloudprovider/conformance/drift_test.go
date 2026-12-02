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

package conformance_test

import (
	"context"
	"errors"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/conformance"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/test"
)

func TestConformance(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "CloudProvider Conformance")
}

var rebootStatus = cloudprovider.DriftStatus{Action: cloudprovider.RebootNode, Reason: "AMIDrift"}

// fakeHarness drives the fake provider through an in-place drift resolution. Each stage's status is what the fake
// returns from GetDriftStatus at that stage; nil means it returns an error.
type fakeHarness struct {
	cp                                *fake.CloudProvider
	rebooting, reinitialized, failure *cloudprovider.DriftStatus
}

func (h *fakeHarness) CloudProvider() cloudprovider.CloudProvider { return h.cp }

func (h *fakeHarness) DriftedNodeClaim(context.Context) (*v1.NodeClaim, error) {
	nodeClaim := test.NodeClaim()
	nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeLaunched)
	h.answer(nodeClaim, &rebootStatus)
	return nodeClaim, nil
}

func (h *fakeHarness) StartReboot(_ context.Context, nodeClaim *v1.NodeClaim) error {
	h.answer(nodeClaim, h.rebooting)
	return nil
}

func (h *fakeHarness) FinishReboot(_ context.Context, nodeClaim *v1.NodeClaim) error {
	h.answer(nodeClaim, h.reinitialized)
	return nil
}

func (h *fakeHarness) FailReboot(_ context.Context, nodeClaim *v1.NodeClaim) error {
	h.answer(nodeClaim, h.failure)
	return nil
}

func (h *fakeHarness) answer(nodeClaim *v1.NodeClaim, status *cloudprovider.DriftStatus) {
	delete(h.cp.DriftStatuses, nodeClaim.Name)
	delete(h.cp.DriftStatusErrors, nodeClaim.Name)
	if status == nil {
		h.cp.DriftStatusErrors[nodeClaim.Name] = errors.New("in-place operation is unresolved")
		return
	}
	h.cp.DriftStatuses[nodeClaim.Name] = *status
}

var _ = Describe("CheckInPlaceDrift", func() {
	var ctx context.Context
	var harness *fakeHarness

	BeforeEach(func() {
		ctx = context.Background()
		// A conforming provider: errors until the outcome is known, then replaces after a failure.
		harness = &fakeHarness{
			cp:      fake.NewCloudProvider(),
			failure: &cloudprovider.DriftStatus{Action: cloudprovider.ReplaceNode, Reason: "AMIDrift"},
		}
	})

	It("should pass a provider that follows the rules", func() {
		Expect(conformance.CheckInPlaceDrift(ctx, harness)).To(Succeed())
	})
	It("should pass a provider that replaces after a failure with only a reason", func() {
		harness.failure = &cloudprovider.DriftStatus{Reason: "AMIDrift"}
		Expect(conformance.CheckInPlaceDrift(ctx, harness)).To(Succeed())
	})
	DescribeTable("should report a provider that breaks a rule",
		func(configure func(*fakeHarness), errorSubstring string) {
			configure(harness)
			Expect(conformance.CheckInPlaceDrift(ctx, harness)).To(MatchError(ContainSubstring(errorSubstring)))
		},
		Entry("RebootNode while the node reboots", func(h *fakeHarness) { h.rebooting = &rebootStatus }, "while the node reboots"),
		Entry("NoOp while the node reboots", func(h *fakeHarness) { h.rebooting = &cloudprovider.NotDrifted }, "while the node reboots"),
		Entry("RebootNode after the node re-initializes", func(h *fakeHarness) { h.reinitialized = &rebootStatus }, "after the node re-initializes"),
		Entry("NoOp after the node re-initializes", func(h *fakeHarness) { h.reinitialized = &cloudprovider.NotDrifted }, "after the node re-initializes"),
		Entry("RebootNode after a failure", func(h *fakeHarness) { h.failure = &rebootStatus }, "after the in-place operation failed"),
		Entry("NoOp after a failure", func(h *fakeHarness) { h.failure = &cloudprovider.NotDrifted }, "after the in-place operation failed"),
		Entry("an error after a failure", func(h *fakeHarness) { h.failure = nil }, "after the in-place operation failed"),
	)
	It("should report a provider that doesn't resolve the drift in place to begin with", func() {
		notInPlace := &replacingHarness{fakeHarness: harness}
		Expect(conformance.CheckInPlaceDrift(ctx, notInPlace)).To(MatchError(ContainSubstring("want RebootNode")))
	})
})

// replacingHarness hands out drifted NodeClaims the provider replaces rather than reboots.
type replacingHarness struct {
	*fakeHarness
}

func (h *replacingHarness) DriftedNodeClaim(ctx context.Context) (*v1.NodeClaim, error) {
	nodeClaim, err := h.fakeHarness.DriftedNodeClaim(ctx)
	h.answer(nodeClaim, &cloudprovider.DriftStatus{Action: cloudprovider.ReplaceNode, Reason: "AMIDrift"})
	return nodeClaim, err
}
