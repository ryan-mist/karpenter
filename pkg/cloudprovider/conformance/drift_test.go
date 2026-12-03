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

var errPlain = errors.New("cloud API is unavailable")

var rebootStatus = cloudprovider.DriftStatus{Action: cloudprovider.RebootNode, Reason: "AMIDrift"}

// answer is what the fake returns from GetDriftStatus at a stage: err if set, status otherwise.
type answer struct {
	status cloudprovider.DriftStatus
	err    error
}

// fakeHarness drives the fake provider through an in-place drift resolution. Each stage's answer is what the fake
// returns from GetDriftStatus at that stage; nil means it returns a *DriftOperationInProgressError.
type fakeHarness struct {
	cp                                *fake.CloudProvider
	rebooting, reinitialized, failure *answer
}

func (h *fakeHarness) CloudProvider() cloudprovider.CloudProvider { return h.cp }

func (h *fakeHarness) DriftedNodeClaim(context.Context) (*v1.NodeClaim, error) {
	nodeClaim := test.NodeClaim()
	nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeLaunched)
	h.answer(nodeClaim, &answer{status: rebootStatus})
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

func (h *fakeHarness) answer(nodeClaim *v1.NodeClaim, a *answer) {
	delete(h.cp.DriftStatuses, nodeClaim.Name)
	delete(h.cp.DriftStatusErrors, nodeClaim.Name)
	h.cp.DriftOperationsInProgress.Delete(nodeClaim.Name)
	switch {
	case a == nil:
		h.cp.DriftOperationsInProgress.Insert(nodeClaim.Name)
	case a.err != nil:
		h.cp.DriftStatusErrors[nodeClaim.Name] = a.err
	default:
		h.cp.DriftStatuses[nodeClaim.Name] = a.status
	}
}

var _ = Describe("CheckInPlaceDrift", func() {
	var ctx context.Context
	var harness *fakeHarness

	BeforeEach(func() {
		ctx = context.Background()
		// A conforming provider: in progress until the outcome is known, then replaces after a failure.
		harness = &fakeHarness{
			cp:      fake.NewCloudProvider(),
			failure: &answer{status: cloudprovider.DriftStatus{Action: cloudprovider.ReplaceNode, Reason: "AMIDrift"}},
		}
	})

	It("should pass a provider that follows the rules", func() {
		Expect(conformance.CheckInPlaceDrift(ctx, harness)).To(Succeed())
	})
	It("should pass a provider that replaces after a failure with only a reason", func() {
		harness.failure = &answer{status: cloudprovider.DriftStatus{Reason: "AMIDrift"}}
		Expect(conformance.CheckInPlaceDrift(ctx, harness)).To(Succeed())
	})
	DescribeTable("should report a provider that breaks a rule",
		func(configure func(*fakeHarness), errorSubstring string) {
			configure(harness)
			Expect(conformance.CheckInPlaceDrift(ctx, harness)).To(MatchError(ContainSubstring(errorSubstring)))
		},
		Entry("RebootNode while the node reboots", func(h *fakeHarness) { h.rebooting = &answer{status: rebootStatus} }, "while the node reboots"),
		Entry("NoOp while the node reboots", func(h *fakeHarness) { h.rebooting = &answer{status: cloudprovider.NotDrifted} }, "while the node reboots"),
		Entry("a plain error while the node reboots", func(h *fakeHarness) { h.rebooting = &answer{err: errPlain} }, "while the node reboots: returned a plain error"),
		Entry("RebootNode after the node re-initializes", func(h *fakeHarness) { h.reinitialized = &answer{status: rebootStatus} }, "after the node re-initializes"),
		Entry("NoOp after the node re-initializes", func(h *fakeHarness) { h.reinitialized = &answer{status: cloudprovider.NotDrifted} }, "after the node re-initializes"),
		Entry("a plain error after the node re-initializes", func(h *fakeHarness) { h.reinitialized = &answer{err: errPlain} }, "after the node re-initializes, before the outcome is confirmed: returned a plain error"),
		Entry("RebootNode after a failure", func(h *fakeHarness) { h.failure = &answer{status: rebootStatus} }, "after the in-place operation failed"),
		Entry("NoOp after a failure", func(h *fakeHarness) { h.failure = &answer{status: cloudprovider.NotDrifted} }, "after the in-place operation failed"),
		Entry("in progress after a failure", func(h *fakeHarness) { h.failure = nil }, "after the in-place operation failed"),
		Entry("a plain error after a failure", func(h *fakeHarness) { h.failure = &answer{err: errPlain} }, "after the in-place operation failed"),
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
	h.answer(nodeClaim, &answer{status: cloudprovider.DriftStatus{Action: cloudprovider.ReplaceNode, Reason: "AMIDrift"}})
	return nodeClaim, err
}
