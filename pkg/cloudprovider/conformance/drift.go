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

// Package conformance checks a CloudProvider against the contract core relies on, so providers can run the same
// checks in their own suites.
package conformance

import (
	"context"
	"errors"
	"fmt"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
)

// InPlaceDriftHarness drives a provider through an in-place drift resolution. CheckInPlaceDrift sets the conditions
// core owns on the NodeClaim (DisruptionReason, Rebooting, Initialized) before each step, and the harness puts the
// provider's own state, such as its fake cloud API, in the matching stage.
type InPlaceDriftHarness interface {
	// CloudProvider returns the provider under test.
	CloudProvider() cloudprovider.CloudProvider
	// DriftedNodeClaim returns a new launched NodeClaim whose drift the provider resolves with RebootNode.
	DriftedNodeClaim(ctx context.Context) (*v1.NodeClaim, error)
	// StartReboot starts the in-place operation for the NodeClaim, as the provider's Reboot would, and leaves it running.
	StartReboot(ctx context.Context, nodeClaim *v1.NodeClaim) error
	// FinishReboot ends the reboot and brings the node back, while the provider still can't confirm the outcome of the
	// in-place operation.
	FinishReboot(ctx context.Context, nodeClaim *v1.NodeClaim) error
	// FailReboot makes the in-place operation fail toward the NodeClaim's current target, and lets the provider observe it.
	FailReboot(ctx context.Context, nodeClaim *v1.NodeClaim) error
}

// CheckInPlaceDrift checks the GetDriftStatus rules for an in-place operation the provider started:
//   - while the node reboots, it returns a *DriftOperationInProgressError
//   - after the node re-initializes and before the outcome is confirmed, it returns a *DriftOperationInProgressError
//   - once the operation has failed toward the current target and the node is back, it returns ReplaceNode
//
// It returns an error for each rule the provider breaks, or for a harness step that fails.
func CheckInPlaceDrift(ctx context.Context, h InPlaceDriftHarness) error {
	cp := h.CloudProvider()

	nodeClaim, err := drifted(ctx, h)
	if err != nil {
		return err
	}
	var errs []error
	setRebooting(nodeClaim)
	if err := h.StartReboot(ctx, nodeClaim); err != nil {
		return fmt.Errorf("starting the reboot, %w", err)
	}
	errs = append(errs, expectInProgress(ctx, cp, nodeClaim, "while the node reboots"))
	setReinitialized(nodeClaim)
	if err := h.FinishReboot(ctx, nodeClaim); err != nil {
		return fmt.Errorf("finishing the reboot, %w", err)
	}
	errs = append(errs, expectInProgress(ctx, cp, nodeClaim, "after the node re-initializes, before the outcome is confirmed"))

	nodeClaim, err = drifted(ctx, h)
	if err != nil {
		return err
	}
	setRebooting(nodeClaim)
	if err := h.StartReboot(ctx, nodeClaim); err != nil {
		return fmt.Errorf("starting the reboot, %w", err)
	}
	setReinitialized(nodeClaim)
	if err := h.FailReboot(ctx, nodeClaim); err != nil {
		return fmt.Errorf("failing the reboot, %w", err)
	}
	status, err := cp.GetDriftStatus(ctx, nodeClaim)
	if err != nil {
		errs = append(errs, fmt.Errorf("after the in-place operation failed: returned an error, want ReplaceNode, %w", err))
	} else if normalized, nerr := status.Normalize(); nerr != nil || normalized.Action != cloudprovider.ReplaceNode {
		errs = append(errs, fmt.Errorf("after the in-place operation failed: returned %+v, want ReplaceNode", status))
	}
	return errors.Join(errs...)
}

// drifted returns a new NodeClaim from the harness and checks that the provider resolves its drift in place.
func drifted(ctx context.Context, h InPlaceDriftHarness) (*v1.NodeClaim, error) {
	nodeClaim, err := h.DriftedNodeClaim(ctx)
	if err != nil {
		return nil, fmt.Errorf("creating a drifted NodeClaim, %w", err)
	}
	status, err := h.CloudProvider().GetDriftStatus(ctx, nodeClaim)
	if err != nil {
		return nil, fmt.Errorf("getting the drift status of the drifted NodeClaim, %w", err)
	}
	if normalized, err := status.Normalize(); err != nil || normalized.Action != cloudprovider.RebootNode {
		return nil, fmt.Errorf("drifted NodeClaim: returned %+v, want RebootNode", status)
	}
	return nodeClaim, nil
}

func expectInProgress(ctx context.Context, cp cloudprovider.CloudProvider, nodeClaim *v1.NodeClaim, stage string) error {
	status, err := cp.GetDriftStatus(ctx, nodeClaim)
	if cloudprovider.IsDriftOperationInProgressError(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("%s: returned a plain error, want a DriftOperationInProgressError, %w", stage, err)
	}
	return fmt.Errorf("%s: returned %+v, want a DriftOperationInProgressError", stage, status)
}

// setRebooting sets the conditions core writes when it commits a drift reboot.
func setRebooting(nodeClaim *v1.NodeClaim) {
	nodeClaim.StatusConditions().SetTrueWithReason(v1.ConditionTypeDisruptionReason, string(v1.DisruptionReasonDrifted), string(v1.DisruptionReasonDrifted))
	nodeClaim.StatusConditions().SetTrueWithReason(v1.ConditionTypeRebooting, v1.RebootReasonIssued, "rebooting to resolve drift")
}

// setReinitialized sets the conditions of a NodeClaim whose reboot succeeded and whose node initialized again. Core
// clears DisruptionReason once the reboot ends.
func setReinitialized(nodeClaim *v1.NodeClaim) {
	_ = nodeClaim.StatusConditions().Clear(v1.ConditionTypeDisruptionReason)
	nodeClaim.StatusConditions().SetFalse(v1.ConditionTypeRebooting, v1.RebootReasonSucceeded, "node rebooted and rejoined the cluster")
	nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeInitialized)
}
