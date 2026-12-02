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

package scheduling

import (
	"errors"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/karpenter/pkg/utils/pod"
)

// TransientCapacityError overrides whether the error it wraps says the pod would have fit with transient capacity (see
// wouldFitIfAvailable); errors.Is/As still see the wrapped error.
type TransientCapacityError struct {
	error
	wouldFit bool
}

func newTransientCapacityError(err error, wouldFit bool) TransientCapacityError {
	return TransientCapacityError{error: err, wouldFit: wouldFit}
}

func (e TransientCapacityError) Unwrap() error             { return e.error }
func (e TransientCapacityError) WouldFitIfAvailable() bool { return e.wouldFit }

// Error is formatted lazily: scheduling errors are usually only inspected, not printed.
func (e TransientCapacityError) Error() string {
	if !e.wouldFit || wouldFitIfAvailable(e.error) {
		return e.error.Error()
	}
	return e.error.Error() + "; would schedule if transiently unavailable offerings were available"
}

// wouldFitIfAvailable reports whether err says the pod would have scheduled to a new NodeClaim, on its last attempt and
// with that attempt's scheduler state, had transient offerings (see TransientAllocatableOfferingsList) been available.
func wouldFitIfAvailable(err error) bool {
	if err == nil {
		return false
	}
	if w, ok := err.(interface{ WouldFitIfAvailable() bool }); ok {
		return w.WouldFitIfAvailable()
	}
	{
		var u interface{ Unwrap() []error }
		var u1 interface{ Unwrap() error }
		switch {
		case errors.As(err, &u):
			return lo.ContainsBy(u.Unwrap(), wouldFitIfAvailable)
		case errors.As(err, &u1):
			return wouldFitIfAvailable(u1.Unwrap())
		}
	}
	return false
}

// NonPendingPodsWouldFitIfAvailable reports whether some non-pending pod failed to schedule and every such pod would have
// scheduled had transient offerings been available (see wouldFitIfAvailable).
func (r Results) NonPendingPodsWouldFitIfAvailable() bool {
	errs := lo.OmitBy(r.PodErrors, func(p *corev1.Pod, _ error) bool { return pod.IsProvisionable(p) })
	return len(errs) != 0 && lo.EveryBy(lo.Values(errs), wouldFitIfAvailable)
}
