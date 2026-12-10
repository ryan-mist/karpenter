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

package perf

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func lease(holder string, s float64) coordinationv1.Lease {
	return coordinationv1.Lease{Spec: coordinationv1.LeaseSpec{HolderIdentity: &holder, AcquireTime: &metav1.MicroTime{Time: t0.Add(time.Duration(s * float64(time.Second)))}}}
}

var _ = Describe("leader split", func() {
	DescribeTable("splits deletion..synced at the new leader's Lease acquisition", func(leases []coordinationv1.Lease, handoff, startup float64, ok bool) {
		h, s, found := leaderSplit(t0, t0.Add(16*time.Second), leases, "karpenter-b")
		Expect([]any{h, s, found}).To(Equal([]any{handoff, startup, ok}))
	},
		Entry("old leader's shutdown is handoff, the rest startup", []coordinationv1.Lease{lease("kube-scheduler_x", -100), lease("karpenter-b_uuid", 14.5)}, 14.5, 1.5, true),
		Entry("only the exact pod's identity counts", []coordinationv1.Lease{lease("karpenter-bb_uuid", 3), lease("karpenter-a_uuid", 2)}, 0.0, 0.0, false),
		Entry("leader clock behind the suite's", []coordinationv1.Lease{lease("karpenter-b_uuid", -1)}, 0.0, 16.0, true),
		Entry("leader clock ahead of the suite's", []coordinationv1.Lease{lease("karpenter-b_uuid", 17)}, 16.0, 0.0, true),
		Entry("no Lease", nil, 0.0, 0.0, false),
	)
})
