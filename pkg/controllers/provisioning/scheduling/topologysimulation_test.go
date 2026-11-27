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

package scheduling_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/state/topology/topologytest"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("Topology Simulation", func() {
	It("should schedule only through the Simulation, and close it when Solve ends", func() {
		nodePool := test.NodePool()
		ExpectApplied(ctx, env.Client, nodePool)
		// With a real topology these pods' hostname anti-affinity would need two NodeClaims.
		labels := map[string]string{"app": "web"}
		pods := test.UnschedulablePods(test.PodOptions{
			ObjectMeta: metav1.ObjectMeta{Labels: labels},
			PodAntiRequirements: []corev1.PodAffinityTerm{{
				TopologyKey:   corev1.LabelHostname,
				LabelSelector: &metav1.LabelSelector{MatchLabels: labels},
			}},
		}, 2)
		sim := &topologytest.Unconstrained{}
		s := scheduling.NewScheduler(ctx, env.Client, []*v1.NodePool{nodePool}, cluster, nil, sim,
			map[string][]*cloudprovider.InstanceType{nodePool.Name: cloudProvider.InstanceTypes}, nil,
			events.NewRecorder(&record.FakeRecorder{}), env.Clock, nil, nil, nil, nil)

		results, err := s.Solve(ctx, pods)
		Expect(err).ToNot(HaveOccurred())
		Expect(results.PodErrors).To(BeEmpty())
		Expect(results.NewNodeClaims).To(HaveLen(1))

		placed := sim.Placed()
		Expect(lo.Map(placed, func(p topologytest.Placement, _ int) *corev1.Pod { return p.Pod })).To(ConsistOf(pods[0], pods[1]))
		for _, p := range placed {
			// New NodeClaims are planned and register their placeholder hostname.
			Expect(p.Target.Planned).To(BeTrue())
			Expect(p.Target.Hostname).To(Equal(placed[0].Target.Hostname))
			Expect(p.Target.Hostname).ToNot(BeEmpty())
		}
		Expect(sim.Closed()).To(BeTrue())
	})
})
