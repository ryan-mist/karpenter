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

package informer_test

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/uuid"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/controllers/state/informer"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/state/topology"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// The informer feed against a real API server: a manager's informers feed an index-mode State, and simulations see
// pods and nodes being added, relabeled, terminated and deleted. Counts are only observable through Simulate.
var _ = Describe("TopologyController", func() {
	var (
		ts       *topology.State
		nodePool *v1.NodePool
		cancel   context.CancelFunc
		spread   = []corev1.TopologySpreadConstraint{{
			TopologyKey: corev1.LabelTopologyZone, MaxSkew: 1, WhenUnsatisfiable: corev1.DoNotSchedule,
			LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "topo"}},
		}}
	)
	BeforeEach(func() {
		cl := state.NewCluster(env.Clock, env.Client, fake.NewCloudProvider())
		ts = topology.NewState(env.Clock, env.Client, cl, topology.WithIndex(true))
		mgr, err := manager.New(env.Config, manager.Options{Metrics: metricsserver.Options{BindAddress: "0"}, HealthProbeBindAddress: "0"})
		Expect(err).ToNot(HaveOccurred())
		Expect(informer.NewTopologyController(ts).Register(ctx, mgr)).To(Succeed())
		Expect(ts.Synced()).To(BeFalse())
		var mgrCtx context.Context
		mgrCtx, cancel = context.WithCancel(ctx)
		go func() {
			defer GinkgoRecover()
			Expect(mgr.Start(mgrCtx)).To(Succeed())
		}()
		Eventually(ts.Synced).WithTimeout(30 * time.Second).Should(BeTrue())
		nodePool = test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Template: v1.NodeClaimTemplate{Spec: v1.NodeClaimTemplateSpec{
			Requirements: []v1.NodeSelectorRequirementWithMinValues{{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"a", "b"}}},
		}}}})
	})
	AfterEach(func() {
		cancel()
		ExpectCleanedUp(ctx, env.Client)
	})
	node := func(name, zone string) *corev1.Node {
		n := test.Node(test.NodeOptions{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{corev1.LabelTopologyZone: zone, corev1.LabelHostname: name}}})
		ExpectApplied(ctx, env.Client, n)
		return n
	}
	pod := func(nodeName string) *corev1.Pod {
		p := test.Pod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "topo"}}, NodeName: nodeName, Phase: corev1.PodRunning})
		ExpectApplied(ctx, env.Client, p)
		return p
	}
	// zones returns the zones a new pod with the spread may go to
	zones := func() []string {
		p := test.Pod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "topo"}, UID: uuid.NewUUID()}, TopologySpreadConstraints: spread})
		sim, err := ts.Simulate(ctx, topology.Input{Pods: []*corev1.Pod{p}, NodePools: []*v1.NodePool{nodePool},
			InstanceTypes: map[string][]*cloudprovider.InstanceType{nodePool.Name: nil}})
		Expect(err).ToNot(HaveOccurred())
		defer sim.Close()
		z, ok := sim.ZoneConstraints(p, scheduling.NewPodRequirements(p))
		Expect(ok).To(BeTrue())
		return sets.List(z)
	}
	It("should follow pod and node events", func() {
		node("node-a", "a")
		nodeB := node("node-b", "b")
		Expect(zones()).To(Equal([]string{"a", "b"}))
		m, ok := FindMetricWithLabelValues("karpenter_topology_state_simulations_total", map[string]string{"source": "index"})
		Expect(ok).To(BeTrue())
		Expect(m.GetCounter().GetValue()).To(BeNumerically(">", 0))

		p := pod("node-a")
		Eventually(zones).Should(Equal([]string{"b"}))
		pod("node-b")
		Eventually(zones).Should(Equal([]string{"a", "b"}))

		// a terminating pod doesn't count
		ExpectDeletionTimestampSet(ctx, env.Client, p)
		Eventually(zones).Should(Equal([]string{"a"}))

		// relabeling node-b moves its pod to zone a
		nodeB.Labels[corev1.LabelTopologyZone] = "a"
		ExpectApplied(ctx, env.Client, nodeB)
		Eventually(zones).Should(Equal([]string{"b"}))

		// deleting the node stops its pods from counting
		ExpectDeleted(ctx, env.Client, nodeB)
		Eventually(zones).Should(Equal([]string{"a", "b"}))
	})
})
