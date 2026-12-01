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

package topology_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/uuid"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	fakecr "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/state/topology"
	"sigs.k8s.io/karpenter/pkg/test"
)

func TestTopology(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Topology State")
}

var (
	ctx        context.Context
	kubeClient client.Client
	cluster    *state.Cluster
	nodePool   *v1.NodePool
	webLabels  = map[string]string{"app": "web"}
)

var _ = BeforeEach(func() {
	ctx = options.ToContext(context.Background(), test.Options())
	kubeClient = fakecr.NewClientBuilder().WithIndex(&corev1.Pod{}, "spec.nodeName", func(o client.Object) []string {
		return []string{o.(*corev1.Pod).Spec.NodeName}
	}).Build()
	cluster = state.NewCluster(&clocktesting.FakeClock{}, kubeClient, fake.NewCloudProvider())
	nodePool = test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Template: v1.NodeClaimTemplate{Spec: v1.NodeClaimTemplateSpec{
		Requirements: []v1.NodeSelectorRequirementWithMinValues{{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"a", "b", "c"}}},
	}}}})
})

// node creates a node in zone and registers it with cluster state.
func node(name, zone string) {
	n := test.Node(test.NodeOptions{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{
		corev1.LabelHostname:     name,
		corev1.LabelTopologyZone: zone,
	}}})
	n.Namespace = "" // nodes are cluster-scoped; the fake client would otherwise store it namespaced
	Expect(kubeClient.Create(ctx, n)).To(Succeed())
	Expect(cluster.UpdateNode(ctx, n)).To(Succeed())
}

// boundPod creates a running pod on the node and registers it with cluster state.
func boundPod(nodeName string, opts test.PodOptions) {
	opts.NodeName = nodeName
	opts.Phase = corev1.PodRunning
	p := pendingPod(opts)
	Expect(kubeClient.Create(ctx, p)).To(Succeed())
	Expect(cluster.UpdatePod(ctx, p)).To(Succeed())
}

// pendingPod returns a pod to schedule, labeled app=web unless opts set labels.
func pendingPod(opts test.PodOptions) *corev1.Pod {
	opts.UID = uuid.NewUUID()
	if opts.Labels == nil {
		opts.Labels = webLabels
	}
	return test.Pod(opts)
}

func zoneSpread() []corev1.TopologySpreadConstraint {
	return []corev1.TopologySpreadConstraint{{
		TopologyKey: corev1.LabelTopologyZone, MaxSkew: 1, WhenUnsatisfiable: corev1.DoNotSchedule,
		LabelSelector: &metav1.LabelSelector{MatchLabels: webLabels},
	}}
}

func hostnameAntiAffinity() []corev1.PodAffinityTerm {
	return []corev1.PodAffinityTerm{{TopologyKey: corev1.LabelHostname, LabelSelector: &metav1.LabelSelector{MatchLabels: webLabels}}}
}

func simulate(in topology.Input) topology.Simulation {
	if in.NodePools == nil {
		in.NodePools = []*v1.NodePool{nodePool}
		in.InstanceTypes = map[string][]*cloudprovider.InstanceType{nodePool.Name: nil}
	}
	sim, err := topology.Simulate(ctx, kubeClient, cluster, in)
	Expect(err).ToNot(HaveOccurred())
	return sim
}

func in(key string, values ...string) topology.Target {
	return topology.Target{Requirements: scheduling.NewRequirements(scheduling.NewRequirement(key, corev1.NodeSelectorOpIn, values...))}
}

func domains(reqs scheduling.Requirements, key string) []string {
	return sets.List(sets.New(reqs.Get(key).Values()...))
}

var _ = Describe("Simulate", func() {
	It("should not modify the pods", func() {
		p := pendingPod(test.PodOptions{TopologySpreadConstraints: zoneSpread(), PodAntiRequirements: hostnameAntiAffinity()})
		p.Spec.TopologySpreadConstraints[0].MatchLabelKeys = []string{"app"}
		before := p.DeepCopy()
		sim := simulate(topology.Input{PodsToSchedule: []*corev1.Pod{p}})
		Expect(sim.Update(ctx, p)).To(Succeed())
		Expect(p).To(Equal(before))
	})
	It("should return a nil Simulation when a list fails", func() {
		kubeClient = fakecr.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
			List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
				return errors.New("list failed")
			},
		}).Build()
		p := pendingPod(test.PodOptions{TopologySpreadConstraints: zoneSpread()})
		sim, err := topology.Simulate(ctx, kubeClient, cluster, topology.Input{PodsToSchedule: []*corev1.Pod{p}})
		Expect(err).To(MatchError(ContainSubstring("list failed")))
		Expect(sim).To(BeNil())
	})
})

var _ = Describe("Simulation", func() {
	DescribeTable("should add a registered domain as an empty domain",
		func(register bool) {
			node("node-1", "a")
			boundPod("node-1", test.PodOptions{})
			p := pendingPod(test.PodOptions{PodAntiRequirements: hostnameAntiAffinity()})
			sim := simulate(topology.Input{PodsToSchedule: []*corev1.Pod{p}})
			// new-1 has no pods, so only registering it makes it a known, empty hostname domain.
			if register {
				sim.Register(corev1.LabelHostname, "new-1")
			}
			reqs, err := sim.AddRequirements(p, scheduling.NewPodRequirements(p), in(corev1.LabelHostname, "node-1", "new-1"))
			if register {
				Expect(err).ToNot(HaveOccurred())
				Expect(domains(reqs, corev1.LabelHostname)).To(Equal([]string{"new-1"}))
			} else {
				Expect(err).To(MatchError(ContainSubstring("unsatisfiable topology constraint for pod anti-affinity")))
			}
		},
		Entry("registered", true),
		Entry("not registered", false),
	)
	It("should not modify the target's requirements", func() {
		p := pendingPod(test.PodOptions{TopologySpreadConstraints: zoneSpread()})
		sim := simulate(topology.Input{PodsToSchedule: []*corev1.Pod{p}})
		target := in(corev1.LabelTopologyZone, "a", "b", "c")
		before := target.Requirements.String()
		reqs, err := sim.AddRequirements(p, scheduling.NewPodRequirements(p), target)
		Expect(err).ToNot(HaveOccurred())
		Expect(target.Requirements.String()).To(Equal(before))
		Expect(reqs.Get(corev1.LabelTopologyZone).Len()).To(Equal(1))
	})
	It("should answer AddRequirements concurrently", func() {
		node("node-a", "a")
		boundPod("node-a", test.PodOptions{})
		pods := make([]*corev1.Pod, 8)
		for i := range pods {
			pods[i] = pendingPod(test.PodOptions{TopologySpreadConstraints: zoneSpread()})
		}
		sim := simulate(topology.Input{PodsToSchedule: pods})
		var wg sync.WaitGroup
		for i := range 32 {
			wg.Go(func() {
				defer GinkgoRecover()
				p := pods[i%len(pods)]
				reqs, err := sim.AddRequirements(p, scheduling.NewPodRequirements(p), in(corev1.LabelTopologyZone, "a", "b", "c"))
				Expect(err).ToNot(HaveOccurred())
				Expect(domains(reqs, corev1.LabelTopologyZone)).To(Or(Equal([]string{"b"}), Equal([]string{"c"})))
			})
		}
		wg.Wait()
	})
})
