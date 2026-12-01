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
	"fmt"
	"sync"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/uuid"
	clock "k8s.io/utils/clock/testing"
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
	"sigs.k8s.io/karpenter/pkg/state/topology/topologytest"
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
	ts         *topology.State
	nodePool   *v1.NodePool
	webLabels  = map[string]string{"app": "web"}
)

var _ = BeforeEach(func() {
	ctx = options.ToContext(context.Background(), test.Options())
	kubeClient = fakecr.NewClientBuilder().WithIndex(&corev1.Pod{}, "spec.nodeName", func(o client.Object) []string {
		return []string{o.(*corev1.Pod).Spec.NodeName}
	}).Build()
	clk := clock.NewFakeClock(time.Now())
	cluster = state.NewCluster(clk, kubeClient, fake.NewCloudProvider())
	// list mode, or index mode fed from kubeClient before every simulation (KARPENTER_TOPOLOGY_STATE=index)
	ts = topologytest.NewState(ctx, clk, kubeClient, cluster)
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
func boundPod(nodeName string, opts test.PodOptions) *corev1.Pod {
	opts.NodeName = nodeName
	opts.Phase = corev1.PodRunning
	p := pendingPod(opts)
	Expect(kubeClient.Create(ctx, p)).To(Succeed())
	Expect(cluster.UpdatePod(ctx, p)).To(Succeed())
	return p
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
	sim, err := ts.Simulate(ctx, in)
	Expect(err).ToNot(HaveOccurred())
	DeferCleanup(sim.Close)
	return sim
}

func in(key string, values ...string) topology.Target {
	return topology.Target{Requirements: scheduling.NewRequirements(scheduling.NewRequirement(key, corev1.NodeSelectorOpIn, values...))}
}

func planned(t topology.Target) topology.Target {
	t.Planned = true
	return t
}

func domains(reqs scheduling.Requirements, key string) []string {
	return sets.List(sets.New(reqs.Get(key).Values()...))
}

var _ = Describe("Simulate", func() {
	It("should count existing pods and exclude the pods being scheduled", func() {
		node("node-a", "a")
		node("node-b", "b")
		existing := boundPod("node-a", test.PodOptions{})
		p := pendingPod(test.PodOptions{TopologySpreadConstraints: zoneSpread()})

		// a=1, b=0, c=0: a second pod in a is over skew.
		sim := simulate(topology.Input{Pods: []*corev1.Pod{p}})
		_, err := sim.Requirements(p, scheduling.NewPodRequirements(p), in(corev1.LabelTopologyZone, "a"))
		Expect(err).To(MatchError(ContainSubstring("unsatisfiable topology constraint for topology spread")))
		reqs, err := sim.Requirements(p, scheduling.NewPodRequirements(p), in(corev1.LabelTopologyZone, "a", "b"))
		Expect(err).ToNot(HaveOccurred())
		Expect(domains(reqs, corev1.LabelTopologyZone)).To(Equal([]string{"b"}))

		// The existing pod is moving, so it isn't counted.
		sim = simulate(topology.Input{Pods: []*corev1.Pod{p, existing}})
		reqs, err = sim.Requirements(p, scheduling.NewPodRequirements(p), in(corev1.LabelTopologyZone, "a"))
		Expect(err).ToNot(HaveOccurred())
		Expect(domains(reqs, corev1.LabelTopologyZone)).To(Equal([]string{"a"}))
	})
	It("should register the state nodes' hostnames as domains", func() {
		node("node-1", "a")
		boundPod("node-1", test.PodOptions{})
		p := pendingPod(test.PodOptions{PodAntiRequirements: hostnameAntiAffinity()})
		// An in-flight NodeClaim has no Node, so only its registration makes its hostname a known (empty) domain.
		inflight := state.NewNode()
		inflight.NodeClaim = test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: "inflight", Labels: map[string]string{corev1.LabelHostname: "inflight"}}})
		target := in(corev1.LabelHostname, "node-1", "inflight")

		sim := simulate(topology.Input{Pods: []*corev1.Pod{p}})
		_, err := sim.Requirements(p, scheduling.NewPodRequirements(p), target)
		Expect(err).To(MatchError(ContainSubstring("unsatisfiable topology constraint for pod anti-affinity")))

		sim = simulate(topology.Input{Pods: []*corev1.Pod{p}, StateNodes: []*state.StateNode{inflight}})
		reqs, err := sim.Requirements(p, scheduling.NewPodRequirements(p), target)
		Expect(err).ToNot(HaveOccurred())
		Expect(domains(reqs, corev1.LabelHostname)).To(Equal([]string{"inflight"}))
	})
	It("should read existing pods' required anti-affinity from cluster state", func() {
		node("node-1", "a")
		node("node-2", "b")
		existing := boundPod("node-1", test.PodOptions{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "db"}}, PodAntiRequirements: hostnameAntiAffinity()})
		p := pendingPod(test.PodOptions{})

		sim := simulate(topology.Input{Pods: []*corev1.Pod{p}})
		_, err := sim.Requirements(p, scheduling.NewPodRequirements(p), in(corev1.LabelHostname, "node-1"))
		Expect(err).To(HaveOccurred())
		_, err = sim.Requirements(p, scheduling.NewPodRequirements(p), in(corev1.LabelHostname, "node-2"))
		Expect(err).ToNot(HaveOccurred())

		// A moving pod's anti-affinity no longer applies.
		sim = simulate(topology.Input{Pods: []*corev1.Pod{p, existing}})
		_, err = sim.Requirements(p, scheduling.NewPodRequirements(p), in(corev1.LabelHostname, "node-1"))
		Expect(err).ToNot(HaveOccurred())
	})
	It("should ignore preferences when asked to", func() {
		node("node-1", "a")
		boundPod("node-1", test.PodOptions{})
		p := pendingPod(test.PodOptions{PodAntiPreferences: []corev1.WeightedPodAffinityTerm{{Weight: 1, PodAffinityTerm: hostnameAntiAffinity()[0]}}})

		sim := simulate(topology.Input{Pods: []*corev1.Pod{p}})
		_, err := sim.Requirements(p, scheduling.NewPodRequirements(p), in(corev1.LabelHostname, "node-1"))
		Expect(err).To(HaveOccurred())

		sim = simulate(topology.Input{Pods: []*corev1.Pod{p}, IgnorePreferences: true})
		_, err = sim.Requirements(p, scheduling.NewPodRequirements(p), in(corev1.LabelHostname, "node-1"))
		Expect(err).ToNot(HaveOccurred())
	})
	It("should not modify the pods", func() {
		p := pendingPod(test.PodOptions{TopologySpreadConstraints: zoneSpread(), PodAntiRequirements: hostnameAntiAffinity()})
		p.Spec.TopologySpreadConstraints[0].MatchLabelKeys = []string{"app"}
		before := p.DeepCopy()
		sim := simulate(topology.Input{Pods: []*corev1.Pod{p}})
		Expect(sim.Refresh(ctx, p)).To(Succeed())
		Expect(p).To(Equal(before))
	})
	It("should return a nil Simulation when a list fails", func() {
		kubeClient = fakecr.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
			List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
				return errors.New("list failed")
			},
		}).Build()
		ts = topology.NewState(clock.NewFakeClock(time.Now()), kubeClient, cluster)
		p := pendingPod(test.PodOptions{TopologySpreadConstraints: zoneSpread()})
		sim, err := ts.Simulate(ctx, topology.Input{Pods: []*corev1.Pod{p}})
		Expect(err).To(MatchError(ContainSubstring("list failed")))
		Expect(sim).To(BeNil())
	})
})

var _ = Describe("Simulation", func() {
	It("should re-derive a pod's constraints on Refresh", func() {
		node("node-1", "a")
		boundPod("node-1", test.PodOptions{})
		p := pendingPod(test.PodOptions{PodAntiPreferences: []corev1.WeightedPodAffinityTerm{{Weight: 1, PodAffinityTerm: hostnameAntiAffinity()[0]}}})
		sim := simulate(topology.Input{Pods: []*corev1.Pod{p}})
		_, err := sim.Requirements(p, scheduling.NewPodRequirements(p), in(corev1.LabelHostname, "node-1"))
		Expect(err).To(HaveOccurred())

		relaxed := p.DeepCopy()
		relaxed.Spec.Affinity.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution = nil
		Expect(sim.Refresh(ctx, relaxed)).To(Succeed())
		_, err = sim.Requirements(relaxed, scheduling.NewPodRequirements(relaxed), in(corev1.LabelHostname, "node-1"))
		Expect(err).ToNot(HaveOccurred())

		Expect(sim.Refresh(ctx, p)).To(Succeed())
		_, err = sim.Requirements(p, scheduling.NewPodRequirements(p), in(corev1.LabelHostname, "node-1"))
		Expect(err).To(HaveOccurred())
	})
	It("should count placed pods in later answers", func() {
		a := pendingPod(test.PodOptions{PodAntiRequirements: hostnameAntiAffinity()})
		b := pendingPod(test.PodOptions{PodAntiRequirements: hostnameAntiAffinity()})
		sim := simulate(topology.Input{Pods: []*corev1.Pod{a, b}})
		target := planned(in(corev1.LabelHostname, "new-1"))
		_, err := sim.Requirements(b, scheduling.NewPodRequirements(b), target)
		Expect(err).ToNot(HaveOccurred())

		target.Hostname = "new-1"
		sim.Place(a, target)
		_, err = sim.Requirements(b, scheduling.NewPodRequirements(b), planned(in(corev1.LabelHostname, "new-1")))
		Expect(err).To(HaveOccurred())
		_, err = sim.Requirements(b, scheduling.NewPodRequirements(b), planned(in(corev1.LabelHostname, "new-2")))
		Expect(err).ToNot(HaveOccurred())
	})
	DescribeTable("should register Target.Hostname as a domain on Place",
		func(hostname string, registered bool) {
			node("node-1", "a")
			boundPod("node-1", test.PodOptions{})
			p := pendingPod(test.PodOptions{PodAntiRequirements: hostnameAntiAffinity()})
			other := pendingPod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "other"}}})
			sim := simulate(topology.Input{Pods: []*corev1.Pod{p, other}})

			// other isn't selected by p's anti-affinity, so placing it only adds new-1 as an empty hostname domain.
			target := planned(in(corev1.LabelHostname, "new-1"))
			target.Hostname = hostname
			sim.Place(other, target)
			reqs, err := sim.Requirements(p, scheduling.NewPodRequirements(p), in(corev1.LabelHostname, "node-1", "new-1"))
			if registered {
				Expect(err).ToNot(HaveOccurred())
				Expect(domains(reqs, corev1.LabelHostname)).To(Equal([]string{"new-1"}))
			} else {
				Expect(err).To(HaveOccurred())
			}
		},
		Entry("with a hostname", "new-1", true),
		Entry("without a hostname", "", false),
	)
	// Planned is forwarded as scheduling.AllowUndefinedWellKnownLabels, exactly as the scheduler passed it before, but the
	// engine's node filter drops compatibility options (TopologyNodeFilter.Matches), so today it changes nothing. This
	// pins that behavior; fixing it is a behavior change for its own PR.
	DescribeTable("should treat planned and existing targets alike in node filters",
		func(isPlanned bool) {
			// The spread counts only nodes that match the pods' node selector, and the target leaves the instance
			// type undefined.
			opts := test.PodOptions{TopologySpreadConstraints: zoneSpread(), NodeSelector: map[string]string{corev1.LabelInstanceTypeStable: "small"}}
			first, second := pendingPod(opts), pendingPod(opts)
			sim := simulate(topology.Input{Pods: []*corev1.Pod{first, second}})
			target := in(corev1.LabelTopologyZone, "a")
			target.Planned = isPlanned
			sim.Place(first, target)
			// Had the first pod counted in a, a second one there would be over skew.
			_, err := sim.Requirements(second, scheduling.NewPodRequirements(second), in(corev1.LabelTopologyZone, "a"))
			Expect(err).ToNot(HaveOccurred())
		},
		Entry("planned", true),
		Entry("existing", false),
	)
	It("should not modify the target's requirements", func() {
		p := pendingPod(test.PodOptions{TopologySpreadConstraints: zoneSpread()})
		sim := simulate(topology.Input{Pods: []*corev1.Pod{p}})
		target := in(corev1.LabelTopologyZone, "a", "b", "c")
		before := target.Requirements.String()
		reqs, err := sim.Requirements(p, scheduling.NewPodRequirements(p), target)
		Expect(err).ToNot(HaveOccurred())
		Expect(target.Requirements.String()).To(Equal(before))
		Expect(reqs.Get(corev1.LabelTopologyZone).Len()).To(Equal(1))
	})
	It("should answer Requirements and ZoneConstraints concurrently", func() {
		node("node-a", "a")
		boundPod("node-a", test.PodOptions{})
		pods := make([]*corev1.Pod, 8)
		for i := range pods {
			pods[i] = pendingPod(test.PodOptions{TopologySpreadConstraints: zoneSpread()})
		}
		sim := simulate(topology.Input{Pods: pods})
		var wg sync.WaitGroup
		for i := range 32 {
			wg.Go(func() {
				defer GinkgoRecover()
				p := pods[i%len(pods)]
				reqs, err := sim.Requirements(p, scheduling.NewPodRequirements(p), in(corev1.LabelTopologyZone, "a", "b", "c"))
				Expect(err).ToNot(HaveOccurred())
				Expect(domains(reqs, corev1.LabelTopologyZone)).To(Or(Equal([]string{"b"}), Equal([]string{"c"})))
				zones, ok := sim.ZoneConstraints(p, scheduling.NewPodRequirements(p))
				Expect(ok).To(BeTrue())
				Expect(sets.List(zones)).To(Equal([]string{"b", "c"}))
			})
		}
		wg.Wait()
	})
	It("should return no zone constraints for a pod without zonal constraints", func() {
		p := pendingPod(test.PodOptions{PodAntiRequirements: hostnameAntiAffinity()})
		sim := simulate(topology.Input{Pods: []*corev1.Pod{p}})
		zones, ok := sim.ZoneConstraints(p, scheduling.NewPodRequirements(p))
		Expect(ok).To(BeTrue())
		Expect(zones).To(BeNil())
	})
	It("should ignore calls after Close", func() {
		node("node-1", "a")
		boundPod("node-1", test.PodOptions{})
		p := pendingPod(test.PodOptions{TopologySpreadConstraints: zoneSpread(), PodAntiRequirements: hostnameAntiAffinity()})
		sim, err := ts.Simulate(ctx, topology.Input{Pods: []*corev1.Pod{p}, NodePools: []*v1.NodePool{nodePool},
			InstanceTypes: map[string][]*cloudprovider.InstanceType{nodePool.Name: nil}})
		Expect(err).ToNot(HaveOccurred())
		sim.Close()
		sim.Close() // idempotent

		Expect(sim.Refresh(ctx, p)).To(Succeed())
		sim.Place(p, planned(in(corev1.LabelHostname, "new-1")))
		_, err = sim.Requirements(p, scheduling.NewPodRequirements(p), in(corev1.LabelHostname, "node-2"))
		Expect(err).To(MatchError(ContainSubstring("topology simulation is closed")))
		zones, ok := sim.ZoneConstraints(p, scheduling.NewPodRequirements(p))
		Expect(ok).To(BeTrue())
		Expect(zones).To(BeNil())
	})
	It("should keep returned errors renderable after Close", func() {
		node("node-1", "a")
		boundPod("node-1", test.PodOptions{})
		p := pendingPod(test.PodOptions{PodAntiRequirements: hostnameAntiAffinity()})
		sim, err := ts.Simulate(ctx, topology.Input{Pods: []*corev1.Pod{p}})
		Expect(err).ToNot(HaveOccurred())
		_, err = sim.Requirements(p, scheduling.NewPodRequirements(p), in(corev1.LabelHostname, "node-1"))
		Expect(err).To(HaveOccurred())
		sim.Close()
		Expect(err.Error()).To(ContainSubstring("unsatisfiable topology constraint for pod anti-affinity"))
	})
})

var _ = Describe("topologytest.Unconstrained", func() {
	It("should allow every target and record placements", func() {
		var sim topologytest.Unconstrained
		p := pendingPod(test.PodOptions{PodAntiRequirements: hostnameAntiAffinity()})
		target := in(corev1.LabelHostname, "node-1")
		reqs, err := sim.Requirements(p, scheduling.NewPodRequirements(p), target)
		Expect(err).ToNot(HaveOccurred())
		reqs.Add(scheduling.NewRequirement(corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, "a"))
		Expect(target.Requirements.Has(corev1.LabelTopologyZone)).To(BeFalse(), "returned requirements must be a copy")

		for i := range 3 {
			sim.Place(p, topology.Target{Hostname: fmt.Sprint(i)})
		}
		Expect(sim.Placed()).To(HaveLen(3))
		Expect(sim.Placed()[2].Target.Hostname).To(Equal("2"))
		zones, ok := sim.ZoneConstraints(p, nil)
		Expect(ok).To(BeTrue())
		Expect(zones).To(BeNil())
		Expect(sim.Closed()).To(BeFalse())
		sim.Close()
		Expect(sim.Closed()).To(BeTrue())
	})
})
