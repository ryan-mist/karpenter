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

package disruption_test

import (
	"fmt"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// These specs pin how terminate-first drift of a node on a full reservation treats transiently unavailable (e.g. ICE'd)
// on-demand/spot offerings: it waits iff every reschedulable pod would have scheduled had they been available.
var _ = Describe("TerminateFirstDrift/TransientCapacity", func() {
	const blocked = disruption.Decision("")
	var reservationID, zone string
	var nodePool *v1.NodePool
	var nodeClaim *v1.NodeClaim
	var node *corev1.Node
	var driftController *disruption.Controller

	// sibling returns the fake instance type with the same shape as it, offered in otherZone.
	sibling := func(it *cloudprovider.InstanceType, otherZone string) *cloudprovider.InstanceType {
		name := strings.Replace(it.Name, it.Offerings[0].Zone(), otherZone, 1)
		s, ok := lo.Find(cloudProvider.InstanceTypes, func(i *cloudprovider.InstanceType) bool { return i.Name == name })
		Expect(ok).To(BeTrue(), name)
		return s
	}
	otherZones := func() []string {
		return lo.Filter([]string{"test-zone-1", "test-zone-2", "test-zone-3"}, func(z string, _ int) bool { return z != zone })
	}
	// makeUnavailable marks the instance type's offerings transiently unavailable (or, if !compatible, never launchable).
	makeUnavailable := func(it *cloudprovider.InstanceType, compatible bool) {
		for _, o := range it.Offerings {
			if o.CapacityType() != v1.CapacityTypeReserved {
				o.Available, o.Compatible = false, compatible
			}
		}
	}
	nodePoolFor := func(weight int32, instanceTypes []string, capacityTypes ...string) *v1.NodePool {
		return test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{
			Weight:     new(weight),
			Disruption: v1.Disruption{ConsolidateAfter: v1.MustParseNillableDuration("1h"), Budgets: []v1.Budget{{Nodes: "100%"}}},
			Template: v1.NodeClaimTemplate{Spec: v1.NodeClaimTemplateSpec{Requirements: []v1.NodeSelectorRequirementWithMinValues{
				{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: instanceTypes},
				{Key: v1.CapacityTypeLabelKey, Operator: corev1.NodeSelectorOpIn, Values: capacityTypes},
			}}},
		}})
	}
	// setup adds a full reservation to mostExpensiveInstance and a drifted candidate holding a slot in it, in a NodePool
	// permitting instanceTypes and capacityTypes.
	setup := func(instanceTypes []string, capacityTypes ...string) {
		reservationID = "r-" + mostExpensiveInstance.Name
		mostExpensiveInstance.Requirements.Add(scheduling.NewRequirement(cloudprovider.ReservationIDLabel, corev1.NodeSelectorOpIn, reservationID))
		mostExpensiveInstance.Requirements.Get(v1.CapacityTypeLabelKey).Insert(v1.CapacityTypeReserved)
		mostExpensiveInstance.Offerings = append(mostExpensiveInstance.Offerings, &cloudprovider.Offering{
			Price: mostExpensiveOffering.Price / 1_000_000.0, Available: true, Compatible: true, ReservationCapacity: 0,
			Requirements: scheduling.NewLabelRequirements(map[string]string{
				v1.CapacityTypeLabelKey:          v1.CapacityTypeReserved,
				corev1.LabelTopologyZone:         zone,
				cloudprovider.ReservationIDLabel: reservationID,
			}),
		})
		ExpectSingletonReconciled(ctx, pricingController)
		nodePool = nodePoolFor(100, instanceTypes, capacityTypes...)
		nodeClaim, node = test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:              nodePool.Name,
				corev1.LabelInstanceTypeStable:   mostExpensiveInstance.Name,
				v1.CapacityTypeLabelKey:          v1.CapacityTypeReserved,
				corev1.LabelTopologyZone:         zone,
				cloudprovider.ReservationIDLabel: reservationID,
			}},
			Status: v1.NodeClaimStatus{
				ProviderID:  test.RandomProviderID(),
				Allocatable: map[corev1.ResourceName]resource.Quantity{corev1.ResourceCPU: resource.MustParse("64"), corev1.ResourcePods: resource.MustParse("100")},
			},
		})
		nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeDrifted)
		ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
		ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(ctx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})
	}
	bindPod := func(opts test.PodOptions, mutate ...func(*corev1.Pod)) {
		rs := test.ReplicaSet()
		ExpectApplied(ctx, env.Client, rs)
		Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(rs), rs)).To(Succeed())
		opts.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: new(true), BlockOwnerDeletion: new(true)}}
		pod := test.Pod(opts)
		for _, m := range mutate {
			m(pod)
		}
		ExpectApplied(ctx, env.Client, pod)
		ExpectManualBinding(ctx, env.Client, pod, node)
	}
	// decide reconciles drift and returns the command's decision, or blocked if the candidate was reported Blocked.
	decide := func() disruption.Decision {
		GinkgoHelper()
		ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))
		recorder.Reset()
		ExpectSingletonReconciled(ctx, driftController)
		cmds := queue.GetCommands()
		if len(cmds) == 0 {
			Expect(recorder.Calls(events.DisruptionBlocked)).To(BeNumerically(">", 0))
			return blocked
		}
		Expect(cmds).To(HaveLen(1))
		return cmds[0].Decision()
	}
	// recoverCapacity makes the instance type's on-demand/spot offerings Available again. The provider returns fresh instance
	// types when capacity comes back, so replace it with a copy (InstanceType caches its available offerings).
	recoverCapacity := func(it *cloudprovider.InstanceType) {
		recovered := it.DeepCopy()
		for _, o := range recovered.Offerings {
			if o.CapacityType() != v1.CapacityTypeReserved {
				o.Available = true
			}
		}
		cloudProvider.InstanceTypes = lo.Map(cloudProvider.InstanceTypes, func(i *cloudprovider.InstanceType, _ int) *cloudprovider.InstanceType {
			return lo.Ternary(i.Name == recovered.Name, recovered, i)
		})
		ExpectSingletonReconciled(ctx, pricingController)
	}
	appLabels := func(app string) metav1.ObjectMeta { return metav1.ObjectMeta{Labels: map[string]string{"app": app}} }
	hostnameAffinityTo := func(app string) []corev1.PodAffinityTerm {
		return []corev1.PodAffinityTerm{{TopologyKey: corev1.LabelHostname, LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": app}}}}
	}
	reservedOnly := map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeReserved}

	BeforeEach(func() {
		ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{TerminateFirstDrift: new(true), ReservedCapacity: new(true)}}))
		zone = mostExpensiveOffering.Zone()
		driftController = disruption.NewController(ctx, env.Clock, env.Client, prov, cloudProvider, recorder, cluster, queue, clusterCost,
			disruption.WithMethods(disruption.NewDrift(env.Client, cluster, prov, recorder, env.Clock, nodePoolBackoff)))
	})

	DescribeTable("an on-demand fallback in another NodePool",
		func(available bool, want disruption.Decision) {
			if !available {
				makeUnavailable(mostExpensiveInstance, true)
			}
			setup([]string{mostExpensiveInstance.Name}, v1.CapacityTypeReserved)
			ExpectApplied(ctx, env.Client, nodePoolFor(1, []string{mostExpensiveInstance.Name}, v1.CapacityTypeOnDemand))
			bindPod(test.PodOptions{})
			Expect(decide()).To(Equal(want))
		},
		Entry("waits when it's transiently unavailable", false, blocked),
		Entry("replaces first when it's available", true, disruption.ReplaceDecision),
	)
	DescribeTable("a transiently unavailable on-demand instance type too small for the pod",
		func(compatible bool) {
			makeUnavailable(mostExpensiveInstance, false)
			makeUnavailable(leastExpensiveInstance, compatible)
			setup([]string{mostExpensiveInstance.Name, leastExpensiveInstance.Name}, v1.CapacityTypeReserved, v1.CapacityTypeOnDemand)
			bindPod(test.PodOptions{ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("20")}}})
			Expect(decide()).To(Equal(disruption.TerminateFirstDecision))
		},
		Entry("terminates first when it's transiently unavailable", true),
		Entry("terminates first when it's not Compatible", false),
	)
	It("terminates first when the transiently unavailable on-demand is only in a zone the pod's volume excludes", func() {
		makeUnavailable(mostExpensiveInstance, false)
		sib := sibling(mostExpensiveInstance, otherZones()[0])
		makeUnavailable(sib, true)
		setup([]string{mostExpensiveInstance.Name, sib.Name}, v1.CapacityTypeReserved, v1.CapacityTypeOnDemand)
		sc := test.StorageClass(test.StorageClassOptions{Zones: []string{zone}})
		pv := test.PersistentVolume(test.PersistentVolumeOptions{Zones: []string{zone}, StorageClassName: sc.Name})
		pvc := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{VolumeName: pv.Name, StorageClassName: &sc.Name})
		ExpectApplied(ctx, env.Client, sc, pv, pvc)
		bindPod(test.PodOptions{PersistentVolumeClaims: []string{pvc.Name}})
		Expect(decide()).To(Equal(disruption.TerminateFirstDecision))
	})
	DescribeTable("OR'd required node affinity terms",
		func(first, second string) {
			makeUnavailable(mostExpensiveInstance, true)
			setup([]string{mostExpensiveInstance.Name}, v1.CapacityTypeReserved, v1.CapacityTypeOnDemand)
			bindPod(test.PodOptions{}, func(p *corev1.Pod) {
				p.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{
					{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: v1.CapacityTypeLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{first}}}},
					{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: v1.CapacityTypeLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{second}}}},
				}}}}
			})
			Expect(decide()).To(Equal(blocked))
		},
		Entry("waits when the reserved term is first", v1.CapacityTypeReserved, v1.CapacityTypeOnDemand),
		Entry("waits when the on-demand term is first", v1.CapacityTypeOnDemand, v1.CapacityTypeReserved),
	)
	It("waits when the pods need different transiently unavailable instance types", func() {
		makeUnavailable(mostExpensiveInstance, false)
		others := otherZones()
		x, y := sibling(mostExpensiveInstance, others[0]), sibling(mostExpensiveInstance, others[1])
		makeUnavailable(x, true)
		makeUnavailable(y, true)
		setup([]string{mostExpensiveInstance.Name, x.Name, y.Name}, v1.CapacityTypeReserved, v1.CapacityTypeOnDemand)
		for _, it := range []string{x.Name, y.Name} {
			bindPod(test.PodOptions{NodeRequirements: []corev1.NodeSelectorRequirement{{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: []string{mostExpensiveInstance.Name, it}}}})
		}
		Expect(decide()).To(Equal(blocked))
	})
	It("terminates first when one pod would fit the transiently unavailable on-demand but another can only use the reservation", func() {
		makeUnavailable(mostExpensiveInstance, true)
		setup([]string{mostExpensiveInstance.Name}, v1.CapacityTypeReserved, v1.CapacityTypeOnDemand)
		bindPod(test.PodOptions{})
		bindPod(test.PodOptions{NodeSelector: reservedOnly})
		Expect(decide()).To(Equal(disruption.TerminateFirstDecision))
	})
	It("waits while the on-demand fallback is transiently unavailable, then replaces first once it's available", func() {
		makeUnavailable(mostExpensiveInstance, true)
		setup([]string{mostExpensiveInstance.Name}, v1.CapacityTypeReserved, v1.CapacityTypeOnDemand)
		bindPod(test.PodOptions{})
		Expect(decide()).To(Equal(blocked))

		recoverCapacity(mostExpensiveInstance)
		Expect(decide()).To(Equal(disruption.ReplaceDecision))
		cmd := queue.GetCommands()[0]
		Expect(cmd.Replacements).To(HaveLen(1))
		reqs := scheduling.NewNodeSelectorRequirementsWithMinValues(cmd.Replacements[0].ToNodeClaim().Spec.Requirements...)
		Expect(reqs.Get(v1.CapacityTypeLabelKey).Values()).To(ConsistOf(v1.CapacityTypeOnDemand))
	})
	Context("Pod affinity", func() {
		// Known false negative: the follower isn't reported as waiting on on-demand capacity, so terminate-first goes
		// ahead (its strict re-simulation places both pods on the freed reservation slot) instead of waiting.
		It("terminates first when a pod's required pod affinity targets a pod that would fit the transiently unavailable on-demand", func() {
			makeUnavailable(mostExpensiveInstance, true)
			setup([]string{mostExpensiveInstance.Name}, v1.CapacityTypeReserved, v1.CapacityTypeOnDemand)
			bindPod(test.PodOptions{ObjectMeta: appLabels("t")})
			bindPod(test.PodOptions{PodRequirements: hostnameAffinityTo("t")})
			Expect(decide()).To(Equal(disruption.TerminateFirstDecision))
		})
		// The follower must run on reserved capacity, so it can't follow its target onto on-demand: waiting for on-demand
		// only delays the same terminate-first decision.
		DescribeTable("terminates first when a pod's required pod affinity targets a pod it couldn't follow onto on-demand",
			func(onDemandAvailable bool) {
				if !onDemandAvailable {
					makeUnavailable(mostExpensiveInstance, true)
				}
				setup([]string{mostExpensiveInstance.Name}, v1.CapacityTypeReserved, v1.CapacityTypeOnDemand)
				bindPod(test.PodOptions{ObjectMeta: appLabels("t")})
				bindPod(test.PodOptions{PodRequirements: hostnameAffinityTo("t"), NodeSelector: reservedOnly})
				Expect(decide()).To(Equal(disruption.TerminateFirstDecision))
			},
			Entry("on-demand transiently unavailable", false),
			Entry("on-demand available", true),
		)
	})
	Context("Instance type errors", func() {
		It("terminates first when another NodePool's instance types can't be resolved", func() {
			setup([]string{mostExpensiveInstance.Name}, v1.CapacityTypeReserved)
			od := nodePoolFor(1, []string{mostExpensiveInstance.Name}, v1.CapacityTypeOnDemand)
			ExpectApplied(ctx, env.Client, od)
			cloudProvider.ErrorsForNodePool[od.Name] = fmt.Errorf("unable to resolve instance types")
			bindPod(test.PodOptions{})
			Expect(decide()).To(Equal(disruption.TerminateFirstDecision))
		})
		It("doesn't disrupt a candidate whose NodePool's instance types can't be resolved", func() {
			makeUnavailable(mostExpensiveInstance, true)
			setup([]string{mostExpensiveInstance.Name}, v1.CapacityTypeReserved, v1.CapacityTypeOnDemand)
			cloudProvider.ErrorsForNodePool[nodePool.Name] = fmt.Errorf("unable to resolve instance types")
			bindPod(test.PodOptions{})
			ExpectReconcileSucceeded(ctx, nodeStateController, client.ObjectKeyFromObject(node))
			ExpectSingletonReconciled(ctx, driftController)
			Expect(queue.GetCommands()).To(BeEmpty())
		})
	})
	// Pass 1 doesn't report the pod (see the scheduler's Strict minValues false negative), but terminate-first's strict
	// re-simulation fails the same minValues, so the candidate is blocked either way.
	It("doesn't terminate first when the NodePool's available instance types alone don't meet Strict minValues", func() {
		sib := sibling(mostExpensiveInstance, otherZones()[0])
		makeUnavailable(sib, true)
		setup([]string{mostExpensiveInstance.Name, sib.Name}, v1.CapacityTypeReserved, v1.CapacityTypeOnDemand)
		nodePool.Spec.Template.Spec.Requirements[0].MinValues = new(2)
		ExpectApplied(ctx, env.Client, nodePool)
		bindPod(test.PodOptions{})
		Expect(decide()).To(Equal(blocked))
	})
	It("doesn't terminate first when another pod can't schedule for a reason unrelated to capacity", func() {
		makeUnavailable(mostExpensiveInstance, true)
		setup([]string{mostExpensiveInstance.Name}, v1.CapacityTypeReserved, v1.CapacityTypeOnDemand)
		bindPod(test.PodOptions{})
		bindPod(test.PodOptions{NodeSelector: map[string]string{"example.com/unsatisfiable": "true"}})
		Expect(decide()).To(Equal(blocked))
	})
})
