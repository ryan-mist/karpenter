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
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/tools/record"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/dynamicresources/deviceallocation"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	pscheduling "sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/state/virtualpods"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/test/v1alpha1"
)

// These specs pin TrackTransientCapacity: a failing pod's error reports whether the pod would have scheduled had the
// transiently unavailable offerings (Compatible, !Available, non-reserved, in one of the instance type's zones) been
// available. Where it's meaningful, the answer is checked against a what-if re-simulation with those offerings Available.
var _ = Describe("TrackTransientCapacity", func() {
	const z1, z2 = "test-zone-1", "test-zone-2"
	type offering struct {
		capacityType, zone  string
		available           bool
		incompatible        bool
		reservationCapacity int
	}
	// instanceType builds a fake instance type with the given offerings. Offerings are constructed Available, so the
	// fake derives zone/capacity-type requirements from all of them (as a provider would, independent of availability),
	// and then marked unavailable/incompatible.
	instanceType := func(name, cpu string, offerings []offering) *cloudprovider.InstanceType {
		ofs := lo.Map(offerings, func(o offering, _ int) cloudprovider.Offering {
			labels := map[string]string{v1.CapacityTypeLabelKey: o.capacityType, corev1.LabelTopologyZone: o.zone}
			if o.capacityType == v1.CapacityTypeReserved {
				labels[v1alpha1.LabelReservationID] = "r-" + name
			}
			return cloudprovider.Offering{Available: true, Compatible: true, Price: 1, ReservationCapacity: o.reservationCapacity, Requirements: pscheduling.NewLabelRequirements(labels)}
		})
		it := fake.NewInstanceType(name,
			fake.WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse("64Gi"), corev1.ResourcePods: resource.MustParse("100")}),
			fake.WithOfferings(ofs...),
		)
		for i, o := range offerings {
			it.Offerings[i].Available, it.Offerings[i].Compatible = o.available, !o.incompatible
			if o.capacityType == v1.CapacityTypeReserved {
				it.Requirements.Add(pscheduling.NewRequirement(v1alpha1.LabelReservationID, corev1.NodeSelectorOpIn, "r-"+name))
			}
		}
		return it
	}
	reservedFull := offering{capacityType: v1.CapacityTypeReserved, zone: z1, available: true}
	odTransient := offering{capacityType: v1.CapacityTypeOnDemand, zone: z1}
	odAvailable := offering{capacityType: v1.CapacityTypeOnDemand, zone: z1, available: true}
	nodePool := func(name string, weight int32, capacityTypes []string, instanceTypes ...string) *v1.NodePool {
		np := test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Weight: new(weight), Template: v1.NodeClaimTemplate{Spec: v1.NodeClaimTemplateSpec{
			Requirements: []v1.NodeSelectorRequirementWithMinValues{
				{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: instanceTypes},
				{Key: v1.CapacityTypeLabelKey, Operator: corev1.NodeSelectorOpIn, Values: capacityTypes},
			},
		}}}})
		np.Name = name
		return np
	}
	reservedAndOD := []string{v1.CapacityTypeReserved, v1.CapacityTypeOnDemand}
	onDemand := []string{v1.CapacityTypeOnDemand}
	pod := func(name, cpu string, o test.PodOptions) *corev1.Pod {
		o.ResourceRequirements = corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)}}
		p := test.UnschedulablePod(o)
		p.Name, p.UID = name, types.UID(name)
		return p
	}
	withApp := func(app string, o test.PodOptions) test.PodOptions {
		o.ObjectMeta = metav1.ObjectMeta{Labels: map[string]string{"app": app}}
		return o
	}
	hostnameAffinityTo := func(app string) []corev1.PodAffinityTerm {
		return []corev1.PodAffinityTerm{{TopologyKey: corev1.LabelHostname, LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": app}}}}
	}
	solveWith := func(p *provisioning.Provisioner, pods []*corev1.Pod, opts ...scheduling.Options) scheduling.Results {
		GinkgoHelper()
		pods = lo.Map(pods, func(p *corev1.Pod, _ int) *corev1.Pod { return p.DeepCopy() })
		s, err := p.NewScheduler(ctx, pods, nil, nil, opts...)
		Expect(err).ToNot(HaveOccurred())
		r, err := s.Solve(injection.WithControllerName(ctx, "provisioner"), pods)
		Expect(err).ToNot(HaveOccurred())
		return r
	}
	solve := func(pods []*corev1.Pod, opts ...scheduling.Options) scheduling.Results {
		GinkgoHelper()
		return solveWith(prov, pods, opts...)
	}
	names := func(m map[*corev1.Pod]error) sets.Set[string] {
		return sets.New(lo.Map(lo.Keys(m), func(p *corev1.Pod, _ int) string { return p.Name })...)
	}
	flagged := func(r scheduling.Results) sets.Set[string] {
		return names(lo.PickBy(r.PodErrors, func(_ *corev1.Pod, err error) bool { return scheduling.WouldFitIfAvailable(err) }))
	}
	// track solves with TrackTransientCapacity and returns the failing and the flagged pods.
	track := func(pods []*corev1.Pod, opts ...scheduling.Options) (failed, flaggedPods sets.Set[string]) {
		GinkgoHelper()
		r := solve(pods, append(opts, scheduling.TrackTransientCapacity)...)
		for _, nc := range r.NewNodeClaims {
			for _, it := range nc.InstanceTypeOptions {
				Expect(it.Offerings.Available().HasCompatible(nc.Requirements)).To(BeTrue(), "launchable instance type %s", it.Name)
			}
		}
		return names(r.PodErrors), flagged(r)
	}
	// whatIfFailed re-solves with every transiently unavailable offering made Available and returns the failing pods.
	whatIfFailed := func(pods []*corev1.Pod, opts ...scheduling.Options) sets.Set[string] {
		GinkgoHelper()
		orig := cloudProvider.InstanceTypes
		DeferCleanup(func() { cloudProvider.InstanceTypes = orig })
		cloudProvider.InstanceTypes = lo.Map(orig, func(it *cloudprovider.InstanceType, _ int) *cloudprovider.InstanceType {
			cp := it.DeepCopy()
			for _, o := range cp.Offerings {
				if !o.Available && o.Compatible && o.CapacityType() != v1.CapacityTypeReserved && cp.Requirements.Get(corev1.LabelTopologyZone).Has(o.Zone()) {
					o.Available = true
				}
			}
			return cp
		})
		failed := names(solve(pods, opts...).PodErrors)
		cloudProvider.InstanceTypes = orig
		return failed
	}

	BeforeEach(func() {
		cloudProvider.Reset()
		ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{ReservedCapacity: new(true)}}))
	})

	It("flags a pod whose reservation is full and whose on-demand fallback in the same NodePool is transiently unavailable", func() {
		cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{instanceType("r", "4", []offering{reservedFull, odTransient})}
		ExpectApplied(ctx, env.Client, nodePool("np", 1, reservedAndOD, "r"))
		pods := []*corev1.Pod{pod("a", "1", test.PodOptions{})}
		failed, flaggedPods := track(pods)
		Expect(failed).To(Equal(sets.New("a")))
		Expect(flaggedPods).To(Equal(sets.New("a")))
		Expect(whatIfFailed(pods)).To(BeEmpty())
	})
	It("flags a pod whose only fallback is a lower-weight NodePool with only transient instance types", func() {
		cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{instanceType("r", "4", []offering{reservedFull, odTransient})}
		ExpectApplied(ctx, env.Client, nodePool("reserved", 100, []string{v1.CapacityTypeReserved}, "r"), nodePool("od", 10, onDemand, "r"))
		pods := []*corev1.Pod{pod("a", "1", test.PodOptions{})}
		failed, flaggedPods := track(pods)
		Expect(failed).To(Equal(sets.New("a")))
		Expect(flaggedPods).To(Equal(sets.New("a")))
		Expect(whatIfFailed(pods)).To(BeEmpty())
	})
	It("flags a pod when the only NodePool has only transient instance types", func() {
		cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{instanceType("x", "4", []offering{odTransient})}
		ExpectApplied(ctx, env.Client, nodePool("np", 1, onDemand, "x"))
		failed, flaggedPods := track([]*corev1.Pod{pod("a", "1", test.PodOptions{})})
		Expect(failed).To(Equal(sets.New("a")))
		Expect(flaggedPods).To(Equal(sets.New("a")))
	})
	It("does not flag a pod too large for the transient instance type", func() {
		cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{
			instanceType("big", "16", []offering{reservedFull}),
			instanceType("small", "2", []offering{odTransient}),
		}
		ExpectApplied(ctx, env.Client, nodePool("np", 1, reservedAndOD, "big", "small"))
		pods := []*corev1.Pod{pod("a", "8", test.PodOptions{})}
		failed, flaggedPods := track(pods)
		Expect(failed).To(Equal(sets.New("a")))
		Expect(flaggedPods).To(BeEmpty())
		Expect(whatIfFailed(pods)).To(Equal(sets.New("a")))
	})
	It("does not flag a pod whose node affinity excludes the transient instance type", func() {
		cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{
			instanceType("s", "2", []offering{odAvailable}),
			instanceType("y", "16", []offering{odTransient}),
		}
		ExpectApplied(ctx, env.Client, nodePool("np", 1, onDemand, "s", "y"))
		pods := []*corev1.Pod{pod("a", "4", test.PodOptions{NodeRequirements: []corev1.NodeSelectorRequirement{{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: []string{"s"}}}})}
		failed, flaggedPods := track(pods)
		Expect(failed).To(Equal(sets.New("a")))
		Expect(flaggedPods).To(BeEmpty())
	})
	It("keeps a pod flagged across relaxation of OR'd required node affinity terms", func() {
		cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{instanceType("r", "4", []offering{reservedFull, odTransient})}
		ExpectApplied(ctx, env.Client, nodePool("np", 1, reservedAndOD, "r"))
		p := pod("a", "1", test.PodOptions{})
		// The first term only matches the transient on-demand offering; relaxation moves on to the full reservation.
		p.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{
			{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: v1.CapacityTypeLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{v1.CapacityTypeOnDemand}}}},
			{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: v1.CapacityTypeLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{v1.CapacityTypeReserved}}}},
		}}}}
		failed, flaggedPods := track([]*corev1.Pod{p})
		Expect(failed).To(Equal(sets.New("a")))
		Expect(flaggedPods).To(Equal(sets.New("a")))
		Expect(whatIfFailed([]*corev1.Pod{p})).To(BeEmpty())
	})
	It("flags pods that each need a different transient instance type", func() {
		cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{
			instanceType("x", "4", []offering{odTransient}),
			instanceType("y", "4", []offering{{capacityType: v1.CapacityTypeOnDemand, zone: z2}}),
		}
		ExpectApplied(ctx, env.Client, nodePool("np", 1, onDemand, "x", "y"))
		only := func(it string) []corev1.NodeSelectorRequirement {
			return []corev1.NodeSelectorRequirement{{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: []string{it}}}
		}
		pods := []*corev1.Pod{pod("a", "1", test.PodOptions{NodeRequirements: only("x")}), pod("b", "1", test.PodOptions{NodeRequirements: only("y")})}
		failed, flaggedPods := track(pods)
		Expect(failed).To(Equal(sets.New("a", "b")))
		Expect(flaggedPods).To(Equal(sets.New("a", "b")))
		Expect(whatIfFailed(pods)).To(BeEmpty())
	})
	It("does not flag a pod that only fits a reservation, even when another pod is flagged", func() {
		cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{instanceType("r", "4", []offering{reservedFull, odTransient})}
		ExpectApplied(ctx, env.Client, nodePool("np", 1, reservedAndOD, "r"))
		failed, flaggedPods := track([]*corev1.Pod{
			pod("a", "1", test.PodOptions{}),
			pod("b", "1", test.PodOptions{NodeSelector: map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeReserved}}),
		})
		Expect(failed).To(Equal(sets.New("a", "b")))
		Expect(flaggedPods).To(Equal(sets.New("a")))
	})
	It("does not treat an unavailable reservation as transient", func() {
		cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{
			instanceType("r", "4", []offering{reservedFull}),
			instanceType("r2", "4", []offering{{capacityType: v1.CapacityTypeReserved, zone: z1}}),
		}
		ExpectApplied(ctx, env.Client, nodePool("np", 1, []string{v1.CapacityTypeReserved}, "r", "r2"))
		failed, flaggedPods := track([]*corev1.Pod{pod("a", "1", test.PodOptions{})})
		Expect(failed).To(Equal(sets.New("a")))
		Expect(flaggedPods).To(BeEmpty())
	})
	DescribeTable("only treats offerings in the instance type's zones as transient",
		func(restrictZones bool, wantFlagged bool) {
			it := instanceType("x", "4", []offering{odAvailable, {capacityType: v1.CapacityTypeOnDemand, zone: z2}})
			if restrictZones {
				it.Requirements.Add(pscheduling.NewRequirement(corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, z1))
			}
			cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{it}
			ExpectApplied(ctx, env.Client, nodePool("np", 1, onDemand, "x"))
			failed, flaggedPods := track([]*corev1.Pod{pod("a", "1", test.PodOptions{NodeSelector: map[string]string{corev1.LabelTopologyZone: z2}})})
			Expect(failed).To(Equal(sets.New("a")))
			Expect(flaggedPods.Has("a")).To(Equal(wantFlagged))
		},
		Entry("flags a pod pinned to a zone where the instance type is transiently unavailable", false, true),
		Entry("does not flag a pod pinned to a zone outside the instance type's zones", true, false),
	)
	It("does not flag a pod beyond the NodePool's remaining limits", func() {
		cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{
			instanceType("s", "4", []offering{odAvailable}),
			instanceType("x", "8", []offering{odTransient}),
		}
		np := nodePool("np", 1, onDemand, "s", "x")
		np.Spec.Limits = v1.Limits{corev1.ResourceCPU: resource.MustParse("10")}
		ExpectApplied(ctx, env.Client, np)
		// a takes s (4 of 10 cpu), so the 8-cpu transient type exceeds the remaining limit.
		failed, flaggedPods := track([]*corev1.Pod{pod("a", "3", test.PodOptions{}), pod("b", "6", test.PodOptions{})})
		Expect(failed).To(Equal(sets.New("b")))
		Expect(flaggedPods).To(BeEmpty())
	})
	DescribeTable("uses the transient offering's capacity override",
		func(override corev1.ResourceList, wantFlagged bool) {
			it := instanceType("x", "8", []offering{odTransient})
			it.Offerings[0].CapacityOverride = override
			cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{it}
			ExpectApplied(ctx, env.Client, nodePool("np", 1, onDemand, "x"))
			failed, flaggedPods := track([]*corev1.Pod{pod("a", "3", test.PodOptions{})})
			Expect(failed).To(Equal(sets.New("a")))
			Expect(flaggedPods.Has("a")).To(Equal(wantFlagged))
		},
		Entry("flags a pod that fits the instance type", nil, true),
		Entry("does not flag a pod that doesn't fit the overridden capacity", corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}, false),
	)
	DescribeTable("accounts for daemon overhead on transient instance types",
		func(cpu string, wantFlagged bool) {
			cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{instanceType("x", "4", []offering{odTransient})}
			ExpectApplied(ctx, env.Client, nodePool("np", 1, onDemand, "x"), test.DaemonSet(test.DaemonSetOptions{PodOptions: test.PodOptions{
				ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("3")}},
			}}))
			pods := []*corev1.Pod{pod("a", cpu, test.PodOptions{})}
			failed, flaggedPods := track(pods)
			Expect(failed).To(Equal(sets.New("a")))
			Expect(flaggedPods.Has("a")).To(Equal(wantFlagged))
			Expect(whatIfFailed(pods).Has("a")).To(Equal(!wantFlagged))
		},
		Entry("flags a pod that fits alongside the daemonset", "500m", true),
		Entry("does not flag a pod that only fits without the daemonset", "2", false),
	)
	Context("minValues", func() {
		withMinValues := func(np *v1.NodePool, minValues int) *v1.NodePool {
			np.Spec.Template.Spec.Requirements[0].MinValues = new(minValues)
			return np
		}
		It("flags a pod under BestEffort minValues when only transient instance types fit", func() {
			cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{
				instanceType("b", "4", []offering{odTransient}),
				instanceType("c", "4", []offering{odTransient}),
			}
			ExpectApplied(ctx, env.Client, withMinValues(nodePool("np", 1, onDemand, "b", "c", "d"), 3))
			pods := []*corev1.Pod{pod("a", "1", test.PodOptions{})}
			bestEffort := scheduling.MinValuesPolicy(options.MinValuesPolicyBestEffort)
			failed, flaggedPods := track(pods, bestEffort)
			Expect(failed).To(Equal(sets.New("a")))
			Expect(whatIfFailed(pods, bestEffort)).To(BeEmpty())
			Expect(flaggedPods).To(Equal(sets.New("a")))
		})
		DescribeTable("counts available and transient instance types together under Strict minValues",
			func(minValues int, wantFlagged bool) {
				cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{
					instanceType("s", "4", []offering{odAvailable}),
					instanceType("s2", "4", []offering{odAvailable}),
					instanceType("x", "4", []offering{odTransient}),
				}
				ExpectApplied(ctx, env.Client, withMinValues(nodePool("np", 1, onDemand, "s", "s2", "x"), minValues))
				// The NodePool meets minValues=2 with s and s2, but the pod only accepts s and x.
				pods := []*corev1.Pod{pod("a", "1", test.PodOptions{NodeRequirements: []corev1.NodeSelectorRequirement{{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: []string{"s", "x"}}}})}
				failed, flaggedPods := track(pods)
				Expect(failed).To(Equal(sets.New("a")))
				Expect(flaggedPods.Has("a")).To(Equal(wantFlagged))
				Expect(whatIfFailed(pods).Has("a")).To(Equal(!wantFlagged))
			},
			Entry("flags a pod when the available and transient types it accepts together meet minValues", 2, true),
			Entry("does not flag a pod when they don't", 3, false),
		)
		// Known false negative: when the NodePool's available instance types alone don't meet Strict minValues, they're
		// dropped before any pod is tried, so only its transient instance types count. Terminate-first is unaffected: its
		// strict re-simulation drops the same instance types, so the candidate stays blocked rather than terminating first.
		It("does not flag a pod when the NodePool's available instance types alone don't meet Strict minValues", func() {
			cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{
				instanceType("s", "4", []offering{odAvailable}),
				instanceType("x", "4", []offering{odTransient}),
			}
			ExpectApplied(ctx, env.Client, withMinValues(nodePool("np", 1, onDemand, "s", "x"), 2))
			pods := []*corev1.Pod{pod("a", "1", test.PodOptions{})}
			failed, flaggedPods := track(pods)
			Expect(failed).To(Equal(sets.New("a")))
			Expect(whatIfFailed(pods)).To(BeEmpty())
			Expect(flaggedPods).To(BeEmpty())
		})
	})
	Context("Volumes", func() {
		DescribeTable("checks volume attachment limits on transient instance types",
			func(transientLimit int, wantFlagged bool) {
				s, x := instanceType("s", "4", []offering{odAvailable}), instanceType("x", "4", []offering{odTransient})
				s.VolumeAttachmentLimits = map[string]int{csiProvider: 0}
				x.VolumeAttachmentLimits = map[string]int{csiProvider: transientLimit}
				cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{s, x}
				sc := test.StorageClass(test.StorageClassOptions{Provisioner: new(csiProvider), Zones: []string{z1}, VolumeBindingMode: lo.ToPtr(storagev1.VolumeBindingWaitForFirstConsumer)})
				pvc := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{StorageClassName: new(sc.Name)})
				ExpectApplied(ctx, env.Client, nodePool("np", 1, onDemand, "s", "x"), sc, pvc)
				failed, flaggedPods := track([]*corev1.Pod{pod("a", "1", test.PodOptions{PersistentVolumeClaims: []string{pvc.Name}})})
				Expect(failed).To(Equal(sets.New("a")))
				Expect(flaggedPods.Has("a")).To(Equal(wantFlagged))
			},
			Entry("flags a pod whose volumes only fit the transient instance type's limit", 1, true),
			Entry("does not flag a pod whose volumes fit no instance type's limit", 0, false),
		)
		DescribeTable("flags a pod if any of its volume topology alternatives fits a transient offering",
			func(zones []string, wantFlagged bool) {
				// x can never launch in z1; it's transiently unavailable in z2.
				cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{instanceType("x", "4", []offering{
					{capacityType: v1.CapacityTypeOnDemand, zone: z1, incompatible: true},
					{capacityType: v1.CapacityTypeOnDemand, zone: z2},
				})}
				sc := test.StorageClass(test.StorageClassOptions{
					VolumeBindingMode: lo.ToPtr(storagev1.VolumeBindingWaitForFirstConsumer),
					AllowedTopologies: lo.Map(zones, func(z string, _ int) corev1.TopologySelectorTerm {
						return corev1.TopologySelectorTerm{MatchLabelExpressions: []corev1.TopologySelectorLabelRequirement{{Key: corev1.LabelTopologyZone, Values: []string{z}}}}
					}),
				})
				pvc := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{StorageClassName: new(sc.Name)})
				ExpectApplied(ctx, env.Client, nodePool("np", 1, onDemand, "x"), sc, pvc)
				failed, flaggedPods := track([]*corev1.Pod{pod("a", "1", test.PodOptions{PersistentVolumeClaims: []string{pvc.Name}})})
				Expect(failed).To(Equal(sets.New("a")))
				Expect(flaggedPods.Has("a")).To(Equal(wantFlagged))
			},
			Entry("transient alternative last", []string{z1, z2}, true),
			Entry("transient alternative first", []string{z2, z1}, true),
			Entry("no transient alternative", []string{z1}, false),
		)
	})
	// A pod whose only blocker is required pod affinity to a co-failing pod isn't flagged, even when a what-if
	// simulation would place both: the flag is computed per pod, and the follower never reaches instance type checks.
	Context("Pod affinity", func() {
		It("does not flag a pod whose required pod affinity targets a flagged pod (known false negative)", func() {
			cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{instanceType("r", "4", []offering{reservedFull, odTransient})}
			ExpectApplied(ctx, env.Client, nodePool("np", 1, reservedAndOD, "r"))
			pods := []*corev1.Pod{
				pod("t", "2", withApp("t", test.PodOptions{})),
				pod("f", "1", test.PodOptions{PodRequirements: hostnameAffinityTo("t")}),
			}
			failed, flaggedPods := track(pods)
			Expect(failed).To(Equal(sets.New("t", "f")))
			Expect(whatIfFailed(pods)).To(BeEmpty())
			Expect(flaggedPods).To(Equal(sets.New("t")))
		})
		It("does not flag a pod whose required pod affinity targets a flagged pod it couldn't join", func() {
			cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{instanceType("r", "4", []offering{reservedFull, odTransient})}
			ExpectApplied(ctx, env.Client, nodePool("np", 1, reservedAndOD, "r"))
			// f must run on reserved capacity, but t would only fit on the transient on-demand offering.
			pods := []*corev1.Pod{
				pod("t", "2", withApp("t", test.PodOptions{})),
				pod("f", "1", test.PodOptions{PodRequirements: hostnameAffinityTo("t"), NodeSelector: map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeReserved}}),
			}
			failed, flaggedPods := track(pods)
			Expect(failed).To(Equal(sets.New("t", "f")))
			Expect(whatIfFailed(pods)).To(Equal(sets.New("f")))
			Expect(flaggedPods).To(Equal(sets.New("t")))
		})
	})
	Context("Strict reserved offering mode", func() {
		It("flags a pod on a higher-weight transient NodePool above a NodePool returning a ReservedOfferingError", func() {
			cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{
				instanceType("r", "4", []offering{{capacityType: v1.CapacityTypeReserved, zone: z1, available: true, reservationCapacity: 1}}),
				instanceType("x", "4", []offering{odTransient}),
			}
			ExpectApplied(ctx, env.Client, nodePool("transient", 100, onDemand, "x"), nodePool("reserved", 50, []string{v1.CapacityTypeReserved}, "r"))
			lbl := map[string]string{"app": "s"}
			anti := []corev1.PodAffinityTerm{{TopologyKey: corev1.LabelHostname, LabelSelector: &metav1.LabelSelector{MatchLabels: lbl}}}
			pods := []*corev1.Pod{
				pod("a", "3", test.PodOptions{ObjectMeta: metav1.ObjectMeta{Labels: lbl}, PodAntiRequirements: anti}),
				pod("b", "3", test.PodOptions{ObjectMeta: metav1.ObjectMeta{Labels: lbl}, PodAntiRequirements: anti}),
			}
			r := solve(pods, scheduling.DisableReservedCapacityFallback, scheduling.TrackTransientCapacity)
			Expect(names(r.PodErrors)).To(Equal(sets.New("b")))
			Expect(names(r.ReservedOfferingErrors())).To(Equal(sets.New("b")))
			Expect(flagged(r)).To(Equal(sets.New("b")))
		})
	})
	Context("Dynamic Resource Allocation", func() {
		var draProvisioner *provisioning.Provisioner
		BeforeEach(func() {
			if env.Version.Minor() < 34 {
				Skip("DRA is only available in K8s versions >= 1.34.x")
			}
			ctx = options.ToContext(ctx, test.Options(test.OptionsFields{IgnoreDRARequests: new(false), FeatureGates: test.FeatureGates{ReservedCapacity: new(true)}}))
			draController := deviceallocation.NewController(env.Client)
			draProvisioner = provisioning.NewProvisioner(env.Client, events.NewRecorder(&record.FakeRecorder{}), cloudProvider, cluster, env.Clock, draController, virtualpods.NewVirtualPodCache(env.Client), nil)
			ExpectApplied(ctx, env.Client, test.DeviceClassWithSelector("gpu", test.GPUDriver), test.ResourceClaimForRequests("gpu-claim", test.ExactDeviceRequest("req", "gpu", 1)))
			ExpectDeviceAllocationReconciled(ctx, env.Client, draController)
		})
		draPod := func(cpu string) *corev1.Pod {
			claim := test.PodResourceClaimReference("gpu", "gpu-claim")
			return pod("a", cpu, test.PodOptions{ResourceClaims: []corev1.PodResourceClaim{claim}, ContainerResourceClaims: []corev1.ResourceClaim{{Name: claim.Name}}})
		}
		DescribeTable("never flags a pod with resource claims",
			func(instanceTypes func() []*cloudprovider.InstanceType, cpu string) {
				cloudProvider.InstanceTypes = instanceTypes()
				ExpectApplied(ctx, env.Client, nodePool("np", 1, onDemand, lo.Map(cloudProvider.InstanceTypes, func(it *cloudprovider.InstanceType, _ int) string { return it.Name })...))
				r := solveWith(draProvisioner, []*corev1.Pod{draPod(cpu)}, scheduling.TrackTransientCapacity)
				Expect(names(r.PodErrors)).To(Equal(sets.New("a")))
				Expect(flagged(r)).To(BeEmpty())
			},
			Entry("when the device's instance type is transiently unavailable", func() []*cloudprovider.InstanceType {
				gpu := fake.GPUInstanceType("gpu", 1)
				for _, o := range gpu.Offerings {
					o.Available = false
				}
				return []*cloudprovider.InstanceType{gpu}
			}, "1"),
			Entry("when only an instance type without the device is transiently unavailable", func() []*cloudprovider.InstanceType {
				return []*cloudprovider.InstanceType{fake.GPUInstanceType("gpu", 1), instanceType("x", "64", []offering{odTransient})}
			}, "32"),
		)
	})
	It("doesn't change results or flag pods when tracking is off", func() {
		cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{
			instanceType("r", "4", []offering{reservedFull, odTransient}),
			instanceType("s", "2", []offering{odAvailable}),
			instanceType("x", "16", []offering{odTransient}),
		}
		ExpectApplied(ctx, env.Client, nodePool("reserved", 100, reservedAndOD, "r"), nodePool("small", 50, onDemand, "s"), nodePool("transient", 10, onDemand, "x"))
		pods := []*corev1.Pod{pod("a", "1", test.PodOptions{}), pod("b", "4", test.PodOptions{}), pod("c", "1", withApp("c", test.PodOptions{})), pod("d", "1", test.PodOptions{PodRequirements: hostnameAffinityTo("c")})}
		type placement struct {
			nodePool string
			pods     string
			its      string
		}
		summarize := func(r scheduling.Results) (sets.Set[placement], sets.Set[string]) {
			return sets.New(lo.Map(r.NewNodeClaims, func(nc *scheduling.NodeClaim, _ int) placement {
				return placement{nc.NodePoolName, fmt.Sprint(sets.List(sets.New(lo.Map(nc.Pods, func(p *corev1.Pod, _ int) string { return p.Name })...))), fmt.Sprint(lo.Map(nc.InstanceTypeOptions, func(it *cloudprovider.InstanceType, _ int) string { return it.Name }))}
			})...), names(r.PodErrors)
		}
		off := solve(pods)
		on := solve(pods, scheduling.TrackTransientCapacity)
		Expect(flagged(off)).To(BeEmpty())
		Expect(flagged(on)).ToNot(BeEmpty())
		offPlacements, offFailed := summarize(off)
		onPlacements, onFailed := summarize(on)
		Expect(onPlacements).To(Equal(offPlacements))
		Expect(onFailed).To(Equal(offFailed))
	})
})
