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

package topology

import (
	"math"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/scheduling"
)

func spreadIdentity(p *corev1.Pod, maxSkew int32, minDomains *int32, selector *metav1.LabelSelector) *groupIdentity {
	return newGroupIdentity(groupTypeSpread, corev1.LabelTopologyZone, p, sets.New("default"), selector, maxSkew, minDomains, nil, nil)
}

func podWith(nodeSelector map[string]string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "default"}, Spec: corev1.PodSpec{NodeSelector: nodeSelector}}
}

var _ = Describe("groupIdentity", func() {
	web := &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}}
	It("should hash as mainline does: without min domains or node filter values", func() {
		a := spreadIdentity(podWith(map[string]string{corev1.LabelTopologyZone: "a"}), 1, nil, web)
		b := spreadIdentity(podWith(map[string]string{corev1.LabelTopologyZone: "b"}), 1, new(int32(3)), web)
		Expect(a.Hash()).To(Equal(b.Hash()))
		// the counts still differ: the node filter's values decide which nodes count
		Expect(a.counts().id).ToNot(Equal(b.counts().id))
		Expect(spreadIdentity(podWith(nil), 2, nil, web).Hash()).ToNot(Equal(a.Hash()))
		Expect(spreadIdentity(podWith(map[string]string{"other": "a"}), 1, nil, web).Hash()).ToNot(Equal(a.Hash()))
	})
	It("should share counts between groups that only differ in type or max skew", func() {
		affinity := newGroupIdentity(groupTypePodAffinity, corev1.LabelTopologyZone, podWith(nil), sets.New("b", "a"), web, math.MaxInt32, nil, nil, nil)
		anti := newGroupIdentity(groupTypePodAntiAffinity, corev1.LabelTopologyZone, podWith(nil), sets.New("a", "b"), web, math.MaxInt32, nil, nil, nil)
		Expect(affinity.Hash()).ToNot(Equal(anti.Hash()))
		Expect(affinity.counts().id).To(Equal(anti.counts().id))
		// a spread constraint that ignores node affinity and taints counts every node too
		ignore := corev1.NodeInclusionPolicyIgnore
		spread := newGroupIdentity(groupTypeSpread, corev1.LabelTopologyZone, podWith(map[string]string{"x": "y"}), sets.New("a", "b"), web, 1, nil, &ignore, &ignore)
		Expect(spread.counts().id).To(Equal(affinity.counts().id))
	})
	It("should count every pod for a nil selector but record none", func() {
		nilSelector := spreadIdentity(podWith(nil), 1, nil, nil)
		empty := spreadIdentity(podWith(nil), 1, nil, &metav1.LabelSelector{})
		Expect(nilSelector.counts().id).To(Equal(empty.counts().id))
		nilSelector.parse()
		empty.parse()
		p := podWith(nil)
		p.Labels = map[string]string{"app": "web"}
		Expect(nilSelector.selects(p)).To(BeFalse())
		Expect(empty.selects(p)).To(BeTrue())
		invalid := spreadIdentity(podWith(nil), 1, nil, &metav1.LabelSelector{MatchLabels: map[string]string{"!": "?"}})
		Expect(invalid.counts().id).ToNot(Equal(empty.counts().id))
	})
})

var _ = Describe("keyUniverse", func() {
	taint := corev1.Taint{Key: "t", Value: "v", Effect: corev1.TaintEffectNoSchedule}
	nodePool := func(name string, taints []corev1.Taint, requirements ...v1.NodeSelectorRequirementWithMinValues) *v1.NodePool {
		np := &v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: name}}
		np.Spec.Template.Spec.Requirements = requirements
		np.Spec.Template.Spec.Taints = taints
		return np
	}
	zones := func(values ...string) *cloudprovider.InstanceType {
		return &cloudprovider.InstanceType{Requirements: scheduling.NewRequirements(scheduling.NewRequirement(corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, values...))}
	}
	names := func(u *keyUniverse, s *universeSeed) []string {
		var result []string
		s.mask.ForEach(func(id domainID) bool {
			result = append(result, u.dict.name(id))
			return true
		})
		return sets.List(sets.New(result...))
	}
	It("should have mainline's domains, including NotIn values and In values without instance types", func() {
		u := newKeyUniverse(corev1.LabelTopologyZone, newDomainSources(
			[]*v1.NodePool{
				nodePool("in", nil, v1.NodeSelectorRequirementWithMinValues{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"a", "b"}}),
				nodePool("notin", nil, v1.NodeSelectorRequirementWithMinValues{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpNotIn, Values: []string{"x"}}),
				nodePool("its", nil),
			},
			map[string][]*cloudprovider.InstanceType{
				"in":    nil,
				"notin": {{Requirements: scheduling.NewRequirements()}, zones("c", "x")},
				"its":   {zones("d")},
			}), newDomainDict())
		// "x" comes from the NotIn requirement's raw values, for the instance type without a zone requirement
		Expect(names(u, u.seed(corev1.NodeInclusionPolicyIgnore, nil))).To(Equal([]string{"a", "b", "c", "d", "x"}))
	})
	It("should seed every policy but Ignore with the tolerated domains", func() {
		u := newKeyUniverse(corev1.LabelTopologyZone, newDomainSources(
			[]*v1.NodePool{nodePool("tainted", []corev1.Taint{taint}), nodePool("clean", nil), nodePool("both", []corev1.Taint{taint})},
			map[string][]*cloudprovider.InstanceType{"tainted": {zones("a", "b")}, "clean": {zones("b")}, "both": {zones("c")}}), newDomainDict())
		Expect(names(u, u.seed(corev1.NodeInclusionPolicyIgnore, nil))).To(Equal([]string{"a", "b", "c"}))
		// pod (anti-)affinity groups have the empty policy, which filters by taints as Honor does
		for _, policy := range []corev1.NodeInclusionPolicy{"", corev1.NodeInclusionPolicyHonor} {
			Expect(names(u, u.seed(policy, nil))).To(Equal([]string{"b"}))
			Expect(names(u, u.seed(policy, []corev1.Toleration{{Key: "t", Operator: corev1.TolerationOpExists}}))).To(Equal([]string{"a", "b", "c"}))
		}
	})
})
