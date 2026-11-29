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
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"

	"sigs.k8s.io/karpenter/pkg/scheduling"
)

var _ = Describe("topologyGroup", func() {
	It("should take the hostname fast path for a single In or NotIn value, as mainline does", func() {
		tg := newTopologyGroup(newGroupIdentity(groupTypePodAntiAffinity, corev1.LabelHostname, nil, sets.New("default"), &metav1.LabelSelector{}, math.MaxInt32, nil, nil, nil), 0)
		hosts := newHostLog()
		tg.initSparse(nil, sets.New[string](), sets.New[string](), hosts, 0)
		for _, r := range []*scheduling.Requirement{
			scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpIn, "h"),
			scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpNotIn, "h"),
		} {
			host, ok := tg.hostnameFastPath(r)
			Expect(ok).To(BeTrue())
			Expect(host).To(Equal("h"))
		}
		for _, r := range []*scheduling.Requirement{
			scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpIn, "h", "i"),
			scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpNotIn, "h", "i"),
			scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpExists),
		} {
			_, ok := tg.hostnameFastPath(r)
			Expect(ok).To(BeFalse())
		}
	})
	It("should start with the hostnames registered from its hostFrom on", func() {
		hosts := newHostLog()
		hosts.register("early")
		id := newGroupIdentity(groupTypePodAntiAffinity, corev1.LabelHostname, nil, sets.New("default"), &metav1.LabelSelector{}, math.MaxInt32, nil, nil, nil)
		all, later := newTopologyGroup(id, 0), newTopologyGroup(id, 0)
		all.initSparse(nil, sets.New[string](), sets.New("node"), hosts, 0)
		later.initSparse(nil, sets.New[string](), sets.New[string](), hosts, hosts.n)
		Expect(all.domainCounts()).To(Equal(map[string]int32{"early": 0, "node": 0}))
		Expect(later.domainCounts()).To(BeEmpty())
		later.Record("node", "node")
		Expect(later.domainCounts()).To(Equal(map[string]int32{"node": 2}))
		Expect(later.sparse.nonzero).To(Equal(1))
	})
	It("should keep hostname anti-affinity within the pod's domains on every path", func() {
		// review2 M12: the sparse anti-affinity paths must intersect with the pod's domains, not only the node's
		id := newGroupIdentity(groupTypePodAntiAffinity, corev1.LabelHostname, nil, sets.New("default"), &metav1.LabelSelector{}, math.MaxInt32, nil, nil, nil)
		tg := newTopologyGroup(id, 0)
		tg.initSparse(nil, sets.New[string](), sets.New("a", "b", "c", "d"), newHostLog(), 0)
		e := tg.newPlanEntry(podWith(nil), scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpIn, "a", "b"))
		for _, node := range []*scheduling.Requirement{
			scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpIn, "a", "c"),
			scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpExists),
		} {
			Expect(sets.List(sets.New(tg.next(&e, node, nil).Values()...))).To(Equal(lo.Ternary(node.Operator() == corev1.NodeSelectorOpIn, []string{"a"}, []string{"a", "b"})), node.String())
		}
	})
	It("should overlay shared counts without changing them", func() {
		dict := newDomainDict()
		base := &existingCounts{dense: []int32{2, 0, 1}}
		for _, d := range []string{"a", "b", "c"} {
			dict.intern(d)
		}
		id := newGroupIdentity(groupTypePodAffinity, corev1.LabelTopologyZone, podWith(nil), sets.New("default"), &metav1.LabelSelector{}, math.MaxInt32, nil, nil, nil)
		x, y := newTopologyGroup(id, 0), newTopologyGroup(id, 0)
		x.initDense(dict, base)
		y.initDense(dict, base)
		x.Record("b", "d")
		Expect(x.domainCounts()).To(Equal(map[string]int32{"a": 2, "b": 1, "c": 1, "d": 1}))
		Expect(y.domainCounts()).To(Equal(map[string]int32{"a": 2, "c": 1}))
		Expect(base.dense).To(Equal([]int32{2, 0, 1}))
	})
})
