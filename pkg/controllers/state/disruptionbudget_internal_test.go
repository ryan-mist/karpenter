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

package state

import (
	"fmt"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
)

// disruptionBudgetTestNode returns an initialized, managed StateNode for provider id "fake:///<name>" in nodePool.
func disruptionBudgetTestNode(name, nodePool string, ready corev1.ConditionStatus, marked bool) *StateNode {
	labels := map[string]string{v1.NodePoolLabelKey: nodePool, v1.NodeRegisteredLabelKey: "true", v1.NodeInitializedLabelKey: "true"}
	n := NewNode()
	n.NodeClaim = &v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}, Status: v1.NodeClaimStatus{ProviderID: "fake:///" + name}}
	n.Node = &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
		Spec:       corev1.NodeSpec{ProviderID: "fake:///" + name},
		Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: ready}}},
	}
	n.markedForDeletion = marked
	return n
}

// Specs for unexported symbols. The dot import shares suite_test.go's RunSpecs.
var _ = Describe("disruptionBudgetAggregate", func() {
	var a *disruptionBudgetAggregate
	var c *Cluster
	BeforeEach(func() {
		a = newDisruptionBudgetAggregate()
		c = &Cluster{disruptionBudget: a}
	})
	expectStats := func(reason v1.DisruptionReason, numNodes, disrupting map[string]int) {
		GinkgoHelper()
		gotNumNodes, gotDisrupting, _ := c.DisruptionBudgetStats(reason)
		Expect(gotNumNodes).To(Equal(numNodes))
		Expect(gotDisrupting).To(Equal(disrupting))
	}

	It("counts a node once however often it is updated with the same contribution", func() {
		a.update("fake:///a", disruptionBudgetTestNode("a", "pool", corev1.ConditionTrue, false))
		generation := a.generation
		a.update("fake:///a", disruptionBudgetTestNode("a", "pool", corev1.ConditionTrue, false))
		Expect(a.generation).To(Equal(generation))
		expectStats(v1.DisruptionReasonDrifted, map[string]int{"pool": 1}, map[string]int{})
	})
	It("moves a node between NodePools and drops a NodePool with no counted nodes", func() {
		a.update("fake:///a", disruptionBudgetTestNode("a", "pool-a", corev1.ConditionTrue, true))
		a.update("fake:///a", disruptionBudgetTestNode("a", "pool-b", corev1.ConditionTrue, true))
		Expect(a.pools).To(HaveLen(1))
		expectStats(v1.DisruptionReasonDrifted, map[string]int{"pool-b": 1}, map[string]int{"pool-b": 1})
		a.update("fake:///a", nil)
		Expect(a.pools).To(BeEmpty())
		Expect(a.records).To(BeEmpty())
	})
	It("doesn't count a node that isn't counted", func() {
		n := disruptionBudgetTestNode("a", "pool", corev1.ConditionTrue, true)
		delete(n.Node.Labels, v1.NodeInitializedLabelKey)
		a.update("fake:///a", n)
		Expect(a.pools).To(BeEmpty())
		Expect(a.generation).To(BeZero())
	})
	It("doesn't count NotReady nodes as disrupting for Unhealthy", func() {
		a.update("fake:///a", disruptionBudgetTestNode("a", "pool", corev1.ConditionFalse, false))
		a.update("fake:///b", disruptionBudgetTestNode("b", "pool", corev1.ConditionFalse, true))
		a.update("fake:///c", disruptionBudgetTestNode("c", "pool", corev1.ConditionTrue, false))
		expectStats(v1.DisruptionReasonDrifted, map[string]int{"pool": 3}, map[string]int{"pool": 2})
		expectStats(v1.DisruptionReasonUnhealthy, map[string]int{"pool": 3}, map[string]int{"pool": 1})
	})
	It("returns copies of the disrupting node sets", func() {
		a.update("fake:///a", disruptionBudgetTestNode("a", "pool", corev1.ConditionFalse, true))
		ids, generation := c.DisruptionBudgetNodeIDs("pool")
		Expect(generation).To(Equal(a.generation))
		Expect(ids).To(Equal(DisruptingNodeIDs{Total: 1, Marked: sets.New("fake:///a"), Rebooting: sets.New[string](), NotReady: sets.New("fake:///a")}))
		ids.Marked.Insert("fake:///b")
		Expect(a.pools["pool"].marked.UnsortedList()).To(ConsistOf("fake:///a"))
		ids, _ = c.DisruptionBudgetNodeIDs("other")
		Expect(ids).To(Equal(DisruptingNodeIDs{Marked: sets.New[string](), Rebooting: sets.New[string](), NotReady: sets.New[string]()}))
	})
	It("clears everything on reset and keeps the generation increasing", func() {
		a.update("fake:///a", disruptionBudgetTestNode("a", "pool", corev1.ConditionTrue, false))
		generation := a.generation
		a.reset()
		Expect(a.generation).To(BeNumerically(">", generation))
		Expect(a.records).To(BeEmpty())
		expectStats(v1.DisruptionReasonDrifted, map[string]int{}, map[string]int{})
	})
})

// BenchmarkDisruptionBudgetUpdate measures the aggregate's update alone, the work cluster state adds to each StateNode
// change, at 500/2k/5k counted nodes over four NodePools. Each iteration makes two updates: to the transition's state
// and back. NoChange re-applies an identical contribution.
func BenchmarkDisruptionBudgetUpdate(b *testing.B) {
	nodePools := []string{"pool-0", "pool-1", "pool-2", "pool-3"}
	for _, size := range []int{500, 2000, 5000} {
		a := newDisruptionBudgetAggregate()
		for i := range size {
			name := fmt.Sprintf("node-%d", i)
			a.update("fake:///"+name, disruptionBudgetTestNode(name, nodePools[i%4], corev1.ConditionTrue, false))
		}
		id := "fake:///node-3"
		base := disruptionBudgetTestNode("node-3", nodePools[3], corev1.ConditionTrue, false)
		for _, tc := range []struct {
			name string
			to   *StateNode
		}{
			{"Mark", disruptionBudgetTestNode("node-3", nodePools[3], corev1.ConditionTrue, true)},
			{"NotReady", disruptionBudgetTestNode("node-3", nodePools[3], corev1.ConditionFalse, false)},
			{"NodePoolMove", disruptionBudgetTestNode("node-3", nodePools[0], corev1.ConditionTrue, false)},
			{"Remove", nil},
			{"NoChange", disruptionBudgetTestNode("node-3", nodePools[3], corev1.ConditionTrue, false)},
		} {
			b.Run(fmt.Sprintf("%s/Nodes=%d", tc.name, size), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					a.update(id, tc.to)
					a.update(id, base)
				}
			})
		}
	}
}
