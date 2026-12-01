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
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clock "k8s.io/utils/clock/testing"
)

var _ = Describe("Index groups", func() {
	var (
		clk *clock.FakeClock
		ix  *podIndex
	)
	BeforeEach(func() {
		clk = clock.NewFakeClock(time.Now())
		ix = newPodIndex(clk, defaultGroupTTL, 3)
	})
	key := func(app string) *countKey {
		return newCountKey(corev1.LabelTopologyZone, []string{"ns"}, &metav1.LabelSelector{MatchLabels: map[string]string{"app": app}}, nil)
	}
	registered := func() []string {
		return slices.Sorted(func(yield func(string) bool) {
			for _, g := range ix.groups {
				if !yield(g.key.listSelector.String()) {
					return
				}
			}
		})
	}
	It("should drop groups unused for the TTL, but not from snapshots that have them", func() {
		pinned := ix.pin([]*countKey{key("a")})
		clk.Step(defaultGroupTTL / 2)
		ix.pin([]*countKey{key("b")})
		clk.Step(defaultGroupTTL/2 + gcInterval)
		ix.pin([]*countKey{key("c")})
		Expect(registered()).To(Equal([]string{"app=b", "app=c"}))
		_, ok := pinned.counts(key("a"))
		Expect(ok).To(BeTrue())
	})
	It("should keep a group used through a snapshot", func() {
		ix.pin([]*countKey{key("a")})
		clk.Step(defaultGroupTTL / 2)
		_, ok := ix.snapshot().counts(key("a"))
		Expect(ok).To(BeTrue())
		clk.Step(defaultGroupTTL/2 + gcInterval)
		ix.pin([]*countKey{key("b")})
		Expect(registered()).To(Equal([]string{"app=a", "app=b"}))
	})
	It("should drop the least recently used groups over the limit", func() {
		for _, app := range []string{"a", "b", "c"} {
			ix.pin([]*countKey{key(app)})
			clk.Step(time.Second)
		}
		_, _ = ix.snapshot().counts(key("a"))
		clk.Step(time.Second)
		ix.pin([]*countKey{key("d")})
		Expect(registered()).To(Equal([]string{"app=a", "app=c", "app=d"}))
	})
	It("should take the snapshot without the lock when nothing changed", func() {
		s := ix.pin([]*countKey{key("a")})
		Expect(ix.pin([]*countKey{key("a")})).To(BeIdenticalTo(s))
		Expect(ix.snapshot()).To(BeIdenticalTo(s))
		// a pending pod changes no fact: the index keeps no facts for pods that don't count
		ix.updatePod(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: "1", Namespace: "ns", ResourceVersion: "1"}})
		Expect(ix.snapshot()).To(BeIdenticalTo(s))
		Expect(ix.frozenNamespaces.Len()).To(BeZero())
		ix.updatePod(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: "1", Namespace: "ns", ResourceVersion: "2"},
			Spec: corev1.PodSpec{NodeName: "n"}, Status: corev1.PodStatus{Phase: corev1.PodRunning}})
		Expect(ix.snapshot()).ToNot(BeIdenticalTo(s))
		published := func() bool {
			facts, ok := ix.snapshot().pods.Get("ns")
			if ok {
				_, ok = facts.Get("1")
			}
			return ok
		}
		Expect(published()).To(BeTrue())
		// finishing drops its facts and its label set
		ix.updatePod(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: "1", Namespace: "ns", ResourceVersion: "3"},
			Spec: corev1.PodSpec{NodeName: "n"}, Status: corev1.PodStatus{Phase: corev1.PodSucceeded}})
		Expect(published()).To(BeFalse())
		Expect(ix.sets.Len()).To(BeZero())
		Expect(ix.pods).To(HaveKey(types.UID("1")))
	})
})
