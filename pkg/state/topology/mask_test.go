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
	"fmt"
	"math/rand"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
)

var _ = Describe("domainDict", func() {
	It("should intern domains to stable, dense IDs", func() {
		d := newDomainDict()
		a, b := d.intern("a"), d.intern("b")
		Expect([]domainID{a, b, d.intern("c"), d.intern("a")}).To(Equal([]domainID{0, 1, 2, 0}))
		Expect(d.len()).To(Equal(3))
		for _, name := range []string{"a", "b", "c"} {
			id, ok := d.lookup(name)
			Expect(ok).To(BeTrue())
			Expect(d.name(id)).To(Equal(name))
		}
		_, ok := d.lookup("d")
		Expect(ok).To(BeFalse())
	})
	It("should keep each simulation's dictionaries separate", func() {
		x, y := domainDicts{}, domainDicts{}
		Expect(x.get("zone")).To(BeIdenticalTo(x.get("zone")))
		x.get("zone").intern("a")
		Expect(y.get("zone").len()).To(Equal(0))
	})
	It("should count only hostname sparsely, whatever the history", func() {
		Expect(isDenseKey(corev1.LabelHostname)).To(BeFalse())
		Expect(isDenseKey(corev1.LabelTopologyZone)).To(BeTrue())
		d := domainDicts{}
		for i := range 10000 {
			d.get("example.com/large").intern(fmt.Sprint(i))
		}
		Expect(isDenseKey("example.com/large")).To(BeTrue())
	})
})

var _ = Describe("Mask", func() {
	ids := func(m *domainMask) []int {
		result := []int{}
		m.ForEach(func(id domainID) bool { result = append(result, int(id)); return true })
		return result
	}
	It("should behave like a set", func() {
		for seed := range int64(300) {
			r := rand.New(rand.NewSource(seed)) //nolint:gosec // deterministic seed for reproducible test inputs
			universe := []int{8, 64, 65, 130, 300}[r.Intn(5)]
			random := func() (domainMask, sets.Set[int]) {
				var m domainMask
				s := sets.New[int]()
				for range r.Intn(universe) {
					id := r.Intn(universe)
					m.Set(domainID(id))
					s.Insert(id)
					if r.Intn(4) == 0 {
						id = r.Intn(universe)
						m.Clear(domainID(id))
						s.Delete(id)
					}
				}
				return m, s
			}
			a, as := random()
			b, bs := random()
			Expect(ids(&a)).To(Equal(sets.List(as)), "seed %d", seed)
			Expect(a.Count()).To(Equal(as.Len()))
			Expect(a.Any()).To(Equal(as.Len() > 0))
			for id := range universe + 70 {
				Expect(a.Has(domainID(id))).To(Equal(as.Has(id)))
			}
			and := a.And(&b)
			Expect(ids(&and)).To(Equal(sets.List(as.Intersection(bs))), "seed %d", seed)
			Expect(a.Intersects(&b)).To(Equal(as.Intersection(bs).Len() > 0))
			andNot := a.AndNot(&b)
			Expect(ids(&andNot)).To(Equal(sets.List(as.Difference(bs))), "seed %d", seed)
			or := a.Clone()
			or.Or(&b)
			Expect(ids(&or)).To(Equal(sets.List(as.Union(bs))), "seed %d", seed)
			Expect(ids(&a)).To(Equal(sets.List(as)), "Or must not change its argument or the clone's source")
			Expect(or.Equal(&a)).To(Equal(as.Union(bs).Equal(as)))
			Expect(a.Equal(&a)).To(BeTrue())
			for id := range universe + 70 {
				Expect(a.CountBelow(domainID(id))).To(Equal(len(lo.Filter(sets.List(as), func(x int, _ int) bool { return x < id }))))
			}

			// rotated iteration visits ids >= start ascending, then ids < start ascending
			start := r.Intn(universe + 70)
			var rotated []int
			a.ForEachFrom(domainID(start), func(id domainID) bool { rotated = append(rotated, int(id)); return true })
			expected := append(lo.Filter(sets.List(as), func(id int, _ int) bool { return id >= start }), lo.Filter(sets.List(as), func(id int, _ int) bool { return id < start })...)
			Expect(append([]int{}, rotated...)).To(Equal(expected), "seed %d start %d", seed, start)
			// and stops when asked
			var first []int
			a.ForEachFrom(domainID(start), func(id domainID) bool { first = append(first, int(id)); return false })
			Expect(append([]int{}, first...)).To(Equal(lo.Subset(expected, 0, 1)))
		}
	})
	It("should not allocate for small masks", func() {
		var a, b domainMask
		a.Set(3)
		b.Set(5)
		Expect(testing.AllocsPerRun(100, func() {
			c := a.And(&b)
			c.Or(&a)
			_ = c.AndNot(&b)
		})).To(BeZero())
	})
})
