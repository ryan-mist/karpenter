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
	"context"
	"fmt"
	"math/rand"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	clock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	fakecr "sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/scheduling"
)

// The index-vs-list differential: random churn of pods, nodes and namespaces applied to a fake API server and fed to
// an index through the State's write verbs, as the informer feed does. At checkpoints, random count keys (from random
// spread constraints and affinity terms) with random excluded pods are counted both ways, and must be equal. Between
// pinning a snapshot and reading it, more churn happens: the index must answer from the pinned facts, for keys
// registered at the pin and for keys first needed later.

const churnTopologyKey = "example.com/rack"

type churn struct {
	ctx  context.Context
	r    *rand.Rand
	kube client.Client
	s    *State
	clk  *clock.FakeClock
	// stats
	ops, checks, keys, hits, registered, scanned, excludedCounted int
}

func newChurn(seed int64) *churn {
	clk := clock.NewFakeClock(time.Now())
	kube := fakecr.NewClientBuilder().Build()
	c := &churn{ctx: context.Background(), r: rand.New(rand.NewSource(seed)), kube: kube, clk: clk} //nolint:gosec // deterministic test inputs
	c.s = NewState(clk, kube, nil, WithIndex(true))
	for i := range 3 {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("ns-%d", i)}}
		Expect(kube.Create(c.ctx, ns)).To(Succeed())
	}
	return c
}

func (c *churn) pick(values ...string) string { return values[c.r.Intn(len(values))] }
func (c *churn) chance(p float64) bool        { return c.r.Float64() < p }

func (c *churn) nodeLabels(name string) map[string]string {
	l := map[string]string{corev1.LabelTopologyZone: c.pick("z0", "z1", "z2")}
	if !c.chance(0.15) {
		l[corev1.LabelHostname] = name
	}
	if c.chance(0.6) {
		l[churnTopologyKey] = c.pick("r0", "r1", "r2", "r3")
	}
	if c.chance(0.3) {
		l["size"] = c.pick("small", "large")
	}
	return l
}

func (c *churn) taints() []corev1.Taint {
	if c.chance(0.7) {
		return nil
	}
	return []corev1.Taint{{Key: "dedicated", Value: c.pick("a", "b"), Effect: corev1.TaintEffect(c.pick(string(corev1.TaintEffectNoSchedule), string(corev1.TaintEffectNoExecute)))}}
}

func (c *churn) podLabels() map[string]string {
	if c.chance(0.1) {
		return nil
	}
	l := map[string]string{"app": c.pick("web", "db", "cache")}
	if c.chance(0.4) {
		l["tier"] = c.pick("1", "2")
	}
	return l
}

func (c *churn) nodes() []corev1.Node {
	list := &corev1.NodeList{}
	Expect(c.kube.List(c.ctx, list)).To(Succeed())
	return list.Items
}

func (c *churn) pods() []corev1.Pod {
	list := &corev1.PodList{}
	Expect(c.kube.List(c.ctx, list)).To(Succeed())
	return list.Items
}

// feedPod feeds the pod as the API server has it now, or its deletion
func (c *churn) feedPod(key client.ObjectKey, uid types.UID) {
	p := &corev1.Pod{}
	if err := c.kube.Get(c.ctx, key, p); apierrors.IsNotFound(err) {
		c.s.DeletePod(uid)
		return
	} else {
		Expect(err).ToNot(HaveOccurred())
	}
	c.s.UpdatePod(p)
}

func (c *churn) feedNode(name string) {
	n := &corev1.Node{}
	if err := c.kube.Get(c.ctx, client.ObjectKey{Name: name}, n); apierrors.IsNotFound(err) {
		c.s.DeleteNode(name)
		return
	} else {
		Expect(err).ToNot(HaveOccurred())
	}
	c.s.UpdateNode(n)
}

// step applies one random change and feeds it
func (c *churn) step() {
	c.ops++
	nodes, pods := c.nodes(), c.pods()
	switch op := c.r.Intn(100); {
	case op < 12 || len(nodes) == 0: // add a node (or re-add a deleted one's name)
		name := fmt.Sprintf("node-%d", c.r.Intn(16))
		n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: c.nodeLabels(name)}, Spec: corev1.NodeSpec{Taints: c.taints()}}
		if err := c.kube.Create(c.ctx, n); err != nil {
			Expect(apierrors.IsAlreadyExists(err)).To(BeTrue())
		}
		c.feedNode(name)
	case op < 22: // relabel or retaint a node
		n := nodes[c.r.Intn(len(nodes))]
		if c.chance(0.7) {
			n.Labels = c.nodeLabels(n.Name)
		} else {
			n.Spec.Taints = c.taints()
		}
		Expect(c.kube.Update(c.ctx, &n)).To(Succeed())
		c.feedNode(n.Name)
	case op < 25: // a status-only change (no fact changes)
		n := nodes[c.r.Intn(len(nodes))]
		n.Annotations = map[string]string{"touched": fmt.Sprint(c.ops)}
		Expect(c.kube.Update(c.ctx, &n)).To(Succeed())
		c.feedNode(n.Name)
	case op < 30: // delete a node; its pods stay bound to it
		n := nodes[c.r.Intn(len(nodes))]
		Expect(c.kube.Delete(c.ctx, &n)).To(Succeed())
		c.feedNode(n.Name)
	case op < 60 || len(pods) == 0: // add a pod: bound to a node (maybe one that doesn't exist), or pending
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: fmt.Sprintf("pod-%d", c.ops), Namespace: c.pick("ns-0", "ns-1", "ns-2"), Labels: c.podLabels(),
			UID: types.UID(fmt.Sprintf("uid-%d", c.ops)),
		}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
		if !c.chance(0.15) {
			p.Spec.NodeName = fmt.Sprintf("node-%d", c.r.Intn(18))
		}
		Expect(c.kube.Create(c.ctx, p)).To(Succeed())
		c.feedPod(client.ObjectKeyFromObject(p), p.UID)
	case op < 68: // relabel a pod
		p := pods[c.r.Intn(len(pods))]
		p.Labels = c.podLabels()
		Expect(c.kube.Update(c.ctx, &p)).To(Succeed())
		c.feedPod(client.ObjectKeyFromObject(&p), p.UID)
	case op < 74: // bind a pending pod, or finish one
		p := pods[c.r.Intn(len(pods))]
		if p.Spec.NodeName == "" {
			p.Spec.NodeName = fmt.Sprintf("node-%d", c.r.Intn(16))
		} else {
			p.Status.Phase = corev1.PodPhase(c.pick(string(corev1.PodSucceeded), string(corev1.PodFailed)))
		}
		Expect(c.kube.Update(c.ctx, &p)).To(Succeed())
		c.feedPod(client.ObjectKeyFromObject(&p), p.UID)
	case op < 80: // start terminating a pod: it has a finalizer, so it stays with a deletion timestamp
		p := pods[c.r.Intn(len(pods))]
		if p.DeletionTimestamp == nil {
			p.Finalizers = []string{"example.com/hold"}
			Expect(c.kube.Update(c.ctx, &p)).To(Succeed())
			c.feedPod(client.ObjectKeyFromObject(&p), p.UID)
			Expect(c.kube.Delete(c.ctx, &p)).To(Succeed())
		}
		c.feedPod(client.ObjectKeyFromObject(&p), p.UID)
	case op < 84: // replay an event: a resync delivers an object the index already has
		if p := pods[c.r.Intn(len(pods))]; c.chance(0.5) {
			c.s.UpdatePod(&p)
		} else if len(nodes) > 0 {
			c.s.UpdateNode(&nodes[c.r.Intn(len(nodes))])
		}
	default: // delete a pod
		p := pods[c.r.Intn(len(pods))]
		if len(p.Finalizers) > 0 {
			p.Finalizers = nil
			Expect(client.IgnoreNotFound(c.kube.Update(c.ctx, &p))).To(Succeed())
		} else {
			Expect(c.kube.Delete(c.ctx, &p)).To(Succeed())
		}
		c.feedPod(client.ObjectKeyFromObject(&p), p.UID)
	}
}

// key returns a random count key, as a random spread constraint or affinity term would have
func (c *churn) key() *countKey {
	topologyKey := c.pick(corev1.LabelTopologyZone, corev1.LabelHostname, churnTopologyKey, "size")
	namespaces := sets.New(c.pick("ns-0", "ns-1", "ns-2"))
	if c.chance(0.3) {
		namespaces.Insert(c.pick("ns-0", "ns-1", "ns-2", "ns-9"))
	}
	if c.chance(0.05) {
		namespaces = sets.New("") // as a List without a namespace: every namespace
	}
	var selector *metav1.LabelSelector
	switch c.r.Intn(7) {
	case 0: // nil: every pod, as countDomains lists it
	case 1:
		selector = &metav1.LabelSelector{}
	case 2, 3:
		selector = &metav1.LabelSelector{MatchLabels: map[string]string{"app": c.pick("web", "db", "cache")}}
	case 4:
		selector = &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "app", Operator: metav1.LabelSelectorOpNotIn, Values: []string{c.pick("web", "db")}}}}
	case 5:
		selector = &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "tier", Operator: metav1.LabelSelectorOperator(c.pick(string(metav1.LabelSelectorOpExists), string(metav1.LabelSelectorOpDoesNotExist)))}}}
	case 6:
		selector = &metav1.LabelSelector{MatchLabels: map[string]string{"bad key!": "x"}} // invalid: selects nothing
	}
	pod := &corev1.Pod{}
	if c.chance(0.4) {
		pod.Spec.NodeSelector = map[string]string{corev1.LabelTopologyZone: c.pick("z0", "z1")}
	}
	if c.chance(0.3) {
		pod.Spec.Tolerations = []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpEqual, Value: c.pick("a", "b")}}
	}
	honor, ignore := corev1.NodeInclusionPolicyHonor, corev1.NodeInclusionPolicyIgnore
	taintPolicy, affinityPolicy := lo.Ternary(c.chance(0.4), &honor, &ignore), lo.Ternary(c.chance(0.6), &honor, &ignore)
	groupType := groupTypeSpread
	if c.chance(0.3) {
		groupType = groupTypePodAntiAffinity
	}
	return newGroupIdentity(groupType, topologyKey, pod, namespaces, selector, 1, nil, taintPolicy, affinityPolicy).counts()
}

// byName returns the counts by domain name, without zeros
func byName(c *existingCounts, dicts domainDicts, topologyKey string) map[string]int32 {
	result := map[string]int32{}
	if isDenseKey(topologyKey) {
		dict := dicts.get(topologyKey)
		for id, n := range c.dense {
			if n != 0 {
				result[dict.name(domainID(id))] = n //nolint:gosec // ids are small
			}
		}
		return result
	}
	for domain, n := range c.sparse {
		if n -= c.minus[domain]; n != 0 {
			result[domain] = n
		}
	}
	return result
}

// check counts random keys both ways, with churn between pinning the index's snapshot and reading it
func (c *churn) check() []string {
	c.checks++
	pods := c.pods()
	excluded := sets.New[types.UID]()
	// the pods being scheduled, as Input.Pods: some existing ones (one of them twice), and one that doesn't exist
	var excludedPods []*corev1.Pod
	for i := range pods {
		if c.chance(0.2) {
			excluded.Insert(pods[i].UID)
			excludedPods = append(excludedPods, &pods[i])
		}
	}
	if len(excludedPods) > 0 {
		excludedPods = append(excludedPods, excludedPods[0])
	}
	excluded.Insert("not-a-pod")
	excludedPods = append(excludedPods, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns-0", UID: "not-a-pod"}})
	keys := make([]*countKey, 4+c.r.Intn(6))
	for i := range keys {
		keys[i] = c.key()
	}
	// the list counts, before the churn
	listDicts := domainDicts{}
	list := newListSource(c.kube, listDicts, excluded)
	want := make([]map[string]int32, len(keys))
	for i, key := range keys {
		counts, err := list.counts(c.ctx, key)
		Expect(err).ToNot(HaveOccurred())
		want[i] = byName(counts, listDicts, key.topologyKey)
	}
	// pin the first half (some may be registered already), churn, then read all
	indexDicts := domainDicts{}
	index := newIndexSource(c.s.index, indexDicts, excludedPods)
	index.pin(keys[:len(keys)/2])
	for range c.r.Intn(4) {
		c.step()
	}
	var mismatches []string
	for i, key := range keys {
		_, registered := index.pinned.groups.Get(key.id)
		counts, err := index.counts(c.ctx, key)
		Expect(err).ToNot(HaveOccurred())
		got := byName(counts, indexDicts, key.topologyKey)
		c.keys++
		switch {
		case registered:
			c.hits++
		case index.pinned.factGen == c.s.index.snapshot().factGen:
			c.registered++
		default:
			c.scanned++
		}
		if len(index.countableExcluded) > 0 {
			c.excludedCounted++
		}
		if !equalCounts(got, want[i]) {
			mismatches = append(mismatches, fmt.Sprintf("op %d key %q (registered at pin %v): index %v, list %v", c.ops, key.id, registered, got, want[i]))
		}
	}
	return mismatches
}

func equalCounts(a, b map[string]int32) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

var _ = Describe("Index", func() {
	It("should count like listing under churn", func() {
		total := &churn{}
		for seed := range int64(30) {
			c := newChurn(seed)
			for range 400 {
				c.step()
				if c.chance(0.1) {
					Expect(c.check()).To(BeEmpty(), "seed %d", seed)
				}
				if c.chance(0.02) {
					// let unused groups age out
					c.clk.Step(defaultGroupTTL + gcInterval)
				}
			}
			total.ops += c.ops
			total.checks += c.checks
			total.keys += c.keys
			total.hits += c.hits
			total.registered += c.registered
			total.scanned += c.scanned
			total.excludedCounted += c.excludedCounted
		}
		GinkgoWriter.Printf("churn: ops=%d checks=%d keys=%d hit=%d registered=%d scanned=%d excludedCounted=%d\n",
			total.ops, total.checks, total.keys, total.hits, total.registered, total.scanned, total.excludedCounted)
		// every path is exercised
		Expect(total.hits).To(BeNumerically(">", 1000))
		Expect(total.registered).To(BeNumerically(">", 300))
		Expect(total.scanned).To(BeNumerically(">", 300))
		Expect(total.excludedCounted).To(BeNumerically(">", 1000))
	})
	It("should keep its counts consistent with its facts after every write", func() {
		for seed := range int64(10) {
			c := newChurn(1000 + seed)
			keys := []*countKey{}
			for range 300 {
				c.step()
				if c.chance(0.2) {
					keys = append(keys, c.key())
					c.s.index.pin(keys[len(keys)-1:])
				}
				// every registered group's maintained counts equal a scan of the current facts
				s := c.s.index.snapshot()
				s.groups.All(func(_ string, g *groupCounts) bool {
					Expect(equalCounts(g.counts, s.scan(g.key).counts)).To(BeTrue(), "seed %d op %d key %q", seed, c.ops, g.key.id)
					return true
				})
			}
		}
	})
})

var _ = Describe("State in index mode", func() {
	var (
		ctx  context.Context
		kube client.Client
		s    *State
		pool = func() Input {
			np := &v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: "pool"}, Spec: v1.NodePoolSpec{Template: v1.NodeClaimTemplate{Spec: v1.NodeClaimTemplateSpec{
				Requirements: []v1.NodeSelectorRequirementWithMinValues{{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"a", "b"}}},
			}}}}
			return Input{NodePools: []*v1.NodePool{np}, InstanceTypes: map[string][]*cloudprovider.InstanceType{"pool": nil}}
		}
	)
	webSpread := func(name string, values ...string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", UID: types.UID(name), Labels: map[string]string{"app": "web"}},
			Spec: corev1.PodSpec{TopologySpreadConstraints: []corev1.TopologySpreadConstraint{{
				TopologyKey: corev1.LabelTopologyZone, MaxSkew: 1, WhenUnsatisfiable: corev1.DoNotSchedule,
				LabelSelector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "app", Operator: metav1.LabelSelectorOpIn, Values: values}}},
			}}}}
	}
	zoneA := Target{Requirements: scheduling.NewRequirements(scheduling.NewRequirement(corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, "a"))}
	BeforeEach(func() {
		// these specs feed the index directly, with no API objects to list, and look at the simulation's source, so the
		// shadow (-tags topologyshadow), which compares with mainline's engine listing, doesn't apply
		if shadow := newShadowSimulation; shadow != nil {
			newShadowSimulation = nil
			DeferCleanup(func() { newShadowSimulation = shadow })
		}
		ctx = context.Background()
		kube = fakecr.NewClientBuilder().Build()
		clk := clock.NewFakeClock(time.Now())
		s = NewState(clk, kube, state.NewCluster(clk, kube, fake.NewCloudProvider()), WithIndex(true))
		for _, z := range []string{"a", "b"} {
			s.UpdateNode(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-" + z, Labels: map[string]string{corev1.LabelTopologyZone: z}}})
		}
	})
	It("should count from the list until synced", func() {
		_, source := NewState(clock.NewFakeClock(time.Now()), kube, nil).sources()
		Expect(source).To(Equal(sourceDisabled))
		_, source = s.sources()
		Expect(source).To(Equal(sourceUnsynced))
		s.SetSynced(func() bool { return false })
		_, source = s.sources()
		Expect(source).To(Equal(sourceUnsynced))
		s.SetSynced(func() bool { return true })
		_, source = s.sources()
		Expect(source).To(Equal(sourceIndex))
	})
	It("should answer from the snapshot pinned when the simulation opened", func() {
		s.SetSynced(func() bool { return true })
		in := pool()
		first := webSpread("first", "web")
		in.Pods = []*corev1.Pod{first}
		sim, err := s.Simulate(ctx, in)
		Expect(err).ToNot(HaveOccurred())
		defer sim.Close()

		// two web pods arrive in zone a after the pin
		for _, name := range []string{"x", "y"} {
			s.UpdatePod(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", UID: types.UID(name), Labels: map[string]string{"app": "web"}},
				Spec: corev1.PodSpec{NodeName: "node-a"}, Status: corev1.PodStatus{Phase: corev1.PodRunning}})
		}
		// a registered key and a key first seen after the pin both count the pinned facts: zone a is empty
		_, err = sim.Requirements(first, scheduling.NewPodRequirements(first), zoneA)
		Expect(err).ToNot(HaveOccurred())
		later := webSpread("later", "web", "other")
		Expect(sim.Refresh(ctx, later)).To(Succeed())
		Expect(sim.(*simulation).src.(*indexSource).pinned.factGen).To(BeNumerically("<", s.index.snapshot().factGen))
		_, err = sim.Requirements(later, scheduling.NewPodRequirements(later), zoneA)
		Expect(err).ToNot(HaveOccurred())

		// a new simulation sees them: zone a is over skew
		in.Pods = []*corev1.Pod{later}
		fresh, err := s.Simulate(ctx, in)
		Expect(err).ToNot(HaveOccurred())
		defer fresh.Close()
		_, err = fresh.Requirements(later, scheduling.NewPodRequirements(later), zoneA)
		Expect(err).To(HaveOccurred())
	})
	It("should register all of a simulation's initial keys in one snapshot", func() {
		s.SetSynced(func() bool { return true })
		in := pool()
		in.Pods = []*corev1.Pod{webSpread("a", "web"), webSpread("b", "web", "x"), webSpread("c", "web", "y")}
		before := s.index.snapshot().gen
		sim, err := s.Simulate(ctx, in)
		Expect(err).ToNot(HaveOccurred())
		defer sim.Close()
		pinned := sim.(*simulation).src.(*indexSource).pinned
		Expect(pinned.groups.Len()).To(Equal(3))
		Expect(pinned.gen).To(Equal(before + 3))
		// the next simulation over the same pods takes the same snapshot, without the lock
		again, err := s.Simulate(ctx, in)
		Expect(err).ToNot(HaveOccurred())
		defer again.Close()
		Expect(again.(*simulation).src.(*indexSource).pinned).To(BeIdenticalTo(pinned))
	})
	It("should serve concurrent simulations while events arrive", func() {
		s.SetSynced(func() bool { return true })
		var wg sync.WaitGroup
		stop := make(chan struct{})
		for w := range 3 {
			wg.Go(func() {
				defer GinkgoRecover()
				for i := 0; ; i++ {
					select {
					case <-stop:
						return
					default:
					}
					uid := types.UID(fmt.Sprintf("w%d-%d", w, i%50))
					if i%7 == 0 {
						s.DeletePod(uid)
						continue
					}
					s.UpdatePod(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: string(uid), Namespace: "ns", UID: uid, ResourceVersion: fmt.Sprint(i),
						Labels: map[string]string{"app": lo.Ternary(i%2 == 0, "web", "db")}},
						Spec: corev1.PodSpec{NodeName: lo.Ternary(i%3 == 0, "node-a", "node-b")}, Status: corev1.PodStatus{Phase: corev1.PodRunning}})
					if i%11 == 0 {
						s.UpdateNode(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-b", ResourceVersion: fmt.Sprint(i),
							Labels: map[string]string{corev1.LabelTopologyZone: lo.Ternary(i%2 == 0, "a", "b")}}})
					}
				}
			})
		}
		var sims sync.WaitGroup
		for range 4 {
			sims.Go(func() {
				defer GinkgoRecover()
				for i := range 200 {
					in := pool()
					p := webSpread(fmt.Sprintf("p-%d", i), "web", fmt.Sprint(i%5))
					in.Pods = []*corev1.Pod{p}
					sim, err := s.Simulate(ctx, in)
					Expect(err).ToNot(HaveOccurred())
					_, _ = sim.Requirements(p, scheduling.NewPodRequirements(p), zoneA)
					Expect(sim.Refresh(ctx, webSpread(p.Name, "web", "late", fmt.Sprint(i%7)))).To(Succeed())
					sim.Close()
				}
			})
		}
		sims.Wait()
		close(stop)
		wg.Wait()
	})
	It("should ignore events it can't index", func() {
		s.UpdatePod(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "no-uid", Namespace: "ns"}})
		s.UpdateNode(&corev1.Node{})
		Expect(s.index.pods).To(BeEmpty())
		Expect(s.index.nodes).To(HaveLen(2))
	})
	It("should do nothing on writes in list mode", func() {
		l := NewState(clock.NewFakeClock(time.Now()), kube, nil)
		l.UpdatePod(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: "1"}})
		l.DeletePod("1")
		l.UpdateNode(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n"}})
		l.DeleteNode("n")
		l.SetSynced(func() bool { return true })
		Expect(l.Synced()).To(BeFalse())
	})
})
