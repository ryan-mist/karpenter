//go:build topologyshadow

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
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	fakecr "sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/scheduling"
)

// The differential test: random clusters, NodePools and workloads, scheduled through a shadowSimulation that compares
// every call of the overlay engine with mainline's engine, and every group after every call.

var _ = Describe("Shadow differential", func() {
	for _, index := range []bool{false, true} {
		for _, ignore := range []bool{false, true} {
			It(fmt.Sprintf("should make the same decisions as mainline's engine (ignorePreferences=%v, index=%v)", ignore, index), func() {
				stats := &diffStats{}
				for seed := range int64(400) {
					Expect(runDifferential(seed, ignore, index, stats)).To(BeEmpty(), "seed %d", seed)
				}
				// the fixtures exercise every kind of decision
				GinkgoWriter.Printf("stats %+v\n", *stats)
				Expect(stats.groups).To(BeNumerically(">", 2000))
				Expect(stats.inverse).To(BeNumerically(">", 200))
				Expect(stats.ordered).To(BeNumerically(">", 500))
				Expect(stats.placed).To(BeNumerically(">", 1500))
				Expect(stats.failed).To(BeNumerically(">", 500))
				Expect(stats.relaxed).To(BeNumerically(">", 200))
			})
		}
	}
})

// FuzzShadow is the differential test for go test -fuzz
func FuzzShadow(f *testing.F) {
	for seed := range int64(20) {
		f.Add(seed, false)
	}
	f.Fuzz(func(t *testing.T, seed int64, ignore bool) {
		if mismatches := runDifferential(seed, ignore, seed%2 == 1, &diffStats{}); len(mismatches) > 0 {
			t.Fatalf("seed %d: %v", seed, mismatches)
		}
	})
}

type diffStats struct {
	groups, inverse, ordered, placed, failed, relaxed int
}

type fakeAntiAffinityPods struct {
	pods  []*corev1.Pod
	nodes []*corev1.Node
}

func (f *fakeAntiAffinityPods) ForPodsWithAntiAffinity(fn func(*corev1.Pod, *corev1.Node) bool) {
	for i := range f.pods {
		if !fn(f.pods[i], f.nodes[i]) {
			return
		}
	}
}

type diffGen struct {
	r *rand.Rand
	n int
}

func (g *diffGen) pick(values ...string) string { return values[g.r.Intn(len(values))] }
func (g *diffGen) chance(p float64) bool        { return g.r.Float64() < p }
func (g *diffGen) name(prefix string) string {
	g.n++
	return fmt.Sprintf("%s-%d", prefix, g.n)
}

var diffKeys = []string{corev1.LabelTopologyZone, corev1.LabelHostname, "example.com/rack"}

func (g *diffGen) zone() string { return g.pick("z0", "z1", "z2", "z3") }
func (g *diffGen) host() string { return fmt.Sprintf("node-%d", 1+g.r.Intn(12)) }
func (g *diffGen) pickOp() corev1.NodeSelectorOperator {
	return []corev1.NodeSelectorOperator{corev1.NodeSelectorOpIn, corev1.NodeSelectorOpNotIn}[g.r.Intn(2)]
}
func (g *diffGen) rack() string { return g.pick("r0", "r1", "r2") }

func (g *diffGen) taints() []corev1.Taint {
	var taints []corev1.Taint
	if g.chance(0.3) {
		taints = append(taints, corev1.Taint{Key: "t0", Value: "v", Effect: corev1.TaintEffectNoSchedule})
	}
	if g.chance(0.3) {
		taints = append(taints, corev1.Taint{Key: "t1", Effect: corev1.TaintEffectPreferNoSchedule})
	}
	return taints
}

func (g *diffGen) tolerations() []corev1.Toleration {
	var tolerations []corev1.Toleration
	if g.chance(0.4) {
		tolerations = append(tolerations, corev1.Toleration{Key: "t0", Operator: corev1.TolerationOpEqual, Value: "v", Effect: corev1.TaintEffectNoSchedule})
	}
	if g.chance(0.2) {
		tolerations = append(tolerations, corev1.Toleration{Key: "t1", Operator: corev1.TolerationOpExists})
	}
	return tolerations
}

func (g *diffGen) appLabels() map[string]string {
	l := map[string]string{"app": g.pick("a", "b", "c")}
	if g.chance(0.5) {
		l["tier"] = g.pick("x", "y")
	}
	return l
}

func (g *diffGen) selector() *metav1.LabelSelector {
	switch g.r.Intn(8) {
	case 0:
		return nil
	case 1:
		return &metav1.LabelSelector{}
	case 2:
		return &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "app", Operator: metav1.LabelSelectorOpIn, Values: []string{"a", "b"}}}}
	case 3:
		return &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "tier", Operator: metav1.LabelSelectorOpExists}}}
	case 4:
		return &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "app", Operator: metav1.LabelSelectorOpNotIn, Values: []string{"c"}}}}
	}
	return &metav1.LabelSelector{MatchLabels: map[string]string{"app": g.pick("a", "b", "c")}}
}

func (g *diffGen) term() corev1.PodAffinityTerm {
	t := corev1.PodAffinityTerm{TopologyKey: g.pick(diffKeys...), LabelSelector: g.selector()}
	switch g.r.Intn(7) {
	case 0:
		t.Namespaces = []string{g.pick("ns-0", "ns-1")}
	case 1:
		t.NamespaceSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"team": g.pick("x", "y")}}
	case 2:
		// both: the selected namespaces and the listed ones (review2 S3, M18)
		t.Namespaces = []string{g.pick("ns-0", "ns-1", "ns-2")}
		t.NamespaceSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"team": g.pick("x", "y")}}
	}
	return t
}

func (g *diffGen) policy() *corev1.NodeInclusionPolicy {
	switch g.r.Intn(3) {
	case 0:
		return lo.ToPtr(corev1.NodeInclusionPolicyHonor)
	case 1:
		return lo.ToPtr(corev1.NodeInclusionPolicyIgnore)
	}
	return nil
}

func (g *diffGen) affinity() *corev1.Affinity {
	if g.chance(0.3) {
		return nil
	}
	a := &corev1.Affinity{}
	if g.chance(0.4) {
		a.PodAffinity = &corev1.PodAffinity{}
		if g.chance(0.6) {
			a.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution = []corev1.PodAffinityTerm{g.term()}
		}
		if g.chance(0.5) {
			a.PodAffinity.PreferredDuringSchedulingIgnoredDuringExecution = []corev1.WeightedPodAffinityTerm{{Weight: 1, PodAffinityTerm: g.term()}}
		}
	}
	if g.chance(0.6) {
		a.PodAntiAffinity = &corev1.PodAntiAffinity{}
		if g.chance(0.7) {
			a.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution = []corev1.PodAffinityTerm{g.term()}
		}
		if g.chance(0.4) {
			a.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution = []corev1.WeightedPodAffinityTerm{{Weight: 1, PodAffinityTerm: g.term()}}
		}
	}
	if g.chance(0.3) {
		a.NodeAffinity = &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{
			{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{g.zone(), g.zone()}}}},
			{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "example.com/rack", Operator: corev1.NodeSelectorOpNotIn, Values: []string{g.rack()}}}},
		}}}
	}
	return a
}

func (g *diffGen) spreads() []corev1.TopologySpreadConstraint {
	var tscs []corev1.TopologySpreadConstraint
	for range g.r.Intn(3) {
		tsc := corev1.TopologySpreadConstraint{
			TopologyKey:        g.pick(diffKeys...),
			MaxSkew:            1 + g.r.Int31n(2),
			WhenUnsatisfiable:  lo.Ternary(g.chance(0.6), corev1.DoNotSchedule, corev1.ScheduleAnyway),
			LabelSelector:      g.selector(),
			NodeTaintsPolicy:   g.policy(),
			NodeAffinityPolicy: g.policy(),
		}
		if g.chance(0.2) {
			tsc.MinDomains = new(1 + g.r.Int31n(4))
		}
		// mainline (and the overlay) dereference a nil selector with matchLabelKeys (FINDINGS F5)
		if g.chance(0.2) && tsc.LabelSelector != nil {
			tsc.MatchLabelKeys = []string{"tier"}
		}
		tscs = append(tscs, tsc)
	}
	return tscs
}

func (g *diffGen) pod(namespace string) *corev1.Pod {
	labels := g.appLabels()
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: g.name("pod"), Namespace: namespace, UID: types.UID(g.name("uid")), Labels: labels},
		Spec: corev1.PodSpec{
			Affinity:                  g.affinity(),
			Tolerations:               g.tolerations(),
			TopologySpreadConstraints: g.spreads(),
		},
	}
	if g.chance(0.2) {
		p.Spec.NodeSelector = map[string]string{corev1.LabelTopologyZone: g.zone()}
	}
	// pods restricted by hostname, so that hostname groups see pod domains narrower than Exists on targets that don't
	// take the hostname fast path (review2 S3, M12)
	switch g.r.Intn(10) {
	case 0:
		if p.Spec.NodeSelector == nil {
			p.Spec.NodeSelector = map[string]string{}
		}
		p.Spec.NodeSelector[corev1.LabelHostname] = g.host()
	case 1:
		if p.Spec.Affinity == nil {
			p.Spec.Affinity = &corev1.Affinity{}
		}
		if p.Spec.Affinity.NodeAffinity == nil {
			p.Spec.Affinity.NodeAffinity = &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
				MatchExpressions: []corev1.NodeSelectorRequirement{{Key: corev1.LabelHostname, Operator: g.pickOp(), Values: []string{g.host(), g.host()}}},
			}}}}
		}
	}
	return p
}

// relaxed returns a copy of the pod with its preferences dropped, and a toleration of PreferNoSchedule taints
// added, the way the scheduler relaxes pods, or nil if there's nothing to relax
func (g *diffGen) relaxed(p *corev1.Pod) *corev1.Pod {
	r := p.DeepCopy()
	changed := false
	if a := r.Spec.Affinity; a != nil {
		if a.PodAffinity != nil && len(a.PodAffinity.PreferredDuringSchedulingIgnoredDuringExecution) > 0 {
			a.PodAffinity.PreferredDuringSchedulingIgnoredDuringExecution = nil
			changed = true
		}
		if a.PodAntiAffinity != nil && len(a.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution) > 0 {
			a.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution = nil
			changed = true
		}
	}
	if tscs := lo.Filter(r.Spec.TopologySpreadConstraints, func(t corev1.TopologySpreadConstraint, _ int) bool {
		return t.WhenUnsatisfiable == corev1.DoNotSchedule
	}); len(tscs) != len(r.Spec.TopologySpreadConstraints) {
		r.Spec.TopologySpreadConstraints = tscs
		changed = true
	}
	if g.chance(0.5) {
		r.Spec.Tolerations = append(r.Spec.Tolerations, corev1.Toleration{Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectPreferNoSchedule})
		changed = true
	}
	return lo.Ternary(changed, r, nil)
}

// diffFixture is a random cluster, its NodePools and the pods to schedule
type diffFixture struct {
	kube          client.Client
	cluster       *fakeAntiAffinityPods
	stateNodes    []*state.StateNode
	nodes         []*corev1.Node
	existing      []*corev1.Pod
	nodePools     []*v1.NodePool
	instanceTypes map[string][]*cloudprovider.InstanceType
	pods          []*corev1.Pod
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

// runDifferential builds a random cluster and schedules a random workload through a shadow simulation, returning the
// differences it found
func runDifferential(seed int64, ignore, index bool, stats *diffStats) []string {
	ctx := context.Background()
	g := &diffGen{r: rand.New(rand.NewSource(seed))} //nolint:gosec // deterministic seed for reproducible test inputs
	f := &diffFixture{kube: fakecr.NewClientBuilder().Build(), cluster: &fakeAntiAffinityPods{}, instanceTypes: map[string][]*cloudprovider.InstanceType{}}
	for _, ns := range []struct{ name, team string }{{"ns-0", "x"}, {"ns-1", "y"}} {
		must(f.kube.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns.name, Labels: map[string]string{"team": ns.team}}}))
	}
	g.nodes(ctx, f)
	g.existingPods(ctx, f)
	g.nodePools(f)
	g.pendingPods(f)

	var mismatches []string
	report := func(m string) { mismatches = append(mismatches, m) }
	in := Input{Pods: f.pods, StateNodes: f.stateNodes, NodePools: f.nodePools, InstanceTypes: f.instanceTypes, IgnorePreferences: ignore}
	sources := listSources
	if index {
		// the overlay counts from an index fed with the fixture's pods and nodes; mainline's engine lists them
		s := NewState(clocktesting.NewFakeClock(time.Now()), f.kube, nil, WithIndex(true))
		nodes := &corev1.NodeList{}
		must(f.kube.List(ctx, nodes))
		for i := range nodes.Items {
			s.UpdateNode(&nodes.Items[i])
		}
		pods := &corev1.PodList{}
		must(f.kube.List(ctx, pods))
		for i := range pods.Items {
			s.UpdatePod(&pods.Items[i])
		}
		s.SetSynced(func() bool { return true })
		var source string
		sources, source = s.sources()
		Expect(source).To(Equal(sourceIndex))
	}
	sim, err := newShadow(ctx, f.kube, f.cluster, in, uint64(seed), report, true, sources) //nolint:gosec // seeds are small and non-negative
	if err != nil {
		return append(mismatches, err.Error())
	}
	defer sim.Close()
	g.schedule(ctx, sim, f, report, stats)
	stats.groups += len(sim.overlay.groups)
	stats.inverse += len(sim.overlay.inverseGroups)
	stats.ordered += sim.ordered
	return mismatches
}

// nodes adds nodes, some without the rack or hostname labels, and in-flight NodeClaims
func (g *diffGen) nodes(ctx context.Context, f *diffFixture) {
	for range g.r.Intn(7) {
		name := g.name("node")
		labels := map[string]string{corev1.LabelTopologyZone: g.zone()}
		if g.chance(0.8) {
			labels[corev1.LabelHostname] = name
		}
		if g.chance(0.7) {
			labels["example.com/rack"] = g.rack()
		}
		n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}, Spec: corev1.NodeSpec{Taints: g.taints()}}
		must(f.kube.Create(ctx, n))
		f.nodes = append(f.nodes, n)
		if g.chance(0.85) {
			sn := state.NewNode()
			sn.Node = n
			f.stateNodes = append(f.stateNodes, sn)
		}
	}
	for range g.r.Intn(3) {
		sn := state.NewNode()
		sn.NodeClaim = &v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: g.name("inflight"), Labels: map[string]string{
			corev1.LabelTopologyZone: g.zone(), corev1.LabelHostname: g.name("inflight-host"),
		}}}
		f.stateNodes = append(f.stateNodes, sn)
	}
}

// existingPods adds bound pods, some on a node that doesn't exist, some with required anti-affinity in cluster state
func (g *diffGen) existingPods(ctx context.Context, f *diffFixture) {
	for range g.r.Intn(15) {
		p := g.pod(g.pick("ns-0", "ns-1"))
		p.Spec.TopologySpreadConstraints = nil
		p.Status.Phase = corev1.PodRunning
		if len(f.nodes) == 0 || g.chance(0.05) {
			p.Spec.NodeName = "missing"
		} else {
			n := f.nodes[g.r.Intn(len(f.nodes))]
			p.Spec.NodeName = n.Name
			if p.Spec.Affinity != nil && p.Spec.Affinity.PodAntiAffinity != nil && len(p.Spec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution) > 0 {
				f.cluster.pods = append(f.cluster.pods, p)
				f.cluster.nodes = append(f.cluster.nodes, n)
			}
		}
		must(f.kube.Create(ctx, p))
		f.existing = append(f.existing, p)
	}
}

// nodePools adds NodePools and their instance types
func (g *diffGen) nodePools(f *diffFixture) {
	for range 1 + g.r.Intn(3) {
		np := &v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: g.name("np")}}
		switch g.r.Intn(4) {
		case 0:
			np.Spec.Template.Spec.Requirements = []v1.NodeSelectorRequirementWithMinValues{{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{g.zone(), g.zone()}}}
		case 1:
			np.Spec.Template.Spec.Requirements = []v1.NodeSelectorRequirementWithMinValues{{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpNotIn, Values: []string{g.zone()}}}
		}
		if g.chance(0.4) {
			np.Spec.Template.Labels = map[string]string{"example.com/rack": g.rack()}
		}
		np.Spec.Template.Spec.Taints = g.taints()
		f.nodePools = append(f.nodePools, np)
		var its []*cloudprovider.InstanceType
		for range g.r.Intn(4) {
			it := &cloudprovider.InstanceType{Name: g.name("it"), Requirements: scheduling.NewRequirements()}
			if g.chance(0.8) {
				it.Requirements.Add(scheduling.NewRequirement(corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, g.zone(), g.zone(), g.zone()))
			}
			if g.chance(0.3) {
				it.Requirements.Add(scheduling.NewRequirement("example.com/rack", corev1.NodeSelectorOpIn, g.rack()))
			}
			its = append(its, it)
		}
		f.instanceTypes[np.Name] = its
	}
}

// pendingPods adds the pods to schedule: new pods, and existing pods that move
func (g *diffGen) pendingPods(f *diffFixture) {
	for range 2 + g.r.Intn(12) {
		f.pods = append(f.pods, g.pod(g.pick("ns-0", "ns-1")))
	}
	for _, p := range f.existing {
		if g.chance(0.2) {
			moving := p.DeepCopy()
			moving.Spec.NodeName = ""
			f.pods = append(f.pods, moving)
		}
	}
}

// newNodeClaim returns a new NodeClaim target from a random NodePool: a planned hostname, or sometimes a hostname
// NotIn requirement with one value, which takes mainline's hostname fast path, or an In requirement with several
func (g *diffGen) newNodeClaim(f *diffFixture) Target {
	np := f.nodePools[g.r.Intn(len(f.nodePools))]
	hostname := g.name("placeholder")
	requirements := scheduling.NewNodeSelectorRequirementsWithMinValues(np.Spec.Template.Spec.Requirements...)
	requirements.Add(scheduling.NewLabelRequirements(np.Spec.Template.Labels).Values()...)
	target := Target{Hostname: hostname, Taints: np.Spec.Template.Spec.Taints, Requirements: requirements, Planned: true}
	switch r := g.r.Float64(); {
	case r < 0.15:
		requirements.Add(scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpNotIn, g.pick("node-1", "node-2", "node-3", hostname)))
		target.Hostname = ""
	case r < 0.25:
		// several hostnames: no fast path, the In path over the node's values
		requirements.Add(scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpIn, g.host(), g.host(), g.host()))
		target.Hostname = ""
	default:
		requirements.Add(scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpIn, hostname))
	}
	return target
}

// schedule schedules the pods as the scheduler would: each pod, relaxed once at random, onto the first candidate that
// takes it: the state nodes, then the NodeClaims planned so far, then a new NodeClaim
func (g *diffGen) schedule(ctx context.Context, sim *shadowSimulation, f *diffFixture, report func(string), stats *diffStats) {
	var targets []Target
	for _, sn := range f.stateNodes {
		t := Target{Requirements: scheduling.NewLabelRequirements(sn.Labels())}
		if sn.Node != nil {
			t.Taints = sn.Node.Spec.Taints
		}
		targets = append(targets, t)
	}
	for _, p := range f.pods {
		attempt := []*corev1.Pod{p}
		if r := g.relaxed(p); r != nil && g.chance(0.5) {
			attempt = append(attempt, r)
		}
		for i, pod := range attempt {
			if i > 0 {
				stats.relaxed++
				if err := sim.Refresh(ctx, pod); err != nil {
					report("refresh error " + err.Error())
				}
			}
			podRequirements := scheduling.NewPodRequirements(pod)
			sim.ZoneConstraints(pod, podRequirements)
			if target, ok := g.place(sim, pod, podRequirements, append(append([]Target{}, targets...), g.newNodeClaim(f)), stats); ok {
				if target.Planned {
					targets = append(targets, target)
				}
				break
			}
		}
		if len(attempt) > 1 {
			// restore the unrelaxed pod, as the scheduler does
			if err := sim.Refresh(ctx, p); err != nil {
				report("refresh error " + err.Error())
			}
		}
	}
}

// place places the pod on the first candidate that takes it, returning the target with its final requirements
func (g *diffGen) place(sim *shadowSimulation, pod *corev1.Pod, podRequirements scheduling.Requirements, candidates []Target, stats *diffStats) (Target, bool) {
	for _, target := range candidates {
		if scheduling.Taints(target.Taints).ToleratesPod(pod) != nil {
			continue
		}
		if target.Requirements.Compatible(podRequirements, lo.Ternary(target.Planned, scheduling.AllowUndefinedWellKnownLabels, nil)) != nil {
			continue
		}
		requirements, err := sim.Requirements(pod, podRequirements, target)
		if err != nil || requirements.Compatible(podRequirements, scheduling.AllowUndefinedWellKnownLabels) != nil {
			stats.failed++
			continue
		}
		requirements.Add(podRequirements.Values()...)
		// a NodeClaim sometimes settles on one zone of its options
		if zones := requirements.Get(corev1.LabelTopologyZone); target.Planned && zones.Operator() == corev1.NodeSelectorOpIn && zones.Len() > 1 && g.chance(0.5) {
			requirements.Add(scheduling.NewRequirement(corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, zones.Any()))
		}
		target.Requirements = requirements
		sim.Place(pod, target)
		stats.placed++
		return target, true
	}
	return Target{}, false
}

var _ client.Client = (*snapshotClient)(nil)
