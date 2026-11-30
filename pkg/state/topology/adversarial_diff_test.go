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

// Adversarial differential cases (ts-review2). Each case builds a fixture and drives a shadowSimulation with
// compareAll, collecting every mismatch.

import (
	"context"
	"fmt"
	"maps"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	fakecr "sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/state/topology/internal/engine"
)

type adv struct {
	ctx context.Context
	f   *diffFixture
	g   *diffGen
	uid int
}

func newAdv(seed int64) *adv {
	a := &adv{ctx: context.Background(), g: &diffGen{r: rand.New(rand.NewSource(seed))}} //nolint:gosec
	a.f = &diffFixture{kube: fakecr.NewClientBuilder().Build(), cluster: &fakeAntiAffinityPods{}, instanceTypes: map[string][]*cloudprovider.InstanceType{}}
	for _, ns := range []struct{ name, team string }{{"ns-0", "x"}, {"ns-1", "y"}, {"ns-2", "x"}} {
		must(a.f.kube.Create(a.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns.name, Labels: map[string]string{"team": ns.team}}}))
	}
	return a
}

type nodeOpts struct {
	noHostname, notState, deleting bool
	rack                           string
	taints                         []corev1.Taint
	labels                         map[string]string
}

func (a *adv) node(name, zone string, o nodeOpts) *corev1.Node {
	labels := map[string]string{corev1.LabelTopologyZone: zone}
	if !o.noHostname {
		labels[corev1.LabelHostname] = name
	}
	if o.rack != "" {
		labels["example.com/rack"] = o.rack
	}
	maps.Copy(labels, o.labels)
	n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}, Spec: corev1.NodeSpec{Taints: o.taints}}
	must(a.f.kube.Create(a.ctx, n))
	a.f.nodes = append(a.f.nodes, n)
	if !o.notState {
		sn := state.NewNode()
		sn.Node = n
		if o.deleting {
			sn.Node = n.DeepCopy()
			sn.Node.DeletionTimestamp = &metav1.Time{Time: time.Now()}
		}
		a.f.stateNodes = append(a.f.stateNodes, sn)
	}
	return n
}

func (a *adv) inflight(zone, host string) {
	sn := state.NewNode()
	sn.NodeClaim = &v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: "nc-" + host, Labels: map[string]string{corev1.LabelTopologyZone: zone, corev1.LabelHostname: host}}}
	a.f.stateNodes = append(a.f.stateNodes, sn)
}

func (a *adv) pod(ns string, labels map[string]string) *corev1.Pod {
	a.uid++
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("p-%d", a.uid), Namespace: ns, UID: types.UID(fmt.Sprintf("u-%d", a.uid)), Labels: labels}}
}

// existing binds the pod to the node (nil = "missing") and creates it; pods with required anti-affinity on a real
// node go to cluster state
func (a *adv) existing(p *corev1.Pod, n *corev1.Node) {
	p.Status.Phase = lo.Ternary(p.Status.Phase == "", corev1.PodRunning, p.Status.Phase)
	if n == nil {
		p.Spec.NodeName = "missing"
	} else {
		p.Spec.NodeName = n.Name
		if p.Spec.Affinity != nil && p.Spec.Affinity.PodAntiAffinity != nil && len(p.Spec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution) > 0 {
			a.f.cluster.pods = append(a.f.cluster.pods, p)
			a.f.cluster.nodes = append(a.f.cluster.nodes, n)
		}
	}
	must(a.f.kube.Create(a.ctx, p))
	a.f.existing = append(a.f.existing, p)
}

func (a *adv) nodePool(name string, zones []string, taints []corev1.Taint) {
	np := &v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if len(zones) > 0 {
		np.Spec.Template.Spec.Requirements = []v1.NodeSelectorRequirementWithMinValues{{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: zones}}
	}
	np.Spec.Template.Spec.Taints = taints
	a.f.nodePools = append(a.f.nodePools, np)
	a.f.instanceTypes[name] = []*cloudprovider.InstanceType{{Name: name + "-it", Requirements: scheduling.NewRequirements(
		scheduling.NewRequirement(corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, lo.Ternary(len(zones) > 0, zones, []string{"z0", "z1", "z2", "z3"})...))}}
}

// run opens a shadow over the fixture and calls drive (default: diffGen.schedule), returning the mismatches; panics
// in either engine are mismatches too
func (a *adv) run(ignore bool, drive func(sim *shadowSimulation, report func(string))) (mismatches []string) {
	report := func(m string) { mismatches = append(mismatches, m) }
	defer func() {
		if r := recover(); r != nil {
			mismatches = append(mismatches, fmt.Sprintf("panic: %v", r))
		}
	}()
	in := Input{Pods: a.f.pods, StateNodes: a.f.stateNodes, NodePools: a.f.nodePools, InstanceTypes: a.f.instanceTypes, IgnorePreferences: ignore}
	sim, err := newShadow(a.ctx, a.f.kube, a.f.cluster, in, uint64(a.g.r.Int63()), report, true, listSources) //nolint:gosec
	if err != nil {
		return append(mismatches, "simulate error: "+err.Error())
	}
	defer sim.Close()
	if drive == nil {
		drive = func(sim *shadowSimulation, report func(string)) { a.g.schedule(a.ctx, sim, a.f, report, &diffStats{}) }
	}
	drive(sim, report)
	return mismatches
}

func check(t *testing.T, name string, mismatches []string) {
	t.Helper()
	if len(mismatches) > 0 {
		t.Errorf("%s: %d mismatches, first: %v", name, len(mismatches), mismatches[:min(5, len(mismatches))])
	}
}

func spread(key string, skew int32, when corev1.UnsatisfiableConstraintAction, sel *metav1.LabelSelector) corev1.TopologySpreadConstraint {
	return corev1.TopologySpreadConstraint{TopologyKey: key, MaxSkew: skew, WhenUnsatisfiable: when, LabelSelector: sel}
}

func ml(kv ...string) *metav1.LabelSelector {
	return &metav1.LabelSelector{MatchLabels: lo.SliceToMap(lo.Chunk(kv, 2), func(c []string) (string, string) { return c[0], c[1] })}
}

func term(key string, sel *metav1.LabelSelector) corev1.PodAffinityTerm {
	return corev1.PodAffinityTerm{TopologyKey: key, LabelSelector: sel}
}

var (
	taintNS   = corev1.Taint{Key: "t0", Value: "v", Effect: corev1.TaintEffectNoSchedule}
	taintPNS  = corev1.Taint{Key: "t1", Effect: corev1.TaintEffectPreferNoSchedule}
	tolNS     = corev1.Toleration{Key: "t0", Operator: corev1.TolerationOpEqual, Value: "v", Effect: corev1.TaintEffectNoSchedule}
	tolPNSAll = corev1.Toleration{Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectPreferNoSchedule}
	zones4    = []string{"z0", "z1", "z2", "z3"}
)

// candidates are targets for the state nodes plus, at call time, a new NodeClaim
func (a *adv) stateTargets() []Target {
	var targets []Target
	for _, sn := range a.f.stateNodes {
		t := Target{Requirements: scheduling.NewLabelRequirements(sn.Labels())}
		if sn.Node != nil {
			t.Taints = sn.Node.Spec.Taints
		}
		targets = append(targets, t)
	}
	return targets
}

// relaxDriver: for each pod, place unrelaxed if possible against a random subset of targets; otherwise always relax
// (Refresh), retry, and restore. relaxFirst forces a relax before every first attempt too.
func (a *adv) relaxDriver(relaxFirst bool, subset int) func(*shadowSimulation, func(string)) {
	return func(sim *shadowSimulation, report func(string)) {
		g := a.g
		targets := a.stateTargets()
		stats := &diffStats{}
		pick := func() []Target {
			ts := targets
			if subset > 0 && len(ts) > subset {
				ts = lo.Samples(ts, subset)
			}
			return append(append([]Target{}, ts...), g.newNodeClaim(a.f))
		}
		for _, p := range a.f.pods {
			r := g.relaxed(p)
			if r == nil {
				r = p.DeepCopy()
				r.Spec.Tolerations = append(r.Spec.Tolerations, tolPNSAll)
			}
			attempts := []*corev1.Pod{p, r}
			if relaxFirst {
				attempts = []*corev1.Pod{r, p, r}
			}
			for i, pod := range attempts {
				if i > 0 || relaxFirst {
					if err := sim.Refresh(a.ctx, pod); err != nil {
						report("refresh error " + err.Error())
					}
				}
				pr := scheduling.NewPodRequirements(pod)
				sim.ZoneConstraints(pod, pr)
				if target, ok := g.place(sim, pod, pr, pick(), stats); ok {
					if target.Planned {
						targets = append(targets, target)
					}
					break
				}
			}
			if err := sim.Refresh(a.ctx, p); err != nil {
				report("refresh error " + err.Error())
			}
		}
	}
}

// 1. relaxation mid-solve, incl. spread groups whose hash changes when a PreferNoSchedule toleration is added
// (NodeTaintsPolicy Honor) and inverse anti-affinity
func TestAdvRelaxation(t *testing.T) {
	for seed := range int64(300) {
		a := newAdv(seed)
		g := a.g
		for i := range 4 + g.r.Intn(8) {
			o := nodeOpts{rack: g.rack()}
			if g.chance(0.4) {
				o.taints = []corev1.Taint{taintPNS}
			}
			if g.chance(0.2) {
				o.taints = append(o.taints, taintNS)
			}
			a.node(fmt.Sprintf("n%d", i), g.zone(), o)
		}
		a.nodePool("np-a", nil, nil)
		a.nodePool("np-b", []string{"z0", "z1"}, []corev1.Taint{taintPNS})
		for range g.r.Intn(10) {
			p := a.pod(g.pick("ns-0", "ns-1"), g.appLabels())
			p.Spec.Affinity = &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{term(g.pick(diffKeys...), ml("app", g.pick("a", "b", "c")))}}}
			if g.chance(0.5) {
				p.Spec.Tolerations = g.tolerations()
			}
			a.existing(p, a.f.nodes[g.r.Intn(len(a.f.nodes))])
		}
		for range 5 + g.r.Intn(15) {
			p := a.pod(g.pick("ns-0", "ns-1"), g.appLabels())
			honor := lo.ToPtr(corev1.NodeInclusionPolicyHonor)
			s := spread(g.pick(diffKeys...), 1, corev1.DoNotSchedule, ml("app", p.Labels["app"]))
			s.NodeTaintsPolicy = honor
			p.Spec.TopologySpreadConstraints = append(p.Spec.TopologySpreadConstraints, s)
			if g.chance(0.5) {
				s2 := spread(g.pick(diffKeys...), 1, corev1.ScheduleAnyway, ml("app", p.Labels["app"]))
				s2.NodeTaintsPolicy = lo.Ternary(g.chance(0.5), honor, nil)
				p.Spec.TopologySpreadConstraints = append(p.Spec.TopologySpreadConstraints, s2)
			}
			p.Spec.Affinity = &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{}}
			if g.chance(0.5) {
				p.Spec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution = []corev1.PodAffinityTerm{term(g.pick(diffKeys...), ml("app", g.pick("a", "b", "c")))}
			}
			if g.chance(0.5) {
				p.Spec.Affinity.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution = []corev1.WeightedPodAffinityTerm{{Weight: 1, PodAffinityTerm: term(g.pick(diffKeys...), ml("app", p.Labels["app"]))}}
			}
			if g.chance(0.3) {
				p.Spec.Affinity.PodAffinity = &corev1.PodAffinity{PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{{Weight: 1, PodAffinityTerm: term(g.pick(diffKeys...), ml("app", p.Labels["app"]))}}}
			}
			if g.chance(0.3) {
				p.Spec.Tolerations = []corev1.Toleration{tolNS}
			}
			a.f.pods = append(a.f.pods, p)
		}
		ignore := seed%2 == 1
		check(t, fmt.Sprintf("seed %d", seed), a.run(ignore, a.relaxDriver(seed%3 == 0, 0)))
	}
}

// 2. hostname groups with many nodes
func TestAdvManyHostnames(t *testing.T) {
	sizes := []int{200, 1000, 2000}
	if testing.Short() {
		sizes = []int{200}
	}
	for _, n := range sizes {
		for variant := range 4 {
			a := newAdv(int64(n + variant))
			g := a.g
			for i := range n {
				a.node(fmt.Sprintf("n%04d", i), zones4[i%3], nodeOpts{noHostname: g.chance(0.1), taints: lo.Ternary(g.chance(0.1), []corev1.Taint{taintNS}, nil)})
			}
			for i := range 20 {
				a.inflight(zones4[i%4], fmt.Sprintf("inflight-%d", i))
			}
			a.nodePool("np", nil, nil)
			for i := range n / 2 {
				p := a.pod("ns-0", map[string]string{"app": g.pick("a", "b")})
				if variant == 3 {
					p.Spec.Affinity = &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{term(corev1.LabelHostname, ml("app", "a"))}}}
				}
				a.existing(p, lo.Ternary(i%50 == 0, nil, a.f.nodes[g.r.Intn(len(a.f.nodes))]))
			}
			for range 150 {
				p := a.pod("ns-0", map[string]string{"app": g.pick("a", "b")})
				switch variant {
				case 0:
					p.Spec.TopologySpreadConstraints = []corev1.TopologySpreadConstraint{spread(corev1.LabelHostname, 1, corev1.DoNotSchedule, ml("app", p.Labels["app"]))}
				case 1:
					s := spread(corev1.LabelHostname, 1, corev1.DoNotSchedule, ml("app", p.Labels["app"]))
					s.MinDomains = new(int32(n * 3)) //nolint:gosec // n is a small test size
					p.Spec.TopologySpreadConstraints = []corev1.TopologySpreadConstraint{s, spread(corev1.LabelHostname, 1, corev1.ScheduleAnyway, ml("app", "b"))}
				case 2:
					s := spread(corev1.LabelHostname, 1, corev1.DoNotSchedule, ml("app", p.Labels["app"]))
					s.NodeTaintsPolicy = lo.ToPtr(corev1.NodeInclusionPolicyHonor)
					p.Spec.TopologySpreadConstraints = []corev1.TopologySpreadConstraint{s}
					p.Spec.Affinity = &corev1.Affinity{PodAffinity: &corev1.PodAffinity{PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{{Weight: 1, PodAffinityTerm: term(corev1.LabelHostname, ml("app", "b"))}}}}
				case 3:
					p.Spec.Affinity = &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{term(corev1.LabelHostname, ml("app", p.Labels["app"]))}}}
				}
				a.f.pods = append(a.f.pods, p)
			}
			check(t, fmt.Sprintf("n=%d variant=%d", n, variant), a.run(variant%2 == 1, a.relaxDriver(false, 12)))
		}
	}
}

// 3. hostname NotIn fast path / In with several hostnames, Planned true and false, called directly on every pod
func TestAdvHostnameFastPath(t *testing.T) {
	for seed := range int64(200) {
		a := newAdv(seed)
		g := a.g
		var hosts []string
		for i := range 3 + g.r.Intn(10) {
			n := a.node(fmt.Sprintf("n%d", i), g.zone(), nodeOpts{noHostname: g.chance(0.15)})
			hosts = append(hosts, n.Name)
		}
		hosts = append(hosts, "ghost-1", "ghost-2")
		a.inflight("z1", "inflight-0")
		a.nodePool("np", nil, nil)
		for range g.r.Intn(20) {
			a.existing(a.pod("ns-0", g.appLabels()), a.f.nodes[g.r.Intn(len(a.f.nodes))])
		}
		for range 5 + g.r.Intn(10) {
			p := a.pod("ns-0", g.appLabels())
			switch g.r.Intn(4) {
			case 0:
				p.Spec.TopologySpreadConstraints = []corev1.TopologySpreadConstraint{spread(corev1.LabelHostname, 1+g.r.Int31n(2), corev1.DoNotSchedule, ml("app", p.Labels["app"]))}
			case 1:
				p.Spec.Affinity = &corev1.Affinity{PodAffinity: &corev1.PodAffinity{RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{term(corev1.LabelHostname, ml("app", g.pick("a", "b")))}}}
			case 2:
				p.Spec.Affinity = &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{term(corev1.LabelHostname, ml("app", p.Labels["app"]))}}}
			case 3:
				p.Spec.TopologySpreadConstraints = []corev1.TopologySpreadConstraint{spread(corev1.LabelHostname, 1, corev1.DoNotSchedule, ml("app", p.Labels["app"])), spread(corev1.LabelTopologyZone, 1, corev1.DoNotSchedule, ml("app", p.Labels["app"]))}
			}
			a.f.pods = append(a.f.pods, p)
		}
		drive := func(sim *shadowSimulation, report func(string)) {
			for i, p := range a.f.pods {
				pr := scheduling.NewPodRequirements(p)
				var targets []Target
				for _, planned := range []bool{false, true} {
					zone := scheduling.NewRequirement(corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, g.zone())
					targets = append(targets,
						Target{Planned: planned, Requirements: scheduling.NewRequirements(zone, scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpNotIn, g.pick(hosts...)))},
						Target{Planned: planned, Requirements: scheduling.NewRequirements(zone, scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpNotIn, g.pick(hosts...), g.pick(hosts...)))},
						Target{Planned: planned, Requirements: scheduling.NewRequirements(zone, scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpIn, lo.Samples(hosts, 1+g.r.Intn(4))...))},
						Target{Planned: planned, Requirements: scheduling.NewRequirements(zone, scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpIn, "fresh-"+strconv.Itoa(i)))},
						Target{Planned: planned, Requirements: scheduling.NewRequirements(zone)},
						Target{Planned: planned, Requirements: scheduling.NewRequirements(zone, scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpDoesNotExist))},
					)
				}
				for _, tg := range targets {
					_, _ = sim.Requirements(p, pr, tg)
				}
				// place on one of them, with the final requirements
				tg := targets[g.r.Intn(len(targets))]
				if req, err := sim.Requirements(p, pr, tg); err == nil {
					req.Add(pr.Values()...)
					if h := req.Get(corev1.LabelHostname); h.Operator() == corev1.NodeSelectorOpIn && h.Len() > 1 && g.chance(0.5) {
						req.Add(scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpIn, h.Any()))
					}
					tg.Requirements = req
					if h := req.Get(corev1.LabelHostname); tg.Planned && h.Operator() == corev1.NodeSelectorOpIn && h.Len() == 1 {
						tg.Hostname = h.Any()
					}
					sim.Place(p, tg)
				}
			}
		}
		check(t, fmt.Sprintf("seed %d", seed), a.run(seed%2 == 1, drive))
	}
}

// 4. inverse anti-affinity seeded by pods with mixed tolerations, and the order of ForPodsWithAntiAffinity
func TestAdvInverseOrder(t *testing.T) {
	orderDependentMain, orderDependentOverlay := 0, 0
	for seed := range int64(200) {
		a := newAdv(seed)
		g := a.g
		for i := range 3 + g.r.Intn(6) {
			a.node(fmt.Sprintf("n%d", i), g.zone(), nodeOpts{rack: g.rack(), taints: lo.Ternary(g.chance(0.5), []corev1.Taint{taintNS}, nil)})
		}
		a.nodePool("np", nil, nil)
		a.nodePool("np-t", []string{"z2", "z3"}, []corev1.Taint{taintNS})
		key := g.pick(diffKeys...)
		for range 2 + g.r.Intn(8) {
			p := a.pod("ns-0", map[string]string{"app": "x"})
			p.Spec.Affinity = &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{term(key, ml("app", "a"))}}}
			if g.chance(0.5) {
				p.Spec.Tolerations = []corev1.Toleration{tolNS}
			}
			a.existing(p, a.f.nodes[g.r.Intn(len(a.f.nodes))])
		}
		for range 3 + g.r.Intn(8) {
			p := a.pod("ns-0", map[string]string{"app": "a"})
			if g.chance(0.5) {
				p.Spec.Tolerations = []corev1.Toleration{tolNS}
			}
			a.f.pods = append(a.f.pods, p)
		}
		check(t, fmt.Sprintf("seed %d order", seed), a.run(false, nil))
		reversed := &fakeAntiAffinityPods{pods: reversed(a.f.cluster.pods), nodes: reversed(a.f.cluster.nodes)}
		// legacy in both orders
		in := Input{Pods: a.f.pods, StateNodes: a.f.stateNodes, NodePools: a.f.nodePools, InstanceTypes: a.f.instanceTypes}
		l1 := lo.Must(engine.NewTopology(a.ctx, a.f.kube, a.f.cluster, in.StateNodes, in.NodePools, in.InstanceTypes, in.Pods, false, nil))
		l2 := lo.Must(engine.NewTopology(a.ctx, a.f.kube, reversed, in.StateNodes, in.NodePools, in.InstanceTypes, in.Pods, false, nil))
		_, i1 := l1.Groups()
		_, i2 := l2.Groups()
		for h, s := range i1 {
			if !maps.Equal(s.Domains, i2[h].Domains) {
				orderDependentMain++
				break
			}
		}
		o1 := lo.Must(newSimulation(a.ctx, a.f.kube, a.f.cluster, in, 1, listSources))
		o2 := lo.Must(newSimulation(a.ctx, a.f.kube, reversed, in, 1, listSources))
		for h, tg := range o1.inverseGroups {
			if !maps.Equal(tg.domainCounts(), o2.inverseGroups[h].domainCounts()) {
				orderDependentOverlay++
				break
			}
		}
	}
	t.Logf("inverse group domains order-dependent: mainline %d/200 fixtures, overlay %d/200", orderDependentMain, orderDependentOverlay)
	if orderDependentMain != orderDependentOverlay {
		t.Errorf("order dependence differs: main %d overlay %d", orderDependentMain, orderDependentOverlay)
	}
}

// reversed returns a reversed copy of s
func reversed[T any](s []T) []T {
	r := slices.Clone(s)
	slices.Reverse(r)
	return r
}

// 5. policies, minDomains, matchLabelKeys, namespaces/namespaceSelector, nil vs {} selectors
func TestAdvPolicies(t *testing.T) {
	policies := []*corev1.NodeInclusionPolicy{nil, lo.ToPtr(corev1.NodeInclusionPolicyHonor), lo.ToPtr(corev1.NodeInclusionPolicyIgnore)}
	minDomains := []*int32{nil, new(int32(1)), new(int32(3)), new(int32(10))}
	selectors := []*metav1.LabelSelector{nil, {}, ml("app", "a"), {MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "app", Operator: metav1.LabelSelectorOpIn, Values: []string{}}}}}
	mlks := [][]string{nil, {"tier"}, {"tier", "app"}, {"missing"}}
	n := 0
	for ti, tp := range policies {
		for ai, ap := range policies {
			for mi, md := range minDomains {
				for si, sel := range selectors {
					for ki, mlk := range mlks {
						if sel == nil && mlk != nil {
							continue // F5: both dereference nil
						}
						n++
						seed := int64(ti*1000 + ai*100 + mi*10 + si*3 + ki)
						a := newAdv(seed)
						g := a.g
						for i := range 3 + g.r.Intn(6) {
							a.node(fmt.Sprintf("n%d", i), g.zone(), nodeOpts{rack: g.rack(), taints: lo.Ternary(g.chance(0.4), []corev1.Taint{taintNS}, nil), labels: map[string]string{"pool": g.pick("p0", "p1")}})
						}
						a.nodePool("np", nil, nil)
						a.nodePool("np-t", []string{"z1", "z2"}, []corev1.Taint{taintNS})
						for range g.r.Intn(12) {
							p := a.pod(g.pick("ns-0", "ns-1", "ns-2"), g.appLabels())
							a.existing(p, a.f.nodes[g.r.Intn(len(a.f.nodes))])
						}
						for range 4 + g.r.Intn(8) {
							p := a.pod(g.pick("ns-0", "ns-1"), g.appLabels())
							s := spread(g.pick(diffKeys...), 1+g.r.Int31n(2), lo.Ternary(g.chance(0.7), corev1.DoNotSchedule, corev1.ScheduleAnyway), sel.DeepCopy())
							s.NodeTaintsPolicy, s.NodeAffinityPolicy, s.MinDomains, s.MatchLabelKeys = tp, ap, md, mlk
							p.Spec.TopologySpreadConstraints = []corev1.TopologySpreadConstraint{s}
							if g.chance(0.5) {
								p.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{
									{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "pool", Operator: corev1.NodeSelectorOpIn, Values: []string{g.pick("p0", "p1")}}}},
									{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpNotIn, Values: []string{g.zone()}}}},
								}}}}
							}
							if g.chance(0.3) {
								p.Spec.NodeSelector = map[string]string{"pool": g.pick("p0", "p1")}
							}
							if g.chance(0.4) {
								p.Spec.Tolerations = []corev1.Toleration{tolNS}
							}
							if g.chance(0.5) {
								tm := term(g.pick(diffKeys...), sel.DeepCopy())
								switch g.r.Intn(4) {
								case 0:
									tm.Namespaces = []string{"ns-1", "ns-2"}
								case 1:
									tm.NamespaceSelector = &metav1.LabelSelector{}
								case 2:
									tm.NamespaceSelector = ml("team", "x")
									tm.Namespaces = []string{"ns-1"}
								case 3:
									tm.NamespaceSelector = ml("team", "none")
								}
								if p.Spec.Affinity == nil {
									p.Spec.Affinity = &corev1.Affinity{}
								}
								if g.chance(0.5) {
									p.Spec.Affinity.PodAffinity = &corev1.PodAffinity{RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{tm}}
								} else {
									p.Spec.Affinity.PodAntiAffinity = &corev1.PodAntiAffinity{RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{tm}}
								}
							}
							a.f.pods = append(a.f.pods, p)
						}
						check(t, fmt.Sprintf("tp=%d ap=%d md=%d sel=%d mlk=%d", ti, ai, mi, si, ki), a.run(seed%2 == 0, nil))
					}
				}
			}
		}
	}
	t.Logf("%d policy fixtures", n)
}

// 6. excluded pods: disruption candidates (bound pods in Input.Pods, their node left out of StateNodes), terminating,
// terminal, missing-node pods, deleting nodes, excluded anti-affinity pods
func TestAdvExcluded(t *testing.T) {
	for seed := range int64(300) {
		a := newAdv(seed)
		g := a.g
		var candidates []*corev1.Node
		for i := range 4 + g.r.Intn(6) {
			cand := g.chance(0.3)
			n := a.node(fmt.Sprintf("n%d", i), g.zone(), nodeOpts{rack: g.rack(), notState: cand, deleting: !cand && g.chance(0.2), noHostname: g.chance(0.1)})
			if cand {
				candidates = append(candidates, n)
			}
		}
		a.nodePool("np", nil, nil)
		for range 5 + g.r.Intn(20) {
			p := g.pod(g.pick("ns-0", "ns-1"))
			p.Spec.TopologySpreadConstraints = nil
			switch g.r.Intn(6) {
			case 0:
				p.Status.Phase = corev1.PodSucceeded
			case 1:
				p.Status.Phase = corev1.PodFailed
			case 2:
				p.DeletionTimestamp = &metav1.Time{Time: time.Now()}
				p.Finalizers = []string{"example.com/f"}
			}
			var n *corev1.Node
			if !g.chance(0.1) {
				n = a.f.nodes[g.r.Intn(len(a.f.nodes))]
			}
			a.existing(p, n)
			// pods on candidates move: they're in Input.Pods with their binding (disruption passes them bound)
			if n != nil && lo.Contains(candidates, n) || g.chance(0.1) {
				a.f.pods = append(a.f.pods, p.DeepCopy())
			}
		}
		for range 3 + g.r.Intn(8) {
			a.f.pods = append(a.f.pods, g.pod(g.pick("ns-0", "ns-1")))
		}
		check(t, fmt.Sprintf("seed %d", seed), a.run(seed%2 == 1, nil))
	}
}

// 7. many groups and several constraints on the same key
func TestAdvManyGroups(t *testing.T) {
	for seed := range int64(6) {
		a := newAdv(seed)
		g := a.g
		for i := range 30 {
			a.node(fmt.Sprintf("n%d", i), zones4[i%4], nodeOpts{rack: g.rack()})
		}
		a.nodePool("np", nil, nil)
		for i := range 300 {
			a.existing(a.pod("ns-0", map[string]string{"app": fmt.Sprintf("a%d", i%150), "tier": g.pick("x", "y")}), a.f.nodes[g.r.Intn(30)])
		}
		for i := range 300 {
			app := fmt.Sprintf("a%d", i%150)
			p := a.pod("ns-0", map[string]string{"app": app, "tier": g.pick("x", "y")})
			p.Spec.TopologySpreadConstraints = []corev1.TopologySpreadConstraint{
				spread(corev1.LabelTopologyZone, 1, corev1.DoNotSchedule, ml("app", app)),
				spread(corev1.LabelTopologyZone, 2, corev1.DoNotSchedule, ml("app", app)),
				spread(corev1.LabelTopologyZone, 1, corev1.ScheduleAnyway, ml("tier", p.Labels["tier"])),
				spread(corev1.LabelHostname, 1, corev1.DoNotSchedule, ml("app", app)),
			}
			p.Spec.Affinity = &corev1.Affinity{
				PodAffinity:     &corev1.PodAffinity{PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{{Weight: 1, PodAffinityTerm: term(corev1.LabelTopologyZone, ml("app", fmt.Sprintf("a%d", (i+1)%150)))}}},
				PodAntiAffinity: &corev1.PodAntiAffinity{RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{term(corev1.LabelHostname, ml("app", app)), term("example.com/rack", ml("app", app, "tier", "z"))}},
			}
			a.f.pods = append(a.f.pods, p)
		}
		check(t, fmt.Sprintf("seed %d", seed), a.run(seed%2 == 1, a.relaxDriver(false, 8)))
	}
}

// 8. concurrent Requirements and ZoneConstraints on the plain overlay simulation (run with -race)
func TestAdvConcurrent(t *testing.T) {
	for seed := range int64(40) {
		ctx := context.Background()
		g := &diffGen{r: rand.New(rand.NewSource(seed))} //nolint:gosec
		f := &diffFixture{kube: fakecr.NewClientBuilder().Build(), cluster: &fakeAntiAffinityPods{}, instanceTypes: map[string][]*cloudprovider.InstanceType{}}
		for _, ns := range []struct{ name, team string }{{"ns-0", "x"}, {"ns-1", "y"}} {
			must(f.kube.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns.name, Labels: map[string]string{"team": ns.team}}}))
		}
		g.nodes(ctx, f)
		g.existingPods(ctx, f)
		g.nodePools(f)
		g.pendingPods(f)
		in := Input{Pods: f.pods, StateNodes: f.stateNodes, NodePools: f.nodePools, InstanceTypes: f.instanceTypes}
		sim, err := newSimulation(ctx, f.kube, f.cluster, in, uint64(seed), listSources) //nolint:gosec
		if err != nil {
			t.Fatal(err)
		}
		// place half the pods sequentially
		var targets []Target
		for _, sn := range f.stateNodes {
			tg := Target{Requirements: scheduling.NewLabelRequirements(sn.Labels())}
			if sn.Node != nil {
				tg.Taints = sn.Node.Spec.Taints
			}
			targets = append(targets, tg)
		}
		for i := range 3 {
			targets = append(targets, g.newNodeClaim(f))
			_ = i
		}
		for _, p := range f.pods[:len(f.pods)/2] {
			pr := scheduling.NewPodRequirements(p)
			for _, tg := range targets {
				if req, err := sim.Requirements(p, pr, tg); err == nil {
					req.Add(pr.Values()...)
					tg.Requirements = req
					sim.Place(p, tg)
					break
				}
			}
		}
		type key struct{ p, t int }
		want := map[key]string{}
		wantZ := map[int]string{}
		for pi, p := range f.pods {
			pr := scheduling.NewPodRequirements(p)
			for ti, tg := range targets {
				r, err := sim.Requirements(p, pr, tg)
				want[key{pi, ti}] = lo.Ternary(err != nil, "err", requirementsString(r))
			}
			z, ok := sim.ZoneConstraints(p, pr)
			wantZ[pi] = fmt.Sprint(lo.Keys(z) != nil, len(z), ok)
		}
		var wg sync.WaitGroup
		var mu sync.Mutex
		var diffs []string
		for w := range 8 {
			wg.Go(func() {
				for round := range 3 {
					for i := range f.pods {
						pi := (i + w + round) % len(f.pods)
						p := f.pods[pi]
						pr := scheduling.NewPodRequirements(p)
						for ti, tg := range targets {
							r, err := sim.Requirements(p, pr, tg)
							got := lo.Ternary(err != nil, "err", requirementsString(r))
							if got != want[key{pi, ti}] {
								mu.Lock()
								diffs = append(diffs, fmt.Sprintf("pod %d target %d: %s vs %s", pi, ti, got, want[key{pi, ti}]))
								mu.Unlock()
							}
						}
						z, ok := sim.ZoneConstraints(p, pr)
						if got := fmt.Sprint(lo.Keys(z) != nil, len(z), ok); got != wantZ[pi] {
							mu.Lock()
							diffs = append(diffs, fmt.Sprintf("pod %d zones %s vs %s", pi, got, wantZ[pi]))
							mu.Unlock()
						}
					}
				}
			})
		}
		wg.Wait()
		sim.Close()
		check(t, fmt.Sprintf("seed %d", seed), diffs)
	}
}

// wide seed run of the existing differential: ADV_SEEDS=from:to
func TestAdvWideSeeds(t *testing.T) {
	r := os.Getenv("ADV_SEEDS")
	if r == "" {
		t.Skip("ADV_SEEDS not set")
	}
	var from, to int64
	lo.Must(fmt.Sscanf(r, "%d:%d", &from, &to))
	stats := &diffStats{}
	bad := 0
	for seed := from; seed < to; seed++ {
		for _, ignore := range []bool{false, true} {
			if m := func() (m []string) {
				defer func() {
					if r := recover(); r != nil {
						m = []string{fmt.Sprint("panic ", r)}
					}
				}()
				return runDifferential(seed, ignore, false, stats)
			}(); len(m) > 0 {
				bad++
				if bad < 20 {
					t.Errorf("seed %d ignore %v: %v", seed, ignore, m[:min(3, len(m))])
				}
			}
		}
	}
	t.Logf("seeds %d..%d: %d failing, stats %+v", from, to, bad, *stats)
}
