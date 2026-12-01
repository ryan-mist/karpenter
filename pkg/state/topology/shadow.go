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
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/awslabs/operatorpkg/option"
	"github.com/onsi/ginkgo/v2"
	gtypes "github.com/onsi/ginkgo/v2/types"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/state/topology/internal/engine"
)

// This file, built only with the topologyshadow tag, runs mainline's topology engine (internal/engine, the oracle)
// beside the overlay engine and compares them on every call. Production binaries are never built with the tag. With
// it, every Simulation is shadowed unless KARPENTER_TOPOLOGY_SHADOW says otherwise:
//   - unset or "1": every group is compared after every call, and a difference panics (tests)
//   - "log": decisions are compared after every call and groups once, after Simulate; differences are logged and
//     counted
//   - "off": Simulate returns the overlay engine alone
// Every Ginkgo suite built with the tag reports how many simulations it shadowed. KARPENTER_TOPOLOGY_SHADOW_EXPECT is a
// comma-separated list of package paths (suffixes of the suite path) whose suites must shadow at least one simulation
// when they run specs; make test-topology-shadow sets it, so a run that silently doesn't shadow can't pass. Other suites
// that link this package (state/cost, controllers/state, ...) never simulate and only report.
//
// What the shadow doesn't compare: error content (only whether each engine failed; errors are only rendered), a
// group's node filter and min domains (only through the decisions they drive), and tie order, which the legacy engine
// takes from the overlay through its order hook. Both engines read through one snapshot client, keyed by the exact
// list options, so they count the same objects.

// shadowEnv names the environment variable that selects the shadow mode; shadowExpectEnv lists the packages whose
// suites fail if they shadowed no simulation
const (
	shadowEnv       = "KARPENTER_TOPOLOGY_SHADOW"
	shadowExpectEnv = "KARPENTER_TOPOLOGY_SHADOW_EXPECT"
)

// shadowed counts the simulations shadowed in this process
var shadowed atomic.Int64

// shadowExpected reports whether the suite at the path is one that must shadow simulations (shadowExpectEnv)
func shadowExpected(suitePath string) bool {
	for pkg := range strings.SplitSeq(os.Getenv(shadowExpectEnv), ",") {
		if pkg = strings.Trim(strings.TrimSpace(pkg), "/"); pkg != "" && strings.HasSuffix(filepath.ToSlash(suitePath), "/"+pkg) {
			return true
		}
	}
	return false
}

// shadowMode returns the mode the environment selects: "1" (the default), "log" or "off"
func shadowMode() string {
	switch mode := os.Getenv(shadowEnv); mode {
	case "", "1":
		return "1"
	case "log", "off":
		return mode
	default:
		panic(fmt.Sprintf("%s=%q: want 1, log or off", shadowEnv, mode))
	}
}

// maxLoggedShadowMismatches is the number of differences a shadow simulation logs in "log" mode
const maxLoggedShadowMismatches = 5

func init() {
	mode := shadowMode()
	// every Ginkgo suite built with the tag reports what it shadowed
	ginkgo.ReportAfterSuite("topology shadow", func(r ginkgo.Report) {
		ran := 0
		for _, spec := range r.SpecReports {
			if spec.LeafNodeType == gtypes.NodeTypeIt && spec.State.Is(gtypes.SpecStatePassed|gtypes.SpecStateFailed) {
				ran++
			}
		}
		n := shadowed.Load()
		fmt.Fprintf(os.Stderr, "TOPOLOGY-SHADOW suite=%s mode=%s specs=%d simulations=%d mismatches(log mode)=%d\n", r.SuitePath, mode, ran, n, shadowMismatches.Load())
		if mode != "off" && ran > 0 && n == 0 && shadowExpected(r.SuitePath) {
			ginkgo.Fail(fmt.Sprintf("topology shadow: %s ran %d specs with -tags topologyshadow but shadowed no simulation", r.SuitePath, ran))
		}
	})
	newShadowSimulation = func(ctx context.Context, s *State, in Input, sources sourceFactory) (Simulation, bool, error) {
		if mode == "off" {
			return nil, false, nil
		}
		sim, err := newShadow(ctx, s.kubeClient, s.cluster, in, rand.Uint64(), //nolint:gosec // seeds tie-breaking, not security
			shadowReporter(ctx, mode), mode == "1", sources)
		if err != nil {
			return nil, true, err
		}
		return sim, true, nil
	}
}

// shadowReporter returns how differences are reported in the mode
func shadowReporter(ctx context.Context, mode string) func(mismatch string) {
	if mode == "1" {
		return func(mismatch string) { panic("topology shadow mismatch: " + mismatch) }
	}
	logged := 0
	return func(mismatch string) {
		shadowMismatches.Add(1)
		if logged < maxLoggedShadowMismatches {
			logged++
			log.FromContext(ctx).Error(nil, "topology shadow mismatch", "mismatch", mismatch)
		}
	}
}

// shadowMismatches counts the differences reported in "log" mode
var shadowMismatches atomic.Int64

// shadowSimulation runs the overlay simulation and mainline's engine side by side and compares them. Mainline's
// groups break ties in the overlay's order (engine.Topology.SetDomainOrder), so both must make exactly the same
// decisions. The overlay's results are returned.
type shadowSimulation struct {
	overlay *simulation
	legacy  *engine.Topology
	report  func(mismatch string)
	// compareAll compares every group after every call that changes them. Otherwise groups are compared once, after
	// Simulate, and decisions on every call.
	compareAll bool
	mu         sync.Mutex
	// ordered counts the legacy engine's calls to its order hook with more than one domain
	ordered int
}

var _ Simulation = (*shadowSimulation)(nil)

func newShadow(ctx context.Context, kube client.Client, clusterPods antiAffinityPods, in Input, seed uint64, report func(string), compareAll bool, sources sourceFactory) (*shadowSimulation, error) {
	shadowed.Add(1)
	sh := &shadowSimulation{report: report, compareAll: compareAll}
	// both engines read the same pods, nodes and namespaces, and the existing pods' anti-affinities in the same order,
	// so changes between their reads on a live cluster don't show up as differences
	kubeClient := newSnapshotClient(kube)
	cluster := newRecordedAntiAffinityPods(clusterPods)
	overlay, overlayErr := newSimulation(ctx, kubeClient, cluster, in, seed, sources)
	// the legacy engine's groups get their order hook when they're created
	legacy, legacyErr := engine.NewTopology(ctx, kubeClient, cluster, in.StateNodes, in.NodePools, in.InstanceTypes, in.Pods, in.IgnorePreferences, sh.order)
	sh.compareErrors("Simulate", overlayErr, legacyErr)
	if overlayErr != nil {
		return nil, overlayErr
	}
	if legacyErr != nil {
		return nil, legacyErr
	}
	for _, n := range in.StateNodes {
		legacy.Register(corev1.LabelHostname, n.HostName())
	}
	sh.overlay, sh.legacy = overlay, legacy
	sh.compareGroups("Simulate")
	return sh, nil
}

// order returns the order hook of the legacy group with the hash: the overlay group's order, or by name if the overlay
// doesn't have the group (which compareGroups reports)
func (s *shadowSimulation) order(hash uint64, inverse bool) func([]string) {
	return func(domains []string) {
		if len(domains) > 1 {
			s.mu.Lock()
			s.ordered++
			s.mu.Unlock()
		}
		if s.overlay == nil {
			slices.Sort(domains)
			return
		}
		tg, ok := lo.Ternary(inverse, s.overlay.inverseGroups, s.overlay.groups)[hash]
		if !ok {
			slices.Sort(domains)
			return
		}
		tg.sortDomains(domains)
	}
}

func (s *shadowSimulation) mismatch(call, format string, args ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.report(call + ": " + fmt.Sprintf(format, args...))
}

func (s *shadowSimulation) compareErrors(call string, overlayErr, legacyErr error) {
	if (overlayErr == nil) != (legacyErr == nil) {
		s.mismatch(call, "overlay error %v, legacy error %v", overlayErr, legacyErr)
	}
}

func (s *shadowSimulation) compareChangedGroups(call string) {
	if s.compareAll {
		s.compareGroups(call)
	}
}

// compareGroups compares every group's hash, type, key, domains, counts and owners
func (s *shadowSimulation) compareGroups(call string) {
	groups, inverse := s.legacy.Groups()
	s.compareGroupMaps(call, "group", s.overlay.groups, groups)
	s.compareGroupMaps(call, "inverse group", s.overlay.inverseGroups, inverse)
}

func (s *shadowSimulation) compareGroupMaps(call, kind string, overlay map[uint64]*topologyGroup, legacy map[uint64]engine.GroupState) {
	if !sets.KeySet(overlay).Equal(sets.KeySet(legacy)) {
		s.mismatch(call, "%s hashes differ: overlay %v, legacy %v", kind, sets.List(sets.KeySet(overlay)), sets.List(sets.KeySet(legacy)))
		return
	}
	for hash, tg := range overlay {
		lg := legacy[hash]
		if tg.Key != lg.Key || tg.Type.String() != lg.Type.String() {
			s.mismatch(call, "%s %d: overlay %s %s, legacy %s %s", kind, hash, tg.Type, tg.Key, lg.Type, lg.Key)
		}
		if counts := tg.domainCounts(); !maps.Equal(counts, lg.Domains) {
			s.mismatch(call, "%s %d (%s %s) domains differ: overlay %v, legacy %v", kind, hash, tg.Type, tg.Key, counts, lg.Domains)
		}
		if !maps.Equal(tg.owners, lg.Owners) {
			s.mismatch(call, "%s %d (%s %s) owners differ: overlay %v, legacy %v", kind, hash, tg.Type, tg.Key, owners(tg.owners), owners(lg.Owners))
		}
	}
}

func owners(m map[types.UID]struct{}) []types.UID {
	return slices.Sorted(maps.Keys(m))
}

func compat(target Target) []option.Function[scheduling.CompatibilityOptions] {
	if target.Planned {
		return []option.Function[scheduling.CompatibilityOptions]{scheduling.AllowUndefinedWellKnownLabels}
	}
	return nil
}

// After Close, calls go to the overlay alone, which ignores them (the legacy engine has no closed state).

func (s *shadowSimulation) Refresh(ctx context.Context, pod *corev1.Pod) error {
	if s.overlay.closed {
		return s.overlay.Refresh(ctx, pod)
	}
	overlayErr := s.overlay.Refresh(ctx, pod)
	legacyErr := s.legacy.Update(ctx, pod)
	s.compareErrors("Refresh", overlayErr, legacyErr)
	s.compareChangedGroups("Refresh")
	return overlayErr
}

func (s *shadowSimulation) Requirements(pod *corev1.Pod, podRequirements scheduling.Requirements, target Target) (scheduling.Requirements, error) {
	if s.overlay.closed {
		return s.overlay.Requirements(pod, podRequirements, target)
	}
	overlay, overlayErr := s.overlay.Requirements(pod, podRequirements, target)
	legacy, legacyErr := s.legacy.AddRequirements(pod, target.Taints, podRequirements, target.Requirements, compat(target)...)
	s.compareErrors("Requirements", overlayErr, legacyErr)
	if overlayErr == nil && legacyErr == nil {
		if o, l := requirementsString(overlay), requirementsString(legacy); o != l {
			s.mismatch("Requirements", "pod %s: overlay %s, legacy %s", pod.Name, o, l)
		}
	}
	return overlay, overlayErr
}

func (s *shadowSimulation) Place(pod *corev1.Pod, target Target) {
	if s.overlay.closed {
		return
	}
	s.overlay.Place(pod, target)
	if target.Hostname != "" {
		s.legacy.Register(corev1.LabelHostname, target.Hostname)
	}
	s.legacy.Record(pod, target.Taints, target.Requirements, compat(target)...)
	s.compareChangedGroups("Place")
}

func (s *shadowSimulation) ZoneConstraints(pod *corev1.Pod, podRequirements scheduling.Requirements) (sets.Set[string], bool) {
	if s.overlay.closed {
		return s.overlay.ZoneConstraints(pod, podRequirements)
	}
	overlay, overlayOK := s.overlay.ZoneConstraints(pod, podRequirements)
	legacy, legacyOK := s.legacy.GetTopologyZoneConstraints(pod, podRequirements)
	if overlayOK != legacyOK || !overlay.Equal(legacy) {
		s.mismatch("ZoneConstraints", "pod %s: overlay %v %v, legacy %v %v", pod.Name, sets.List(overlay), overlayOK, sets.List(legacy), legacyOK)
	}
	return overlay, overlayOK
}

func (s *shadowSimulation) Close() {
	s.overlay.Close()
}

// requirementsString renders requirements canonically
func requirementsString(requirements scheduling.Requirements) string {
	var parts []string
	for _, r := range requirements.NodeSelectorRequirements() {
		values := slices.Clone(r.Values)
		slices.Sort(values)
		parts = append(parts, fmt.Sprintf("%s %s %v minValues=%d", r.Key, r.Operator, values, lo.FromPtr(r.MinValues)))
	}
	slices.Sort(parts)
	return strings.Join(parts, "; ")
}

// recordedAntiAffinityPods reads the existing pods with anti-affinity once, and replays them in the same order to
// every reader. Mainline's inverse groups are seeded with the tolerations of the pod that creates them, so both
// engines must see the pods in the same order.
type recordedAntiAffinityPods struct {
	pods  []*corev1.Pod
	nodes []*corev1.Node
}

func newRecordedAntiAffinityPods(cluster antiAffinityPods) *recordedAntiAffinityPods {
	r := &recordedAntiAffinityPods{}
	cluster.ForPodsWithAntiAffinity(func(p *corev1.Pod, n *corev1.Node) bool {
		r.pods = append(r.pods, p)
		r.nodes = append(r.nodes, n)
		return true
	})
	return r
}

func (r *recordedAntiAffinityPods) ForPodsWithAntiAffinity(f func(p *corev1.Pod, n *corev1.Node) bool) {
	for i := range r.pods {
		if !f(r.pods[i], r.nodes[i]) {
			return
		}
	}
}

// snapshotClient memoizes the reads of a client: the first List or Get of each object, list options or key is
// returned to every later caller. The shadow gives it to both engines, which then count the same cluster. Results are
// deep copies, so callers can't change what others read.
type snapshotClient struct {
	client.Client
	mu    sync.Mutex
	reads map[string]snapshotRead
}

type snapshotRead struct {
	obj runtime.Object
	err error
}

func newSnapshotClient(c client.Client) *snapshotClient {
	return &snapshotClient{Client: c, reads: map[string]snapshotRead{}}
}

func (c *snapshotClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	o := &client.ListOptions{}
	o.ApplyOptions(opts)
	key := fmt.Sprintf("list\x00%T\x00%s", list, o.Namespace)
	if o.LabelSelector != nil {
		// the exact selector, not the overlay's canonical selectorKey, so that the oracle never shares its reads
		// through the overlay's own canonicalization (a selectorKey bug would otherwise be masked)
		// Nothing() and Everything() both render as ""
		_, selectable := o.LabelSelector.Requirements()
		key += fmt.Sprintf("\x00%t\x00%s", selectable, o.LabelSelector.String())
	}
	if o.FieldSelector != nil {
		key += "\x00fields=" + o.FieldSelector.String()
	}
	return c.read(key, list, func() error { return c.Client.List(ctx, list, opts...) })
}

func (c *snapshotClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return c.read(fmt.Sprintf("get\x00%T\x00%s", obj, key), obj, func() error { return c.Client.Get(ctx, key, obj, opts...) })
}

// read fills obj with the memoized read of the key, reading it into obj first if needed
func (c *snapshotClient) read(key string, obj runtime.Object, read func() error) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if r, ok := c.reads[key]; ok {
		if r.err == nil {
			reflect.ValueOf(obj).Elem().Set(reflect.ValueOf(r.obj.DeepCopyObject()).Elem())
		}
		return r.err
	}
	err := read()
	r := snapshotRead{err: err}
	if err == nil {
		r.obj = obj.DeepCopyObject()
	}
	c.reads[key] = r
	return err
}

// sortDomains sorts domains into the group's order, for the legacy engine's order hook. Domains that aren't present go last, by name.
func (t *topologyGroup) sortDomains(domains []string) {
	rank := map[string]int{}
	if d := t.dense; d != nil {
		start := t.start()
		n := d.present.Count()
		for _, domain := range domains {
			if id, ok := d.dict.lookup(domain); ok && d.present.Has(id) {
				// position among the present domains, rotated to start
				position := d.present.CountBelow(id) - d.present.CountBelow(start)
				if position < 0 {
					position += n
				}
				rank[domain] = position
			}
		}
	} else {
		present := lo.Filter(domains, func(d string, _ int) bool { return t.sparse.present(d) })
		slices.SortFunc(present, func(a, b string) int {
			if t.before(a, b) {
				return -1
			}
			return lo.Ternary(t.before(b, a), 1, 0)
		})
		for i, domain := range present {
			rank[domain] = i
		}
	}
	slices.SortStableFunc(domains, func(a, b string) int {
		ra, oka := rank[a]
		rb, okb := rank[b]
		switch {
		case oka && okb:
			return ra - rb
		case oka:
			return -1
		case okb:
			return 1
		case a < b:
			return -1
		case a > b:
			return 1
		}
		return 0
	})
}
