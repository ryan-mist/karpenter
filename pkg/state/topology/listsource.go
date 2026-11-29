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

	"github.com/awslabs/operatorpkg/serrors"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
)

// listSource counts a simulation's existing pods by listing them from the kube client, as mainline's countDomains
// does, except that each countKey is listed once per simulation and each node is read once: groups with the same
// countKey share the counts, and a group created later in the simulation reuses them. It belongs to one simulation.
type listSource struct {
	kubeClient client.Client
	dicts      domainDicts
	// excluded are the pods the simulation schedules, which aren't counted
	excluded sets.Set[types.UID]
	counted  map[string]*existingCounts
	// nodes holds the nodes that existing pods are bound to, by name, with a nil entry for nodes that don't exist
	nodes map[string]*topologyNode
}

// topologyNode is the part of a node that counting reads
type topologyNode struct {
	name   string
	labels map[string]string
	taints []corev1.Taint
}

func newListSource(kubeClient client.Client, dicts domainDicts, excluded sets.Set[types.UID]) *listSource {
	return &listSource{
		kubeClient: kubeClient,
		dicts:      dicts,
		excluded:   excluded,
		counted:    map[string]*existingCounts{},
		nodes:      map[string]*topologyNode{},
	}
}

// counts returns the counts of the existing pods for the key: the pods in its namespaces that its list selector
// selects, other than the excluded pods and the pods ignored for topology (unscheduled, terminal or terminating), whose
// node exists, passes its filter, and has the topology key. A node without the hostname label is its own hostname
// domain, by node name. The counts are shared and must not be modified.
func (s *listSource) counts(ctx context.Context, key *countKey) (*existingCounts, error) {
	if c, ok := s.counted[key.id]; ok {
		return c, nil
	}
	counts := map[string]int32{}
	nodeFilter := newNodePredicateMemo(key.filter)
	podList := &corev1.PodList{}
	for _, ns := range key.namespaces {
		if err := s.kubeClient.List(ctx, podList, &client.ListOptions{Namespace: ns, LabelSelector: key.listSelector}); err != nil {
			return nil, fmt.Errorf("listing pods, %w", err)
		}
		for i := range podList.Items {
			p := &podList.Items[i]
			if podutils.IgnoredForTopology(p) {
				continue
			}
			// pod is excluded for counting purposes
			if s.excluded.Has(p.UID) {
				continue
			}
			n, err := s.node(ctx, p.Spec.NodeName)
			if err != nil {
				return nil, err
			}
			// Pods that cannot be evicted can be leaked in the API Server after
			// a Node is removed. Since pod bindings are immutable, these pods
			// cannot be recovered, and will be deleted by the pod lifecycle
			// garbage collector. These pods are not running, and should not
			// impact future topology calculations.
			if n == nil {
				continue
			}
			domain, ok := n.labels[key.topologyKey]
			// Kubelet sets the hostname label, but the node may not be ready yet so there is no label.  We fall back and just
			// treat the node name as the label.  It probably is in most cases, but even if not we at least count the existence
			// of the pods in some domain, even if not in the correct one.  This is needed to handle the case of pods with
			// self-affinity only fulfilling that affinity if all domains are empty.
			if !ok && key.topologyKey == corev1.LabelHostname {
				domain = n.name
				ok = true
			}
			if !ok {
				continue // Don't include pods if node doesn't contain domain https://kubernetes.io/docs/concepts/workloads/pods/pod-topology-spread-constraints/#conventions
			}
			// nodes may or may not be considered for counting purposes for topology spread constraints depending on if they
			// are selected by the pod's node selectors and required node affinities.  If these are unset, the node always counts.
			if !nodeFilter.Matches(n.labels, n.taints) {
				continue
			}
			counts[domain]++
		}
	}
	c := &existingCounts{sparse: counts}
	if isDenseKey(key.topologyKey) {
		dict := s.dicts.get(key.topologyKey)
		c = &existingCounts{}
		for domain, count := range counts {
			id := dict.intern(domain)
			if int(id) >= len(c.dense) {
				c.dense = append(c.dense, make([]int32, int(id)+1-len(c.dense))...)
			}
			c.dense[id] = count
		}
	}
	s.counted[key.id] = c
	return c, nil
}

// node returns the named node, or nil if it doesn't exist
func (s *listSource) node(ctx context.Context, name string) (*topologyNode, error) {
	if n, ok := s.nodes[name]; ok {
		return n, nil
	}
	node := &corev1.Node{}
	if err := s.kubeClient.Get(ctx, types.NamespacedName{Name: name}, node); err != nil {
		if errors.IsNotFound(err) {
			s.nodes[name] = nil
			return nil, nil
		}
		return nil, serrors.Wrap(fmt.Errorf("getting node, %w", err), "Node", klog.KRef("", name))
	}
	n := &topologyNode{name: node.Name, labels: node.Labels, taints: node.Spec.Taints}
	s.nodes[name] = n
	return n, nil
}
