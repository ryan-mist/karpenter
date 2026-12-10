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

package disruption_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	fakecr "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
)

// The Node, NodeClaim and pod shapes below (managedFields, labels, annotations, conditions, 20 pods per Node) follow
// the fixture in kubernetes-sigs/karpenter#3689 by yeya24. They are spread over four NodePools here, with a few
// marked, NotReady and rebooting nodes so every branch of the budget count runs.

var budgetBenchNodePools = []string{"pool-0", "pool-1", "pool-2", "pool-3"}

var budgetBenchSizes = []int{500, 2000, 5000}

// budgetBenchPodsPerNode is the number of bound pods each Node carries, so the per-Node resource maps cluster state
// keeps are populated as they are on a busy Node, and UpdateNode lists and tracks that many pods.
const budgetBenchPodsPerNode = 20

// budgetBenchManagedFields returns the managedFields entries a Node or NodeClaim carries once the kubelet, the node
// lifecycle controller and Karpenter have all written to it, with raw FieldsV1 payloads sized like real ones.
func budgetBenchManagedFields() []metav1.ManagedFieldsEntry {
	entry := func(manager, operation, subresource string, size int) metav1.ManagedFieldsEntry {
		return metav1.ManagedFieldsEntry{
			Manager:     manager,
			Operation:   metav1.ManagedFieldsOperationType(operation),
			APIVersion:  "v1",
			Time:        &metav1.Time{Time: time.Now()},
			FieldsType:  "FieldsV1",
			FieldsV1:    &metav1.FieldsV1{Raw: []byte(fmt.Sprintf(`{"f:metadata":{"f:labels":{"%s":{}}}}`, strings.Repeat("f", size)))},
			Subresource: subresource,
		}
	}
	return []metav1.ManagedFieldsEntry{
		entry("kubelet", "Update", "status", 1500),
		entry("kube-controller-manager", "Update", "", 200),
		entry("karpenter", "Update", "", 400),
	}
}

func budgetBenchObjectMeta(name, nodePool string) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name:              name,
		CreationTimestamp: metav1.NewTime(time.Now().Add(-24 * time.Hour)),
		Labels: map[string]string{
			v1.NodePoolLabelKey:            nodePool,
			v1.NodeInitializedLabelKey:     "true",
			v1.NodeRegisteredLabelKey:      "true",
			v1.CapacityTypeLabelKey:        v1.CapacityTypeOnDemand,
			corev1.LabelInstanceTypeStable: "default-instance-type",
			corev1.LabelTopologyZone:       "test-zone-1a",
			corev1.LabelTopologyRegion:     "test-region",
			corev1.LabelOSStable:           "linux",
			corev1.LabelArchStable:         "amd64",
			corev1.LabelHostname:           name,
		},
		Annotations: map[string]string{
			v1.NodeClaimTerminationTimestampAnnotationKey:            time.Now().Format(time.RFC3339),
			"node.alpha.kubernetes.io/ttl":                           "0",
			"volumes.kubernetes.io/controller-managed-attach-detach": "true",
		},
		Finalizers:      []string{v1.TerminationFinalizer},
		ManagedFields:   budgetBenchManagedFields(),
		ResourceVersion: "12345",
		UID:             types.UID(name),
	}
}

func budgetBenchName(i int) string { return fmt.Sprintf("node-%d", i) }

// budgetBenchNodeClaim returns the NodeClaim of node i, in NodePool i%4. Every 100th node (offset 1) is rebooting.
func budgetBenchNodeClaim(i int) *v1.NodeClaim {
	name := budgetBenchName(i)
	nodeClaim := &v1.NodeClaim{
		ObjectMeta: budgetBenchObjectMeta(name, budgetBenchNodePools[i%len(budgetBenchNodePools)]),
		Spec: v1.NodeClaimSpec{
			Requirements: []v1.NodeSelectorRequirementWithMinValues{
				{Key: v1.CapacityTypeLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{v1.CapacityTypeOnDemand}},
				{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"test-zone-1a", "test-zone-1b", "test-zone-1c"}},
			},
			NodeClassRef: &v1.NodeClassReference{Group: "karpenter.test.sh", Kind: "TestNodeClass", Name: "default"},
		},
		Status: v1.NodeClaimStatus{
			ProviderID:  "fake:///" + name,
			NodeName:    name,
			Capacity:    corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("16Gi"), corev1.ResourcePods: resource.MustParse("110")},
			Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("3920m"), corev1.ResourceMemory: resource.MustParse("14Gi"), corev1.ResourcePods: resource.MustParse("110")},
		},
	}
	nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeLaunched)
	nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeRegistered)
	nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeInitialized)
	nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
	nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeDrifted)
	if i%100 == 1 {
		nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeRebooting)
	}
	return nodeClaim
}

// budgetBenchNode returns the Node of node i, in NodePool i%4. Every 50th node is NotReady.
func budgetBenchNode(i int) *corev1.Node {
	name := budgetBenchName(i)
	condition := func(conditionType corev1.NodeConditionType, status corev1.ConditionStatus, reason string) corev1.NodeCondition {
		return corev1.NodeCondition{
			Type: conditionType, Status: status, Reason: reason,
			Message:            "kubelet is posting ready status",
			LastHeartbeatTime:  metav1.Now(),
			LastTransitionTime: metav1.NewTime(time.Now().Add(-24 * time.Hour)),
		}
	}
	node := &corev1.Node{
		ObjectMeta: budgetBenchObjectMeta(name, budgetBenchNodePools[i%len(budgetBenchNodePools)]),
		Spec:       corev1.NodeSpec{ProviderID: "fake:///" + name},
		Status: corev1.NodeStatus{
			Capacity:    corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("16Gi"), corev1.ResourcePods: resource.MustParse("110")},
			Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("3920m"), corev1.ResourceMemory: resource.MustParse("14Gi"), corev1.ResourcePods: resource.MustParse("110")},
			Conditions: []corev1.NodeCondition{
				condition(corev1.NodeReady, corev1.ConditionTrue, "KubeletReady"),
				condition(corev1.NodeMemoryPressure, corev1.ConditionFalse, "KubeletHasSufficientMemory"),
				condition(corev1.NodeDiskPressure, corev1.ConditionFalse, "KubeletHasNoDiskPressure"),
				condition(corev1.NodePIDPressure, corev1.ConditionFalse, "KubeletHasSufficientPID"),
			},
			Addresses: []corev1.NodeAddress{
				{Type: corev1.NodeInternalIP, Address: "10.0.0.1"},
				{Type: corev1.NodeHostName, Address: name},
			},
			NodeInfo: corev1.NodeSystemInfo{
				MachineID: "ec2abcdef0123456789", SystemUUID: "ec2abcdef-0123-4567-89ab-cdef01234567",
				KernelVersion: "6.1.0", OSImage: "Amazon Linux 2023", ContainerRuntimeVersion: "containerd://1.7.0",
				KubeletVersion: "v1.33.0", KubeProxyVersion: "v1.33.0", OperatingSystem: "linux", Architecture: "amd64",
			},
		},
	}
	if i%50 == 0 {
		node.Status.Conditions[0].Status = corev1.ConditionFalse
	}
	return node
}

func budgetBenchPod(nodeName string, i int) corev1.Pod {
	return corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: fmt.Sprintf("%s-pod-%d", nodeName, i), Namespace: "default",
			UID: types.UID(fmt.Sprintf("%s-pod-%d", nodeName, i)),
		},
		Spec: corev1.PodSpec{
			NodeName: nodeName,
			Containers: []corev1.Container{{
				Name:  "app",
				Image: "image",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("128Mi")},
					Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("200m"), corev1.ResourceMemory: resource.MustParse("256Mi")},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
}

// budgetBenchClient serves each Node's pods to cluster state's per-Node pod List from a map, deep copying them as the
// informer cache does. Storing the pods in the fake client instead would make every List deep copy every pod in the
// cluster, which costs far more than the code under test.
func budgetBenchClient(nodePools ...client.Object) client.Client {
	podsByNode := map[string][]corev1.Pod{}
	return interceptor.NewClient(fakecr.NewClientBuilder().WithObjects(nodePools...).Build(), interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			podList, ok := list.(*corev1.PodList)
			if !ok {
				return c.List(ctx, list, opts...)
			}
			listOptions := (&client.ListOptions{}).ApplyOptions(opts)
			if listOptions.FieldSelector == nil {
				return c.List(ctx, list, opts...)
			}
			nodeName, ok := listOptions.FieldSelector.RequiresExactMatch("spec.nodeName")
			if !ok {
				return c.List(ctx, list, opts...)
			}
			pods, ok := podsByNode[nodeName]
			if !ok {
				for i := range budgetBenchPodsPerNode {
					pods = append(pods, budgetBenchPod(nodeName, i))
				}
				podsByNode[nodeName] = pods
			}
			podList.Items = make([]corev1.Pod, len(pods))
			for i := range pods {
				pods[i].DeepCopyInto(&podList.Items[i])
			}
			return nil
		},
	})
}

func budgetBenchContext() context.Context {
	return options.ToContext(context.Background(), test.Options())
}

type budgetBenchEnv struct {
	cluster       *state.Cluster
	kubeClient    client.Client
	cloudProvider *fake.CloudProvider
}

var budgetBenchEnvs = map[int]*budgetBenchEnv{}

// newBudgetBenchEnv returns (and caches, since building 5k nodes with 100k pods takes a while) cluster state holding n
// initialized managed nodes over four NodePools with budgetBenchPodsPerNode pods each. Every 50th node is NotReady,
// every 50th (offset 2) is marked for deletion and every 100th (offset 1) is rebooting.
func newBudgetBenchEnv(ctx context.Context, b *testing.B, n int) *budgetBenchEnv {
	b.Helper()
	if e, ok := budgetBenchEnvs[n]; ok {
		return e
	}
	var nodePools []client.Object
	for _, name := range budgetBenchNodePools {
		nodePools = append(nodePools, test.NodePool(v1.NodePool{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec:       v1.NodePoolSpec{Disruption: v1.Disruption{Budgets: []v1.Budget{{Nodes: "10%"}}}},
		}))
	}
	e := &budgetBenchEnv{kubeClient: budgetBenchClient(nodePools...), cloudProvider: fake.NewCloudProvider()}
	e.cluster = state.NewCluster(clock.NewFakeClock(time.Now()), e.kubeClient, e.cloudProvider)
	for i := range n {
		e.cluster.UpdateNodeClaim(budgetBenchNodeClaim(i))
		if err := e.cluster.UpdateNode(ctx, budgetBenchNode(i)); err != nil {
			b.Fatal(err)
		}
		if i%50 == 2 {
			e.cluster.MarkForDeletion("fake:///" + budgetBenchName(i))
		}
	}
	budgetBenchEnvs[n] = e
	return e
}

var budgetBenchNumNodes, budgetBenchDisrupting, budgetBenchMapping map[string]int

// BenchmarkBudgetNodePoolStats measures one per-NodePool budget count, as the disruption controller and validation
// take it for every disruption method they evaluate.
func BenchmarkBudgetNodePoolStats(b *testing.B) {
	ctx := budgetBenchContext()
	for _, n := range budgetBenchSizes {
		b.Run(fmt.Sprintf("Nodes=%d", n), func(b *testing.B) {
			e := newBudgetBenchEnv(ctx, b, n)
			b.ReportAllocs()
			for b.Loop() {
				budgetBenchNumNodes, budgetBenchDisrupting = disruption.NodePoolStats(e.cluster, v1.DisruptionReasonDrifted)
			}
		})
	}
}

// BenchmarkBudgetMapping measures BuildDisruptionBudgetMapping end to end: the count, listing the NodePools and
// evaluating their budgets.
func BenchmarkBudgetMapping(b *testing.B) {
	ctx := budgetBenchContext()
	recorder := test.NewEventRecorder()
	for _, n := range budgetBenchSizes {
		b.Run(fmt.Sprintf("Nodes=%d", n), func(b *testing.B) {
			e := newBudgetBenchEnv(ctx, b, n)
			clk := clock.NewFakeClock(time.Now())
			b.ReportAllocs()
			for b.Loop() {
				var err error
				budgetBenchMapping, err = disruption.BuildDisruptionBudgetMapping(ctx, e.cluster, clk, e.kubeClient, e.cloudProvider, recorder, v1.DisruptionReasonDrifted)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkBudgetStateMutations measures the cluster state writes that change a node's disruption budget
// contribution, which is what keeping the counts up to date adds to. Each iteration makes two writes to a healthy
// node and undoes them: MarkUnmark marks and unmarks it, UpdateNode flips its Node between Ready and NotReady (listing
// and tracking its pods each time) and UpdateNodeClaim starts and ends a reboot on its NodeClaim.
func BenchmarkBudgetStateMutations(b *testing.B) {
	ctx := budgetBenchContext()
	const i = 3 // healthy, not marked, not rebooting
	providerID := "fake:///" + budgetBenchName(i)
	ready, notReady := budgetBenchNode(i), budgetBenchNode(i)
	notReady.Status.Conditions[0].Status = corev1.ConditionFalse
	plain, rebooting := budgetBenchNodeClaim(i), budgetBenchNodeClaim(i)
	rebooting.StatusConditions().SetTrue(v1.ConditionTypeRebooting)
	for _, n := range budgetBenchSizes {
		b.Run(fmt.Sprintf("MarkUnmark/Nodes=%d", n), func(b *testing.B) {
			e := newBudgetBenchEnv(ctx, b, n)
			b.ReportAllocs()
			for b.Loop() {
				e.cluster.MarkForDeletion(providerID)
				e.cluster.UnmarkForDeletion(providerID)
			}
		})
		b.Run(fmt.Sprintf("UpdateNode/Nodes=%d", n), func(b *testing.B) {
			e := newBudgetBenchEnv(ctx, b, n)
			b.ReportAllocs()
			for b.Loop() {
				if err := e.cluster.UpdateNode(ctx, notReady); err != nil {
					b.Fatal(err)
				}
				if err := e.cluster.UpdateNode(ctx, ready); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("UpdateNodeClaim/Nodes=%d", n), func(b *testing.B) {
			e := newBudgetBenchEnv(ctx, b, n)
			b.ReportAllocs()
			for b.Loop() {
				e.cluster.UpdateNodeClaim(rebooting)
				e.cluster.UpdateNodeClaim(plain)
			}
		})
	}
}
