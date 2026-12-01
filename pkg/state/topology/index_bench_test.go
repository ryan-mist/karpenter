//go:build test_performance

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
	"runtime"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clock "k8s.io/utils/clock/testing"
)

// benchIndex feeds an index with nodes and pods in namespaces, 3 zones: 50 apps (label sets) per namespace, or, with
// unique labels, a label set per pod as StatefulSets have (pod-name, controller-revision-hash). Every completedEvery-th
// pod has Succeeded (0 for none).
func benchIndex(nodes, podsPerNode, namespaces int, unique bool, completedEvery int) *State {
	s := NewState(clock.NewFakeClock(time.Now()), nil, nil, WithIndex(true))
	for i := range nodes {
		name := fmt.Sprintf("node-%d", i)
		s.UpdateNode(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, ResourceVersion: "1", Labels: map[string]string{
			corev1.LabelHostname: name, corev1.LabelTopologyZone: fmt.Sprintf("zone-%d", i%3), corev1.LabelInstanceTypeStable: "m5.large",
		}}})
	}
	for i := range nodes * podsPerNode {
		name := fmt.Sprintf("pod-%d", i)
		labels := map[string]string{"app": fmt.Sprintf("app-%d", i%50), "pod-template-hash": fmt.Sprintf("h%d", i%50)}
		if unique {
			labels["statefulset.kubernetes.io/pod-name"] = name
			labels["controller-revision-hash"] = fmt.Sprintf("app-%d-6d4cf56db6", i%50)
		}
		phase := corev1.PodRunning
		if completedEvery > 0 && i%completedEvery == 0 {
			phase = corev1.PodSucceeded
		}
		s.UpdatePod(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fmt.Sprintf("ns-%d", i%namespaces), UID: types.UID(fmt.Sprint(i)), ResourceVersion: "1", Labels: labels},
			Spec:       corev1.PodSpec{NodeName: fmt.Sprintf("node-%d", i%nodes)},
			Status:     corev1.PodStatus{Phase: phase},
		})
	}
	return s
}

// benchKeys are a zone and a hostname key per app and namespace
func benchKeys(namespaces int) []*countKey {
	var keys []*countKey
	for app := range 50 {
		for ns := range namespaces {
			for _, key := range []string{corev1.LabelTopologyZone, corev1.LabelHostname} {
				keys = append(keys, newCountKey(key, []string{fmt.Sprintf("ns-%d", ns)},
					&metav1.LabelSelector{MatchLabels: map[string]string{"app": fmt.Sprintf("app-%d", app)}}, nil))
			}
		}
	}
	return keys
}

// BenchmarkIndexMemory reports the heap the index retains per pod (50k pods in 5 namespaces): with shared or per-pod
// label sets, without groups or with a zone and a hostname group per app and namespace, and with half the pods
// completed.
func BenchmarkIndexMemory(b *testing.B) {
	for _, c := range []struct {
		unique         bool
		groups         bool
		completedEvery int
	}{{false, false, 0}, {false, true, 0}, {true, false, 0}, {true, true, 0}, {true, false, 2}} {
		b.Run(fmt.Sprintf("pods=50000/uniqueLabels=%v/groups=%v/completedEvery=%d", c.unique, c.groups, c.completedEvery), func(b *testing.B) {
			for range b.N {
				var before, after runtime.MemStats
				runtime.GC()
				runtime.ReadMemStats(&before)
				s := benchIndex(5000, 10, 5, c.unique, c.completedEvery)
				if c.groups {
					s.index.pin(benchKeys(5))
				}
				runtime.GC()
				runtime.ReadMemStats(&after)
				b.ReportMetric(float64(after.HeapAlloc-before.HeapAlloc)/50000, "B/pod")
				runtime.KeepAlive(s)
			}
		})
	}
}

// BenchmarkIndexScan is a key first needed after facts moved, counted by scanning the snapshot: 150k pods in 20
// namespaces, a key of one app in one namespace.
func BenchmarkIndexScan(b *testing.B) {
	s := benchIndex(5000, 30, 20, false, 0)
	snap := s.index.snapshot()
	key := benchKeys(1)[0]
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if c := snap.scan(key); len(c.counts) == 0 {
			b.Fatal("no counts")
		}
	}
}

// BenchmarkIndexEvent is the cost of a pod event that moves a pod between label sets, with 500 registered groups.
func BenchmarkIndexEvent(b *testing.B) {
	s := benchIndex(5000, 10, 5, false, 0)
	s.index.pin(benchKeys(5))
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "ns-0", UID: "moving"}, Spec: corev1.PodSpec{NodeName: "node-1"}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		pod.ResourceVersion = fmt.Sprint(i)
		pod.Labels = map[string]string{"app": fmt.Sprintf("app-%d", i%50)}
		s.UpdatePod(pod)
		if i%100 == 0 {
			s.index.snapshot() // a simulation every 100 events
		}
	}
}
