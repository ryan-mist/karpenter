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
	"time"

	"github.com/awslabs/operatorpkg/docs"
	opmetrics "github.com/awslabs/operatorpkg/metrics"
	"github.com/prometheus/client_golang/prometheus"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	"sigs.k8s.io/karpenter/pkg/metrics"
)

const (
	subsystem = "topology_state"

	kindPod  = "pod"
	kindNode = "node"

	resultChanged   = "changed"
	resultUnchanged = "unchanged"
	resultIgnored   = "ignored"

	stateCounted = "counted"
	stateIgnored = "ignored"
)

var (
	kindLabel = opmetrics.Label{Name: "kind", Help: "The kind of object the event was for.", Values: []docs.Value{
		{Name: kindPod, Help: "A Pod."},
		{Name: kindNode, Help: "A Node."},
	}}
	eventResultLabel = opmetrics.Label{Name: "result", Help: "What the event did to the index.", Values: []docs.Value{
		{Name: resultChanged, Help: "It changed a fact the index holds."},
		{Name: resultUnchanged, Help: "It changed nothing topology reads (e.g. a status update or a resync)."},
		{Name: resultIgnored, Help: "It was invalid (e.g. a pod without a UID) and was dropped."},
	}}
	stateLabel = opmetrics.Label{Name: "state", Help: "Whether topology counts the pod.", Values: []docs.Value{
		{Name: stateCounted, Help: "The pod is bound to a node and not terminal or terminating."},
		{Name: stateIgnored, Help: "The pod is unscheduled, terminal or terminating."},
	}}
)

var (
	eventsTotal = opmetrics.NewPrometheusCounter(crmetrics.Registry, prometheus.CounterOpts{
		Namespace: metrics.Namespace, Subsystem: subsystem, Name: "events_total",
		Help: "Number of pod and node events the topology index handled.",
	}, []opmetrics.Label{kindLabel, eventResultLabel}, opmetrics.Alpha)
	eventDurationSeconds = opmetrics.NewPrometheusHistogram(crmetrics.Registry, prometheus.HistogramOpts{
		Namespace: metrics.Namespace, Subsystem: subsystem, Name: "event_duration_seconds",
		Help:    "Duration of handling a pod or node event in the topology index, including waiting for its lock.",
		Buckets: []float64{1e-6, 3e-6, 1e-5, 3e-5, 1e-4, 3e-4, 1e-3, 1e-2, 1e-1},
	}, []opmetrics.Label{kindLabel}, opmetrics.Alpha)
	podsGauge = opmetrics.NewPrometheusGauge(crmetrics.Registry, prometheus.GaugeOpts{
		Namespace: metrics.Namespace, Subsystem: subsystem, Name: "pods",
		Help: "Number of pods the topology index holds facts for.",
	}, []opmetrics.Label{stateLabel}, opmetrics.Alpha)
	labelSetsGauge = opmetrics.NewPrometheusGauge(crmetrics.Registry, prometheus.GaugeOpts{
		Namespace: metrics.Namespace, Subsystem: subsystem, Name: "label_sets",
		Help: "Number of distinct (namespace, labels) pairs of the pods in the topology index.",
	}, []opmetrics.Label{}, opmetrics.Alpha)
	groupsGauge = opmetrics.NewPrometheusGauge(crmetrics.Registry, prometheus.GaugeOpts{
		Namespace: metrics.Namespace, Subsystem: subsystem, Name: "groups",
		Help: "Number of groups of existing pods whose counts the topology index maintains.",
	}, []opmetrics.Label{}, opmetrics.Alpha)
	registrationsTotal = opmetrics.NewPrometheusCounter(crmetrics.Registry, prometheus.CounterOpts{
		Namespace: metrics.Namespace, Subsystem: subsystem, Name: "group_registrations_total",
		Help: "Number of groups the topology index started maintaining counts for.",
	}, []opmetrics.Label{}, opmetrics.Alpha)
	registrationDurationSeconds = opmetrics.NewPrometheusHistogram(crmetrics.Registry, prometheus.HistogramOpts{
		Namespace: metrics.Namespace, Subsystem: subsystem, Name: "group_registration_duration_seconds",
		Help:    "Duration of registering a group in the topology index, which counts the pods of its namespaces.",
		Buckets: metrics.DurationBuckets(),
	}, []opmetrics.Label{}, opmetrics.Alpha)
	evictionsTotal = opmetrics.NewPrometheusCounter(crmetrics.Registry, prometheus.CounterOpts{
		Namespace: metrics.Namespace, Subsystem: subsystem, Name: "group_evictions_total",
		Help: "Number of groups the topology index stopped maintaining, because they weren't used for 10 minutes or the index had too many.",
	}, []opmetrics.Label{}, opmetrics.Alpha)
)

// eventLabels are the label sets of events_total and event_duration_seconds, built once: events are frequent
var eventLabels = func() map[string]map[string]map[string]string {
	m := map[string]map[string]map[string]string{}
	for _, kind := range []string{kindPod, kindNode} {
		m[kind] = map[string]map[string]string{"": {"kind": kind}}
		for _, result := range []string{resultChanged, resultUnchanged, resultIgnored} {
			m[kind][result] = map[string]string{"kind": kind, "result": result}
		}
	}
	return m
}()

func observeEvent(kind string, start time.Time, changed bool) {
	result := resultUnchanged
	if changed {
		result = resultChanged
	}
	eventsTotal.Inc(eventLabels[kind][result])
	eventDurationSeconds.Observe(time.Since(start).Seconds(), eventLabels[kind][""])
}

func (ix *podIndex) recordMetricsLocked() {
	podsGauge.Set(float64(ix.countable), map[string]string{"state": stateCounted})
	podsGauge.Set(float64(len(ix.pods)-ix.countable), map[string]string{"state": stateIgnored})
	labelSetsGauge.Set(float64(ix.sets.Len()), map[string]string{})
	groupsGauge.Set(float64(len(ix.groups)), map[string]string{})
}
