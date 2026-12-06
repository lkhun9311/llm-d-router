/*
Copyright 2026 The llm-d Authors.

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

package requestcontrol

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"

	errcommon "github.com/llm-d/llm-d-router/pkg/common/error"
	"github.com/llm-d/llm-d-router/pkg/epp/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/flowcontrol/contracts/mocks"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/flowcontrol"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrconcurrency "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/concurrency"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/flowcontrol/saturationdetector/concurrency"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/picker"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/picker/maxscore"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/profilehandler/single"
	"github.com/llm-d/llm-d-router/pkg/epp/scheduling"
)

// concurrencyDetector is the concurrency detector as flow control and the
// scheduler use it.
type concurrencyDetector interface {
	fwksched.Filter
	flowcontrol.SaturationDetector
	flowcontrol.DispatchReservationTracker
}

// probedDetector runs onProbe before each flow control saturation probe.
type probedDetector struct {
	concurrencyDetector
	onProbe func()
}

func (p probedDetector) Saturation(ctx context.Context, endpoints []fwkdl.Endpoint) float64 {
	p.onProbe()
	return p.concurrencyDetector.Saturation(ctx, endpoints)
}

// drainObserver is the detector as a scheduling filter that reports when it
// removes every candidate endpoint.
type drainObserver struct {
	concurrencyDetector
	onDrain func()
}

func (d drainObserver) Filter(ctx context.Context, request *fwksched.InferenceRequest, endpoints []fwksched.Endpoint) []fwksched.Endpoint {
	filtered := d.concurrencyDetector.Filter(ctx, request, endpoints)
	if len(filtered) == 0 {
		d.onDrain()
	}
	return filtered
}

// loadStep is a scheduling filter that keeps every endpoint and runs onFilter
// with the number of earlier calls.
type loadStep struct {
	calls    int
	onFilter func(call int, endpoints []fwksched.Endpoint)
}

func (s *loadStep) TypedName() fwkplugin.TypedName {
	return fwkplugin.TypedName{Type: "load-step", Name: "load-step"}
}

// Produces declares the uncached token estimate the step writes in place of the in-flight load producer.
func (s *loadStep) Produces() map[fwkplugin.DataKey]any {
	return map[fwkplugin.DataKey]any{attrconcurrency.UncachedRequestTokensDataKey: attrconcurrency.UncachedRequestTokens{}}
}

func (s *loadStep) Filter(_ context.Context, _ *fwksched.InferenceRequest, endpoints []fwksched.Endpoint) []fwksched.Endpoint {
	s.onFilter(s.calls, endpoints)
	s.calls++
	return endpoints
}

// TestHandleRequestRequeuedWaitsWhileSaturated runs the same race in requests
// mode when the other request does not complete.
// The re-queued request waits in flow control without a dispatch reservation
// and leaves with the TTL rejection when its carried budget runs out.
func TestHandleRequestRequeuedWaitsWhileSaturated(t *testing.T) {
	dir, ctx := newSinglePodDirector(t, nil)
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	plugin, err := concurrency.ConcurrencyDetectorFactory("race-detector-saturated",
		json.NewDecoder(strings.NewReader(`{"concurrencyMode":"requests","maxConcurrency":3,"headroom":0,"failOpen":false}`)), fwkplugin.NewEppHandle(ctx, nil))
	require.NoError(t, err)
	detector := plugin.(concurrencyDetector)
	meta := &fwkdl.EndpointMetadata{ID: types.NamespacedName{Name: "pod1", Namespace: "default"}, Address: "192.168.1.100", Port: "8000"}
	pod := fwkdl.NewEndpoint(meta, nil)
	pod.GetAttributes().Put(attrconcurrency.InFlightLoadDataKey, &attrconcurrency.InFlightLoad{Requests: 2})
	idle := fwkdl.NewEndpoint(meta, nil)
	h := newRealFlowControlHarness(t, realFlowControlOpts{
		candidates: []fwkdl.Endpoint{pod},
		detector:   detector,
		requestTTL: 300 * time.Millisecond,
	})
	dir.admissionController = h.ac
	dir.endpointCandidates = &mocks.MockEndpointCandidates{Candidates: []fwkdl.Endpoint{pod}}
	step := &loadStep{onFilter: func(int, []fwksched.Endpoint) {
		pod.GetAttributes().Put(attrconcurrency.InFlightLoadDataKey, &attrconcurrency.InFlightLoad{Requests: 3})
	}}
	datalayer.RegisterScopeSpecs([]fwkplugin.Plugin{step, detector})
	profile := scheduling.NewSchedulerProfile().
		WithFilters(step, detector).
		WithPicker(maxscore.NewMaxScorePicker(picker.DefaultMaxNumOfEndpoints))
	dir.scheduler = scheduling.NewSchedulerWithConfig(scheduling.NewSchedulerConfig(single.NewSingleProfileHandler(),
		map[string]fwksched.SchedulerProfile{"default": profile}))

	start := time.Now()
	_, err = handleRequeueRequest(ctx, t, dir, "race-saturated")
	elapsed := time.Since(start)

	var typedErr errcommon.Error
	require.ErrorAs(t, err, &typedErr)
	require.Equal(t, errcommon.ResourceExhausted, typedErr.Code)
	require.Equal(t, string(errcommon.RequestDroppedReasonTTLExpired), typedErr.Headers[errcommon.RequestDroppedReasonHeaderKey])
	require.Equal(t, 1, step.calls, "the request is not dispatched again while the pod is full")
	require.GreaterOrEqual(t, elapsed, 250*time.Millisecond, "the re-queued request waits in flow control until its carried budget runs out")
	require.Zero(t, detector.Saturation(ctx, []fwkdl.Endpoint{idle}), "no dispatch reservation is left")
}

// TestHandleRequestRequeuesReleaseThenReject runs the race from issue #2881
// through a real flow controller and a concurrency detector with failOpen false.
// Flow control releases the request while the pod is below its limit.
// Another request reaches PreRequest on the pod before the filter runs, and
// the filter finds no endpoint that fits the released request.
// That request completes while the released one waits in flow control again,
// and the second attempt schedules it.
// The released request costs 30 uncached tokens, the limits are 3 requests and 100 tokens.
func TestHandleRequestRequeuesReleaseThenReject(t *testing.T) {
	testCases := []struct {
		mode     string
		release  attrconcurrency.InFlightLoad
		rejected attrconcurrency.InFlightLoad
		// reservations is whether the mode's saturation counts dispatch reservations.
		reservations bool
	}{
		{mode: "requests", release: attrconcurrency.InFlightLoad{Requests: 2}, rejected: attrconcurrency.InFlightLoad{Requests: 3}, reservations: true},
		{mode: "tokens", release: attrconcurrency.InFlightLoad{Requests: 1, Tokens: 60}, rejected: attrconcurrency.InFlightLoad{Requests: 2, Tokens: 90}},
		{mode: "hybrid", release: attrconcurrency.InFlightLoad{Requests: 1, Tokens: 60}, rejected: attrconcurrency.InFlightLoad{Requests: 2, Tokens: 90}, reservations: true},
	}
	for _, tc := range testCases {
		t.Run(tc.mode, func(t *testing.T) {
			dir, ctx := newSinglePodDirector(t, nil)
			ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()

			params := fmt.Sprintf(`{"concurrencyMode":%q,"maxConcurrency":3,"maxTokenConcurrency":100,"headroom":0,"failOpen":false}`, tc.mode)
			// The data layer caches declared dependencies by plugin name, and the modes declare different keys.
			plugin, err := concurrency.ConcurrencyDetectorFactory("race-detector-"+tc.mode, json.NewDecoder(strings.NewReader(params)), fwkplugin.NewEppHandle(ctx, nil))
			require.NoError(t, err)
			detector := plugin.(concurrencyDetector)

			meta := &fwkdl.EndpointMetadata{
				ID:      types.NamespacedName{Name: "pod1", Namespace: "default"},
				Address: "192.168.1.100",
				Port:    "8000",
			}
			pod := fwkdl.NewEndpoint(meta, nil)
			setLoad := func(load attrconcurrency.InFlightLoad) {
				pod.GetAttributes().Put(attrconcurrency.InFlightLoadDataKey, &load)
			}
			setLoad(tc.release)
			// idle has the pod's capacity and no load, so its saturation counts only dispatch reservations.
			idle := fwkdl.NewEndpoint(meta, nil)

			// drained is set when the filter rejects the request, and the next flow control probe
			// sees the other request completed.
			var drained atomic.Bool
			h := newRealFlowControlHarness(t, realFlowControlOpts{
				candidates: []fwkdl.Endpoint{pod},
				detector: probedDetector{concurrencyDetector: detector, onProbe: func() {
					if drained.CompareAndSwap(true, false) {
						setLoad(tc.release)
					}
				}},
			})
			dir.admissionController = h.ac
			dir.endpointCandidates = &mocks.MockEndpointCandidates{Candidates: []fwkdl.Endpoint{pod}}

			reservedDuringSecondAttempt := -1.0
			step := &loadStep{onFilter: func(call int, endpoints []fwksched.Endpoint) {
				for _, endpoint := range endpoints {
					endpoint.Put(attrconcurrency.UncachedRequestTokensDataKey, &attrconcurrency.UncachedRequestTokens{Tokens: 30})
				}
				switch call {
				case 0:
					setLoad(tc.rejected)
				case 1:
					reservedDuringSecondAttempt = detector.Saturation(ctx, []fwkdl.Endpoint{idle})
				}
			}}
			datalayer.RegisterScopeSpecs([]fwkplugin.Plugin{step, detector})
			profile := scheduling.NewSchedulerProfile().
				WithFilters(step, drainObserver{concurrencyDetector: detector, onDrain: func() { drained.Store(true) }}).
				WithPicker(maxscore.NewMaxScorePicker(picker.DefaultMaxNumOfEndpoints))
			dir.scheduler = scheduling.NewSchedulerWithConfig(scheduling.NewSchedulerConfig(single.NewSingleProfileHandler(),
				map[string]fwksched.SchedulerProfile{"default": profile}))

			_, err = handleRequeueRequest(ctx, t, dir, "race-"+tc.mode)

			require.NoError(t, err, "the released request is scheduled after it goes back to flow control")
			require.Equal(t, 2, step.calls)
			if tc.reservations {
				require.InDelta(t, 1.0/3, reservedDuringSecondAttempt, 1e-9,
					"the second attempt holds one dispatch reservation of its own")
				require.Zero(t, detector.Saturation(ctx, []fwkdl.Endpoint{idle}), "no dispatch reservation is left")
			}
		})
	}
}
