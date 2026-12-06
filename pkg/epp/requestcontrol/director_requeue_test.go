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
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	errcommon "github.com/llm-d/llm-d-router/pkg/common/error"
	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
	"github.com/llm-d/llm-d-router/pkg/epp/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/flowcontrol/contracts/mocks"
	fctypes "github.com/llm-d/llm-d-router/pkg/epp/flowcontrol/types"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/flowcontrol"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/parsers/openai"
	"github.com/llm-d/llm-d-router/pkg/epp/handlers"
	"github.com/llm-d/llm-d-router/pkg/epp/metrics"
)

const (
	requeueEventEnqueue = "enqueue"
	requeueEventRelease = "release"
)

// requeuePass is the outcome flow control gives one pass of a request.
type requeuePass struct {
	outcome fctypes.QueueOutcome
	err     error
	// delay is how long the pass waits in flow control.
	delay time.Duration
}

// requeueFlowController returns passes[i] for pass i, and dispatches every pass
// beyond them at once, and records the order of enqueues and reservation releases.
// It stamps a later enqueue time on each pass unless the request carries one,
// as the FlowController does.
type requeueFlowController struct {
	mu           sync.Mutex
	events       []string
	enqueueTimes []time.Time
	firstStamp   time.Time
	passes       []requeuePass
}

func (f *requeueFlowController) EnqueueAndWait(_ context.Context, req flowcontrol.FlowControlRequest) (fctypes.QueueOutcome, error) {
	f.mu.Lock()
	pass := requeuePass{outcome: fctypes.QueueOutcomeDispatched}
	if n := len(f.enqueueTimes); n < len(f.passes) {
		pass = f.passes[n]
	}
	f.mu.Unlock()
	if pass.delay > 0 {
		time.Sleep(pass.delay)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, requeueEventEnqueue)
	enqueueTime := f.firstStamp.Add(time.Duration(len(f.enqueueTimes)) * time.Minute)
	if carrier, ok := req.(flowcontrol.EnqueueTimeCarrier); ok {
		if carried, ok := carrier.CarriedEnqueueTime(); ok {
			enqueueTime = carried
		} else {
			carrier.CarryEnqueueTime(enqueueTime)
		}
	}
	f.enqueueTimes = append(f.enqueueTimes, enqueueTime)
	return pass.outcome, pass.err
}

func (f *requeueFlowController) ReleaseDispatchReservation(string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, requeueEventRelease)
}

// scriptedScheduler returns errs[i] on call i and result once errs runs out.
type scriptedScheduler struct {
	errs       []error
	result     *fwksched.SchedulingResult
	calls      int
	onSchedule func(call int, request *fwksched.InferenceRequest)
	// endpointData records, per call, whether the first endpoint carries mockProducedDataKey.
	endpointData []bool
}

func (s *scriptedScheduler) Schedule(_ context.Context, request *fwksched.InferenceRequest, endpoints []fwksched.Endpoint) (*fwksched.SchedulingResult, error) {
	call := s.calls
	s.calls++
	if len(endpoints) > 0 {
		_, ok := endpoints[0].Get(mockProducedDataKey)
		s.endpointData = append(s.endpointData, ok)
	}
	if s.onSchedule != nil {
		s.onSchedule(call, request)
	}
	if call < len(s.errs) {
		return nil, s.errs[call]
	}
	return s.result, nil
}

// errSaturated is the rejection a scheduling profile returns when a
// saturation detector filter drains every candidate endpoint.
var errSaturated = errcommon.Error{
	Code:    errcommon.ResourceExhausted,
	Msg:     "no candidate endpoint can accept the request within its capacity limit",
	Headers: map[string]string{errcommon.RequestDroppedReasonHeaderKey: string(errcommon.RequestDroppedReasonSaturated)},
}

var errNoEndpoints = errcommon.Error{
	Code:    errcommon.ServiceUnavailable,
	Msg:     "no endpoints available for the given request",
	Headers: map[string]string{errcommon.RequestDroppedReasonHeaderKey: string(errcommon.RequestDroppedReasonNoEndpoints)},
}

func requeueSchedulingResult() *fwksched.SchedulingResult {
	endpoint := fwksched.NewEndpoint(&fwkdl.EndpointMetadata{
		Address: "192.168.1.100",
		Port:    "8000",
		ID:      types.NamespacedName{Name: "pod1", Namespace: "default"},
	}, nil, fwkdl.NewAttributes())
	return &fwksched.SchedulingResult{
		PrimaryProfileName: "default",
		ProfileResults: map[string]*fwksched.ProfileRunResult{
			"default": {TargetEndpoints: []fwksched.Endpoint{endpoint}},
		},
	}
}

// newRequeueDirector returns a director that admits through flow control and
// schedules with the given scheduler.
func newRequeueDirector(t *testing.T, scheduler *scriptedScheduler) (*Director, context.Context, *requeueFlowController) {
	t.Helper()
	dir, ctx := newSinglePodDirector(t, nil)
	flowController := &requeueFlowController{firstStamp: time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)}
	dir.admissionController = NewFlowControlAdmissionController(flowController, "test-pool",
		&mocks.MockEndpointCandidates{Candidates: []fwkdl.Endpoint{makeMockEndpoint("pod1", "192.168.1.100")}})
	dir.scheduler = scheduler
	return dir, ctx, flowController
}

func handleRequeueRequest(ctx context.Context, t *testing.T, dir *Director, id string) (*handlers.RequestContext, error) {
	t.Helper()
	body := []byte(`{"model":"m","prompt":"p"}`)
	reqCtx := &handlers.RequestContext{
		Request: &handlers.Request{
			ID: id,
			Headers: map[string]string{
				reqcommon.RequestIDHeaderKey: id,
				":path":                      "/v1/completions",
			},
			RawBody: body,
		},
		Parser: openai.NewOpenAIParser(),
	}
	parsed, err := reqCtx.Parser.ParseRequest(ctx, body, reqCtx.Request.Headers)
	require.NoError(t, err)
	_, err = dir.HandleRequest(ctx, reqCtx, parsed.Body)
	return reqCtx, err
}

// requeuedCount reads the requeue counter of the test pool.
func requeuedCount(t *testing.T) float64 {
	t.Helper()
	metrics.Register()
	families, err := ctrlmetrics.Registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "llm_d_epp_flow_control_requeued_total" {
			continue
		}
		for _, m := range family.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			if labels["inference_pool"] == "test-pool" && labels["priority"] == "0" &&
				labels["reason"] == string(errcommon.RequestDroppedReasonSaturated) {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

// TestHandleRequestRequeuesSaturationRejection covers a request that flow
// control dispatched and that every candidate endpoint rejected at its
// saturation limit.
// The request goes back to flow control once and is scheduled on the second attempt.
func TestHandleRequestRequeuesSaturationRejection(t *testing.T) {
	scheduler := &scriptedScheduler{errs: []error{errSaturated}, result: requeueSchedulingResult()}
	dir, ctx, flowController := newRequeueDirector(t, scheduler)
	preRequests := 0
	dir.requestControlPlugins.preRequestPlugins = append(dir.requestControlPlugins.preRequestPlugins,
		&mockPreRequestPlugin{name: "count", modifyFn: func(*fwksched.InferenceRequest) { preRequests++ }})
	before := requeuedCount(t)

	reqCtx, err := handleRequeueRequest(ctx, t, dir, "requeued")

	require.NoError(t, err)
	require.Equal(t, 2, scheduler.calls)
	require.Equal(t, []string{requeueEventEnqueue, requeueEventRelease, requeueEventEnqueue, requeueEventRelease}, flowController.events,
		"the first dispatch reservation is released before the request is enqueued again")
	require.Equal(t, 1, preRequests)
	require.True(t, reqCtx.FlowControlAdmitted)
	require.Equal(t, before+1, requeuedCount(t))
}

// TestHandleRequestRequeueCarriesEnqueueTime checks that the second pass
// through flow control carries the enqueue time of the first.
func TestHandleRequestRequeueCarriesEnqueueTime(t *testing.T) {
	scheduler := &scriptedScheduler{errs: []error{errSaturated}, result: requeueSchedulingResult()}
	dir, ctx, flowController := newRequeueDirector(t, scheduler)

	_, err := handleRequeueRequest(ctx, t, dir, "carried")

	require.NoError(t, err)
	require.Len(t, flowController.enqueueTimes, 2)
	require.True(t, flowController.enqueueTimes[1].Equal(flowController.firstStamp),
		"second pass enqueue time %v, want the first pass %v", flowController.enqueueTimes[1], flowController.firstStamp)
}

// TestFlowControlAdmissionSumsQueueDurationOverPasses checks that the queue
// duration reported to the client is the exact sum of the dispatched passes.
func TestFlowControlAdmissionSumsQueueDurationOverPasses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		firstPass, secondPass := 100*time.Millisecond, 150*time.Millisecond
		flowController := &requeueFlowController{passes: []requeuePass{
			{outcome: fctypes.QueueOutcomeDispatched, delay: firstPass},
			{outcome: fctypes.QueueOutcomeDispatched, delay: secondPass},
		}}
		admission := NewFlowControlAdmissionController(flowController, "test-pool", &mocks.MockEndpointCandidates{})
		reqCtx := &handlers.RequestContext{
			SchedulingRequest: &fwksched.InferenceRequest{RequestID: "summed", FairnessID: "flow"},
			Request:           &handlers.Request{Headers: map[string]string{}},
		}

		require.NoError(t, admission.Admit(context.Background(), reqCtx, 0))
		require.NoError(t, admission.Admit(context.Background(), reqCtx, 0))

		require.Equal(t, firstPass+secondPass, reqCtx.FlowControlQueueDuration)
	})
}

// stepAdmitter admits the first attempt and denies later ones with err.
type stepAdmitter struct {
	calls int
	err   error
}

func (a *stepAdmitter) TypedName() fwkplugin.TypedName {
	return fwkplugin.TypedName{Type: "step-admitter", Name: "step-admitter"}
}

func (a *stepAdmitter) Admit(context.Context, *fwksched.InferenceRequest, []fwksched.Endpoint) error {
	a.calls++
	if a.calls == 1 {
		return nil
	}
	return a.err
}

// stepCandidates returns the candidates on the first lookup and none after it.
type stepCandidates struct {
	calls      int
	candidates []fwkdl.Endpoint
}

func (c *stepCandidates) Locate(context.Context, map[string]any) []fwkdl.Endpoint {
	c.calls++
	if c.calls == 1 {
		return c.candidates
	}
	return nil
}

// TestHandleRequestRequeueFailsBeforeSchedulingOnSecondAttempt checks a
// re-queued request whose second attempt ends before scheduling.
// It returns that step's error and releases the second dispatch reservation.
func TestHandleRequestRequeueFailsBeforeSchedulingOnSecondAttempt(t *testing.T) {
	denial := errcommon.Error{Code: errcommon.ResourceExhausted, Msg: "denied",
		Headers: map[string]string{errcommon.RequestDroppedReasonHeaderKey: string(errcommon.RequestDroppedReasonOverQuota)}}
	testCases := []struct {
		name       string
		candidates bool
		screener   bool
		admitter   bool
		// untyped makes the Admitter deny with an error that is not an errcommon.Error.
		untyped    bool
		wantCode   string
		wantReason errcommon.RequestDroppedReason
	}{
		{name: "no_candidates", candidates: true, wantCode: errcommon.ServiceUnavailable, wantReason: errcommon.RequestDroppedReasonNoEndpoints},
		{name: "screened_out", screener: true, wantCode: errcommon.ServiceUnavailable, wantReason: errcommon.RequestDroppedReasonNoEndpoints},
		{name: "admitter_denied", admitter: true, wantCode: errcommon.ResourceExhausted, wantReason: errcommon.RequestDroppedReasonOverQuota},
		{name: "admitter_denied_untyped", admitter: true, untyped: true, wantCode: errcommon.Internal},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			scheduler := &scriptedScheduler{errs: []error{errSaturated}, result: requeueSchedulingResult()}
			dir, ctx, flowController := newRequeueDirector(t, scheduler)
			cfg := NewConfig().WithAdmissionPlugins(newMockAdmissionPlugin("admit", nil))
			if tc.candidates {
				dir.endpointCandidates = &stepCandidates{candidates: dir.endpointCandidates.Locate(ctx, nil)}
			}
			if tc.screener {
				screens := 0
				cfg = cfg.WithScreeners(&mockScreener{name: "step-screener", screen: func(endpoints []fwksched.Endpoint) []fwksched.Endpoint {
					screens++
					if screens == 1 {
						return endpoints
					}
					return nil
				}})
			}
			if tc.admitter {
				var err error = denial
				if tc.untyped {
					err = errors.New("denied")
				}
				cfg = cfg.WithAdmissionPlugins(&stepAdmitter{err: err})
			}
			dir.requestControlPlugins = *cfg

			_, err := handleRequeueRequest(ctx, t, dir, "before-scheduling-"+tc.name)

			var typedErr errcommon.Error
			require.ErrorAs(t, err, &typedErr)
			require.Equal(t, tc.wantCode, typedErr.Code)
			require.Equal(t, string(tc.wantReason), typedErr.Headers[errcommon.RequestDroppedReasonHeaderKey])
			require.Equal(t, 1, scheduler.calls)
			require.Equal(t, []string{requeueEventEnqueue, requeueEventRelease, requeueEventEnqueue, requeueEventRelease}, flowController.events)
		})
	}
}

// TestHandleRequestRequeueRejectedOnSecondPass checks a request that flow
// control rejects or evicts on its second pass.
// The client gets the status flow control returns, and no reservation is
// released for the pass that was not dispatched.
func TestHandleRequestRequeueRejectedOnSecondPass(t *testing.T) {
	testCases := []struct {
		name       string
		outcome    fctypes.QueueOutcome
		err        error
		wantCode   string
		wantReason errcommon.RequestDroppedReason
	}{
		{name: "ttl_expired", outcome: fctypes.QueueOutcomeEvictedTTL, err: fmt.Errorf("%w: %w", fctypes.ErrEvicted, fctypes.ErrTTLExpired),
			wantCode: errcommon.ResourceExhausted, wantReason: errcommon.RequestDroppedReasonTTLExpired},
		{name: "queue_at_capacity", outcome: fctypes.QueueOutcomeRejectedCapacity, err: fmt.Errorf("%w: %w", fctypes.ErrRejected, fctypes.ErrQueueAtCapacity),
			wantCode: errcommon.ResourceExhausted, wantReason: errcommon.RequestDroppedReasonSaturated},
		{name: "context_cancelled", outcome: fctypes.QueueOutcomeEvictedContextCancelled, err: fmt.Errorf("%w: %w", fctypes.ErrEvicted, fctypes.ErrContextCancelled),
			wantCode: errcommon.ServiceUnavailable, wantReason: errcommon.RequestDroppedReasonContextCancelled},
		{name: "shutting_down", outcome: fctypes.QueueOutcomeRejectedOther, err: fmt.Errorf("%w: %w", fctypes.ErrRejected, fctypes.ErrFlowControllerNotRunning),
			wantCode: errcommon.ServiceUnavailable, wantReason: errcommon.RequestDroppedReasonShuttingDown},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			scheduler := &scriptedScheduler{errs: []error{errSaturated}, result: requeueSchedulingResult()}
			dir, ctx, flowController := newRequeueDirector(t, scheduler)
			flowController.passes = []requeuePass{
				{outcome: fctypes.QueueOutcomeDispatched},
				{outcome: tc.outcome, err: tc.err},
			}

			reqCtx, err := handleRequeueRequest(ctx, t, dir, "second-pass-"+tc.name)

			var typedErr errcommon.Error
			require.ErrorAs(t, err, &typedErr)
			require.Equal(t, tc.wantCode, typedErr.Code)
			require.Equal(t, string(tc.wantReason), typedErr.Headers[errcommon.RequestDroppedReasonHeaderKey])
			require.False(t, reqCtx.FlowControlAdmitted, "the request was not admitted on its last pass")
			require.Equal(t, 1, scheduler.calls)
			require.Equal(t, []string{requeueEventEnqueue, requeueEventRelease, requeueEventEnqueue}, flowController.events)
		})
	}
}

// TestHandleRequestRequeueBound checks that a request rejected again after
// going back to flow control fails with the saturation rejection.
func TestHandleRequestRequeueBound(t *testing.T) {
	scheduler := &scriptedScheduler{errs: []error{errSaturated, errSaturated, errSaturated}, result: requeueSchedulingResult()}
	dir, ctx, flowController := newRequeueDirector(t, scheduler)
	before := requeuedCount(t)

	_, err := handleRequeueRequest(ctx, t, dir, "bounded")

	require.True(t, errcommon.IsSaturated(err), "error is not the saturation rejection: %v", err)
	require.Equal(t, 2, scheduler.calls)
	require.Equal(t, []string{requeueEventEnqueue, requeueEventRelease, requeueEventEnqueue, requeueEventRelease}, flowController.events)
	require.Equal(t, before+1, requeuedCount(t))
}

// TestHandleRequestNoRequeueForOtherRejections checks that a scheduling
// failure other than the saturation rejection, and an Admitter denial with the
// saturated reason, fail the request without another pass.
func TestHandleRequestNoRequeueForOtherRejections(t *testing.T) {
	testCases := []struct {
		name          string
		scheduleErrs  []error
		admitterErr   error
		wantCode      string
		wantSchedules int
	}{
		{name: "no_endpoints", scheduleErrs: []error{errNoEndpoints}, wantCode: errcommon.ServiceUnavailable, wantSchedules: 1},
		{name: "admitter_saturated", admitterErr: errSaturated, wantCode: errcommon.ResourceExhausted, wantSchedules: 0},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			scheduler := &scriptedScheduler{errs: tc.scheduleErrs, result: requeueSchedulingResult()}
			dir, ctx, flowController := newRequeueDirector(t, scheduler)
			dir.requestControlPlugins.admissionPlugins = []fwkrh.Admitter{newMockAdmissionPlugin("admit", tc.admitterErr)}

			_, err := handleRequeueRequest(ctx, t, dir, "not-requeued-"+tc.name)

			require.Equal(t, tc.wantCode, errcommon.CanonicalCode(err))
			require.Equal(t, tc.wantSchedules, scheduler.calls)
			require.Equal(t, []string{requeueEventEnqueue, requeueEventRelease}, flowController.events)
		})
	}
}

// TestHandleRequestNoRequeueWithoutFlowControl checks that a request admitted
// without flow control fails on the saturation rejection without another admission.
func TestHandleRequestNoRequeueWithoutFlowControl(t *testing.T) {
	scheduler := &scriptedScheduler{errs: []error{errSaturated}, result: requeueSchedulingResult()}
	dir, ctx := newSinglePodDirector(t, nil)
	admission := &mockAdmissionController{}
	dir.admissionController = admission
	dir.scheduler = scheduler

	_, err := handleRequeueRequest(ctx, t, dir, "legacy")

	require.True(t, errcommon.IsSaturated(err), "error is not the saturation rejection: %v", err)
	require.Len(t, admission.admitPriorities, 1)
	require.Equal(t, 1, scheduler.calls)
}

var (
	requeueLifetimeKey = fwkplugin.NewDataKey("requeue-lifetime", "requeue-header")
	requeueAttemptKey  = fwkplugin.NewDataKey("requeue-attempt", "requeue-producer")
)

// attemptStateProducer writes an attribute on its first Produce call only and
// keeps per-request state outside the store, as the predicted latency producer does.
type attemptStateProducer struct {
	produced  int
	attempts  int
	abandoned int
	held      map[string]struct{}
}

func (p *attemptStateProducer) TypedName() fwkplugin.TypedName {
	return fwkplugin.TypedName{Type: "attempt-state-producer", Name: "requeue-producer"}
}

func (p *attemptStateProducer) Produces() map[fwkplugin.DataKey]any {
	return map[fwkplugin.DataKey]any{requeueAttemptKey: ""}
}

func (p *attemptStateProducer) Produce(_ context.Context, request *fwksched.InferenceRequest, _ []fwksched.Endpoint) error {
	p.produced++
	if p.produced == 1 {
		request.PutAttribute(requeueAttemptKey, "first-attempt")
	}
	p.held[request.RequestID] = struct{}{}
	return nil
}

func (p *attemptStateProducer) AttemptAbandoned(_ context.Context, request *fwksched.InferenceRequest) {
	p.attempts++
	delete(p.held, request.RequestID)
}

func (p *attemptStateProducer) RequestAbandoned(_ context.Context, request *fwksched.InferenceRequest) {
	p.abandoned++
	delete(p.held, request.RequestID)
}

// TestHandleRequestRequeueStartsFromAttributesBeforeAdmission checks that the
// second attempt keeps the attributes RequestHeader wrote and drops the ones
// the first attempt wrote, and that plugins release attempt state outside the
// store without abandoning the request.
func TestHandleRequestRequeueStartsFromAttributesBeforeAdmission(t *testing.T) {
	type seen struct{ lifetime, attempt bool }
	var observed []seen
	scheduler := &scriptedScheduler{
		errs:   []error{errSaturated},
		result: requeueSchedulingResult(),
		onSchedule: func(_ int, request *fwksched.InferenceRequest) {
			_, lifetime := request.GetAttribute(requeueLifetimeKey)
			_, attempt := request.GetAttribute(requeueAttemptKey)
			observed = append(observed, seen{lifetime: lifetime, attempt: attempt})
		},
	}
	dir, ctx, _ := newRequeueDirector(t, scheduler)
	headerRuns := 0
	header := &mockRequestHeaderPlugin{name: "requeue-header", attributeKey: requeueLifetimeKey, attributeValue: "request-lifetime",
		modifyFn: func(*fwksched.InferenceRequest) { headerRuns++ }}
	producer := &attemptStateProducer{held: map[string]struct{}{}}
	cfg := NewConfig().WithAdmissionPlugins(newMockAdmissionPlugin("admit", nil))
	cfg.AddPlugins(header, producer)
	dir.requestControlPlugins = *cfg

	_, err := handleRequeueRequest(ctx, t, dir, "isolated")

	require.NoError(t, err)
	require.Equal(t, []seen{{lifetime: true, attempt: true}, {lifetime: true, attempt: false}}, observed)
	require.Equal(t, 2, producer.produced)
	require.Equal(t, 1, producer.attempts, "the abandoned attempt releases its state once")
	require.Zero(t, producer.abandoned, "a request that continues is not abandoned")
	require.Contains(t, producer.held, "isolated", "the second attempt's state stays for PreRequest")
	require.Equal(t, 1, headerRuns, "request headers are processed once")
}

// admittingWithoutRelease admits every request through flow control and does
// not implement dispatch reservation release.
type admittingWithoutRelease struct{ admits int }

func (a *admittingWithoutRelease) Admit(_ context.Context, reqCtx *handlers.RequestContext, _ int) error {
	a.admits++
	reqCtx.FlowControlAdmitted = true
	return nil
}

// TestHandleRequestRequeueWithoutReservationRelease checks the re-queue with an
// admission controller that keeps no dispatch reservation.
func TestHandleRequestRequeueWithoutReservationRelease(t *testing.T) {
	scheduler := &scriptedScheduler{errs: []error{errSaturated}, result: requeueSchedulingResult()}
	dir, ctx := newSinglePodDirector(t, nil)
	admission := &admittingWithoutRelease{}
	dir.admissionController = admission
	dir.scheduler = scheduler

	_, err := handleRequeueRequest(ctx, t, dir, "no-release")

	require.NoError(t, err)
	require.Equal(t, 2, admission.admits)
	require.Equal(t, 2, scheduler.calls)
}

// TestHandleRequestRequeueResetsSetterConfiguredProducers checks that a
// producer configured through WithDataProducerPlugins also releases its
// attempt state.
func TestHandleRequestRequeueResetsSetterConfiguredProducers(t *testing.T) {
	scheduler := &scriptedScheduler{errs: []error{errSaturated}, result: requeueSchedulingResult()}
	dir, ctx, _ := newRequeueDirector(t, scheduler)
	producer := &attemptStateProducer{held: map[string]struct{}{}}
	dir.requestControlPlugins = *NewConfig().WithAdmissionPlugins(newMockAdmissionPlugin("admit", nil)).WithDataProducerPlugins(producer)

	_, err := handleRequeueRequest(ctx, t, dir, "setter")

	require.NoError(t, err)
	require.Equal(t, 1, producer.attempts)
}

// TestFlowControlRequestWithoutCarriedTime checks the adapter without a
// request context to carry the enqueue time.
func TestFlowControlRequestWithoutCarriedTime(t *testing.T) {
	r := &flowControlRequest{}
	r.CarryEnqueueTime(time.Now())
	_, ok := r.CarriedEnqueueTime()
	require.False(t, ok)
}

// abandonCounter implements every request-control extension point the director
// runs before scheduling, and counts AttemptAbandoned calls.
type abandonCounter struct{ abandoned int }

func (c *abandonCounter) TypedName() fwkplugin.TypedName {
	return fwkplugin.TypedName{Type: "abandon-counter", Name: "abandon-counter"}
}
func (c *abandonCounter) Produces() map[fwkplugin.DataKey]any { return map[fwkplugin.DataKey]any{} }
func (c *abandonCounter) Produce(context.Context, *fwksched.InferenceRequest, []fwksched.Endpoint) error {
	return nil
}
func (c *abandonCounter) Screen(_ context.Context, _ *fwksched.InferenceRequest, endpoints []fwksched.Endpoint) []fwksched.Endpoint {
	return endpoints
}
func (c *abandonCounter) Admit(context.Context, *fwksched.InferenceRequest, []fwksched.Endpoint) error {
	return nil
}
func (c *abandonCounter) PreRequest(context.Context, *fwksched.InferenceRequest, *fwksched.SchedulingResult) error {
	return nil
}
func (c *abandonCounter) AttemptAbandoned(context.Context, *fwksched.InferenceRequest) { c.abandoned++ }

// sliceAdmitter is an Admitter whose value is not comparable.
type sliceAdmitter struct {
	// A slice field makes the value not comparable.
	_         []string
	abandoned *int
}

func (a sliceAdmitter) TypedName() fwkplugin.TypedName {
	return fwkplugin.TypedName{Type: "slice-admitter", Name: "slice-admitter"}
}
func (a sliceAdmitter) Admit(context.Context, *fwksched.InferenceRequest, []fwksched.Endpoint) error {
	return nil
}
func (a sliceAdmitter) AttemptAbandoned(context.Context, *fwksched.InferenceRequest) { *a.abandoned++ }

// TestHandleRequestRequeueResetsPluginsInEveryList checks that the director
// calls AttemptAbandoned once for a plugin registered at any extension point
// that runs before scheduling, once when it is registered at all of them, and
// that a plugin value that is not comparable does not stop the reset.
func TestHandleRequestRequeueResetsPluginsInEveryList(t *testing.T) {
	testCases := []struct {
		name            string
		requestHandling bool
		scheduling      bool
		screener        bool
		admitter        bool
		preRequest      bool
	}{
		{name: "request_handling_producer", requestHandling: true},
		{name: "scheduling_producer", scheduling: true},
		{name: "screener", screener: true},
		{name: "admitter", admitter: true},
		{name: "pre_request", preRequest: true},
		{name: "every_list", requestHandling: true, scheduling: true, screener: true, admitter: true, preRequest: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			scheduler := &scriptedScheduler{errs: []error{errSaturated}, result: requeueSchedulingResult()}
			dir, ctx, _ := newRequeueDirector(t, scheduler)
			counter := &abandonCounter{}
			admitter := sliceAdmitter{abandoned: new(int)}
			cfg := NewConfig()
			if tc.requestHandling {
				cfg = cfg.WithRequestHandlingDataProducers(counter)
			}
			if tc.scheduling {
				cfg = cfg.WithDataProducerPlugins(counter)
			}
			if tc.screener {
				cfg = cfg.WithScreeners(counter)
			}
			if tc.admitter {
				cfg = cfg.WithAdmissionPlugins(admitter, counter)
			}
			if tc.preRequest {
				cfg = cfg.WithPreRequestPlugins(counter)
			}
			dir.requestControlPlugins = *cfg

			_, err := handleRequeueRequest(ctx, t, dir, "every-list-"+tc.name)

			require.NoError(t, err)
			require.Equal(t, 1, counter.abandoned)
			if tc.admitter {
				require.Equal(t, 1, *admitter.abandoned)
			}
		})
	}
}

// stuckProducer runs past its timeout until release is closed.
type stuckProducer struct {
	release chan struct{}
}

func (p *stuckProducer) TypedName() fwkplugin.TypedName {
	return fwkplugin.TypedName{Type: "stuck-producer", Name: "stuck-producer"}
}
func (p *stuckProducer) Produces() map[fwkplugin.DataKey]any { return map[fwkplugin.DataKey]any{} }
func (p *stuckProducer) ProduceTimeout() time.Duration       { return time.Millisecond }
func (p *stuckProducer) Produce(context.Context, *fwksched.InferenceRequest, []fwksched.Endpoint) error {
	<-p.release
	return nil
}

// TestHandleRequestNoRequeueWhileProducerRuns checks that an attempt whose
// producer run timed out and may still write state is not retried.
func TestHandleRequestNoRequeueWhileProducerRuns(t *testing.T) {
	for _, phase := range []string{"request_handling", "scheduling"} {
		t.Run(phase, func(t *testing.T) {
			scheduler := &scriptedScheduler{errs: []error{errSaturated}, result: requeueSchedulingResult()}
			dir, ctx, flowController := newRequeueDirector(t, scheduler)
			producer := &stuckProducer{release: make(chan struct{})}
			t.Cleanup(func() { close(producer.release) })
			cfg := NewConfig().WithAdmissionPlugins(newMockAdmissionPlugin("admit", nil))
			if phase == "request_handling" {
				cfg = cfg.WithRequestHandlingDataProducers(producer)
			} else {
				cfg = cfg.WithDataProducerPlugins(producer)
			}
			dir.requestControlPlugins = *cfg

			_, err := handleRequeueRequest(ctx, t, dir, "stuck-"+phase)

			require.True(t, errcommon.IsSaturated(err), "error is not the saturation rejection: %v", err)
			require.Equal(t, 1, scheduler.calls)
			require.Equal(t, []string{requeueEventEnqueue, requeueEventRelease}, flowController.events)
		})
	}
}

// firstAttemptEndpointProducer writes endpoint data on its first run only.
type firstAttemptEndpointProducer struct{ runs int }

func (p *firstAttemptEndpointProducer) TypedName() fwkplugin.TypedName {
	return fwkplugin.TypedName{Type: "first-attempt-endpoint", Name: "first-attempt-endpoint"}
}
func (p *firstAttemptEndpointProducer) Produces() map[fwkplugin.DataKey]any {
	return map[fwkplugin.DataKey]any{mockProducedDataKey: mockProducedDataType{}}
}
func (p *firstAttemptEndpointProducer) Produce(_ context.Context, _ *fwksched.InferenceRequest, endpoints []fwksched.Endpoint) error {
	p.runs++
	if p.runs == 1 {
		endpoints[0].Put(mockProducedDataKey, mockProducedDataType{value: 1})
	}
	return nil
}

// TestHandleRequestRequeueStartsFromFreshEndpointData checks that endpoint data
// written during the first attempt is not visible to the second.
func TestHandleRequestRequeueStartsFromFreshEndpointData(t *testing.T) {
	scheduler := &scriptedScheduler{errs: []error{errSaturated}, result: requeueSchedulingResult()}
	dir, ctx, _ := newRequeueDirector(t, scheduler)
	producer := &firstAttemptEndpointProducer{}
	datalayer.RegisterScopeSpecs([]fwkplugin.Plugin{producer})
	dir.requestControlPlugins = *NewConfig().WithAdmissionPlugins(newMockAdmissionPlugin("admit", nil)).WithDataProducerPlugins(producer)

	_, err := handleRequeueRequest(ctx, t, dir, "fresh-endpoints")

	require.NoError(t, err)
	require.Equal(t, []bool{true, false}, scheduler.endpointData)
}
