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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	errcommon "github.com/llm-d/llm-d-router/pkg/common/error"
	"github.com/llm-d/llm-d-router/pkg/common/observability/semconv"
	fctypes "github.com/llm-d/llm-d-router/pkg/epp/flowcontrol/types"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
)

var requeueProducedKey = fwkplugin.NewDataKey("requeue-produced", "failing-producer")

// failingProducer fails on the calls listed in failOn and succeeds otherwise.
type failingProducer struct {
	name   string
	calls  int
	failOn map[int]bool
}

func (p *failingProducer) TypedName() fwkplugin.TypedName {
	return fwkplugin.TypedName{Type: "failing-producer", Name: p.name}
}
func (p *failingProducer) Produces() map[fwkplugin.DataKey]any {
	return map[fwkplugin.DataKey]any{requeueProducedKey: ""}
}
func (p *failingProducer) Produce(context.Context, *fwksched.InferenceRequest, []fwksched.Endpoint) error {
	call := p.calls
	p.calls++
	if p.failOn[call] {
		return errors.New("produce failed")
	}
	return nil
}

// dependentProducer requires the failingProducer's key and records the
// scheduling call count at each of its runs.
type dependentProducer struct {
	scheduler *scriptedScheduler
	ranAt     []int
}

func (p *dependentProducer) TypedName() fwkplugin.TypedName {
	return fwkplugin.TypedName{Type: "dependent-producer", Name: "dependent-producer"}
}
func (p *dependentProducer) Produces() map[fwkplugin.DataKey]any { return map[fwkplugin.DataKey]any{} }
func (p *dependentProducer) Consumes() fwkplugin.DataDependencies {
	return fwkplugin.DataDependencies{Required: map[fwkplugin.DataKey]any{requeueProducedKey: ""}}
}
func (p *dependentProducer) Produce(context.Context, *fwksched.InferenceRequest, []fwksched.Endpoint) error {
	p.ranAt = append(p.ranAt, p.scheduler.calls)
	return nil
}

// TestHandleRequestRequeueAfterProducerError checks that a producer that
// returned an error does not stop the re-queue in either phase.
func TestHandleRequestRequeueAfterProducerError(t *testing.T) {
	for _, phase := range []string{"request_handling", "scheduling"} {
		t.Run(phase, func(t *testing.T) {
			scheduler := &scriptedScheduler{errs: []error{errSaturated}, result: requeueSchedulingResult()}
			dir, ctx, _ := newRequeueDirector(t, scheduler)
			producer := &failingProducer{name: "fails-" + phase, failOn: map[int]bool{0: true, 1: true}}
			cfg := NewConfig().WithAdmissionPlugins(newMockAdmissionPlugin("admit", nil))
			if phase == "request_handling" {
				cfg = cfg.WithRequestHandlingDataProducers(producer)
			} else {
				cfg = cfg.WithDataProducerPlugins(producer)
			}
			dir.requestControlPlugins = *cfg

			_, err := handleRequeueRequest(ctx, t, dir, "producer-error-"+phase)

			require.NoError(t, err)
			require.Equal(t, 2, scheduler.calls)
			require.Equal(t, 2, producer.calls, "the producer runs again on the second attempt")
		})
	}
}

// TestHandleRequestNoRequeueWhenLaterProducerFails checks that a scheduling
// producer error after a request-handling producer timed out keeps the attempt
// from being re-queued.
func TestHandleRequestNoRequeueWhenLaterProducerFails(t *testing.T) {
	scheduler := &scriptedScheduler{errs: []error{errSaturated}, result: requeueSchedulingResult()}
	dir, ctx, _ := newRequeueDirector(t, scheduler)
	stuck := &stuckProducer{release: make(chan struct{})}
	t.Cleanup(func() { close(stuck.release) })
	dir.requestControlPlugins = *NewConfig().WithAdmissionPlugins(newMockAdmissionPlugin("admit", nil)).
		WithRequestHandlingDataProducers(stuck).
		WithDataProducerPlugins(&failingProducer{name: "fails-later", failOn: map[int]bool{0: true}})

	_, err := handleRequeueRequest(ctx, t, dir, "stuck-then-error")

	require.True(t, errcommon.IsSaturated(err), "error is not the saturation rejection: %v", err)
	require.Equal(t, 1, scheduler.calls)
}

// TestHandleRequestRequeueRerunsDependentsOfRecoveredProducer checks that a
// producer that failed on the first attempt and succeeds on the second lets
// its dependents run on the second attempt.
func TestHandleRequestRequeueRerunsDependentsOfRecoveredProducer(t *testing.T) {
	scheduler := &scriptedScheduler{errs: []error{errSaturated}, result: requeueSchedulingResult()}
	dir, ctx, _ := newRequeueDirector(t, scheduler)
	dependent := &dependentProducer{scheduler: scheduler}
	cfg := NewConfig().WithAdmissionPlugins(newMockAdmissionPlugin("admit", nil)).
		WithDataProducerPlugins(&failingProducer{name: "recovers", failOn: map[int]bool{0: true}}, dependent)
	dir.requestControlPlugins = *cfg

	_, err := handleRequeueRequest(ctx, t, dir, "recovered")

	require.NoError(t, err)
	require.Equal(t, []int{1}, dependent.ranAt, "the dependent is skipped on the first attempt and runs on the second")
}

// TestDataProducerPluginsWithTimeoutMarksCancelledRunNotJoined checks that a
// producer run the executor stops waiting for on cancellation carries the
// not-joined marker and the cancellation.
func TestDataProducerPluginsWithTimeoutMarksCancelledRunNotJoined(t *testing.T) {
	stuck := &stuckProducer{release: make(chan struct{})}
	t.Cleanup(func() { close(stuck.release) })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := dataProducerPluginsWithTimeout(ctx, fwkrh.DataProducerExtensionPoint, time.Minute, []fwkrh.DataProducer{stuck},
		&fwksched.InferenceRequest{RequestID: "cancelled"}, nil)

	require.ErrorIs(t, err, errProducerNotJoined)
	require.ErrorIs(t, err, context.Canceled)
}

// TestHandleRequestRequeueRecordsSecondPassAdmission checks the admission
// attributes of the request span after a re-queue.
// A second pass that flow control rejects records the rejection, and a
// second pass that is dispatched records the queue duration of both passes.
func TestHandleRequestRequeueRecordsSecondPassAdmission(t *testing.T) {
	testCases := []struct {
		name         string
		second       requeuePass
		wantDecision string
		wantReason   string
	}{
		{name: "rejected", second: requeuePass{outcome: fctypes.QueueOutcomeEvictedTTL, err: fmt.Errorf("%w: %w", fctypes.ErrEvicted, fctypes.ErrTTLExpired)},
			wantDecision: "rejected", wantReason: string(errcommon.RequestDroppedReasonTTLExpired)},
		{name: "dispatched", second: requeuePass{outcome: fctypes.QueueOutcomeDispatched},
			wantDecision: "admitted"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			recorder := tracetest.NewSpanRecorder()
			previous := otel.GetTracerProvider()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
			otel.SetTracerProvider(provider)
			t.Cleanup(func() { otel.SetTracerProvider(previous); _ = provider.Shutdown(context.Background()) })
			scheduler := &scriptedScheduler{errs: []error{errSaturated}, result: requeueSchedulingResult()}
			dir, ctx, flowController := newRequeueDirector(t, scheduler)
			flowController.passes = []requeuePass{{outcome: fctypes.QueueOutcomeDispatched}, tc.second}

			reqCtx, _ := handleRequeueRequest(ctx, t, dir, "traced-"+tc.name)

			var attrs *attribute.Set
			for _, span := range recorder.Ended() {
				if span.Name() == "request_orchestration" {
					set := attribute.NewSet(span.Attributes()...)
					attrs = &set
				}
			}
			require.NotNil(t, attrs)
			decision, _ := attrs.Value(semconv.LLMDEPPAdmissionDecisionKey)
			require.Equal(t, tc.wantDecision, decision.AsString())
			reason, _ := attrs.Value(semconv.LLMDEPPAdmissionReasonKey)
			require.Equal(t, tc.wantReason, reason.AsString())
			queued, _ := attrs.Value(semconv.LLMDEPPAdmissionQueueDurationMsKey)
			require.InDelta(t, float64(reqCtx.FlowControlQueueDuration)/float64(time.Millisecond), queued.AsFloat64(), 1e-9,
				"the span carries the queue duration of every dispatched pass")
		})
	}
}

// TestHandleRequestRequeueReleasesReservationWhenPreRequestFails checks that a
// re-queued request whose second attempt schedules and then fails in PreRequest
// keeps its second reservation through PreRequest and releases it once.
func TestHandleRequestRequeueReleasesReservationWhenPreRequestFails(t *testing.T) {
	scheduler := &scriptedScheduler{errs: []error{errSaturated}, result: requeueSchedulingResult()}
	dir, ctx, flowController := newRequeueDirector(t, scheduler)
	var eventsAtPreRequest []string
	failure := errcommon.Error{Code: errcommon.Internal, Msg: "pre-request failed"}
	dir.requestControlPlugins = *NewConfig().WithAdmissionPlugins(newMockAdmissionPlugin("admit", nil)).
		WithPreRequestPlugins(&mockPreRequestPlugin{name: "fails", err: failure, modifyFn: func(*fwksched.InferenceRequest) {
			eventsAtPreRequest = append([]string(nil), flowController.events...)
		}})

	_, err := handleRequeueRequest(ctx, t, dir, "pre-request-fails")

	require.Error(t, err)
	require.Equal(t, []string{requeueEventEnqueue, requeueEventRelease, requeueEventEnqueue}, eventsAtPreRequest,
		"the second reservation is held while PreRequest runs")
	require.Equal(t, []string{requeueEventEnqueue, requeueEventRelease, requeueEventEnqueue, requeueEventRelease}, flowController.events)
}
