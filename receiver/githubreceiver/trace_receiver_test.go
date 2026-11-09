// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package githubreceiver // import "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/githubreceiver"

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/confighttp"
	"go.opentelemetry.io/collector/config/confignet"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/receiver/receivertest"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/githubreceiver/internal/metadata"
)

func TestCreateNewTracesReceiver(t *testing.T) {
	defaultConfig := createDefaultConfig().(*Config)

	userServerConfig := confighttp.NewDefaultServerConfig()
	userServerConfig.NetAddr = confignet.AddrConfig{
		Transport: confignet.TransportTypeTCP,
		Endpoint:  "localhost:0",
	}

	tests := []struct {
		desc     string
		config   Config
		consumer consumer.Traces
		err      error
	}{
		{
			desc:     "Default config succeeds",
			config:   *defaultConfig,
			consumer: consumertest.NewNop(),
			err:      nil,
		},
		{
			desc: "User defined config success",
			config: Config{
				WebHook: WebHook{
					ServerConfig: userServerConfig,
					Path:         "/events",
					HealthPath:   "/health_check",
				},
			},
			consumer: consumertest.NewNop(),
		},
	}

	for _, test := range tests {
		t.Run(test.desc, func(t *testing.T) {
			rec, err := newTracesReceiver(receivertest.NewNopSettings(metadata.Type), &test.config, test.consumer)
			if test.err == nil {
				require.NotNil(t, rec)
			} else {
				require.ErrorIs(t, err, test.err)
				require.Nil(t, rec)
			}
		})
	}
}

func TestHealthCheck(t *testing.T) {
	defaultConfig := createDefaultConfig().(*Config)
	defaultConfig.WebHook.ServerConfig.NetAddr.Endpoint = "localhost:0"
	consumer := consumertest.NewNop()
	receiver, err := newTracesReceiver(receivertest.NewNopSettings(metadata.Type), defaultConfig, consumer)
	require.NoError(t, err, "failed to create receiver")

	r := receiver
	require.NoError(t, r.Start(t.Context(), componenttest.NewNopHost()), "failed to start receiver")
	defer func() {
		require.NoError(t, r.Shutdown(t.Context()), "failed to shutdown receiver")
	}()

	w := httptest.NewRecorder()
	r.handleHealthCheck(w, httptest.NewRequest(http.MethodGet, "http://localhost/health", http.NoBody))

	response := w.Result()
	require.Equal(t, http.StatusOK, response.StatusCode)
}

func TestHandleReq_RequiredHeaders(t *testing.T) {
	tests := []struct {
		name            string
		requiredHeaders map[string]configopaque.String
		reqHeaders      map[string]string
		wantStatus      int
	}{
		{
			name:            "valid_request_with_required_headers",
			requiredHeaders: map[string]configopaque.String{"X-Proxy-Auth": "abc"},
			reqHeaders: map[string]string{
				"X-Proxy-Auth":   "abc",
				"X-GitHub-Event": "ping",
				"Content-Type":   "application/json",
			},
			wantStatus: http.StatusOK,
		},
		{
			name:            "missing_required_header",
			requiredHeaders: map[string]configopaque.String{"X-Proxy-Auth": "abc"},
			reqHeaders: map[string]string{
				"X-GitHub-Event": "ping",
				"Content-Type":   "application/json",
			},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:            "wrong_required_header_value",
			requiredHeaders: map[string]configopaque.String{"X-Proxy-Auth": "abc"},
			reqHeaders: map[string]string{
				"X-Proxy-Auth":   "wrong",
				"X-GitHub-Event": "ping",
				"Content-Type":   "application/json",
			},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:            "no_required_headers_configured",
			requiredHeaders: nil,
			reqHeaders: map[string]string{
				"X-GitHub-Event": "ping",
				"Content-Type":   "application/json",
			},
			wantStatus: http.StatusOK,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := createDefaultConfig().(*Config)
			cfg.WebHook.ServerConfig.NetAddr.Endpoint = "localhost:0"
			if tt.requiredHeaders != nil {
				cfg.WebHook.RequiredHeaders = tt.requiredHeaders
			}

			sink := new(consumertest.TracesSink)
			r, err := newTracesReceiver(receivertest.NewNopSettings(metadata.Type), cfg, sink)
			require.NoError(t, err)

			req := httptest.NewRequest(http.MethodPost, "http://localhost/events",
				strings.NewReader(`{}`))
			for k, v := range tt.reqHeaders {
				req.Header.Set(k, v)
			}
			w := httptest.NewRecorder()
			r.handleReq(w, req)

			require.Equal(t, tt.wantStatus, w.Result().StatusCode)
			if tt.wantStatus == http.StatusBadRequest {
				require.Equal(t, 0, sink.SpanCount(), "consumer must not be called when header check fails")
			}
		})
	}
}

func TestHandleReq_ObsReport(t *testing.T) {
	jobPayload, err := os.ReadFile(filepath.Join("testdata", "workflow-job-completed.json"))
	require.NoError(t, err)

	// Number of spans the job fixture produces, used as the expected item count.
	sink := new(consumertest.TracesSink)
	r, err := newTracesReceiver(receivertest.NewNopSettings(metadata.Type), createDefaultConfig().(*Config), sink)
	require.NoError(t, err)
	jobReq := func() *http.Request {
		req := httptest.NewRequest(http.MethodPost, "http://localhost/events", bytes.NewReader(jobPayload))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-GitHub-Event", "workflow_job")
		return req
	}
	r.handleReq(httptest.NewRecorder(), jobReq())
	jobSpans := int64(sink.SpanCount())
	require.Positive(t, jobSpans)

	tests := []struct {
		name        string
		secret      string
		consumer    consumer.Traces
		req         func() *http.Request
		wantStatus  int
		wantErr     bool
		wantAccept  int64
		wantRefused int64
	}{
		{
			name:       "accepted",
			consumer:   consumertest.NewNop(),
			req:        jobReq,
			wantStatus: http.StatusOK,
			wantAccept: jobSpans,
		},
		{
			name:     "invalid_signature",
			secret:   "secret",
			consumer: consumertest.NewNop(),
			req: func() *http.Request {
				req := jobReq()
				req.Header.Set("X-Hub-Signature-256", "sha256=deadbeef")
				return req
			},
			wantStatus: http.StatusBadRequest,
			wantErr:    true,
		},
		{
			name:     "unsupported_event",
			consumer: consumertest.NewNop(),
			req: func() *http.Request {
				req := httptest.NewRequest(http.MethodPost, "http://localhost/events", strings.NewReader(`{}`))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("X-GitHub-Event", "push")
				return req
			},
			wantStatus: http.StatusBadRequest,
			wantErr:    true,
		},
		{
			name:        "consumer_error",
			consumer:    consumertest.NewErr(errors.New("downstream unavailable")),
			req:         jobReq,
			wantStatus:  http.StatusInternalServerError,
			wantErr:     true,
			wantRefused: jobSpans,
		},
		{
			// A completed job with an unnamed repository cannot be turned into spans.
			name:     "event_handling_error",
			consumer: consumertest.NewNop(),
			req: func() *http.Request {
				req := httptest.NewRequest(http.MethodPost, "http://localhost/events",
					strings.NewReader(`{"action":"completed","workflow_job":{"status":"completed"},"repository":{}}`))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("X-GitHub-Event", "workflow_job")
				return req
			},
			wantStatus: http.StatusBadRequest,
			wantErr:    true,
		},
		{
			// Not an error: nothing is produced for a ping.
			name:     "ping",
			consumer: consumertest.NewNop(),
			req: func() *http.Request {
				req := httptest.NewRequest(http.MethodPost, "http://localhost/events", strings.NewReader(`{}`))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("X-GitHub-Event", "ping")
				return req
			},
			wantStatus: http.StatusOK,
		},
		{
			// Not an error: jobs that have not completed are skipped.
			name:     "job_not_completed",
			consumer: consumertest.NewNop(),
			req: func() *http.Request {
				req := httptest.NewRequest(http.MethodPost, "http://localhost/events",
					strings.NewReader(`{"action":"in_progress","workflow_job":{"status":"in_progress"}}`))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("X-GitHub-Event", "workflow_job")
				return req
			},
			wantStatus: http.StatusNoContent,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tel := componenttest.NewTelemetry()
			defer func() { require.NoError(t, tel.Shutdown(t.Context())) }()

			cfg := createDefaultConfig().(*Config)
			cfg.WebHook.Secret = configopaque.String(tt.secret)
			set := receivertest.NewNopSettings(metadata.Type)
			set.TelemetrySettings = tel.NewTelemetrySettings()
			r, err := newTracesReceiver(set, cfg, tt.consumer)
			require.NoError(t, err)

			w := httptest.NewRecorder()
			r.handleReq(w, tt.req())
			require.Equal(t, tt.wantStatus, w.Result().StatusCode)

			// Every request must end the receive operation exactly once.
			ended := tel.SpanRecorder.Ended()
			require.Len(t, ended, 1, "receive operation was not ended")
			if tt.wantErr {
				require.Equal(t, codes.Error, ended[0].Status().Code)
			} else {
				require.NotEqual(t, codes.Error, ended[0].Status().Code)
			}

			require.Equal(t, tt.wantAccept, sumValue(t, tel, "otelcol_receiver_accepted_spans"))
			require.Equal(t, tt.wantRefused, sumValue(t, tel, "otelcol_receiver_refused_spans"))
		})
	}
}

func sumValue(t *testing.T, tel *componenttest.Telemetry, name string) int64 {
	t.Helper()
	m, err := tel.GetMetric(name)
	require.NoError(t, err)
	sum, ok := m.Data.(metricdata.Sum[int64])
	require.True(t, ok)
	var total int64
	for _, dp := range sum.DataPoints {
		total += dp.Value
	}
	return total
}
