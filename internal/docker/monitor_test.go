package docker

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/Yuri666/systemd-transition-exporter/internal/engine"
	"github.com/Yuri666/systemd-transition-exporter/internal/model"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func jsonResponse(status int, body any) *http.Response {
	var buf bytes.Buffer
	if body != nil {
		_ = json.NewEncoder(&buf).Encode(body)
	}
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(&buf),
	}
}

func TestInspectAndSnapshot(t *testing.T) {
	started := time.Date(2026, 12, 17, 12, 37, 0, 123000000, time.UTC)
	finished := time.Date(2026, 12, 17, 12, 38, 0, 456000000, time.UTC)

	var mu sync.Mutex
	mode := "running"
	httpClient := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			mu.Lock()
			m := mode
			mu.Unlock()
			switch m {
			case "running":
				return jsonResponse(http.StatusOK, map[string]any{
					"State": map[string]any{
						"Status":     "running",
						"Running":    true,
						"Paused":     false,
						"StartedAt":  started.Format(time.RFC3339Nano),
						"FinishedAt": "0001-01-01T00:00:00Z",
					},
				}), nil
			case "exited":
				return jsonResponse(http.StatusOK, map[string]any{
					"State": map[string]any{
						"Status":     "exited",
						"Running":    false,
						"Paused":     false,
						"StartedAt":  started.Format(time.RFC3339Nano),
						"FinishedAt": finished.Format(time.RFC3339Nano),
					},
				}), nil
			default:
				return jsonResponse(http.StatusNotFound, nil), nil
			}
		}),
	}

	client := newClientWithHTTP("http://docker", httpClient, httpClient)
	target := Target{Service: "sems.service", Container: "easmrf-run"}

	s, err := client.Snapshot(context.Background(), target, "boot1")
	if err != nil {
		t.Fatalf("Snapshot running: %v", err)
	}
	if s.ActiveState != "active" || s.SubState != "running" || s.Source != model.SourceDocker {
		t.Fatalf("unexpected running snapshot: %+v", s)
	}
	if s.ActiveEnterTimestampUS != uint64(started.UnixMicro()) || s.ActiveExitTimestampUS != 0 {
		t.Fatalf("unexpected running timestamps: enter=%d exit=%d", s.ActiveEnterTimestampUS, s.ActiveExitTimestampUS)
	}

	mu.Lock()
	mode = "exited"
	mu.Unlock()
	s, err = client.Snapshot(context.Background(), target, "boot1")
	if err != nil {
		t.Fatalf("Snapshot exited: %v", err)
	}
	if s.ActiveState != "inactive" || s.SubState != "exited" {
		t.Fatalf("unexpected exited snapshot: %+v", s)
	}
	if s.ActiveExitTimestampUS != uint64(finished.UnixMicro()) {
		t.Fatalf("unexpected exited timestamp: %d", s.ActiveExitTimestampUS)
	}

	mu.Lock()
	mode = "not_found"
	mu.Unlock()
	s, err = client.Snapshot(context.Background(), target, "boot1")
	if err != nil {
		t.Fatalf("Snapshot not_found: %v", err)
	}
	if s.ActiveState != "inactive" || s.SubState != "not_found" {
		t.Fatalf("unexpected not_found snapshot: %+v", s)
	}
}

func TestMonitorWithEngineAndSIPReadiness(t *testing.T) {
	t0 := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	tDie := t0.Add(10 * time.Second)
	tStart := t0.Add(12 * time.Second)
	tSIP := t0.Add(13*time.Second + 200*time.Millisecond)

	var mu sync.Mutex
	running := true
	startedAt := t0
	finishedAt := time.Time{}

	eventsReady := make(chan struct{})
	pr, pw := io.Pipe()

	httpClient := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			switch r.URL.Path {
			case "/containers/easmrf-run/json":
				mu.Lock()
				st := map[string]any{
					"Status":     "exited",
					"Running":    running,
					"Paused":     false,
					"StartedAt":  startedAt.Format(time.RFC3339Nano),
					"FinishedAt": "0001-01-01T00:00:00Z",
				}
				if running {
					st["Status"] = "running"
				}
				if !finishedAt.IsZero() {
					st["FinishedAt"] = finishedAt.Format(time.RFC3339Nano)
				}
				mu.Unlock()
				return jsonResponse(http.StatusOK, map[string]any{"State": st}), nil
			case "/events":
				select {
				case <-eventsReady:
				default:
					close(eventsReady)
				}
				go func() {
					<-r.Context().Done()
					_ = pw.Close()
				}()
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       pr,
				}, nil
			default:
				return jsonResponse(http.StatusNotFound, nil), nil
			}
		}),
	}

	eng := engine.New()
	eng.DelayUpUntilReady([]string{"sems.service"})

	var gotEvents []model.Event
	var evMu sync.Mutex
	downSeen := make(chan struct{})
	awaitingSeen := make(chan struct{})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	client := newClientWithHTTP("http://docker", httpClient, httpClient)
	done := make(chan error, 1)
	go func() {
		done <- runResilientWithClient(
			ctx, client, "boot1",
			[]Target{{Service: "sems.service", Container: "easmrf-run"}},
			50*time.Millisecond, time.Hour,
			func(s model.UnitSnapshot) error {
				evs := eng.Apply(s)
				evMu.Lock()
				gotEvents = append(gotEvents, evs...)
				evMu.Unlock()
				for _, ev := range evs {
					if ev.State == model.StateDown {
						select {
						case <-downSeen:
						default:
							close(downSeen)
						}
					}
				}
				if st, ok := eng.State("sems.service"); ok && st.AwaitingSIP {
					select {
					case <-awaitingSeen:
					default:
						close(awaitingSeen)
					}
				}
				return nil
			},
			nil,
		)
	}()

	<-eventsReady
	// Initial running container is UP immediately without SIP probe.
	if st, ok := eng.State("sems.service"); !ok || st.Availability != model.StateUp || st.AwaitingSIP {
		t.Fatalf("expected initial state UP without AwaitingSIP, got %+v (ok=%v)", st, ok)
	}

	// Simulate container crash (die).
	mu.Lock()
	running = false
	finishedAt = tDie
	mu.Unlock()
	if err := json.NewEncoder(pw).Encode(Event{
		Action:   "die",
		Type:     "container",
		TimeNano: tDie.UnixNano(),
		Actor:    EventActor{Attributes: map[string]string{"name": "easmrf-run"}},
	}); err != nil {
		t.Fatalf("write die event: %v", err)
	}
	<-downSeen

	// Simulate container restart (start): UP must be withheld until SIP 200 OK.
	mu.Lock()
	running = true
	startedAt = tStart
	mu.Unlock()
	if err := json.NewEncoder(pw).Encode(Event{
		Action:   "start",
		Type:     "container",
		TimeNano: tStart.UnixNano(),
		Actor:    EventActor{Attributes: map[string]string{"name": "easmrf-run"}},
	}); err != nil {
		t.Fatalf("write start event: %v", err)
	}
	<-awaitingSeen

	if st, _ := eng.State("sems.service"); st.Availability != model.StateDown || !st.AwaitingSIP {
		t.Fatalf("expected DOWN with AwaitingSIP=true after start, got %+v", st)
	}

	// Confirm SIP 200 OK.
	upEvent, ok := eng.ConfirmReady("sems.service", tSIP, model.SourceSIP)
	if !ok {
		t.Fatal("expected ConfirmReady to emit UP event")
	}
	if upEvent.State != model.StateUp || upEvent.EventTimeUnixMS != tSIP.UnixMilli() {
		t.Fatalf("unexpected UP event: %+v", upEvent)
	}

	cancel()
	<-done

	evMu.Lock()
	defer evMu.Unlock()
	if len(gotEvents) != 1 || gotEvents[0].State != model.StateDown || gotEvents[0].EventTimeUnixMS != tDie.UnixMilli() || gotEvents[0].Source != model.SourceDocker {
		t.Fatalf("unexpected docker transition events: %+v", gotEvents)
	}
}
