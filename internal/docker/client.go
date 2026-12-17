package docker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/Yuri666/systemd-transition-exporter/internal/model"
)

// Target binds a logical service name (the Prometheus label value) to a local
// Docker container name.
type Target struct {
	Service   string
	Container string
}

// ContainerState holds the subset of Docker's /containers/{name}/json State
// object needed to build a UnitSnapshot.
type ContainerState struct {
	Status     string
	Running    bool
	Paused     bool
	StartedAt  time.Time
	FinishedAt time.Time
	NotFound   bool
}

// Event is a container lifecycle event decoded from Docker's /events stream.
type Event struct {
	Action   string     `json:"Action"`
	Type     string     `json:"Type"`
	Actor    EventActor `json:"Actor"`
	TimeNano int64      `json:"timeNano"`
}

type EventActor struct {
	ID         string            `json:"ID"`
	Attributes map[string]string `json:"Attributes"`
}

// Client talks to the local Docker Engine API over a Unix domain socket using
// the Go standard library only (no Docker SDK, no CGO).
type Client struct {
	baseURL      string
	apiClient    *http.Client
	streamClient *http.Client
}

// NewClient creates a Docker Engine API client bound to socketPath
// (typically /var/run/docker.sock).
func NewClient(socketPath string) *Client {
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	dialContext := func(ctx context.Context, _, _ string) (net.Conn, error) {
		return dialer.DialContext(ctx, "unix", socketPath)
	}
	return &Client{
		baseURL: "http://docker",
		apiClient: &http.Client{
			Timeout:   10 * time.Second,
			Transport: &http.Transport{DialContext: dialContext},
		},
		streamClient: &http.Client{
			Transport: &http.Transport{DialContext: dialContext},
		},
	}
}

// newClientWithHTTP is used in tests with httptest.Server.
func newClientWithHTTP(baseURL string, apiClient, streamClient *http.Client) *Client {
	return &Client{
		baseURL:      strings.TrimRight(baseURL, "/"),
		apiClient:    apiClient,
		streamClient: streamClient,
	}
}

type inspectResponse struct {
	State struct {
		Status     string `json:"Status"`
		Running    bool   `json:"Running"`
		Paused     bool   `json:"Paused"`
		StartedAt  string `json:"StartedAt"`
		FinishedAt string `json:"FinishedAt"`
	} `json:"State"`
}

// Inspect queries GET /containers/{name}/json. A 404 response is returned as
// ContainerState{NotFound: true, Status: "not_found"} rather than an error so
// a temporarily absent or recreated container transitions cleanly to DOWN.
func (c *Client) Inspect(ctx context.Context, container string) (ContainerState, error) {
	reqURL := fmt.Sprintf("%s/containers/%s/json", c.baseURL, url.PathEscape(container))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return ContainerState{}, err
	}
	resp, err := c.apiClient.Do(req)
	if err != nil {
		return ContainerState{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		_, _ = io.Copy(io.Discard, resp.Body)
		return ContainerState{Status: "not_found", NotFound: true}, nil
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return ContainerState{}, fmt.Errorf("docker inspect %s: HTTP %d: %s", container, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var payload inspectResponse
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return ContainerState{}, fmt.Errorf("decode docker inspect %s: %w", container, err)
	}
	return ContainerState{
		Status:     payload.State.Status,
		Running:    payload.State.Running,
		Paused:     payload.State.Paused,
		StartedAt:  parseDockerTime(payload.State.StartedAt),
		FinishedAt: parseDockerTime(payload.State.FinishedAt),
	}, nil
}

// Snapshot converts a container's current state into a model.UnitSnapshot.
func (c *Client) Snapshot(ctx context.Context, target Target, bootID string) (model.UnitSnapshot, error) {
	st, err := c.Inspect(ctx, target.Container)
	if err != nil {
		return model.UnitSnapshot{}, err
	}
	return snapshotFromState(target.Service, st, bootID, time.Now()), nil
}

func snapshotFromState(service string, st ContainerState, bootID string, observedAt time.Time) model.UnitSnapshot {
	activeState := "inactive"
	subState := st.Status
	if st.Running && !st.Paused {
		activeState = "active"
		if subState == "" {
			subState = "running"
		}
	} else if st.Paused {
		subState = "paused"
	} else if subState == "" {
		subState = "exited"
	}
	return model.UnitSnapshot{
		Service:                service,
		ActiveState:            activeState,
		SubState:               subState,
		ActiveEnterTimestampUS: timeToUnixUS(st.StartedAt),
		ActiveExitTimestampUS:  timeToUnixUS(st.FinishedAt),
		BootID:                 bootID,
		ObservedAt:             observedAt,
		Source:                 model.SourceDocker,
	}
}

// CurrentStates returns the current availability of each Docker target.
func CurrentStates(ctx context.Context, socketPath string, targets []Target) (map[string]model.AvailabilityState, error) {
	if len(targets) == 0 {
		return nil, nil
	}
	client := NewClient(socketPath)
	states := make(map[string]model.AvailabilityState, len(targets))
	var firstErr error
	for _, t := range targets {
		st, err := client.Inspect(ctx, t.Container)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if st.Running && !st.Paused {
			states[t.Service] = model.StateUp
		} else {
			states[t.Service] = model.StateDown
		}
	}
	return states, firstErr
}

// StreamEvents opens GET /events filtered to container lifecycle transitions
// for the given container names and invokes onEvent for each decoded event
// until the stream ends or ctx is cancelled.
func (c *Client) StreamEvents(ctx context.Context, containers []string, onEvent func(Event) error) error {
	filters := map[string][]string{
		"type":      {"container"},
		"event":     {"start", "die", "pause", "unpause"},
		"container": containers,
	}
	rawFilters, err := json.Marshal(filters)
	if err != nil {
		return err
	}
	reqURL := fmt.Sprintf("%s/events?filters=%s", c.baseURL, url.QueryEscape(string(rawFilters)))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return err
	}
	resp, err := c.streamClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("docker events: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	dec := json.NewDecoder(resp.Body)
	for {
		var ev Event
		if err := dec.Decode(&ev); err != nil {
			if err == io.EOF {
				return fmt.Errorf("docker events stream closed")
			}
			return err
		}
		if err := onEvent(ev); err != nil {
			return err
		}
	}
}

func parseDockerTime(raw string) time.Time {
	raw = strings.TrimSpace(raw)
	if raw == "" || strings.HasPrefix(raw, "0001-01-01") {
		return time.Time{}
	}
	t, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return time.Time{}
	}
	if t.Year() <= 1 {
		return time.Time{}
	}
	return t
}

func timeToUnixUS(t time.Time) uint64 {
	if t.IsZero() {
		return 0
	}
	us := t.UnixMicro()
	if us <= 0 {
		return 0
	}
	return uint64(us)
}
