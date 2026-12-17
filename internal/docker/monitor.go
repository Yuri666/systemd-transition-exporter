package docker

import (
	"context"
	"fmt"
	"time"

	"github.com/Yuri666/systemd-transition-exporter/internal/model"
)

// RunResilient monitors the configured Docker containers over socketPath,
// reconnecting automatically if dockerd restarts or the event stream breaks.
func RunResilient(
	ctx context.Context,
	socketPath string,
	bootID string,
	targets []Target,
	reconnectInterval, reconciliationInterval time.Duration,
	onSnapshot func(model.UnitSnapshot) error,
	onConnectionError func(error),
) error {
	return runResilientWithClient(ctx, NewClient(socketPath), bootID, targets, reconnectInterval, reconciliationInterval, onSnapshot, onConnectionError)
}

func runResilientWithClient(
	ctx context.Context,
	client *Client,
	bootID string,
	targets []Target,
	reconnectInterval, reconciliationInterval time.Duration,
	onSnapshot func(model.UnitSnapshot) error,
	onConnectionError func(error),
) error {
	if len(targets) == 0 {
		return nil
	}
	if reconnectInterval <= 0 {
		reconnectInterval = time.Second
	}
	if reconciliationInterval <= 0 {
		reconciliationInterval = 30 * time.Second
	}
	byContainer := make(map[string]Target, len(targets))
	containers := make([]string, 0, len(targets))
	for _, t := range targets {
		byContainer[t.Container] = t
		containers = append(containers, t.Container)
	}

	attempted := false
	for {
		if attempted {
			timer := time.NewTimer(reconnectInterval)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
		attempted = true

		// Take an initial snapshot for every target before opening the stream.
		setupFailed := false
		for _, t := range targets {
			s, err := client.Snapshot(ctx, t, bootID)
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				setupFailed = true
				if onConnectionError != nil {
					onConnectionError(fmt.Errorf("docker initial snapshot %s (%s): %w", t.Service, t.Container, err))
				}
				break
			}
			if err := onSnapshot(s); err != nil {
				return err
			}
		}
		if setupFailed {
			continue
		}

		// Run the event stream and periodic reconciliation until either fails.
		streamCtx, cancelStream := context.WithCancel(ctx)
		reconcileErrCh := make(chan error, 1)
		go func() {
			ticker := time.NewTicker(reconciliationInterval)
			defer ticker.Stop()
			for {
				select {
				case <-streamCtx.Done():
					reconcileErrCh <- nil
					return
				case <-ticker.C:
					for _, t := range targets {
						s, err := client.Snapshot(streamCtx, t, bootID)
						if err != nil {
							if streamCtx.Err() != nil {
								reconcileErrCh <- nil
								return
							}
							if onConnectionError != nil {
								onConnectionError(fmt.Errorf("docker reconciliation %s (%s): %w", t.Service, t.Container, err))
							}
							continue
						}
						if err := onSnapshot(s); err != nil {
							reconcileErrCh <- err
							cancelStream()
							return
						}
					}
				}
			}
		}()

		streamErr := client.StreamEvents(streamCtx, containers, func(ev Event) error {
			name := ev.Actor.Attributes["name"]
			t, ok := byContainer[name]
			if !ok {
				return nil
			}
			s, err := client.Snapshot(streamCtx, t, bootID)
			if err != nil {
				if streamCtx.Err() != nil {
					return streamCtx.Err()
				}
				// Fall back to the event payload itself if inspect transiently fails.
				s = snapshotFromEvent(t.Service, ev, bootID)
			} else {
				applyEventTimestamp(&s, ev)
			}
			return onSnapshot(s)
		})
		cancelStream()
		recErr := <-reconcileErrCh
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if recErr != nil {
			return recErr
		}
		if streamErr != nil && onConnectionError != nil {
			onConnectionError(fmt.Errorf("docker events stream lost: %w", streamErr))
		}
	}
}

func snapshotFromEvent(service string, ev Event, bootID string) model.UnitSnapshot {
	tsUS := eventTimeUS(ev)
	s := model.UnitSnapshot{
		Service:    service,
		BootID:     bootID,
		ObservedAt: time.Now(),
		Source:     model.SourceDocker,
	}
	switch ev.Action {
	case "start", "unpause":
		s.ActiveState = "active"
		s.SubState = "running"
		s.ActiveEnterTimestampUS = tsUS
	case "pause":
		s.ActiveState = "inactive"
		s.SubState = "paused"
		s.ActiveExitTimestampUS = tsUS
	default: // die
		s.ActiveState = "inactive"
		s.SubState = "exited"
		s.ActiveExitTimestampUS = tsUS
	}
	return s
}

// applyEventTimestamp ensures pause/unpause (which do not update Docker's
// StartedAt/FinishedAt) and any lagging FinishedAt still carry a monotonic
// timestamp from the event itself.
func applyEventTimestamp(s *model.UnitSnapshot, ev Event) {
	tsUS := eventTimeUS(ev)
	if tsUS == 0 {
		return
	}
	switch ev.Action {
	case "pause":
		if tsUS > s.ActiveExitTimestampUS {
			s.ActiveExitTimestampUS = tsUS
		}
	case "unpause":
		if tsUS > s.ActiveEnterTimestampUS {
			s.ActiveEnterTimestampUS = tsUS
		}
	case "die":
		if s.ActiveExitTimestampUS == 0 {
			s.ActiveExitTimestampUS = tsUS
		}
	case "start":
		if s.ActiveEnterTimestampUS == 0 {
			s.ActiveEnterTimestampUS = tsUS
		}
	}
}

func eventTimeUS(ev Event) uint64 {
	if ev.TimeNano <= 0 {
		return 0
	}
	return uint64(ev.TimeNano / 1000)
}
