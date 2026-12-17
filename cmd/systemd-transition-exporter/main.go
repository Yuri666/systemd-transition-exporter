package main

import (
	"context"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Yuri666/systemd-transition-exporter/internal/agw"
	"github.com/Yuri666/systemd-transition-exporter/internal/config"
	"github.com/Yuri666/systemd-transition-exporter/internal/delivery"
	"github.com/Yuri666/systemd-transition-exporter/internal/dns"
	"github.com/Yuri666/systemd-transition-exporter/internal/docker"
	"github.com/Yuri666/systemd-transition-exporter/internal/engine"
	"github.com/Yuri666/systemd-transition-exporter/internal/identity"
	"github.com/Yuri666/systemd-transition-exporter/internal/metrics"
	"github.com/Yuri666/systemd-transition-exporter/internal/model"
	"github.com/Yuri666/systemd-transition-exporter/internal/recovery"
	"github.com/Yuri666/systemd-transition-exporter/internal/remote_write"
	"github.com/Yuri666/systemd-transition-exporter/internal/sip"
	"github.com/Yuri666/systemd-transition-exporter/internal/systemd"
	"github.com/Yuri666/systemd-transition-exporter/internal/version"
	"github.com/Yuri666/systemd-transition-exporter/internal/wal"
)

func main() {
	configPath := flag.String("config", "/etc/systemd-transition-exporter/config.yaml", "configuration file")
	listenPort := flag.Int("web.listen-port", 0, "TCP port for /metrics, /health and /ready; overrides the port in server.listen")
	flag.Parse()
	log.Printf("systemd-transition-exporter version %s", version.Version)
	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatal(err)
	}
	if *listenPort != 0 {
		cfg.Server.Listen, err = config.WithListenPort(cfg.Server.Listen, *listenPort)
		if err != nil {
			log.Fatal(err)
		}
	}
	units := cfg.Units()
	systemdUnits := cfg.SystemdUnits()
	dockerServices := cfg.DockerServices()
	dockerTargets := make([]docker.Target, 0, len(dockerServices))
	for _, svc := range dockerServices {
		dockerTargets = append(dockerTargets, docker.Target{Service: svc.Name, Container: svc.Docker})
	}
	var sipProbes []sip.Probe
	var dnsProbes []dns.Probe
	var agwProbes []agw.Probe
	var localIPs []net.IP
	var startupStates map[string]model.AvailabilityState
	readStartupStates := func(ctx context.Context) map[string]model.AvailabilityState {
		states := make(map[string]model.AvailabilityState, len(units))
		if len(systemdUnits) > 0 {
			s, e := systemd.CurrentStates(ctx, systemdUnits)
			if e != nil {
				log.Printf("read current unit states: %v", e)
			}
			for k, v := range s {
				states[k] = v
			}
		}
		if len(dockerTargets) > 0 {
			s, e := docker.CurrentStates(ctx, cfg.Docker.Socket, dockerTargets)
			if e != nil {
				log.Printf("read current docker container states: %v", e)
			}
			for k, v := range s {
				states[k] = v
			}
		}
		return states
	}
	for _, svc := range cfg.Services {
		if svc.SIP != "" || svc.DNS != "" || svc.AGW != "" {
			startupStates = readStartupStates(context.Background())
			break
		}
	}
	for _, svc := range cfg.Services {
		target := svc.SIP
		kind := "sip"
		switch {
		case svc.DNS != "":
			target, kind = svc.DNS, "dns"
		case svc.AGW != "":
			target, kind = svc.AGW, "agw"
		}
		if target == "" {
			continue
		}
		if localIPs == nil {
			localIPs, err = sip.LocalIPs()
			if err != nil {
				log.Fatalf("%s probe: %v", kind, err)
			}
		}
		if err := sip.RequireLocal(svc.Addr, localIPs); err != nil {
			// The address often appears only when the unit becomes active.
			// A missing address must not stop the exporter. It is reported
			// when the unit is already active, or when its state is unknown.
			state, known := startupStates[svc.Name]
			if !known || state == model.StateUp {
				log.Printf("%s probe service=%s target=%s: %v; starting anyway", kind, svc.Name, target, err)
			}
		}
		switch kind {
		case "sip":
			hops := sip.MaxForwards(svc.Name)
			sipProbes = append(sipProbes, sip.Probe{Service: svc.Name, URI: svc.SIP, Addr: svc.Addr, Interval: svc.Interval, MaxForwards: hops})
			log.Printf("sip probe configured service=%s target=%s interval=%s max-forwards=%d", svc.Name, svc.SIP, svc.Interval, hops)
		case "dns":
			dnsProbes = append(dnsProbes, dns.Probe{Service: svc.Name, URI: svc.DNS, Addr: svc.Addr, Interval: svc.Interval})
			log.Printf("dns probe configured service=%s target=%s query=CH/TXT version.bind interval=%s", svc.Name, svc.DNS, svc.Interval)
		default:
			agwProbes = append(agwProbes, agw.Probe{Service: svc.Name, URI: svc.AGW, Addr: svc.Addr, Interval: svc.Interval})
			log.Printf("agw probe configured service=%s target=%s interval=%s", svc.Name, svc.AGW, svc.Interval)
		}
	}
	hostnames := identity.LocalHostnames()
	log.Printf("remote_write identity host=%s listen=%s labels=%s", strings.Join(hostnames, ","), cfg.Server.Listen, identity.FormatLabels(cfg.RemoteWrite.Labels))
	if cfg.RemoteWrite.Enabled {
		for _, warning := range identity.Warnings(cfg.RemoteWrite.Labels, hostnames) {
			log.Print(warning)
		}
	}

	httpListener, err := net.Listen("tcp", cfg.Server.Listen)
	if err != nil {
		log.Fatalf("HTTP server: cannot listen on %s: %v", cfg.Server.Listen, err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	eng := engine.New()
	delayed := make([]string, 0, len(sipProbes)+len(dnsProbes)+len(agwProbes))
	for _, probe := range sipProbes {
		delayed = append(delayed, probe.Service)
	}
	for _, probe := range dnsProbes {
		delayed = append(delayed, probe.Service)
	}
	for _, probe := range agwProbes {
		delayed = append(delayed, probe.Service)
	}
	eng.DelayUpUntilReady(delayed)
	reg := metrics.New()
	reg.SetIdentity(identity.PrimaryHostname(hostnames), cfg.RemoteWrite.Labels["instance"], cfg.Server.Listen)
	var eventLog *wal.WAL
	if cfg.WAL.Enabled {
		eventLog, err = wal.Open(cfg.WAL.Directory, cfg.WAL.Fsync)
		if err != nil {
			_ = httpListener.Close()
			log.Fatal(err)
		}
		defer eventLog.Close()
		reg.SetWALStatus(eventLog.Writable(), eventLog.Pending())
		if report := eventLog.Repaired(); !report.Empty() {
			log.Printf("WAL repaired at startup: skipped_records=%d truncated_bytes=%d state_reset=%t", report.SkippedRecords, report.TruncatedBytes, report.StateReset)
		}
		for _, state := range eventLog.States() {
			eng.RestoreState(state)
			reg.SetState(state.Service, state.Availability)
		}
	}

	publishWAL := func() {
		if eventLog == nil {
			return
		}
		reg.SetWALStatus(eventLog.Writable(), eventLog.Pending())
	}
	appendEvent := func(event model.Event) error {
		if eventLog == nil {
			return nil
		}
		err := eventLog.Append(event)
		publishWAL()
		return err
	}
	saveState := func(state model.ServiceState) error {
		if eventLog == nil {
			return nil
		}
		err := eventLog.SaveState(state)
		publishWAL()
		return err
	}
	persist := func(event model.Event) error {
		return appendEvent(event)
	}

	walPath := filepath.Join(cfg.WAL.Directory, "events.jsonl")
	var durableEvents []model.Event
	if cfg.WAL.Enabled {
		// History is useful but not required to monitor the running services,
		// so an unreadable log is logged and left behind instead of stopping
		// the process, which systemd would restart into the same failure.
		events, report, e := wal.ReadAll(walPath)
		if e != nil && !os.IsNotExist(e) {
			log.Printf("replay WAL: %v", e)
		}
		if !report.Empty() {
			log.Printf("replay WAL: skipped_records=%d truncated_bytes=%d", report.SkippedRecords, report.TruncatedBytes)
		}
		durableEvents = events
		for _, event := range events {
			eng.Replay(event)
			reg.Event(event)
		}
		if len(events) > 0 {
			log.Printf("replayed %d durable transition events from WAL", len(events))
		}
	}

	startupTo := time.Now()
	slotStart := recovery.SlotStart(startupTo, cfg.RemoteWrite.RecoveryWindow)

	currentBootID, err := systemd.BootID()
	if err != nil {
		_ = httpListener.Close()
		log.Fatalf("read current boot id: %v", err)
	}
	bootChanged := false
	for _, service := range units {
		if state, ok := eng.State(service); ok && state.BootID != "" && state.BootID != currentBootID {
			bootChanged = true
			break
		}
	}
	if bootChanged {
		bootTime, e := systemd.BootTime()
		if e != nil {
			_ = httpListener.Close()
			log.Fatalf("read current boot time: %v", e)
		}
		// A reboot older than the slot lies in an already closed interval, so
		// it must not be republished. The upcoming snapshot re-establishes the
		// current state instead.
		if bootTime.Before(slotStart) {
			log.Printf("host reboot at %s precedes recovery slot %s; adopting boot id without republishing downtime", bootTime.Format(time.RFC3339), slotStart.Format(time.RFC3339))
			eng.AdoptBootID(currentBootID)
		}
		for _, event := range eng.ApplyReboot(currentBootID, bootTime) {
			if e := persist(event); e != nil {
				_ = httpListener.Close()
				log.Fatalf("persist host reboot event: %v", e)
			}
			reg.Event(event)
			log.Printf("host reboot transition seq=%d service=%s state=%s timestamp_ms=%d", event.Sequence, event.Service, event.State, event.EventTimeUnixMS)
		}
		if eventLog != nil {
			for _, service := range units {
				if state, ok := eng.State(service); ok {
					if e := saveState(state); e != nil {
						_ = httpListener.Close()
						log.Fatalf("persist post-reboot state: %v", e)
					}
				}
			}
		}
	}

	startupObservedFrom := startupTo.Add(-cfg.Systemd.StartupRecoveryInterval)
	if len(durableEvents) > 0 {
		newest := durableEvents[0].EventTimeUnixMS
		for _, event := range durableEvents[1:] {
			if event.EventTimeUnixMS > newest {
				newest = event.EventTimeUnixMS
			}
		}
		startupObservedFrom = time.UnixMilli(newest)
	}
	// The monitor is not running yet, so the slot baseline for a first start
	// with an empty WAL can only come from systemd/Docker themselves.
	if startupStates == nil {
		startupStates = readStartupStates(ctx)
	}

	var startupFill []model.StateSample
	var startupRecovered []model.Event
	var startupSlotStart time.Time
	if len(systemdUnits) > 0 {
		if windowStart, windowEnd, ok := recovery.RecoveryWindow(startupTo, cfg.RemoteWrite.RecoveryWindow); ok {
			startupSlotStart = windowStart
			reg.RecordRecovery(startupObservedFrom, windowStart, windowEnd)
			log.Printf("starting journal recovery slot from=%s to=%s", windowStart.Format(time.RFC3339Nano), windowEnd.Format(time.RFC3339Nano))
			if events, e := recovery.Recover(ctx, systemdUnits, windowStart, windowEnd); e != nil {
				log.Printf("startup journal recovery failed: %v", e)
			} else {
				imported := 0
				for _, recovered := range events {
					for _, event := range eng.ApplyRecovery(recovered) {
						if err := persist(event); err != nil {
							_ = httpListener.Close()
							log.Fatalf("persist startup recovery event: %v", err)
						}
						reg.Event(event)
						startupRecovered = append(startupRecovered, event)
						imported++
						if state, ok := eng.State(event.Service); ok {
							if err := saveState(state); err != nil {
								_ = httpListener.Close()
								log.Fatalf("persist startup recovery state: %v", err)
							}
						}
						log.Printf("startup recovered transition seq=%d service=%s state=%s timestamp_ms=%d source=%s", event.Sequence, event.Service, event.State, event.EventTimeUnixMS, event.Source)
					}
				}
				if fill, e := recovery.BuildStateFill(ctx, systemdUnits, windowStart, windowEnd, events, cfg.RemoteWrite.RecoveryFillInterval, startupStates); e != nil {
					log.Printf("startup recovery fill failed: %v", e)
				} else {
					startupFill = fill
				}
				log.Printf("startup journal recovery completed: candidates=%d imported=%d fill_samples=%d", len(events), imported, len(startupFill))
			}
		}
	}

	deliveryStartupEvents := startupRecovered
	if cfg.WAL.Enabled {
		events, _, err := wal.ReadAll(walPath)
		if err != nil && !os.IsNotExist(err) {
			log.Printf("remote_write WAL scan: %v", err)
		}
		deliveryStartupEvents = events
	}

	// Once the monitor is running the engine holds the authoritative current
	// state, which anchors the beginning of every republished slot.
	engineStates := func() map[string]model.AvailabilityState {
		states := make(map[string]model.AvailabilityState, len(units))
		for _, service := range units {
			if state, ok := eng.State(service); ok {
				states[service] = state.Availability
			}
		}
		return states
	}

	type targetRuntime struct {
		sender *remote_write.Sender
		worker *delivery.Worker
	}
	targets := make([]targetRuntime, 0, len(cfg.RemoteWrite.Targets))
	for _, target := range cfg.RemoteWrite.Targets {
		if err := remote_write.MigrateCheckpoint(target.LegacyCheckpoint, target.Checkpoint); err != nil {
			_ = httpListener.Close()
			log.Fatalf("remote_write target=%s checkpoint migration: %v", target.ID, err)
		}
		sender, err := remote_write.New(remote_write.Config{
			Enabled: true, URL: target.URL,
			BatchSize: cfg.RemoteWrite.BatchSize, FlushInterval: cfg.RemoteWrite.FlushInterval,
			RetryInterval: cfg.RemoteWrite.RetryInterval, Timeout: cfg.RemoteWrite.Timeout,
			Checkpoint: target.Checkpoint, StateInterval: cfg.RemoteWrite.StateInterval,
			Labels: cfg.RemoteWrite.Labels,
		})
		if err != nil {
			_ = httpListener.Close()
			log.Fatalf("remote_write target=%s: %v", target.ID, err)
		}
		worker := delivery.New(delivery.Config{
			TargetID:       target.ID,
			BatchSize:      cfg.RemoteWrite.BatchSize,
			FlushInterval:  cfg.RemoteWrite.FlushInterval,
			StateInterval:  cfg.RemoteWrite.StateInterval,
			RecoveryWindow: cfg.RemoteWrite.RecoveryWindow,
			Services:       units,
			StartupEvents:  deliveryStartupEvents,
			StartupFill:    startupFill,
			StartupSlot:    startupSlotStart,
			CurrentState:   eng.State,
			OnDropped:      reg.AddDroppedEvents,
		}, sender)
		targets = append(targets, targetRuntime{sender: sender, worker: worker})
		reg.SetRemoteWriteStats(target.ID, sender.Stats())
		log.Printf("remote_write target=%s url=%s checkpoint=%s", target.ID, target.URL, target.Checkpoint)
		go worker.Run(ctx)
	}
	if len(targets) > 0 {
		go func() {
			ticker := time.NewTicker(5 * time.Second)
			defer ticker.Stop()
			update := func() {
				for _, target := range targets {
					reg.SetRemoteWriteStats(target.worker.TargetID(), target.sender.Stats())
				}
			}
			for {
				select {
				case <-ticker.C:
					update()
				case <-ctx.Done():
					update()
					return
				}
			}
		}()
	}

	persistEvent := func(event model.Event, enqueue bool) error {
		if err := appendEvent(event); err != nil {
			return err
		}
		if enqueue {
			for _, target := range targets {
				if !target.worker.EnqueueEvent(event) {
					log.Printf("remote_write target=%s queue full; event seq=%d remains durable in WAL", target.worker.TargetID(), event.Sequence)
				}
			}
		}
		return nil
	}
	persist = func(event model.Event) error { return persistEvent(event, true) }

	publishReady := func(service string, at time.Time, source model.EventSource) {
		event, ok := eng.ConfirmReady(service, at, source)
		if !ok {
			return
		}
		if err := persist(event); err != nil {
			log.Printf("probe service=%s persist ready: %v", service, err)
			return
		}
		reg.Event(event)
		log.Printf("transition seq=%d service=%s state=%s timestamp_ms=%d source=%s", event.Sequence, event.Service, event.State, event.EventTimeUnixMS, event.Source)
		if state, ok := eng.State(service); ok {
			if err := saveState(state); err != nil {
				log.Printf("probe service=%s persist state: %v", service, err)
			}
		}
		reg.SetState(service, model.StateUp)
	}
	sipProber := sip.New(ctx, sipProbes, func(service string, at time.Time) {
		publishReady(service, at, model.SourceSIP)
	})
	dnsProber := dns.New(ctx, dnsProbes, func(service string, at time.Time) {
		publishReady(service, at, model.SourceDNS)
	})
	agwProber := agw.New(ctx, agwProbes, func(service string, at time.Time) {
		publishReady(service, at, model.SourceAGW)
	})

	var snapshotMu sync.Mutex
	onSnapshot := func(s model.UnitSnapshot) error {
		snapshotMu.Lock()
		defer snapshotMu.Unlock()
		for _, event := range eng.Apply(s) {
			if err := persist(event); err != nil {
				return err
			}
			reg.Event(event)
			log.Printf("transition seq=%d service=%s state=%s timestamp_ms=%d source=%s", event.Sequence, event.Service, event.State, event.EventTimeUnixMS, event.Source)
		}
		state := model.ServiceState{Service: s.Service, Availability: currentState(s.ActiveState), ActiveState: s.ActiveState, SubState: s.SubState, BootID: s.BootID}
		if existing, ok := eng.State(s.Service); ok {
			state = existing
		}
		if err := saveState(state); err != nil {
			return err
		}
		reg.SetState(s.Service, state.Availability)
		if state.AwaitingSIP {
			sipProber.Start(s.Service)
			dnsProber.Start(s.Service)
			agwProber.Start(s.Service)
		} else {
			sipProber.Stop(s.Service)
			dnsProber.Stop(s.Service)
			agwProber.Stop(s.Service)
		}
		return nil
	}

	onRecovery := func(from, to time.Time) error {
		if len(systemdUnits) == 0 {
			return nil
		}
		windowStart, windowEnd, ok := recovery.RecoveryWindow(to, cfg.RemoteWrite.RecoveryWindow)
		if !ok {
			return nil
		}
		reg.RecordRecovery(from, windowStart, windowEnd)
		count := 0
		events, err := recovery.Recover(ctx, systemdUnits, windowStart, windowEnd)
		if err != nil {
			return err
		}
		recovered := make([]model.Event, 0, len(events))
		for _, candidate := range events {
			for _, event := range eng.ApplyRecovery(candidate) {
				if err := persistEvent(event, false); err != nil {
					return err
				}
				reg.Event(event)
				recovered = append(recovered, event)
				count++
				if state, ok := eng.State(event.Service); ok {
					if err := saveState(state); err != nil {
						return err
					}
				}
				log.Printf("recovered transition seq=%d service=%s state=%s timestamp_ms=%d source=%s", event.Sequence, event.Service, event.State, event.EventTimeUnixMS, event.Source)
			}
		}

		if len(targets) > 0 {
			fill, err := recovery.BuildStateFill(ctx, systemdUnits, windowStart, windowEnd, events, cfg.RemoteWrite.RecoveryFillInterval, engineStates())
			if err != nil {
				return err
			}
			for _, target := range targets {
				if !target.worker.EnqueueRecovery(fill, recovered) {
					log.Printf("remote_write target=%s queue full; recovery remains durable in WAL", target.worker.TargetID())
				}
			}
			if len(fill) > 0 {
				log.Printf("recovery state fill slot=%s..%s interval=%s samples=%d", windowStart.Format(time.RFC3339), windowEnd.Format(time.RFC3339), cfg.RemoteWrite.RecoveryFillInterval, len(fill))
			}
		}
		log.Printf("journal recovery completed: slot=%s..%s candidates=%d imported=%d", windowStart.Format(time.RFC3339), windowEnd.Format(time.RFC3339), len(events), count)
		return nil
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", reg.Handler)
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/ready", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	if cfg.Server.Debug {
		mux.HandleFunc("/debug/dbus/disconnect", func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost {
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				return
			}
			if !systemd.DebugDisconnect() {
				http.Error(w, "D-Bus connection is not active", http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		})
	}
	server := &http.Server{Handler: mux}
	go func() {
		log.Printf("listening on %s", cfg.Server.Listen)
		if err := server.Serve(httpListener); err != nil && err != http.ErrServerClosed {
			log.Printf("HTTP server: %v", err)
		}
	}()
	if len(systemdUnits) > 0 {
		go func() {
			err := systemd.RunResilient(ctx, systemdUnits, cfg.Systemd.ReconnectInterval, cfg.Systemd.ReconciliationInterval, onSnapshot, func(connected bool, at time.Time) {
				reg.SetDBusConnected(connected, at)
				if connected {
					log.Printf("systemd D-Bus connected")
				} else {
					log.Printf("systemd D-Bus disconnected")
				}
			}, func(err error) { log.Printf("systemd D-Bus error: %v", err) }, onRecovery)
			if err != nil && err != context.Canceled {
				log.Printf("systemd monitor stopped: %v", err)
				stop()
			}
		}()
	}
	if len(dockerTargets) > 0 {
		go func() {
			log.Printf("docker monitor started socket=%s containers=%d", cfg.Docker.Socket, len(dockerTargets))
			err := docker.RunResilient(ctx, cfg.Docker.Socket, currentBootID, dockerTargets, cfg.Docker.ReconnectInterval, cfg.Docker.ReconciliationInterval, onSnapshot, func(err error) {
				log.Printf("docker monitor error: %v", err)
			})
			if err != nil && err != context.Canceled {
				log.Printf("docker monitor stopped: %v", err)
				stop()
			}
		}()
	}
	<-ctx.Done()
	_ = server.Shutdown(context.Background())
}

func currentState(active string) model.AvailabilityState {
	return model.AvailabilityFromActiveState(active)
}
