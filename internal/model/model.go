package model

import (
	"strings"
	"time"
)

// CanonicalBootID normalizes the two boot identifier spellings used on Linux.
// /proc/sys/kernel/random/boot_id is hyphenated while the journal's _BOOT_ID
// field is not, so they must be normalized before any comparison.
func CanonicalBootID(id string) string {
	return strings.ToLower(strings.ReplaceAll(strings.TrimSpace(id), "-", ""))
}

type AvailabilityState uint8

const (
	StateUnknown AvailabilityState = iota
	StateUp
	StateDown
)

func (s AvailabilityState) String() string {
	switch s {
	case StateUp:
		return "up"
	case StateDown:
		return "down"
	default:
		return "unknown"
	}
}

// AvailabilityFromActiveState maps systemd's ActiveState to the exporter's
// binary availability. Only "active" counts as UP.
func AvailabilityFromActiveState(active string) AvailabilityState {
	if strings.TrimSpace(active) == "active" {
		return StateUp
	}
	return StateDown
}

type EventSource uint8

const (
	SourceSystemd EventSource = iota
	SourceHostReboot
	SourceRecovery
	SourceSIP
	SourceDNS
	SourceAGW
	SourceDocker
)

func (s EventSource) String() string {
	switch s {
	case SourceSystemd:
		return "systemd"
	case SourceHostReboot:
		return "host_reboot"
	case SourceRecovery:
		return "recovery"
	case SourceSIP:
		return "sip"
	case SourceDNS:
		return "dns"
	case SourceAGW:
		return "agw"
	case SourceDocker:
		return "docker"
	default:
		return "unknown"
	}
}

type UnitSnapshot struct {
	Service                         string
	ActiveState                     string
	SubState                        string
	ActiveEnterTimestampUS          uint64
	ActiveExitTimestampUS           uint64
	ActiveEnterTimestampMonotonicUS uint64
	ActiveExitTimestampMonotonicUS  uint64
	BootID                          string
	ObservedAt                      time.Time
	Source                          EventSource
}

type Event struct {
	Sequence             uint64
	Service              string
	State                AvailabilityState
	EventTimeUnixMS      int64
	EventTimeMonotonicUS uint64
	BootID               string
	Source               EventSource
	SystemdActiveState   string
	SystemdSubState      string
}

type StateSample struct {
	Service         string
	State           AvailabilityState
	TimestampUnixMS int64
}

type ServiceState struct {
	Service                    string
	Availability               AvailabilityState
	ActiveState                string
	SubState                   string
	BootID                     string
	LastActiveEnterTimestampUS uint64
	LastActiveExitTimestampUS  uint64
	LastActiveEnterMonotonicUS uint64
	LastActiveExitMonotonicUS  uint64
	LastEventTimeUnixMS        int64
	LastEventMonoUS            uint64
	LastSequence               uint64
	// AwaitingSIP is set while systemd has reached active and the UP
	// transition is held back until the configured SIP interface answers.
	AwaitingSIP bool
}
