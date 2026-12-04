// Package cron implements the CellHive cron scheduler (ADR-076): it parses
// standard 5-field cron expressions and materializes due slots as unified
// timers, which the timer runner then dispatches to a worker's scheduled()
// handler (ADR-070). Expressions are evaluated in UTC; scheduling is best-effort
// (missed slots are not backfilled) and idempotent per slot via the timer token.
package cron

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"cellhive/internal/cell"
)

// CronClass is the cell class that holds a worker's cron timers.
const CronClass = cell.CronClass

// field is one parsed cron field: a set of allowed values plus whether it was
// written as a bare "*" (needed for the vixie dom/dow OR rule).
type field struct {
	bits [60]bool
	star bool
}

// Schedule is a parsed 5-field cron expression (min hour dom month dow).
type Schedule struct {
	min, hour, dom, month, dow field
}

// Parse parses a standard 5-field cron expression.
func Parse(expr string) (Schedule, error) {
	f := strings.Fields(strings.TrimSpace(expr))
	if len(f) != 5 {
		return Schedule{}, fmt.Errorf("cron: expected 5 fields, got %d", len(f))
	}
	var s Schedule
	var err error
	if s.min, err = parseField(f[0], 0, 59); err != nil {
		return Schedule{}, fmt.Errorf("cron: minute: %w", err)
	}
	if s.hour, err = parseField(f[1], 0, 23); err != nil {
		return Schedule{}, fmt.Errorf("cron: hour: %w", err)
	}
	if s.dom, err = parseField(f[2], 1, 31); err != nil {
		return Schedule{}, fmt.Errorf("cron: day-of-month: %w", err)
	}
	if s.month, err = parseField(f[3], 1, 12); err != nil {
		return Schedule{}, fmt.Errorf("cron: month: %w", err)
	}
	if s.dow, err = parseField(f[4], 0, 7); err != nil {
		return Schedule{}, fmt.Errorf("cron: day-of-week: %w", err)
	}
	// Sunday is both 0 and 7.
	if s.dow.bits[7] {
		s.dow.bits[0] = true
		s.dow.bits[7] = false
	}
	return s, nil
}

func parseField(expr string, min, max int) (field, error) {
	f := field{star: expr == "*"}
	for _, part := range strings.Split(expr, ",") {
		if part == "" {
			return field{}, fmt.Errorf("empty list element")
		}
		base, step := part, 1
		if i := strings.IndexByte(part, '/'); i >= 0 {
			base = part[:i]
			n, err := strconv.Atoi(part[i+1:])
			if err != nil || n <= 0 {
				return field{}, fmt.Errorf("bad step %q", part)
			}
			step = n
		}
		lo, hi := min, max
		switch {
		case base == "*":
			// full range
		case strings.Contains(base, "-"):
			a, b, ok := strings.Cut(base, "-")
			if !ok {
				return field{}, fmt.Errorf("bad range %q", part)
			}
			va, err1 := strconv.Atoi(a)
			vb, err2 := strconv.Atoi(b)
			if err1 != nil || err2 != nil {
				return field{}, fmt.Errorf("bad range %q", part)
			}
			lo, hi = va, vb
		default:
			v, err := strconv.Atoi(base)
			if err != nil {
				return field{}, fmt.Errorf("bad value %q", part)
			}
			lo, hi = v, v
			if step > 1 {
				hi = max // "a/n" means a..max step n
			}
		}
		if lo < min || hi > max || lo > hi {
			return field{}, fmt.Errorf("value out of range in %q", part)
		}
		for v := lo; v <= hi; v += step {
			f.bits[v] = true
		}
	}
	return f, nil
}

// Matches reports whether the schedule fires at t (evaluated in UTC, to the
// minute). The dom/dow fields OR together when both are restricted (vixie).
func (s Schedule) Matches(t time.Time) bool {
	t = t.UTC()
	if !s.min.bits[t.Minute()] || !s.hour.bits[t.Hour()] || !s.month.bits[int(t.Month())] {
		return false
	}
	return s.matchesDay(t)
}

func (s Schedule) matchesDay(t time.Time) bool {
	dom := s.dom.bits[t.Day()]
	dow := s.dow.bits[int(t.Weekday())]
	if !s.dom.star && !s.dow.star {
		return dom || dow
	}
	return dom && dow
}

// nextAtOrAfter finds the first matching UTC minute at or after a minute
// boundary. Eight years includes the longest gap between leap days, even
// across an omitted century leap day. Impossible dates have no deadline.
func (s Schedule) nextAtOrAfter(slot time.Time) time.Time {
	slot = slot.UTC().Truncate(time.Minute)
	day := time.Date(slot.Year(), slot.Month(), slot.Day(), 0, 0, 0, 0, time.UTC)
	limit := day.AddDate(8, 0, 1)
	for day.Before(limit) {
		if !s.month.bits[day.Month()] {
			day = time.Date(day.Year(), day.Month()+1, 1, 0, 0, 0, 0, time.UTC)
			continue
		}
		if s.matchesDay(day) {
			start := 0
			if day.Before(slot) {
				start = slot.Hour()
			}
			for h := start; h < 24; h++ {
				if !s.hour.bits[h] {
					continue
				}
				startMin := 0
				if day.Before(slot) && h == slot.Hour() {
					startMin = slot.Minute()
				}
				for m := startMin; m < 60; m++ {
					if s.min.bits[m] {
						return day.Add(time.Duration(h)*time.Hour + time.Duration(m)*time.Minute)
					}
				}
			}
		}
		day = day.AddDate(0, 0, 1)
	}
	return time.Time{}
}

// Next returns the first scheduled minute strictly after at.
func (s Schedule) Next(at time.Time) time.Time {
	return s.nextAtOrAfter(at.UTC().Truncate(time.Minute).Add(time.Minute))
}
