// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package queue

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

type parsedSchedule struct {
	every  time.Duration
	minute cronField
	hour   cronField
	dom    cronField
	month  cronField
	dow    cronField
}

type cronField struct {
	any  bool
	bits uint64
}

func (f cronField) matches(val int) bool {
	if val < 0 || val >= 64 {
		return false
	}
	return f.bits&(1<<uint(val)) != 0
}

// ValidateSchedule checks whether expr is a valid recurring schedule.
func ValidateSchedule(expr string) error {
	_, err := parseSchedule(expr)
	return err
}

// NextRunTime computes the next UTC run time strictly after after for expr.
func NextRunTime(expr string, after time.Time) (time.Time, error) {
	sched, err := parseSchedule(expr)
	if err != nil {
		return time.Time{}, err
	}
	return sched.next(after.UTC()), nil
}

func parseSchedule(expr string) (parsedSchedule, error) {
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return parsedSchedule{}, errors.New("schedule is required")
	}
	if strings.HasPrefix(expr, "@") {
		if after, ok := strings.CutPrefix(expr, "@every "); ok {
			d, err := time.ParseDuration(strings.TrimSpace(after))
			if err != nil || d <= 0 {
				return parsedSchedule{}, fmt.Errorf("invalid @every duration in schedule %q", expr)
			}
			return parsedSchedule{every: d}, nil
		}
		switch expr {
		case "@hourly":
			expr = "0 * * * *"
		case "@daily", "@midnight":
			expr = "0 0 * * *"
		case "@weekly":
			expr = "0 0 * * 0"
		case "@monthly":
			expr = "0 0 1 * *"
		default:
			return parsedSchedule{}, fmt.Errorf("unsupported schedule descriptor %q", expr)
		}
	}

	fields := strings.Fields(expr)
	if len(fields) != 5 {
		return parsedSchedule{}, fmt.Errorf("cron schedule %q must have 5 fields (minute hour dom month dow)", expr)
	}
	minF, err := parseCronField(fields[0], 0, 59, false)
	if err != nil {
		return parsedSchedule{}, fmt.Errorf("invalid minute field %q: %w", fields[0], err)
	}
	hourF, err := parseCronField(fields[1], 0, 23, false)
	if err != nil {
		return parsedSchedule{}, fmt.Errorf("invalid hour field %q: %w", fields[1], err)
	}
	domF, err := parseCronField(fields[2], 1, 31, false)
	if err != nil {
		return parsedSchedule{}, fmt.Errorf("invalid day-of-month field %q: %w", fields[2], err)
	}
	monthF, err := parseCronField(fields[3], 1, 12, false)
	if err != nil {
		return parsedSchedule{}, fmt.Errorf("invalid month field %q: %w", fields[3], err)
	}
	dowF, err := parseCronField(fields[4], 0, 7, true)
	if err != nil {
		return parsedSchedule{}, fmt.Errorf("invalid day-of-week field %q: %w", fields[4], err)
	}

	return parsedSchedule{
		minute: minF,
		hour:   hourF,
		dom:    domF,
		month:  monthF,
		dow:    dowF,
	}, nil
}

func parseCronField(field string, minVal, maxVal int, isDOW bool) (cronField, error) {
	if field == "*" {
		return cronField{any: true, bits: rangeBits(minVal, maxVal, 1, isDOW)}, nil
	}
	var out cronField
	for part := range strings.SplitSeq(field, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			return cronField{}, errors.New("empty list item")
		}
		step := 1
		rangePart := part
		if base, stepStr, hasStep := strings.Cut(part, "/"); hasStep {
			s, err := strconv.Atoi(stepStr)
			if err != nil || s <= 0 {
				return cronField{}, fmt.Errorf("invalid step %q", stepStr)
			}
			step = s
			rangePart = base
		}
		lo, hi := minVal, maxVal
		if rangePart != "*" {
			if startStr, endStr, hasDash := strings.Cut(rangePart, "-"); hasDash {
				var err error
				lo, err = strconv.Atoi(startStr)
				if err != nil {
					return cronField{}, fmt.Errorf("invalid range start %q", startStr)
				}
				hi, err = strconv.Atoi(endStr)
				if err != nil {
					return cronField{}, fmt.Errorf("invalid range end %q", endStr)
				}
			} else {
				v, err := strconv.Atoi(rangePart)
				if err != nil {
					return cronField{}, fmt.Errorf("invalid value %q", rangePart)
				}
				lo, hi = v, v
			}
		}
		if lo < minVal || hi > maxVal || lo > hi {
			return cronField{}, fmt.Errorf("value %d-%d out of range [%d,%d]", lo, hi, minVal, maxVal)
		}
		out.bits |= rangeBits(lo, hi, step, isDOW)
	}
	return out, nil
}

func rangeBits(lo, hi, step int, isDOW bool) uint64 {
	var bits uint64
	for v := lo; v <= hi; v += step {
		bit := v
		if isDOW && bit == 7 {
			bit = 0
		}
		bits |= 1 << uint(bit)
	}
	return bits
}

func (s parsedSchedule) next(after time.Time) time.Time {
	if s.every > 0 {
		return after.Add(s.every)
	}
	t := after.Truncate(time.Minute).Add(time.Minute)
	limit := t.Add(4 * 366 * 24 * time.Hour)
	for t.Before(limit) {
		if !s.month.matches(int(t.Month())) {
			t = time.Date(t.Year(), t.Month()+1, 1, 0, 0, 0, 0, time.UTC)
			continue
		}
		domMatch := s.dom.matches(t.Day())
		dowMatch := s.dow.matches(int(t.Weekday()))
		dayOK := domMatch && dowMatch
		if !s.dom.any && !s.dow.any {
			dayOK = domMatch || dowMatch
		}
		if !dayOK {
			t = time.Date(t.Year(), t.Month(), t.Day()+1, 0, 0, 0, 0, time.UTC)
			continue
		}
		if !s.hour.matches(t.Hour()) {
			t = t.Truncate(time.Hour).Add(time.Hour)
			continue
		}
		if !s.minute.matches(t.Minute()) {
			t = t.Add(time.Minute)
			continue
		}
		return t
	}
	return time.Time{}
}
