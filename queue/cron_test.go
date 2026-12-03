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
	"testing"
	"time"
)

func TestScheduleValidationAndNextRun(t *testing.T) {
	base := time.Date(2026, 11, 17, 14, 22, 30, 0, time.UTC) // Tuesday

	tests := []struct {
		expr string
		want time.Time
	}{
		{"@every 15m", base.Add(15 * time.Minute)},
		{"@hourly", time.Date(2026, 11, 17, 15, 0, 0, 0, time.UTC)},
		{"@daily", time.Date(2026, 11, 18, 0, 0, 0, 0, time.UTC)},
		{"*/10 * * * *", time.Date(2026, 11, 17, 14, 30, 0, 0, time.UTC)},
		{"0 9 * * 1-5", time.Date(2026, 11, 18, 9, 0, 0, 0, time.UTC)},
		{"0 0 * * 7", time.Date(2026, 11, 22, 0, 0, 0, 0, time.UTC)},
	}

	for _, tc := range tests {
		if err := ValidateSchedule(tc.expr); err != nil {
			t.Errorf("ValidateSchedule(%q) unexpected error: %v", tc.expr, err)
			continue
		}
		got, err := NextRunTime(tc.expr, base)
		if err != nil {
			t.Errorf("NextRunTime(%q) unexpected error: %v", tc.expr, err)
			continue
		}
		if !got.Equal(tc.want) {
			t.Errorf("NextRunTime(%q) = %v, want %v", tc.expr, got, tc.want)
		}
	}

	invalid := []string{"", "* * *", "60 * * * *", "@every -5m", "@unknown", "10-5 * * * *"}
	for _, expr := range invalid {
		if err := ValidateSchedule(expr); err == nil {
			t.Errorf("expected error for invalid schedule %q", expr)
		}
	}
}
