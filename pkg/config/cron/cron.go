// Package cron parses standard 5-field cron expressions (minute hour
// day-of-month month day-of-week) and finds the next matching minute.
// Supported per field: *, numbers, a-b ranges, lists with commas, and /step
// on * or ranges. Day of week is 0-7 with 0 and 7 both Sunday. As in Vixie
// cron, when both day fields are restricted a day matches if either does.
// Names (JAN, MON) and macros (@daily) are not supported.
package cron

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
)

// Schedule is a parsed five-field expression.
type Schedule struct{ spec cron.Schedule }

// Keep the numeric grammar. robfig also accepts names, descriptors and ?.
var numeric = regexp.MustCompile(`^(\*|[+]?[0-9]+(-[+]?[0-9]+)?)(/[+]?[0-9]+)?$`)

// Parse validates Jobshop syntax before handing the schedule to robfig.
func Parse(expr string) (*Schedule, error) {
	fields := strings.Fields(expr)
	if len(fields) != 5 {
		return nil, fmt.Errorf("cron %q: want 5 fields, got %d", expr, len(fields))
	}
	for i, field := range fields {
		for item := range strings.SplitSeq(field, ",") {
			if !numeric.MatchString(item) {
				return nil, fmt.Errorf("cron %q: invalid field %q", expr, field)
			}
		}
		// Only a bare * is unrestricted in Jobshop's day-of-month/day-of-week OR rule.
		if i == 2 && field != "*" {
			fields[i] = strings.ReplaceAll(field, "*", "1-31")
		}
	}
	if fields[4] != "*" {
		days, err := weekdays(fields[4])
		if err != nil {
			return nil, fmt.Errorf("cron %q: %w", expr, err)
		}
		fields[4] = days
	}
	spec, err := cron.ParseStandard(strings.Join(fields, " "))
	if err != nil {
		// robfig omits the field name. Identify it only on the error path.
		for i, name := range []string{"minute", "hour", "day of month", "month", "day of week"} {
			probe := []string{"*", "*", "*", "*", "*"}
			probe[i] = fields[i]
			if _, fieldErr := cron.ParseStandard(strings.Join(probe, " ")); fieldErr != nil {
				return nil, fmt.Errorf("cron %q: %s: %w", expr, name, fieldErr)
			}
		}
		return nil, fmt.Errorf("cron %q: %w", expr, err)
	}
	return &Schedule{spec: spec}, nil
}

// Expand ranges before folding Sunday 7 to 0 so 1-7/2 includes Sunday.
func weekdays(field string) (string, error) {
	var days []string
	for item := range strings.SplitSeq(field, ",") {
		span, stride, stepped := strings.Cut(item, "/")
		step := 1
		if stepped {
			n, err := strconv.Atoi(stride)
			if err != nil || n <= 0 {
				return "", fmt.Errorf("invalid weekday step %q", stride)
			}
			step = min(n, 8)
		}
		lo, hi := 0, 7
		if span != "*" {
			a, b, ranged := strings.Cut(span, "-")
			var err error
			lo, err = strconv.Atoi(a)
			if err != nil || lo > 7 {
				return "", fmt.Errorf("invalid weekday %q", a)
			}
			if ranged {
				hi, err = strconv.Atoi(b)
				if err != nil || hi > 7 || lo > hi {
					return "", fmt.Errorf("invalid weekday range %q", span)
				}
			} else if !stepped {
				hi = lo
			}
		}
		for day := lo; day <= hi; day += step {
			days = append(days, strconv.Itoa(day%7))
		}
	}
	return strings.Join(days, ","), nil
}

// Next returns the first matching minute after t, or zero after five years.
func (s *Schedule) Next(t time.Time) time.Time {
	next := s.spec.Next(t)
	if !next.Before(t.Truncate(time.Minute).Add(time.Minute).AddDate(5, 0, 0)) {
		return time.Time{}
	}
	return next
}
