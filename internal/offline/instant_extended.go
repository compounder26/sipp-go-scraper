package offline

import (
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// datetime.fromisoformat also accepts ISO week dates, compact times, arbitrary
// single Unicode separators and offsets with seconds. Keep this uncommon path
// outside the normal archive receipt parser's fast layouts.
var isoExtendedDate = regexp.MustCompile(`^(\d{4}-\d{2}-\d{2}|\d{8}|\d{4}-W\d{2}(?:-\d)?|\d{4}W\d{2}\d?)`)
var isoClock = regexp.MustCompile(`^(\d{2}(?::\d{2}(?::\d{2})?|\d{2}(?:\d{2})?)?)(?:[.,](\d+))?([+-].*)?$`)
var isoOffset = regexp.MustCompile(`^([+-])(\d{2}(?::\d{2}(?::\d{2})?|\d{2}(?:\d{2})?)?)(?:[.,](\d+))?$`)

func clockParts(clock string) (int, int, int, bool) {
	compact := strings.ReplaceAll(clock, ":", "")
	if len(compact) != 2 && len(compact) != 4 && len(compact) != 6 {
		return 0, 0, 0, false
	}
	h, _ := strconv.Atoi(compact[:2])
	m, s := 0, 0
	if len(compact) >= 4 {
		m, _ = strconv.Atoi(compact[2:4])
	}
	if len(compact) == 6 {
		s, _ = strconv.Atoi(compact[4:6])
	}
	return h, m, s, true
}
func isoMicros(s string) int64 {
	if len(s) > 6 {
		s = s[:6]
	}
	for len(s) < 6 {
		s += "0"
	}
	n, _ := strconv.ParseInt(s, 10, 64)
	return n
}
func instantExtended(raw string) any {
	dateText := isoExtendedDate.FindString(raw)
	if dateText == "" {
		return nil
	}
	var day time.Time
	if strings.Contains(dateText, "W") {
		compact := strings.ReplaceAll(dateText, "-", "")
		year, _ := strconv.Atoi(compact[:4])
		week, _ := strconv.Atoi(compact[5:7])
		weekday := 1
		if len(compact) == 8 {
			weekday, _ = strconv.Atoi(compact[7:])
		}
		if year < 1 || week < 1 || week > 53 || weekday < 1 || weekday > 7 {
			return nil
		}
		jan4 := time.Date(year, 1, 4, 0, 0, 0, 0, time.UTC)
		day = jan4.AddDate(0, 0, -(int(jan4.Weekday())+6)%7+(week-1)*7+weekday-1)
		y, w := day.ISOWeek()
		if y != year || w != week {
			return nil
		}
	} else {
		layout := "2006-01-02"
		if len(dateText) == 8 {
			layout = "20060102"
		}
		var err error
		day, err = time.Parse(layout, dateText)
		if err != nil || day.Year() < 1 {
			return nil
		}
	}
	clockText := raw[len(dateText):]
	if day.Year() < 1 || day.Year() > 9999 {
		return nil
	}
	h, m, s := 0, 0, 0
	micros := int64(0)
	offset := int64(7 * 3600 * 1000000)
	if clockText != "" {
		_, width := utf8.DecodeRuneInString(clockText)
		clockText = clockText[width:]
		parts := isoClock.FindStringSubmatch(clockText)
		if parts == nil {
			return nil
		}
		var ok bool
		h, m, s, ok = clockParts(parts[1])
		if !ok || h > 23 || m > 59 || s > 59 {
			return nil
		}
		micros = isoMicros(parts[2])
		if parts[3] != "" {
			zone := isoOffset.FindStringSubmatch(parts[3])
			if zone == nil {
				return nil
			}
			oh, om, os, ok := clockParts(zone[2])
			if !ok {
				return nil
			}
			offset = int64(oh*3600+om*60+os)*1000000 + isoMicros(zone[3])
			if offset >= 24*3600*1000000 {
				return nil
			}
			// Python treats a zero integer offset as UTC even when fractional
			// offset seconds are present.
			if oh == 0 && om == 0 && os == 0 {
				offset = 0
			}
			if zone[1] == "-" {
				offset = -offset
			}
		}
	}
	t := time.Date(day.Year(), day.Month(), day.Day(), h, m, s, int(micros)*1000, time.UTC).Add(-time.Duration(offset) * time.Microsecond)
	if t.Year() < 1 || t.Year() > 9999 {
		return nil
	}
	return t.Format("2006-01-02T15:04:05.000000+00:00")
}
