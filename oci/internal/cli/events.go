package cli

import (
	"bytes"
	"sort"
	"strconv"
	"time"

	"github.com/webong/workload/oci"
)

// EventsMaxOutput bounds the CLI output read for a normalized events request.
func EventsMaxOutput(r oci.EventsRequest) int {
	return min((r.Limit+1)*(16<<10), oci.MaxOutputBytes)
}

// EventLines returns the complete lines of an events listing. When the output was cut
// off, its last line may be partial and is dropped.
func EventLines(res Result) [][]byte {
	out := res.Stdout
	if res.Truncated {
		if i := bytes.LastIndexByte(out, '\n'); i >= 0 {
			out = out[:i]
		} else {
			out = nil
		}
	}
	var lines [][]byte
	for _, l := range bytes.Split(out, []byte("\n")) {
		if l = bytes.TrimSpace(l); len(l) > 0 && l[0] == '{' {
			lines = append(lines, l)
		}
	}
	return lines
}

// EventsResult keeps the events in r's window whose labels match, in time order, and
// at most r.Limit of them. truncated says the engine's output was cut off.
func EventsResult(r oci.EventsRequest, events []LabeledEvent, truncated bool) oci.EventsResult {
	out := oci.EventsResult{Version: oci.Version, Events: []oci.Event{}, Truncated: truncated}
	kept := make([]oci.Event, 0, len(events))
	for _, ev := range events {
		if ev.Action == "" || ev.Time.Before(r.Since) || !ev.Time.Before(r.Until) || !HasLabels(ev.Labels, r.Labels) {
			continue
		}
		kept = append(kept, ev.Event)
	}
	sort.SliceStable(kept, func(i, j int) bool { return kept[i].Time.Before(kept[j].Time) })
	if len(kept) > r.Limit {
		kept, out.Truncated = kept[:r.Limit], true
	}
	out.Events = append(out.Events, kept...)
	return out
}

// LabeledEvent is a normalized event with the labels the engine reported with it. An
// empty Action marks an event outside the normalized set.
type LabeledEvent struct {
	oci.Event
	Labels map[string]string
}

// UnixArg formats t as fractional Unix seconds, which the CLIs accept for --since/--until.
func UnixArg(t time.Time) string {
	ns := strconv.Itoa(t.Nanosecond())
	for len(ns) < 9 {
		ns = "0" + ns
	}
	return strconv.FormatInt(t.Unix(), 10) + "." + ns
}

// ExitCode parses an exit code attribute.
func ExitCode(s string) *int {
	n, err := strconv.Atoi(s)
	if err != nil {
		return nil
	}
	return &n
}
