package rating

import (
	"bytes"
	"context"
	"log"
	"strings"
	"testing"
	"time"

	"github.com/saturncloud/phoebe/internal/logging"
)

type fakeStore struct {
	// unratedVideoHours is UnratedVideoHours' answer.
	unratedVideoHours int64
	// unratedVideoHourList is ListUnratedVideoHours' answer; RateVideoHour
	// rates (removes) one hour of it, and videoRated records the calls.
	unratedVideoHourList []time.Time
	videoRated           []time.Time
	res                  AggregateResult
	calls                int
	gotStart             time.Time
	gotEnd               time.Time
	returnsError         error
	parkedHours          []time.Time
	parked               []Parked
	settled              []Parked
	windows              [][2]time.Time
	// catch-up state and the never-rated hours NeverRatedHours filters.
	catchUp    CatchUpState
	neverRated []time.Time
}

func (f *fakeStore) AggregateWindow(_ context.Context, start, end time.Time) (AggregateResult, error) {
	f.calls++
	f.gotStart, f.gotEnd = start, end
	f.windows = append(f.windows, [2]time.Time{start, end})
	return f.res, f.returnsError
}
func (f *fakeStore) ParkedHours(context.Context, time.Time) ([]time.Time, error) {
	return f.parkedHours, nil
}
func (f *fakeStore) ListParked(context.Context) ([]Parked, error)  { return f.parked, nil }
func (f *fakeStore) ListSettled(context.Context) ([]Parked, error) { return f.settled, nil }
func (f *fakeStore) CatchUpState(context.Context) (CatchUpState, error) {
	return f.catchUp, nil
}
func (f *fakeStore) UnratedVideoHours(context.Context, time.Time, time.Time) (int64, error) {
	return f.unratedVideoHours, nil
}
func (f *fakeStore) ListUnratedVideoHours(context.Context, time.Time, time.Time) ([]time.Time, error) {
	return f.unratedVideoHourList, nil
}
func (f *fakeStore) RateVideoHour(_ context.Context, h time.Time) (VideoAggregateResult, error) {
	f.videoRated = append(f.videoRated, h)
	var left []time.Time
	for _, u := range f.unratedVideoHourList {
		if !u.Equal(h) {
			left = append(left, u)
		}
	}
	f.unratedVideoHourList = left
	f.unratedVideoHours = int64(len(left))
	return VideoAggregateResult{RollupsWritten: 1, EventsAggregated: 1}, nil
}
func (f *fakeStore) CompleteVideoCatchUp(context.Context) error {
	f.catchUp.VideoDone = true
	return nil
}

func (f *fakeStore) NeverRatedHours(_ context.Context, notBefore, before time.Time, limit int) ([]time.Time, error) {
	var out []time.Time
	for _, h := range f.neverRated {
		if !h.Before(notBefore) && h.Before(before) && len(out) < limit {
			out = append(out, h)
		}
	}
	return out, nil
}
func (f *fakeStore) RecordCatchUpProgress(_ context.Context, h time.Time) error {
	f.catchUp.Cursor = h
	return nil
}
func (f *fakeStore) CompleteCatchUp(context.Context) error {
	f.catchUp.Done = true
	return nil
}
func (f *fakeStore) Ping(context.Context) error { return nil }
func (f *fakeStore) Close() error               { return nil }

func captureLogger() (*logging.Logger, *bytes.Buffer, *bytes.Buffer) {
	var info, errBuf bytes.Buffer
	l := logging.New(logging.DEBUG)
	l.Info = log.New(&info, "", 0)
	l.Warn = log.New(&info, "", 0)
	l.Error = log.New(&errBuf, "", 0)
	return l, &info, &errBuf
}

var (
	h0 = time.Date(2026, 10, 22, 14, 0, 0, 0, time.UTC)
	h1 = h0.Add(time.Hour)
)

func TestAggregator_RefusesAnUnalignedWindowWithoutTouchingTheStore(t *testing.T) {
	l, _, _ := captureLogger()
	f := &fakeStore{}
	if _, err := New(f, l).Run(context.Background(), h0.Add(30*time.Minute), h1, false); err == nil {
		t.Fatal("want an error for a half-hour window start")
	}
	if _, err := New(f, l).Run(context.Background(), h1, h0, false); err == nil {
		t.Fatal("want an error for an inverted window")
	}
	if f.calls != 0 {
		t.Fatalf("store called %d times, want 0", f.calls)
	}
}

func TestAggregator_PassesTheWindowInUTC(t *testing.T) {
	l, _, _ := captureLogger()
	f := &fakeStore{}
	loc := time.FixedZone("x", 3*3600)
	if _, err := New(f, l).Run(context.Background(), h0.In(loc), h1.In(loc), false); err != nil {
		t.Fatal(err)
	}
	if f.gotStart.Location() != time.UTC || !f.gotStart.Equal(h0) || !f.gotEnd.Equal(h1) {
		t.Fatalf("store got [%v,%v)", f.gotStart, f.gotEnd)
	}
}

// Every reason usage is withheld from rated_usage needs a person, so each one
// alone must make the run an anomaly (cmd/rater exit 2) and log at ERROR.
func TestResult_EachWithheldReasonIsAnAnomalyAndLogsError(t *testing.T) {
	cases := map[string]AggregateResult{
		"unattributable":       {UnattributableEvents: 1},
		"unexplained missing":  {MissingUsageEvents: 1, UnexplainedMissingUsageEvents: 1},
		"invalid usage":        {InvalidUsageEvents: 1},
		"invalid serving mode": {InvalidServingModeEvents: 1},
	}
	for name, ar := range cases {
		t.Run(name, func(t *testing.T) {
			l, _, errBuf := captureLogger()
			res, err := New(&fakeStore{res: ar}, l).Run(context.Background(), h0, h1, false)
			if err != nil {
				t.Fatal(err)
			}
			if !res.HasAnomaly() {
				t.Fatalf("%s: HasAnomaly = false", name)
			}
			if errBuf.Len() == 0 {
				t.Fatalf("%s: nothing logged at ERROR", name)
			}
		})
	}
}

// Client aborts and upstream failures produce zero-usage rows on every install
// with traffic; paging on them would bury the real signals.
func TestResult_ExpectedMissingUsageIsReportedNotPaged(t *testing.T) {
	l, info, errBuf := captureLogger()
	res, err := New(&fakeStore{res: AggregateResult{MissingUsageEvents: 4, ExpectedMissingUsageEvents: 4}}, l).
		Run(context.Background(), h0, h1, false)
	if err != nil {
		t.Fatal(err)
	}
	if res.HasAnomaly() || errBuf.Len() != 0 {
		t.Fatalf("anomaly=%v error log=%q, want neither", res.HasAnomaly(), errBuf.String())
	}
	if !strings.Contains(info.String(), "expected missing-usage") {
		t.Fatalf("info log %q does not report the expected missing usage", info.String())
	}
}

func TestAggregator_RoutineReconcileDeleteLogsError(t *testing.T) {
	l, _, errBuf := captureLogger()
	if _, err := New(&fakeStore{res: AggregateResult{ReconciledDeletions: 2}}, l).Run(context.Background(), h0, h1, false); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(errBuf.String(), "ROUTINE") {
		t.Fatalf("error log %q, want the routine reconcile-delete page", errBuf.String())
	}
}

func TestAggregator_BackfillReconcileDeleteLogsInfoNotError(t *testing.T) {
	l, info, errBuf := captureLogger()
	if _, err := New(&fakeStore{res: AggregateResult{ReconciledDeletions: 2}}, l).Run(context.Background(), h0, h1, true); err != nil {
		t.Fatal(err)
	}
	if errBuf.Len() != 0 || !strings.Contains(info.String(), "EXPLICIT") {
		t.Fatalf("error=%q info=%q, want only the explicit-window info line", errBuf.String(), info.String())
	}
}

// An unknown topology revision loses margin attribution only; the record is
// still right, so it warns and is not an anomaly.
func TestResult_UnknownRevisionWarnsButIsNotAnAnomaly(t *testing.T) {
	l, info, errBuf := captureLogger()
	res, err := New(&fakeStore{res: AggregateResult{UnknownRevisionRollups: 1, RollupsWritten: 1}}, l).Run(context.Background(), h0, h1, false)
	if err != nil {
		t.Fatal(err)
	}
	if res.HasAnomaly() || errBuf.Len() != 0 || !strings.Contains(info.String(), "topology revision 0") {
		t.Fatalf("anomaly=%v error=%q info=%q", res.HasAnomaly(), errBuf.String(), info.String())
	}
}

func TestEnsureUTCTimeZone(t *testing.T) {
	cases := map[string]string{
		"postgres://u@h/db":                  "postgres://u@h/db?timezone=UTC",
		"postgres://u@h/db?sslmode=disable":  "postgres://u@h/db?sslmode=disable&timezone=UTC",
		"host=h dbname=db":                   "host=h dbname=db timezone=UTC",
		"postgres://u@h/db?TimeZone=Etc/UTC": "postgres://u@h/db?TimeZone=Etc/UTC",
	}
	for in, want := range cases {
		if got := ensureUTCTimeZone(in); got != want {
			t.Errorf("ensureUTCTimeZone(%q) = %q, want %q", in, got, want)
		}
	}
}

// An empty base model is expected for a dedicated endpoint outside the catalog
// (D3): it warns, it is not an anomaly, and it never pages.
func TestResult_EmptyBaseModelWarnsButIsNotAnAnomaly(t *testing.T) {
	l, info, errBuf := captureLogger()
	res, err := New(&fakeStore{res: AggregateResult{EventsAggregated: 2, EmptyBaseModelEvents: 2, RollupsWritten: 1}}, l).Run(context.Background(), h0, h1, false)
	if err != nil {
		t.Fatal(err)
	}
	if res.HasAnomaly() || errBuf.Len() != 0 || !strings.Contains(info.String(), "no base_model") {
		t.Fatalf("anomaly=%v error=%q info=%q", res.HasAnomaly(), errBuf.String(), info.String())
	}
}

// Conflicts are parked, not anomalies: each logs at ERROR, and the run reports
// the parked rows (cmd/rater exit 4), not HasAnomaly (exit 2).
func TestResult_ConflictsAreParkedAndLoggedNotAnomalies(t *testing.T) {
	cases := map[string]AggregateResult{
		"owner conflict": {OwnerConflictEvents: 1, ParkedWritten: 1},
		"ambiguous base": {AmbiguousBaseEvents: 1, ParkedWritten: 1},
		"ambiguous org":  {AmbiguousOrgEvents: 1, ParkedWritten: 1},
		"missing org":    {MissingOrgEvents: 1, ParkedWritten: 1},
	}
	for name, ar := range cases {
		l, _, errBuf := captureLogger()
		parked := []Parked{{WindowStart: h0, AuthID: "a", ResourceID: "r", ModelID: "m", ServingMode: "dedicated", Reason: "x", PromptTokens: 7}}
		res, err := New(&fakeStore{res: ar, parked: parked}, l).Run(context.Background(), h0, h1, false)
		if err != nil {
			t.Fatal(err)
		}
		if res.HasAnomaly() || !res.HasParked() || !strings.Contains(errBuf.String(), "PARKED (unbilled) usage hour=2026-10-22T14:00:00Z") || !strings.Contains(errBuf.String(), "prompt=7") {
			t.Fatalf("%s: anomaly=%v parked=%v error log %q", name, res.HasAnomaly(), res.HasParked(), errBuf.String())
		}
	}
}

// Parked hours outside the window but inside the re-check reach are
// re-aggregated one hour at a time; hours inside the window are not run twice.
func TestAggregator_RechecksParkedHoursOutsideTheWindow(t *testing.T) {
	l, _, _ := captureLogger()
	old := h0.Add(-72 * time.Hour)
	f := &fakeStore{parkedHours: []time.Time{old, h0}}
	a := New(f, l)
	a.now = func() time.Time { return h1.Add(time.Hour) }
	res, err := a.Run(context.Background(), h0, h1, false)
	if err != nil {
		t.Fatal(err)
	}
	if res.RescannedParkedHours != 1 || len(f.windows) != 2 || !f.windows[1][0].Equal(old) || !f.windows[1][1].Equal(old.Add(time.Hour)) {
		t.Fatalf("rescanned %d, windows %v; want the window then [old, old+1h)", res.RescannedParkedHours, f.windows)
	}
}

func TestParkedRescanReach_StaysInsideThePrunerHardFloor(t *testing.T) {
	if ParkedRescanReach >= 7*24*time.Hour || ParkedRescanReach <= 24*time.Hour {
		t.Fatalf("ParkedRescanReach %v must be beyond the 24h window and strictly inside the 7-day prune floor", ParkedRescanReach)
	}
}

// Hugo, 2026-10-27: billing_event keeps 30 days with no exception for parked
// usage. A parked hour whose raw events are pruned is never re-aggregated: a
// window containing it is refused before any statement runs, and the ERROR
// line carries the manual-settlement marker.
func TestAggregator_RefusesAWindowContainingAPrunedParkedHour(t *testing.T) {
	l, _, _ := captureLogger()
	pruned := Parked{WindowStart: h0, AuthID: "a", ResourceID: "r", ModelID: "m", Reason: "ambiguous_org",
		EventCount: 3, RawEvents: 0, RawEventsPruned: true}
	f := &fakeStore{parked: []Parked{pruned}}
	_, err := New(f, l).Run(context.Background(), h0, h1, true)
	if err == nil || !strings.Contains(err.Error(), PrunedMarker) {
		t.Fatalf("err = %v, want a refusal carrying %q", err, PrunedMarker)
	}
	if f.calls != 0 {
		t.Fatalf("aggregated %d times, want 0", f.calls)
	}
}

func TestAggregator_PrunedParkedRowIsLoggedWithTheMarkerAndNotRescanned(t *testing.T) {
	l, _, errBuf := captureLogger()
	old := h0.Add(-40 * 24 * time.Hour)
	pruned := Parked{WindowStart: old, AuthID: "a", Reason: "ambiguous_org", EventCount: 3, RawEventsPruned: true}
	f := &fakeStore{parked: []Parked{pruned}, parkedHours: []time.Time{old}}
	a := New(f, l)
	a.now = func() time.Time { return h1 }
	res, err := a.Run(context.Background(), h0, h1, false)
	if err != nil {
		t.Fatal(err)
	}
	if res.RescannedParkedHours != 0 || f.calls != 1 {
		t.Fatalf("rescanned %d, statements %d; want the pruned hour never re-aggregated", res.RescannedParkedHours, f.calls)
	}
	if !strings.Contains(errBuf.String(), PrunedMarker) {
		t.Fatalf("ERROR log lacks the marker:\n%s", errBuf.String())
	}
}

// A row settled by hand (phoebe-rater -settle-parked) is resolved, but its
// conflict is still in the raw events: re-aggregating its hour would park it
// again and page for usage an operator already settled. A window containing
// it is refused before any statement runs.
func TestAggregator_RefusesAWindowContainingAnHourSettledByHand(t *testing.T) {
	l, _, _ := captureLogger()
	settled := Parked{Kind: KindToken, WindowStart: h0, AuthID: "a", ResourceID: "r", ModelID: "m",
		Reason: "missing_org", SettledAt: h1, SettledBy: "ops"}
	f := &fakeStore{settled: []Parked{settled}}
	_, err := New(f, l).Run(context.Background(), h0, h1, true)
	if err == nil || !strings.Contains(err.Error(), "settled by hand") {
		t.Fatalf("err = %v, want a refusal naming the settled row", err)
	}
	if f.calls != 0 {
		t.Fatalf("aggregated %d times, want 0", f.calls)
	}
}

// The automatic re-check of parked hours never re-aggregates an hour that
// holds a row settled by hand, even when another row of that hour is still
// unresolved.
func TestAggregator_DoesNotRescanAnHourSettledByHand(t *testing.T) {
	l, _, _ := captureLogger()
	old := h0.Add(-48 * time.Hour)
	settled := Parked{Kind: KindToken, WindowStart: old, AuthID: "a", Reason: "missing_org", SettledAt: h0}
	f := &fakeStore{settled: []Parked{settled}, parkedHours: []time.Time{old}}
	a := New(f, l)
	a.now = func() time.Time { return h1 }
	res, err := a.Run(context.Background(), h0, h1, false)
	if err != nil {
		t.Fatal(err)
	}
	if res.RescannedParkedHours != 0 || f.calls != 1 {
		t.Fatalf("rescanned %d, statements %d; want the settled hour never re-aggregated", res.RescannedParkedHours, f.calls)
	}
}

// The catch-up rates at most limit hours per run, oldest first, one hour per
// aggregation, continues after its cursor on the next run, and marks itself
// done on the run that finds nothing more; after that it does nothing.
func TestCatchUp_RespectsThePerRunLimitAndContinuesAfterItsCursor(t *testing.T) {
	l, _, _ := captureLogger()
	before := h0.Add(-24 * time.Hour)
	f := &fakeStore{}
	for i := 7; i >= 1; i-- {
		f.neverRated = append(f.neverRated, before.Add(-time.Duration(i)*time.Hour))
	}
	agg := New(f, l)
	for run, want := range []int{3, 3, 1} {
		res, err := agg.CatchUp(context.Background(), before, 3)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Hours) != want || res.Completed != (run == 2) {
			t.Fatalf("run %d: rated %d hours (completed %v), want %d (completed %v)", run+1, len(res.Hours), res.Completed, want, run == 2)
		}
		for i, h := range res.Hours {
			if wantH := f.neverRated[run*3+i]; !h.Equal(wantH) {
				t.Fatalf("run %d hour %d = %s, want %s (oldest first, after the cursor)", run+1, i, h, wantH)
			}
		}
	}
	if len(f.windows) != 7 {
		t.Fatalf("%d aggregations, want one per never-rated hour (7)", len(f.windows))
	}
	for _, w := range f.windows {
		if !w[1].Equal(w[0].Add(time.Hour)) {
			t.Fatalf("aggregated %v; the catch-up aggregates one hour at a time", w)
		}
	}
	res, err := agg.CatchUp(context.Background(), before, 3)
	if err != nil || !res.AlreadyDone || len(f.windows) != 7 {
		t.Fatalf("after completion: %+v, %d aggregations, err %v; want nothing done", res, len(f.windows), err)
	}
}

// An install with nothing to catch up (a fresh one, or one whose rater always
// ran) completes on its first run without aggregating anything.
func TestCatchUp_NothingToRateCompletesAtOnce(t *testing.T) {
	l, _, _ := captureLogger()
	f := &fakeStore{}
	res, err := New(f, l).CatchUp(context.Background(), h0, CatchUpHoursPerRun)
	if err != nil || !res.Completed || !f.catchUp.Done || f.calls != 0 {
		t.Fatalf("res %+v done %v calls %d err %v; want completed with no aggregation", res, f.catchUp.Done, f.calls, err)
	}
}

// A routine run pages (exit 2 through HasAnomaly) while hours between the
// video floor and its window hold video jobs that were never rated: the
// trailing window and the one-time catch-up never reach them again. It does
// not page while the catch-up is still running (the catch-up rates them), nor
// on an explicit run (it names its own window).
func TestRun_RoutineRunPagesOnNeverRatedVideoInReach(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Hour)
	start, end := now.Add(-24*time.Hour), now
	for _, tc := range []struct {
		name     string
		done     bool
		explicit bool
		want     int64
	}{
		{"routine, catch-up done", true, false, 3},
		{"routine, catch-up still running", false, false, 0},
		{"explicit", true, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, _, _ := captureLogger()
			f := &fakeStore{unratedVideoHours: 3, catchUp: CatchUpState{Done: tc.done, VideoDone: tc.done}}
			res, err := New(f, l).Run(context.Background(), start, end, tc.explicit)
			if err != nil {
				t.Fatal(err)
			}
			if res.Video.UnratedInReachHours != tc.want || res.HasAnomaly() != (tc.want > 0) {
				t.Fatalf("unrated in reach %d (anomaly %v), want %d", res.Video.UnratedInReachHours, res.HasAnomaly(), tc.want)
			}
		})
	}
}

// Migration 0018 on an install whose token catch-up completed before video
// was rated: the first routine run rates, video only, every hour in the reach
// with never-rated video jobs, except an hour with a video park settled by
// hand, marks the video catch-up done, and does not page for the hours it
// rated. Later runs do not run it again.
func TestRun_TheFirstRoutineRunAfter0018RatesNeverRatedVideoOnce(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Hour)
	start, end := now.Add(-24*time.Hour), now
	old1, old2, settledH := now.Add(-5*24*time.Hour), now.Add(-3*24*time.Hour), now.Add(-2*24*time.Hour)
	l, _, _ := captureLogger()
	f := &fakeStore{catchUp: CatchUpState{Done: true}, unratedVideoHourList: []time.Time{old1, old2, settledH},
		unratedVideoHours: 3, settled: []Parked{{Kind: KindVideo, WindowStart: settledH, SettledAt: now}}}
	res, err := New(f, l).Run(context.Background(), start, end, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(f.videoRated) != 2 || !f.videoRated[0].Equal(old1) || !f.videoRated[1].Equal(old2) || !f.catchUp.VideoDone {
		t.Fatalf("rated %v, video catch-up done %v; want %v and %v rated, done", f.videoRated, f.catchUp.VideoDone, old1, old2)
	}
	if res.Video.RollupsWritten != 2 || res.Video.UnratedInReachHours != 1 {
		t.Fatalf("video %+v; want 2 rollups and only the settled hour left unrated", res.Video)
	}
	f.videoRated = nil
	if _, err := New(f, l).Run(context.Background(), start, end, false); err != nil || len(f.videoRated) != 0 {
		t.Fatalf("second run rated %v (err %v); want nothing: the video catch-up runs once", f.videoRated, err)
	}
}
