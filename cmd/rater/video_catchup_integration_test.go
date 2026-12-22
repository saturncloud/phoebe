//go:build integration

package main

import (
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/saturncloud/phoebe/migrations"
)

// An install that ran phoebe-videos on schema 0017, before video was rated
// (uk2, and the 2026.08.01-36 build): its token catch-up completed long ago,
// and video_billing_event holds completed jobs older than the trailing window
// that nothing rated. After 0018 the first routine run rates them (the
// one-time video catch-up) and exits 0, and the next run exits 0 too, with no
// operator step.
func TestRater_TheFirstRunAfter0018RatesVideoJobsOlderThanTheWindow(t *testing.T) {
	base := os.Getenv("PHOEBE_TEST_DATABASE_URL")
	if base == "" {
		t.Skip("PHOEBE_TEST_DATABASE_URL not set")
	}
	const sch = "phoebe_rater_video_catchup_it"
	applyMigrationsBefore(t, base, sch, "0018_")
	sep := "?"
	if strings.Contains(base, "?") {
		sep = "&"
	}
	dsn := base + sep + "search_path=" + sch
	t.Setenv("DATABASE_URL", dsn)
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	path := filepath.Join(t.TempDir(), "rater.yaml")
	if err := os.WriteFile(path, []byte("rateTrailingHours: 24\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Schema 0017: the token catch-up is done, and two video jobs finished
	// three and six days ago.
	if _, err := db.Exec(`INSERT INTO rater_state (catchup_completed_at) VALUES (now() - interval '7 days')`); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Hour)
	for i, at := range []time.Time{now.Add(-3*24*time.Hour + 5*time.Minute), now.Add(-6*24*time.Hour + 5*time.Minute)} {
		if _, err := db.Exec(`INSERT INTO video_billing_event (job_id, created_at, org_id, auth_id, user_id,
			resource_id, model_id, base_model, serving_mode, task, resolution, status,
			output_seconds, output_frames, request_count, gpu_seconds)
			VALUES ($1, $2, 'org-1', 'a', 'u', 'res', 'wan', 'Wan-AI/Wan2.2-T2V-A14B-Diffusers', 'dedicated',
			't2v', '720p', 'completed', 5, 120, 1, 30)`, "job-"+string(rune('a'+i)), at); err != nil {
			t.Fatal(err)
		}
	}

	up, _ := migrations.FS.ReadFile("0018_rated_video_usage.up.sql")
	if _, err := db.Exec(string(up)); err != nil {
		t.Fatalf("0018 up: %v", err)
	}

	if code := routineRun(t, path); code != exitOK {
		t.Fatalf("first run after 0018: exit %d, want 0 (the video catch-up rates the old jobs)", code)
	}
	var rollups, hours int
	if err := db.QueryRow(`SELECT COUNT(*), COUNT(DISTINCT window_start) FROM rated_video_usage`).Scan(&rollups, &hours); err != nil {
		t.Fatal(err)
	}
	if rollups != 2 || hours != 2 {
		t.Fatalf("rated_video_usage: %d rollups over %d hours, want 2 over 2", rollups, hours)
	}
	var done bool
	if err := db.QueryRow(`SELECT video_catchup_completed_at IS NOT NULL FROM rater_state`).Scan(&done); err != nil || !done {
		t.Fatalf("video catch-up marker set %v (err %v), want set", done, err)
	}
	if code := routineRun(t, path); code != exitOK {
		t.Fatalf("second run: exit %d, want 0", code)
	}
}
