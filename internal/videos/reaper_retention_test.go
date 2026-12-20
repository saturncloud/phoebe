package videos

import (
	"testing"
	"time"

	"github.com/saturncloud/phoebe/internal/prune"
)

// The reaper's default row retention is prune.VideoRowRetentionDays, the one
// number the video rating (billing-push's, not in this package) must stay
// inside: rating an hour whose video_billing_event rows the reaper has
// deleted would find no usage for it.
func TestReaperDefaultRetentionIsTheDocumentedVideoRowRetention(t *testing.T) {
	var c ReaperConfig
	c.defaults()
	if want := prune.VideoRowRetentionDays * 24 * time.Hour; c.RowRetention != want {
		t.Fatalf("row retention %s, want %s (prune.VideoRowRetentionDays)", c.RowRetention, want)
	}
}
