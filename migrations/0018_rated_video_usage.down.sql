-- Drops the video usage tables and columns 0018 adds.
ALTER TABLE rater_state DROP COLUMN IF EXISTS video_catchup_completed_at;
ALTER TABLE pushed_usage DROP COLUMN IF EXISTS kind;
DROP TABLE IF EXISTS video_reconcile_deletion;
DROP TABLE IF EXISTS parked_video_usage;
DROP TABLE IF EXISTS rated_video_usage;
