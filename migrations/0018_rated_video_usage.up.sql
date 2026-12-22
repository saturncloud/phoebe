-- Hourly video usage (video models design, approved 2026-11-18, sections 7.2
-- and 7.3). The rater (cmd/rater) rolls video_billing_event (0017) up by the
-- hour, and cmd/token-push sends each hour's rollups to the manager as
-- kind "video" records. Quantities only: the manager prices (billing-design.md
-- D1).

-- rated_video_usage: one row per grain
--   (auth_id, owner_type, owner_id, resource_id, model_id, serving_mode,
--    base_model, task, resolution, region, hour)
-- carrying org_id. Every grain column is an attribute of the wire record and
-- enters its usage_id, so none may be NULL: an unknown base model or region is
-- '' (the wire sends ""). Written by the rater, which converges an hour to its
-- latest run (re-running an hour replaces its rows and deletes the ones it no
-- longer produces). NEVER pruned, like rated_usage.
--
-- Failed and cancelled jobs are counted in event_count and contribute nothing
-- else: phoebe-videos writes every quantity 0 for them, gpu_seconds included
-- (design 7.2; 0017's video_billing_event_unbilled_ck forces the output and
-- request_count). request_count counts completed jobs. (Comment only.)
CREATE TABLE IF NOT EXISTS rated_video_usage (
    -- Deterministic local surrogate: md5 of the length-prefixed grain. phoebe's
    -- row id only.
    id              CHAR(32)      NOT NULL PRIMARY KEY,
    -- The wire usage_id of the row's record (meteredusage.VideoUsageID over
    -- the grain, org_id and hour), stored by the rater in the transaction that
    -- writes the row. When the rater removes a record (a reconcile deletion,
    -- or a change of org_id that gives the grain a new usage_id) it writes the
    -- old id to video_reconcile_deletion, so token-push can tell a record the
    -- rater removed from one that was lost. NULL only between the statement
    -- that upserts the row and the one that stamps it, inside one transaction.
    usage_id        CHAR(64),
    auth_id         VARCHAR(64)   NOT NULL,
    owner_type      VARCHAR(16)   NOT NULL,
    owner_id        VARCHAR(64)   NOT NULL,
    resource_id     VARCHAR(64)   NOT NULL,
    org_id          VARCHAR(64)   NOT NULL,
    model_id        VARCHAR(255)  NOT NULL,
    serving_mode    VARCHAR(32)   NOT NULL,
    base_model      VARCHAR(255)  NOT NULL,
    task            VARCHAR(8)    NOT NULL,
    resolution      VARCHAR(8)    NOT NULL,
    region          VARCHAR(64)   NOT NULL,
    window_start    TIMESTAMPTZ   NOT NULL,
    window_end      TIMESTAMPTZ   NOT NULL,
    -- Exact sums of video_billing_event's NUMERIC(18,9) and NUMERIC(14,3):
    -- nine fractional digits, the manager's decimal limit.
    output_seconds  NUMERIC(30,9) NOT NULL,
    output_frames   BIGINT        NOT NULL,
    request_count   BIGINT        NOT NULL,
    gpu_seconds     NUMERIC(24,3) NOT NULL,
    -- Every finished job of the grain, whatever its status.
    event_count     BIGINT        NOT NULL,
    rated_at        TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CONSTRAINT rated_video_usage_grain_uq UNIQUE (auth_id, owner_type, owner_id, resource_id, model_id,
        serving_mode, base_model, task, resolution, region, window_start),
    CONSTRAINT rated_video_usage_serving_mode_ck CHECK (serving_mode IN ('shared', 'dedicated')),
    CONSTRAINT rated_video_usage_task_ck CHECK (task IN ('t2v', 'i2v')),
    CONSTRAINT rated_video_usage_resolution_ck CHECK (resolution IN ('480p', '720p', '1080p', '4k')),
    CONSTRAINT rated_video_usage_quantities_ck CHECK (output_seconds >= 0 AND output_frames >= 0
        AND request_count >= 0 AND gpu_seconds >= 0 AND event_count > 0 AND request_count <= event_count)
);

-- token-push reads one hour at a time, and the reconcile deletes by hour.
CREATE INDEX IF NOT EXISTS rated_video_usage_window_ix ON rated_video_usage (window_start);
-- Unique: one record per id. Two grains could compute the same id only if an
-- envelope field contained '|' (the wire hash does not escape it); the rater
-- refuses such jobs as invalid usage, so they never become rollups.
CREATE UNIQUE INDEX IF NOT EXISTS rated_video_usage_usage_id_uq ON rated_video_usage (usage_id);

-- video_reconcile_deletion: a TOMBSTONE for every video usage_id the rater
-- removed on purpose, written in the same transaction as the removal:
--   reconcile  the rollup was deleted by a re-rate (its jobs vanished or now
--              fail a check)
--   parked     the rollup was deleted because its identity was parked; the
--              park holds the id until it resolves
--   regrained  the rollup's usage_id changed (a new org_id for the same grain)
-- token-push lets the manager delete a sent video record by absence ONLY when
-- its id has a tombstone; any other sent id with no rollup was lost, and is
-- held. A parked identity's ids are held by the
-- park whatever their tombstone says, so `reason` is an audit label, not read
-- by token-push. deleted_at is the latest removal. The rater removes a
-- tombstone when its id is live again. NEVER pruned: one small row per removed
-- record.
CREATE TABLE IF NOT EXISTS video_reconcile_deletion (
    window_start  TIMESTAMPTZ   NOT NULL,
    usage_id      CHAR(64)      NOT NULL,
    auth_id       VARCHAR(64)   NOT NULL,
    owner_type    VARCHAR(16)   NOT NULL,
    owner_id      VARCHAR(64)   NOT NULL,
    resource_id   VARCHAR(64)   NOT NULL,
    model_id      VARCHAR(255)  NOT NULL,
    serving_mode  VARCHAR(32)   NOT NULL,
    reason        VARCHAR(16)   NOT NULL,
    deleted_at    TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CONSTRAINT video_reconcile_deletion_pk PRIMARY KEY (window_start, usage_id),
    CONSTRAINT video_reconcile_deletion_reason_ck CHECK (reason IN ('reconcile', 'parked', 'regrained'))
);

-- parked_video_usage: conflicted video usage parked per (hour, identity,
-- reason), never dropped and never holding back the rest of the hour: the
-- video twin of parked_usage (0012), with video quantities. The identity is
-- the same gate identity as tokens: (auth_id, owner_type, owner_id,
-- resource_id, model_id, serving_mode). Reasons:
--   owner_conflict  jobs carrying both a user and a group (identity owner '')
--   ambiguous_org   more than one org for the identity in the hour
--   missing_org     every job of the identity has org_id '' (0017 makes org_id
--                   NOT NULL, so only an empty string can land here)
-- There is no ambiguous_base: base_model is part of the video grain, so two base
-- models are two records, not a conflict. NEVER pruned.
CREATE TABLE IF NOT EXISTS parked_video_usage (
    window_start     TIMESTAMPTZ   NOT NULL,
    auth_id          VARCHAR(64)   NOT NULL,
    owner_type       VARCHAR(16)   NOT NULL,
    owner_id         VARCHAR(64)   NOT NULL,
    resource_id      VARCHAR(64)   NOT NULL,
    model_id         VARCHAR(255)  NOT NULL,
    serving_mode     VARCHAR(32)   NOT NULL,
    reason           VARCHAR(32)   NOT NULL,
    event_count      BIGINT        NOT NULL,
    output_seconds   NUMERIC(30,9) NOT NULL,
    output_frames    BIGINT        NOT NULL,
    request_count    BIGINT        NOT NULL,
    gpu_seconds      NUMERIC(24,3) NOT NULL,
    first_parked_at  TIMESTAMPTZ   NOT NULL DEFAULT now(),
    last_seen_at     TIMESTAMPTZ   NOT NULL DEFAULT now(),
    resolved_at      TIMESTAMPTZ,
    -- Settled by hand (`phoebe-rater -settle-parked -kind video`), as for
    -- parked_usage (0016): when, who, and why. NULL unless settled by hand.
    settled_at       TIMESTAMPTZ,
    settled_by       TEXT,
    settle_reason    TEXT,
    CONSTRAINT parked_video_usage_pk PRIMARY KEY
        (window_start, auth_id, owner_type, owner_id, resource_id, model_id, serving_mode, reason),
    CONSTRAINT parked_video_usage_reason_ck CHECK
        (reason IN ('owner_conflict', 'ambiguous_org', 'missing_org'))
);

CREATE INDEX IF NOT EXISTS parked_video_usage_unresolved_ix
    ON parked_video_usage (window_start) WHERE resolved_at IS NULL;
CREATE INDEX IF NOT EXISTS parked_video_usage_resolved_at_ix
    ON parked_video_usage (resolved_at) WHERE resolved_at IS NOT NULL;

-- pushed_usage.kind: which kind each usage_id the manager holds is, so a parked
-- or held-back identity holds only the records of its own kind. A token
-- identity and a video identity can share (auth, owner, resource, model,
-- serving mode); without the kind, parking one would hold the other's records
-- that should be deleted by absence. The DEFAULT 'token' is there because
-- existing rows need it to get a value: every row written before this
-- migration is a token id. token-push names the kind on every row it writes.
ALTER TABLE pushed_usage ADD COLUMN IF NOT EXISTS kind VARCHAR(16) NOT NULL DEFAULT 'token';

-- rater_state.video_catchup_completed_at: the rater's one-time video catch-up
-- (internal/rating, Aggregator.Run). An install that ran phoebe-videos before
-- this migration has video_billing_event rows nobody rated, and its token
-- catch-up (0015) has usually completed already, so nothing else would rate
-- the ones older than the trailing window. NULL after this migration: the
-- first routine rater run once the token catch-up is done rates every video
-- hour inside the video reach (29 days) that holds never-rated jobs, then sets
-- it. Once set, the rater only reports never-rated video (exit 2).
ALTER TABLE rater_state ADD COLUMN IF NOT EXISTS video_catchup_completed_at TIMESTAMPTZ;
