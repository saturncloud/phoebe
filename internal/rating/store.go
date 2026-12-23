package rating

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	// pgx stdlib driver registers itself as "pgx" with database/sql. Same choice as
	// internal/drain: standard database/sql so the store is a thin, mockable seam
	// (sqlmock) and pool tuning is the familiar API.
	_ "github.com/jackc/pgx/v5/stdlib"
)

// Store is the aggregator's data seam: an interface so the orchestration can be
// unit-tested against a fake and the Postgres SQL tested in isolation.
type Store interface {
	// AggregateWindow rolls billing_event in [start, end) into rated_usage and
	// video_billing_event into rated_video_usage, in one transaction, and
	// reports the rollups and the anomaly counts (one statement per kind).
	AggregateWindow(ctx context.Context, start, end time.Time) (AggregateResult, error)
	// ParkedHours lists the hours with unresolved parked usage of either kind
	// at or after notBefore, so the aggregator can re-check them outside its
	// window.
	ParkedHours(ctx context.Context, notBefore time.Time) ([]time.Time, error)
	// ListParked lists every unresolved parked row of either kind, oldest hour
	// first.
	ListParked(ctx context.Context) ([]Parked, error)
	// ListSettled lists every parked row of either kind that an operator
	// settled by hand (`phoebe-rater -settle-parked`), oldest hour first.
	ListSettled(ctx context.Context) ([]Parked, error)
	// CatchUpState reads the one-time catch-up's progress (rater_state).
	CatchUpState(ctx context.Context) (CatchUpState, error)
	// NeverRatedHours lists, oldest first and at most limit, the hours in
	// [notBefore, before) that have billing_event rows but no rated_usage and
	// no parked_usage row.
	NeverRatedHours(ctx context.Context, notBefore, before time.Time, limit int) ([]time.Time, error)
	// RecordCatchUpProgress records the last hour the catch-up rated.
	RecordCatchUpProgress(ctx context.Context, hour time.Time) error
	// CompleteCatchUp marks the catch-up done.
	CompleteCatchUp(ctx context.Context) error
	// UnratedVideoHours counts the hours in [start, end) holding completed,
	// rateable video jobs of an identity with no video rollup and no
	// unresolved park (never rated).
	UnratedVideoHours(ctx context.Context, start, end time.Time) (int64, error)
	// ListUnratedVideoHours lists those hours, oldest first.
	ListUnratedVideoHours(ctx context.Context, start, end time.Time) ([]time.Time, error)
	// RateVideoHour rolls one hour of video_billing_event into
	// rated_video_usage, video only, in its own transaction. The hour must be
	// inside the video reach (VideoFloor). When it writes or removes video
	// rollups it deletes the hour's pushed_hour row in the same transaction,
	// so token-push sends the hour again.
	RateVideoHour(ctx context.Context, hour time.Time) (VideoAggregateResult, error)
	// CompleteVideoCatchUp marks the one-time video catch-up done.
	CompleteVideoCatchUp(ctx context.Context) error
	Ping(ctx context.Context) error
	Close() error
}

// AggregateResult is what one aggregation statement reports: what it wrote and,
// from the SAME snapshot, every in-window event it kept out of rated_usage and
// why. The event counts partition the window:
//
//	EventsAggregated + MissingUsage + InvalidUsage + Unattributable
//	  + InvalidServingMode + OwnerConflict
//	  + AmbiguousBase + AmbiguousOrg + MissingOrg == in-window billing_event rows
//
// The last four buckets are CONFLICTS: their usage is parked per identity in
// parked_usage (never dropped, never holding back other identities), and the
// rest of the hour is aggregated and sent on time.
//
// int64 throughout: these are COUNT/SUM over an arbitrary backfill window.
type AggregateResult struct {
	RollupsWritten   int64
	EventsAggregated int64
	// ReconciledDeletions counts in-window rated_usage rows this run DELETED
	// because it no longer produces them and NOT because their identity is now
	// parked: their events vanished, or became unattributable or invalid. "What
	// the latest run says is what bills." On a routine run this pages.
	ReconciledDeletions int64
	// ParkedDeletions counts rated_usage rows deleted because their identity is
	// now parked (a conflict appeared). Explained by the parked row; token-push
	// holds their usage_ids if it already sent them.
	ParkedDeletions int64

	// MissingUsageEvents are attempts for which the engine supplied no usage
	// block; zero-quantity audit evidence, never aggregated. The TOTAL is
	// reported, not paged; the two shares below split it by cause.
	MissingUsageEvents int64
	// ExpectedMissingUsageEvents: the client aborted, or the attempt failed.
	ExpectedMissingUsageEvents int64
	// UnexplainedMissingUsageEvents: NOT aborted and NOT failed, so the engine
	// reported success with no tokens. The paging signal. A NULL status_code
	// counts here (fail closed).
	UnexplainedMissingUsageEvents int64
	// InvalidUsageEvents: authoritative counts that break the token invariants
	// (negative, or cached > prompt). Retained, never aggregated.
	InvalidUsageEvents int64
	// UnattributableEvents: no auth_id, resource_id or model_id (NULL or ''). The
	// record could not name who used what, so it is never sent.
	UnattributableEvents int64
	// InvalidServingModeEvents: serving_mode is neither 'shared' nor 'dedicated'.
	InvalidServingModeEvents int64
	// OwnerConflictEvents: the event carried BOTH a user and a group. An identity
	// is one or the other (Hugo, 2026-09-23: retain raw, exclude, alarm).
	OwnerConflictEvents int64
	// AmbiguousBaseEvents: events of an identity (auth, owner, resource, model,
	// serving mode, hour) whose events named more than one base_model or adapter,
	// or mixed a value with none (base model on some events and not others, or
	// adapter on some and not others). A record carries one of each, and the
	// manager prices by them, so picking one would misprice the rest.
	AmbiguousBaseEvents int64
	// AmbiguousOrgEvents: events of an identity whose events named more than one
	// non-NULL org. The org is the payer; a guess would bill the wrong customer.
	AmbiguousOrgEvents int64
	// MissingOrgEvents: events of an identity none of whose events named an org.
	// The payer is unknown, so the identity is parked, not sent.
	MissingOrgEvents int64

	// ParkedWritten counts parked_usage rows this run wrote or refreshed (one
	// per conflicted identity, hour and reason). ParkedResolved counts
	// previously parked rows in the window this run found no longer
	// conflicting; their usage is in rated_usage again and token-push re-sends
	// the hour, however old.
	ParkedWritten  int64
	ParkedResolved int64

	// EmptyBaseModelEvents counts AGGREGATED events with no base_model. Not
	// withheld and not an anomaly: Atlas stamps X-Saturn-Base-Model as
	// `base_model | default('')`, and a dedicated endpoint may serve a model with
	// no catalog base (D3). The record is sent with base_model "" and the manager
	// prices it (dedicated: the plan's default rate; shared: reported unpriced).
	// Withholding it would hold back every token record of the hour. Part of
	// EventsAggregated, so it is not a partition bucket.
	EmptyBaseModelEvents int64

	// UnknownRevisionRollups counts written rollups that name a graph but carry
	// topology revision 0. Not an anomaly: the quantities and payer are right;
	// only margin attribution of that slice of the hour is lost.
	UnknownRevisionRollups int64

	// Video is the same window's video rollup (video.go), run in the same
	// transaction. Its counts partition video_billing_event, not billing_event;
	// none of the token fields above include video.
	Video VideoAggregateResult
}

// PostgresStore reads billing_event and writes rated_usage in phoebe's own
// Postgres. It does not run migrations.
type PostgresStore struct {
	db *sql.DB
	// now is the clock behind the video reach (VideoFloor); tests move it.
	now func() time.Time
}

// OpenPostgres opens a *sql.DB against the DSN using the pgx stdlib driver, applies
// pool settings, and Pings once so a bad DSN fails fast at job start.
func OpenPostgres(ctx context.Context, cfg Config) (*PostgresStore, error) {
	if cfg.DatabaseURL == "" {
		return nil, fmt.Errorf("rating: DATABASE_URL is empty (Postgres holds billing_event and rated_usage; the rater cannot run without it)")
	}

	db, err := sql.Open("pgx", ensureUTCTimeZone(cfg.DatabaseURL))
	if err != nil {
		return nil, fmt.Errorf("rating: open postgres: %w", err)
	}

	db.SetMaxOpenConns(cfg.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MaxIdleConns)
	db.SetConnMaxLifetime(cfg.ConnMaxLifetime)

	s := &PostgresStore{db: db, now: time.Now}
	if err := s.Ping(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("rating: postgres ping: %w", err)
	}
	return s, nil
}

// ensureUTCTimeZone pins the session TimeZone to UTC via the DSN, unless the DSN
// already sets one. Belt-and-braces only: the SQL is written to be
// session-TZ-independent (see the bucketing expression in aggregateWindowSQL).
func ensureUTCTimeZone(dsn string) string {
	if strings.Contains(strings.ToLower(dsn), "timezone") {
		return dsn // the operator pinned a TZ explicitly; don't fight it
	}
	if strings.Contains(dsn, "://") { // URL form
		if strings.Contains(dsn, "?") {
			return dsn + "&timezone=UTC"
		}
		return dsn + "?timezone=UTC"
	}
	return dsn + " timezone=UTC" // keyword=value form
}

// NewPostgresStore wraps an existing *sql.DB. Used by tests and callers owning
// the pool lifecycle.
func NewPostgresStore(db *sql.DB) *PostgresStore {
	return &PostgresStore{db: db, now: time.Now}
}

func (s *PostgresStore) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }
func (s *PostgresStore) Close() error                   { return s.db.Close() }

// aggregateWindowSQL filters, groups, upserts, reconciles and counts in ONE
// statement, so a billing_event the drainer commits mid-run is visible to both
// the rollups and the counts or to neither, never kept out but uncounted.
//
// THE GRAIN is billing-design.md section 3's token grain, unchanged from
// migration 0009: (auth_id, owner_type, owner_id, resource_id, model_id,
// serving_mode, graph_k8s_name, topology_revision, hour). It is rated_usage's
// unique key. org_id, region, base_model and adapter are carried per rollup,
// not keyed.
//
// NO MONEY. The manager rates (D1). cost, applied_*_rate and price_key are
// written NULL (migration 0011), on insert and on update, so a row the
// previous rater priced does not keep a stale price after it is re-aggregated.
//
// EVERY FILTER IS PER EVENT (billable below), and the payer and pricing-fact
// gates (gate below) are computed over the identity WITHOUT graph and revision,
// both as the rater has done since 0009: who pays and what the tokens are
// priced by are properties of the deployment, not of the graph revision that
// served it, so a conflict across a graph boundary must still be caught.
//
// RECONCILE: an in-window rated_usage row this run does not reproduce is
// DELETED in the same statement, so a rollup that later became withheld (or
// whose events vanished) stops being sent. token-push then omits it and the
// manager deletes it by absence.
//
// HOUR BUCKET is session-TZ-independent (date_trunc on a UTC wall clock).
//
// $1 = window start (inclusive), $2 = window end (exclusive), both hour-aligned.
const aggregateWindowSQL = `
WITH ev AS (
    SELECT
        -- '' is as unattributable as NULL: the wire requires each of these to be
        -- non-empty, so an empty one could never be sent.
        NULLIF(auth_id, '')     AS auth_id,
        NULLIF(resource_id, '') AS resource_id,
        org_id,
        -- billing_event.model is the engine-reported model name: the record's model_id.
        NULLIF(model, '')       AS model_id,
        -- base_model and adapter are the facts the manager prices tokens by (with
        -- serving_mode). '' means absent, exactly like NULL. An absent base_model
        -- is NOT withheld: it is sent as "" and the manager prices it (D3).
        NULLIF(base_model, '')  AS base_model,
        NULLIF(adapter, '')     AS adapter,
        serving_mode,
        -- Since the 2026-09-29 ruling 'shared' and 'dedicated' are the only legal
        -- values (migration 0007 rewrote pre-cutover NULL/''). Anything else is a
        -- missed backfill or a producer bug: withheld per event and counted.
        COALESCE(serving_mode IN ('shared', 'dedicated'), false) AS valid_serving_mode,
        -- The owner pair. An identity is a user XOR a group; both set is a producer
        -- bug, collapsed to ('', '') here and withheld per event in billable.
        CASE
            WHEN COALESCE(user_id, '') <> '' AND COALESCE(group_id, '') <> '' THEN ''
            WHEN COALESCE(user_id, '') <> '' THEN 'user'
            WHEN COALESCE(group_id, '') <> '' THEN 'group'
            ELSE ''
        END AS owner_type,
        CASE
            WHEN COALESCE(user_id, '') <> '' AND COALESCE(group_id, '') <> '' THEN ''
            WHEN COALESCE(user_id, '') <> '' THEN user_id
            WHEN COALESCE(group_id, '') <> '' THEN group_id
            ELSE ''
        END AS owner_id,
        (COALESCE(user_id, '') <> '' AND COALESCE(group_id, '') <> '') AS owner_conflict,
        -- Grain keys since 0009, normalized to the '' / 0 "unknown" sentinels
        -- because a key column may not be NULL. Unknown is normal, never withheld.
        COALESCE(graph_k8s_name, '') AS graph_k8s_name,
        COALESCE(topology_revision, 0) AS topology_revision,
        region,
        usage_found,
        aborted,
        status_code,
        (prompt_tokens >= 0 AND cached_tokens >= 0 AND completion_tokens >= 0
         AND cached_tokens <= prompt_tokens) AS valid_usage,
        prompt_tokens,
        cached_tokens,
        completion_tokens,
        COALESCE(event_ts, created_at) AS ev_ts
    FROM billing_event
    WHERE COALESCE(event_ts, created_at) >= $1
      AND COALESCE(event_ts, created_at) <  $2
),
-- The events that may be aggregated, filtered ONCE so the gates and the rollups
-- read exactly the same rows. Every filter is per event: a group-level gate would
-- withhold innocent neighbours that merely share a bucket with a bad row.
billable AS (
    SELECT *,
        date_trunc('hour', ev_ts AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' AS window_start
    FROM ev
    WHERE usage_found
      AND valid_usage
      AND auth_id     IS NOT NULL
      AND resource_id IS NOT NULL
      AND model_id    IS NOT NULL
      AND valid_serving_mode
      AND NOT owner_conflict
),
-- Gates over the identity WITHOUT graph and revision (see the statement comment).
gate AS (
    SELECT
        auth_id, owner_type, owner_id, resource_id, model_id, serving_mode, window_start,
        -- org_id is carried, never keyed (it is a function of the resource). MAX
        -- ignores NULLs, so events from before the org header collapse onto the
        -- one real org; ambiguous_org guarantees MAX is not hiding a second one.
        MAX(org_id) AS org_id,
        -- A record carries ONE base_model and ONE adapter, and the manager prices
        -- by them. Two bases, two adapters, or a value on some events and none on
        -- others (catalog base versus default rate; premium versus no premium)
        -- mean the identity's tokens would be priced two ways: withheld and
        -- counted, never sent with one of them. A base_model that is absent on
        -- EVERY event of the identity is not ambiguous; it is sent as "".
        (COUNT(DISTINCT base_model) > 1
         OR (bool_or(base_model IS NULL) AND bool_or(base_model IS NOT NULL))
         OR COUNT(DISTINCT adapter) > 1
         OR (bool_or(adapter IS NULL) AND bool_or(adapter IS NOT NULL))) AS ambiguous_base,
        -- Two distinct non-NULL orgs for one deployment: an attribution bug. A
        -- partial NULL (one real org plus header-less events) is not ambiguous.
        COUNT(DISTINCT org_id) > 1 AS ambiguous_org
    FROM billable
    GROUP BY auth_id, owner_type, owner_id, resource_id, model_id, serving_mode, window_start
),
grouped_raw AS (
    SELECT
        auth_id, resource_id, model_id, serving_mode, owner_type, owner_id,
        graph_k8s_name, topology_revision, window_start,
        window_start + interval '1 hour'                 AS window_end,
        SUM(prompt_tokens)::bigint                       AS prompt_tokens,
        SUM(cached_tokens)::bigint                       AS cached_tokens,
        SUM(completion_tokens)::bigint                   AS completion_tokens,
        -- Kept for the reconciliation view (rated_fresh_input_tokens); not sent.
        -- BIGINT before subtracting: INTEGER operands can overflow on the difference.
        SUM(GREATEST(prompt_tokens::bigint - cached_tokens::bigint, 0))::bigint
                                                         AS billable_prompt_tokens,
        -- request_count on the wire: one billing_event row per forwarded inference
        -- attempt (ruling 2026-10-15), so the row count is the attempt count.
        COUNT(*)::bigint                                 AS event_count,
        -- region is operator-editable and can change inside one revision. When the
        -- events disagree it is NULL (sent as ''), never a guess.
        CASE WHEN COUNT(DISTINCT region) > 1 THEN NULL ELSE MAX(region) END AS region,
        -- Single-valued by the gate (ambiguous identities are withheld below).
        MAX(base_model)                                  AS base_model,
        MAX(adapter)                                     AS adapter
    FROM billable
    GROUP BY auth_id, owner_type, owner_id, resource_id, model_id, serving_mode,
             graph_k8s_name, topology_revision, window_start
),
grouped AS (
    SELECT r.*, g.org_id, g.ambiguous_base, g.ambiguous_org
    FROM grouped_raw r
    JOIN gate g
      ON  g.auth_id      = r.auth_id
      AND g.owner_type   = r.owner_type
      AND g.owner_id     = r.owner_id
      AND g.resource_id  = r.resource_id
      AND g.model_id     = r.model_id
      AND g.serving_mode = r.serving_mode
      AND g.window_start = r.window_start
),
kept AS (
    SELECT * FROM grouped
    WHERE NOT ambiguous_base AND NOT ambiguous_org AND org_id IS NOT NULL
),
-- CONFLICTS are parked per identity, never dropped: the identity's usage stays
-- out of rated_usage (so token-push neither sends it nor lets it hold back the
-- rest of the hour), and parked_usage records it with its counts until a later
-- run finds the conflict gone. One reason per identity-hour, most specific
-- first. Owner-conflict events have no owner, so they park under owner ('', '').
conflicts AS (
    SELECT window_start, auth_id, owner_type, owner_id, resource_id, model_id, serving_mode,
        CASE WHEN bool_or(ambiguous_base) THEN 'ambiguous_base'
             WHEN bool_or(ambiguous_org)  THEN 'ambiguous_org'
             ELSE 'missing_org' END              AS reason,
        SUM(event_count)::bigint                 AS event_count,
        SUM(prompt_tokens)::bigint               AS prompt_tokens,
        SUM(cached_tokens)::bigint               AS cached_tokens,
        SUM(completion_tokens)::bigint           AS completion_tokens
    FROM grouped
    WHERE ambiguous_base OR ambiguous_org OR org_id IS NULL
    GROUP BY window_start, auth_id, owner_type, owner_id, resource_id, model_id, serving_mode
    UNION ALL
    SELECT date_trunc('hour', ev_ts AT TIME ZONE 'UTC') AT TIME ZONE 'UTC',
        auth_id, '', '', resource_id, model_id, serving_mode, 'owner_conflict',
        COUNT(*)::bigint, SUM(prompt_tokens)::bigint, SUM(cached_tokens)::bigint,
        SUM(completion_tokens)::bigint
    FROM ev
    WHERE owner_conflict AND usage_found AND valid_usage AND valid_serving_mode
      AND auth_id IS NOT NULL AND resource_id IS NOT NULL AND model_id IS NOT NULL
    GROUP BY 1, auth_id, resource_id, model_id, serving_mode
),
parked_upsert AS (
    INSERT INTO parked_usage (window_start, auth_id, owner_type, owner_id, resource_id, model_id,
        serving_mode, reason, event_count, prompt_tokens, cached_tokens, completion_tokens)
    SELECT window_start, auth_id, owner_type, owner_id, resource_id, model_id, serving_mode, reason,
        event_count, prompt_tokens, cached_tokens, completion_tokens
    FROM conflicts
    ON CONFLICT ON CONSTRAINT parked_usage_pk DO UPDATE SET
        event_count       = EXCLUDED.event_count,
        prompt_tokens     = EXCLUDED.prompt_tokens,
        cached_tokens     = EXCLUDED.cached_tokens,
        completion_tokens = EXCLUDED.completion_tokens,
        last_seen_at      = now(),
        -- A conflict that comes back after being resolved is parked again.
        resolved_at       = NULL
    RETURNING 1
),
-- RESOLUTION: a row parked for an hour in this window that this run no longer
-- finds conflicting. Kept as history; its usage is now in kept (if clean) and
-- token-push re-sends the hour because resolved_at is after its last push.
parked_resolved AS (
    UPDATE parked_usage p SET resolved_at = now()
    WHERE p.window_start >= $1
      AND p.window_start <  $2
      AND p.resolved_at IS NULL
      AND NOT EXISTS (
          SELECT 1 FROM conflicts c
          WHERE c.window_start = p.window_start AND c.auth_id = p.auth_id
            AND c.owner_type = p.owner_type AND c.owner_id = p.owner_id
            AND c.resource_id = p.resource_id AND c.model_id = p.model_id
            AND c.serving_mode = p.serving_mode AND c.reason = p.reason
      )
    RETURNING 1
),
deleted AS (
    DELETE FROM rated_usage ru
    WHERE ru.window_start >= $1
      AND ru.window_start <  $2
      AND NOT EXISTS (
          SELECT 1 FROM kept k
          WHERE k.auth_id           = ru.auth_id
            AND k.owner_type        = ru.owner_type
            AND k.owner_id          = ru.owner_id
            AND k.resource_id       = ru.resource_id
            AND k.model_id          = ru.model_id
            AND k.serving_mode      = ru.serving_mode
            AND k.graph_k8s_name    = ru.graph_k8s_name
            AND k.topology_revision = ru.topology_revision
            AND k.window_start      = ru.window_start
      )
    RETURNING ru.window_start, ru.auth_id, ru.owner_type, ru.owner_id, ru.resource_id,
              ru.model_id, ru.serving_mode
),
upserted AS (
    INSERT INTO rated_usage (
        id, auth_id, owner_type, owner_id, resource_id, org_id, model_id,
        serving_mode, graph_k8s_name, topology_revision, region, window_start, window_end,
        prompt_tokens, cached_tokens, completion_tokens, billable_prompt_tokens,
        cost, applied_prompt_rate, applied_cached_rate, applied_completion_rate,
        event_count, base_model, adapter, price_key
    )
    SELECT
        -- Deterministic local surrogate: md5 of the LENGTH-PREFIXED natural key
        -- (injective, so a '|' inside a field cannot collide two keys), unchanged
        -- since 0009. It is phoebe's row id only; the wire's usage_id is computed
        -- by token-push from the record's own grain (internal/meteredusage).
        md5(length(auth_id)::text || ':' || auth_id
          || '|' || length(owner_type)::text || ':' || owner_type
          || '|' || length(owner_id)::text || ':' || owner_id
          || '|' || length(resource_id)::text || ':' || resource_id
          || '|' || length(model_id)::text || ':' || model_id
          || '|' || length(serving_mode)::text || ':' || serving_mode
          || '|' || length(graph_k8s_name)::text || ':' || graph_k8s_name
          || '|' || topology_revision::text
          || '|' || extract(epoch FROM window_start)::bigint::text),
        auth_id, owner_type, owner_id, resource_id, org_id, model_id,
        serving_mode, graph_k8s_name, topology_revision, region, window_start, window_end,
        prompt_tokens, cached_tokens, completion_tokens, billable_prompt_tokens,
        NULL, NULL, NULL, NULL,
        event_count, base_model, adapter, NULL
    FROM kept
    -- Deterministic order so one aggregator never self-deadlocks against its own
    -- rows. Two concurrent aggregators are excluded by the deployment (CronJob
    -- concurrencyPolicy: Forbid); see cmd/rater's single-flight note.
    ORDER BY auth_id, owner_type, owner_id, resource_id, model_id, serving_mode,
             graph_k8s_name, topology_revision, window_start
    ON CONFLICT (auth_id, owner_type, owner_id, resource_id, model_id, serving_mode,
                 graph_k8s_name, topology_revision, window_start) DO UPDATE SET
        -- kept rows always carry an org (an identity with none is parked as
        -- missing_org), and a real org CHANGE is ambiguous_org and is parked.
        org_id                  = EXCLUDED.org_id,
        -- Plain overwrites: the latest run says what served the hour.
        region                  = EXCLUDED.region,
        window_end              = EXCLUDED.window_end,
        prompt_tokens           = EXCLUDED.prompt_tokens,
        cached_tokens           = EXCLUDED.cached_tokens,
        completion_tokens       = EXCLUDED.completion_tokens,
        billable_prompt_tokens  = EXCLUDED.billable_prompt_tokens,
        event_count             = EXCLUDED.event_count,
        base_model              = EXCLUDED.base_model,
        adapter                 = EXCLUDED.adapter,
        -- Clear what the previous rater priced: no stale money on an
        -- aggregated row.
        cost                    = NULL,
        applied_prompt_rate     = NULL,
        applied_cached_rate     = NULL,
        applied_completion_rate = NULL,
        price_key               = NULL,
        rated_at                = now()
    RETURNING event_count, graph_k8s_name, topology_revision, base_model
)
SELECT
    (SELECT COUNT(*)::bigint                      FROM upserted) AS rollups_written,
    (SELECT COALESCE(SUM(event_count), 0)::bigint FROM upserted) AS events_aggregated,
    (SELECT COUNT(*)::bigint FROM deleted d WHERE NOT EXISTS (
        SELECT 1 FROM conflicts c
        WHERE c.window_start = d.window_start AND c.auth_id = d.auth_id
          AND c.owner_type = d.owner_type AND c.owner_id = d.owner_id
          AND c.resource_id = d.resource_id AND c.model_id = d.model_id
          AND c.serving_mode = d.serving_mode))                   AS reconciled_deletions,
    (SELECT COUNT(*)::bigint FROM deleted d WHERE EXISTS (
        SELECT 1 FROM conflicts c
        WHERE c.window_start = d.window_start AND c.auth_id = d.auth_id
          AND c.owner_type = d.owner_type AND c.owner_id = d.owner_id
          AND c.resource_id = d.resource_id AND c.model_id = d.model_id
          AND c.serving_mode = d.serving_mode))                   AS parked_deletions,
    -- The withheld buckets, in precedence order so they PARTITION the window
    -- (see AggregateResult): each event is counted in the first bucket it fits.
    (SELECT COUNT(*)::bigint FROM ev WHERE NOT usage_found)       AS missing_usage_events,
    (SELECT COUNT(*)::bigint FROM ev
      WHERE NOT usage_found
        AND (aborted OR (status_code IS NOT NULL AND status_code >= 400)))
                                                                  AS expected_missing_usage_events,
    (SELECT COUNT(*)::bigint FROM ev
      WHERE NOT usage_found
        AND NOT aborted
        AND (status_code IS NULL OR status_code < 400))           AS unexplained_missing_usage_events,
    (SELECT COUNT(*)::bigint FROM ev WHERE usage_found AND NOT valid_usage)
                                                                  AS invalid_usage_events,
    (SELECT COUNT(*)::bigint FROM ev
      WHERE usage_found AND valid_usage
        AND (auth_id IS NULL OR resource_id IS NULL OR model_id IS NULL))
                                                                  AS unattributable_events,
    (SELECT COUNT(*)::bigint FROM ev
      WHERE usage_found AND valid_usage
        AND auth_id IS NOT NULL AND resource_id IS NOT NULL AND model_id IS NOT NULL
        AND NOT valid_serving_mode)                               AS invalid_serving_mode_events,
    (SELECT COUNT(*)::bigint FROM ev
      WHERE usage_found AND valid_usage
        AND auth_id IS NOT NULL AND resource_id IS NOT NULL AND model_id IS NOT NULL
        AND valid_serving_mode
        AND owner_conflict)                                       AS owner_conflict_events,
    -- Event units (SUM(event_count)), so the partition holds. A rollup that is
    -- both base- and org-ambiguous is counted once, as ambiguous_base.
    (SELECT COALESCE(SUM(event_count), 0)::bigint FROM grouped WHERE ambiguous_base)
                                                                  AS ambiguous_base_events,
    (SELECT COALESCE(SUM(event_count), 0)::bigint FROM grouped
      WHERE ambiguous_org AND NOT ambiguous_base)                 AS ambiguous_org_events,
    (SELECT COALESCE(SUM(event_count), 0)::bigint FROM grouped
      WHERE org_id IS NULL AND NOT ambiguous_base AND NOT ambiguous_org)
                                                                  AS missing_org_events,
    (SELECT COUNT(*)::bigint FROM parked_upsert)                  AS parked_written,
    (SELECT COUNT(*)::bigint FROM parked_resolved)                AS parked_resolved,
    (SELECT COALESCE(SUM(event_count), 0)::bigint FROM upserted
      WHERE base_model IS NULL)                                   AS empty_base_model_events,
    (SELECT COUNT(*)::bigint FROM upserted
      WHERE graph_k8s_name <> '' AND topology_revision = 0)      AS unknown_revision_rollups`

// AggregateWindow runs aggregateWindowSQL for [start, end) in one transaction.
func (s *PostgresStore) AggregateWindow(ctx context.Context, start, end time.Time) (AggregateResult, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return AggregateResult{}, fmt.Errorf("rating: begin tx: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	var res AggregateResult
	err = tx.QueryRowContext(ctx, aggregateWindowSQL, start.UTC(), end.UTC()).
		Scan(&res.RollupsWritten, &res.EventsAggregated, &res.ReconciledDeletions, &res.ParkedDeletions,
			&res.MissingUsageEvents, &res.ExpectedMissingUsageEvents, &res.UnexplainedMissingUsageEvents,
			&res.InvalidUsageEvents, &res.UnattributableEvents, &res.InvalidServingModeEvents,
			&res.OwnerConflictEvents,
			&res.AmbiguousBaseEvents, &res.AmbiguousOrgEvents, &res.MissingOrgEvents,
			&res.ParkedWritten, &res.ParkedResolved,
			&res.EmptyBaseModelEvents, &res.UnknownRevisionRollups)
	if err != nil {
		return AggregateResult{}, fmt.Errorf("rating: aggregate window [%s,%s): %w",
			start.UTC().Format(time.RFC3339), end.UTC().Format(time.RFC3339), err)
	}
	// Same transaction: an hour's token and video rollups move together, so
	// token-push never reads one kind re-aggregated and the other not.
	//
	// Only the hours whose video jobs are still retained (VideoFloor): an
	// older hour's video_billing_event rows are pruned, so re-running it would
	// reconcile-delete its rated_video_usage rows (or replace them with a
	// partial sum) and token-push would delete the manager's records. Those
	// rollups are the record now and are left as they are.
	vstart := start.UTC()
	var outOfReach int64
	if floor := VideoFloor(s.now()); vstart.Before(floor) {
		vstart = floor
		reachEnd := end.UTC()
		if floor.Before(reachEnd) {
			reachEnd = floor
		}
		// Two kinds of out-of-reach hour are worth reporting: hours holding
		// video rollups (kept as the record; a re-rate would have deleted
		// them), and hours where some identity has completed, rateable jobs
		// (attributable, valid: what aggregateVideoWindowSQL would roll up)
		// but neither a rollup nor an unresolved park: rated never, billed
		// never. Checked per gate identity, so one rated identity does not
		// hide another's unrated jobs. Invalid and unattributable jobs are
		// not counted here: they were never rateable, and were reported as
		// such while inside the reach. Only windows reaching past the floor
		// (explicit runs) see these hours; a routine run checks the hours
		// between the floor and its own window instead (Run,
		// UnratedInReachHours).
		if err := tx.QueryRowContext(ctx, `SELECT
			(SELECT COUNT(DISTINCT window_start) FROM rated_video_usage
			  WHERE window_start >= $1 AND window_start < $2),
			`+unratedVideoHoursSQL,
			start.UTC(), reachEnd).Scan(&outOfReach, &res.Video.UnratedOutOfReachHours); err != nil {
			return AggregateResult{}, fmt.Errorf("rating: count video hours out of reach: %w", err)
		}
		res.Video.OutOfReachHours = outOfReach
	}
	if vstart.Before(end.UTC()) {
		v, err := aggregateVideoWindow(ctx, tx, vstart, end)
		if err != nil {
			return AggregateResult{}, err
		}
		v.OutOfReachHours = res.Video.OutOfReachHours
		v.UnratedOutOfReachHours = res.Video.UnratedOutOfReachHours
		res.Video = v
	}
	if err := tx.Commit(); err != nil {
		return AggregateResult{}, fmt.Errorf("rating: commit: %w", err)
	}
	committed = true
	return res, nil
}

// unratedVideoJobsSQL is the FROM and WHERE of the hours in [$1, $2) (column
// j.h) where some gate identity has completed, rateable video jobs (attributable, valid: what
// aggregateVideoWindowSQL would roll up, owner conflicts excluded since they
// park) but neither a video rollup nor an unresolved park: usage the rater
// never rated. Per identity, so one rated identity does not hide another.
const unratedVideoJobsSQL = `FROM (
			   SELECT date_trunc('hour', e.created_at AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' AS h,
			          e.auth_id, e.resource_id, e.model_id, e.serving_mode,
			          CASE WHEN COALESCE(e.user_id, '') <> '' THEN 'user'
			               WHEN COALESCE(e.group_id, '') <> '' THEN 'group' ELSE '' END AS owner_type,
			          COALESCE(NULLIF(e.user_id, ''), NULLIF(e.group_id, ''), '') AS owner_id
			     FROM video_billing_event e
			    WHERE e.created_at >= $1 AND e.created_at < $2
			      AND e.status = 'completed' AND e.request_count = 1
			      AND e.output_seconds >= 0 AND e.output_frames >= 0 AND e.gpu_seconds >= 0
			      AND e.output_seconds <> 'NaN'::numeric AND e.gpu_seconds <> 'NaN'::numeric
			      AND strpos(e.org_id || COALESCE(e.user_id, '') || COALESCE(e.group_id, '') || e.resource_id, '|') = 0
			      AND e.auth_id <> '' AND e.resource_id <> '' AND e.model_id <> ''
			      AND NOT (COALESCE(e.user_id, '') <> '' AND COALESCE(e.group_id, '') <> '')) j
			  WHERE NOT EXISTS (SELECT 1 FROM rated_video_usage r
			                     WHERE r.window_start = j.h AND r.auth_id = j.auth_id
			                       AND r.owner_type = j.owner_type AND r.owner_id = j.owner_id
			                       AND r.resource_id = j.resource_id AND r.model_id = j.model_id
			                       AND r.serving_mode = j.serving_mode)
			    AND NOT EXISTS (SELECT 1 FROM parked_video_usage p
			                     WHERE p.window_start = j.h AND p.resolved_at IS NULL
			                       AND p.auth_id = j.auth_id AND p.owner_type = j.owner_type
			                       AND p.owner_id = j.owner_id AND p.resource_id = j.resource_id
			                       AND p.model_id = j.model_id AND p.serving_mode = j.serving_mode)`

// unratedVideoHoursSQL counts the hours unratedVideoJobsSQL finds.
const unratedVideoHoursSQL = `(SELECT COUNT(DISTINCT j.h) ` + unratedVideoJobsSQL + `)`

// ListUnratedVideoHours implements Store.
func (s *PostgresStore) ListUnratedVideoHours(ctx context.Context, start, end time.Time) ([]time.Time, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT DISTINCT j.h `+unratedVideoJobsSQL+` ORDER BY 1`, start.UTC(), end.UTC())
	if err != nil {
		return nil, fmt.Errorf("rating: list never-rated video hours: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []time.Time
	for rows.Next() {
		var h time.Time
		if err := rows.Scan(&h); err != nil {
			return nil, fmt.Errorf("rating: scan never-rated video hour: %w", err)
		}
		out = append(out, h.UTC())
	}
	return out, rows.Err()
}

// RateVideoHour implements Store.
func (s *PostgresStore) RateVideoHour(ctx context.Context, hour time.Time) (VideoAggregateResult, error) {
	hour = hour.UTC()
	if hour.Before(VideoFloor(s.now())) {
		return VideoAggregateResult{}, fmt.Errorf("rating: video hour %s is older than the video reach (%s); it is never re-rated", hour.Format(time.RFC3339), VideoRateReach)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return VideoAggregateResult{}, fmt.Errorf("rating: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	r, err := aggregateVideoWindow(ctx, tx, hour, hour.Add(time.Hour))
	if err != nil {
		return VideoAggregateResult{}, err
	}
	if r.RollupsWritten > 0 || r.TombstonesWritten > 0 {
		// The hour's token usage may already be accepted (a pushed_hour row),
		// and token-push re-sends an hour outside its trailing window only
		// if it has none. Without this the video just rated would never reach
		// the manager. Deleting the row, in the transaction that writes the
		// rollups, makes the hour never-accepted again: token-push sends it
		// whole (the same token records, the video added) and records it
		// accepted. Its pushed_usage rows stay, so it may still be sent as an
		// empty snapshot and its held ids are kept.
		if _, err := tx.ExecContext(ctx, `DELETE FROM pushed_hour WHERE window_start = $1`, hour); err != nil {
			return VideoAggregateResult{}, fmt.Errorf("rating: mark video hour %s for re-sending: %w", hour.Format(time.RFC3339), err)
		}
	}
	if err := tx.Commit(); err != nil {
		return VideoAggregateResult{}, fmt.Errorf("rating: commit: %w", err)
	}
	return r, nil
}

// UnratedVideoHours implements Store.
func (s *PostgresStore) UnratedVideoHours(ctx context.Context, start, end time.Time) (int64, error) {
	var n int64
	if err := s.db.QueryRowContext(ctx, `SELECT `+unratedVideoHoursSQL, start.UTC(), end.UTC()).Scan(&n); err != nil {
		return 0, fmt.Errorf("rating: count never-rated video hours: %w", err)
	}
	return n, nil
}

// Parked is one unresolved parked_usage row: usage of one identity in one hour
// that is not billed because of a conflict, with the counts it holds back.
type Parked struct {
	// Kind is "token" (parked_usage) or "video" (parked_video_usage). A token
	// row carries the token counts and zero video fields; a video row the
	// reverse.
	Kind             string
	WindowStart      time.Time
	AuthID           string
	OwnerType        string
	OwnerID          string
	ResourceID       string
	ModelID          string
	ServingMode      string
	Reason           string
	EventCount       int64
	PromptTokens     int64
	CachedTokens     int64
	CompletionTokens int64
	// Video quantities. OutputSeconds and GPUSeconds are exact decimals, as
	// Postgres prints them; "" on a token row.
	OutputSeconds string
	OutputFrames  int64
	RequestCount  int64
	GPUSeconds    string
	FirstParkedAt time.Time
	LastSeenAt    time.Time
	// RawEvents is how many of the identity-hour's billing_event rows remain.
	RawEvents int64
	// RawEventsPruned: fewer raw events remain than were parked, so the pruner
	// has removed evidence (30-day horizon, no exception for parked usage; Hugo,
	// 2026-10-27). The hour is never re-aggregated; settle it by hand through
	// the manager's credit path using this row's counts.
	RawEventsPruned bool
	// SettledAt, SettledBy and SettleReason are set on a row an operator
	// settled by hand (ListSettled only; zero on an unresolved row).
	SettledAt    time.Time
	SettledBy    string
	SettleReason string
}

// Settled reports whether an operator settled the row by hand.
func (p Parked) Settled() bool { return !p.SettledAt.IsZero() }

// PrunedMarker is the operator-facing note on a parked row whose raw events
// are gone, in the -list-parked output and the per-run ERROR line.
const PrunedMarker = "raw_events: pruned — settle manually via manager credit"

// UsageLabel is the parked usage of the row, in its own kind's units.
func (p Parked) UsageLabel() string {
	if p.Kind == KindVideo {
		return fmt.Sprintf("output_seconds=%s output_frames=%d request_count=%d gpu_seconds=%s",
			p.OutputSeconds, p.OutputFrames, p.RequestCount, p.GPUSeconds)
	}
	return fmt.Sprintf("prompt=%d cached=%d completion=%d", p.PromptTokens, p.CachedTokens, p.CompletionTokens)
}

// Parked row kinds.
const (
	KindToken = "token"
	KindVideo = "video"
)

// RawEventsLabel is the RAW_EVENTS column value for a parked row.
func (p Parked) RawEventsLabel() string {
	if p.RawEventsPruned {
		return PrunedMarker
	}
	return "present"
}

// ParkedHours implements Store.
func (s *PostgresStore) ParkedHours(ctx context.Context, notBefore time.Time) ([]time.Time, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT window_start FROM parked_usage
		WHERE resolved_at IS NULL AND window_start >= $1
		UNION
		SELECT window_start FROM parked_video_usage
		WHERE resolved_at IS NULL AND window_start >= $1
		ORDER BY window_start`, notBefore.UTC())
	if err != nil {
		return nil, fmt.Errorf("rating: list parked hours: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []time.Time
	for rows.Next() {
		var h time.Time
		if err := rows.Scan(&h); err != nil {
			return nil, fmt.Errorf("rating: scan parked hour: %w", err)
		}
		out = append(out, h.UTC())
	}
	return out, rows.Err()
}

// ListParkedSQL is the operator query behind `phoebe-rater -list-parked`
// (docs/billing-reconciliation.md, "Parked usage").
//
// It lists both kinds: token rows from parked_usage and video rows from
// parked_video_usage (kind column first).
//
// raw_events is the number of billing_event rows (video_billing_event rows for
// a video row) of the parked identity-hour still present (counted like the
// aggregator counts them). When it is below
// event_count, the pruner has removed raw evidence (billing_event keeps 30 days
// by default, with no exception for parked usage: Hugo, 2026-10-27), so the
// hour can never be re-aggregated and the row is settled by hand through the
// manager's credit path. The row's counts are the remaining record.
const parkedRowsSQL = `SELECT 'token' AS kind, p.window_start, p.auth_id, p.owner_type, p.owner_id, p.resource_id, p.model_id,
       p.serving_mode, p.reason, p.event_count, p.prompt_tokens, p.cached_tokens, p.completion_tokens,
       '' AS output_seconds, 0::bigint AS output_frames, 0::bigint AS request_count, '' AS gpu_seconds,
       p.first_parked_at, p.last_seen_at, raw.n AS raw_events,
       p.settled_at, COALESCE(p.settled_by, ''), COALESCE(p.settle_reason, '')
  FROM parked_usage p
  CROSS JOIN LATERAL (
      SELECT COUNT(*)::bigint AS n
        FROM billing_event e
       WHERE COALESCE(e.event_ts, e.created_at) >= p.window_start
         AND COALESCE(e.event_ts, e.created_at) <  p.window_start + interval '1 hour'
         AND e.auth_id = p.auth_id AND e.resource_id = p.resource_id AND e.model = p.model_id
         AND e.serving_mode = p.serving_mode
         AND e.usage_found
         AND (CASE
              WHEN p.reason = 'owner_conflict'
                  THEN COALESCE(e.user_id, '') <> '' AND COALESCE(e.group_id, '') <> ''
              WHEN p.owner_type = 'user'
                  THEN e.user_id = p.owner_id AND COALESCE(e.group_id, '') = ''
              WHEN p.owner_type = 'group'
                  THEN e.group_id = p.owner_id AND COALESCE(e.user_id, '') = ''
              ELSE COALESCE(e.user_id, '') = '' AND COALESCE(e.group_id, '') = ''
              END)
  ) raw
 WHERE %[1]s
UNION ALL
SELECT 'video', v.window_start, v.auth_id, v.owner_type, v.owner_id, v.resource_id, v.model_id,
       v.serving_mode, v.reason, v.event_count, 0, 0, 0,
       v.output_seconds::text, v.output_frames, v.request_count, v.gpu_seconds::text,
       v.first_parked_at, v.last_seen_at, raw.n,
       v.settled_at, COALESCE(v.settled_by, ''), COALESCE(v.settle_reason, '')
  FROM parked_video_usage v
  CROSS JOIN LATERAL (
      SELECT COUNT(*)::bigint AS n
        FROM video_billing_event e
       WHERE e.created_at >= v.window_start
         AND e.created_at <  v.window_start + interval '1 hour'
         AND e.auth_id = v.auth_id AND e.resource_id = v.resource_id AND e.model_id = v.model_id
         AND e.serving_mode = v.serving_mode
         AND (CASE
              WHEN v.reason = 'owner_conflict'
                  THEN COALESCE(e.user_id, '') <> '' AND COALESCE(e.group_id, '') <> ''
              WHEN v.owner_type = 'user'
                  THEN e.user_id = v.owner_id AND COALESCE(e.group_id, '') = ''
              WHEN v.owner_type = 'group'
                  THEN e.group_id = v.owner_id AND COALESCE(e.user_id, '') = ''
              ELSE COALESCE(e.user_id, '') = '' AND COALESCE(e.group_id, '') = ''
              END)
  ) raw
 WHERE %[2]s
 ORDER BY 2, 3, 4, 5, 6, 7, 8, 9, 1`

// ListParkedSQL is parkedRowsSQL over the unresolved rows.
var ListParkedSQL = fmt.Sprintf(parkedRowsSQL, "p.resolved_at IS NULL", "v.resolved_at IS NULL")

// listSettledSQL is parkedRowsSQL over the rows an operator settled by hand
// (resolved, with settled_at set). Their raw_events count is shown as is.
var listSettledSQL = fmt.Sprintf(parkedRowsSQL,
	"p.resolved_at IS NOT NULL AND p.settled_at IS NOT NULL",
	"v.resolved_at IS NOT NULL AND v.settled_at IS NOT NULL")

// ListParked implements Store.
func (s *PostgresStore) ListParked(ctx context.Context) ([]Parked, error) {
	return s.listParkedRows(ctx, ListParkedSQL)
}

// ListSettled implements Store.
func (s *PostgresStore) ListSettled(ctx context.Context) ([]Parked, error) {
	return s.listParkedRows(ctx, listSettledSQL)
}

func (s *PostgresStore) listParkedRows(ctx context.Context, query string) ([]Parked, error) {
	rows, err := s.db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("rating: list parked usage: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []Parked
	for rows.Next() {
		var p Parked
		var settledAt sql.NullTime
		if err := rows.Scan(&p.Kind, &p.WindowStart, &p.AuthID, &p.OwnerType, &p.OwnerID, &p.ResourceID, &p.ModelID,
			&p.ServingMode, &p.Reason, &p.EventCount, &p.PromptTokens, &p.CachedTokens, &p.CompletionTokens,
			&p.OutputSeconds, &p.OutputFrames, &p.RequestCount, &p.GPUSeconds,
			&p.FirstParkedAt, &p.LastSeenAt, &p.RawEvents,
			&settledAt, &p.SettledBy, &p.SettleReason); err != nil {
			return nil, fmt.Errorf("rating: scan parked usage: %w", err)
		}
		p.WindowStart = p.WindowStart.UTC()
		p.RawEventsPruned = p.RawEvents < p.EventCount
		if settledAt.Valid {
			p.SettledAt = settledAt.Time.UTC()
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// ParkedKey names one parked row: its kind (KindToken or KindVideo) and its
// primary key.
type ParkedKey struct {
	Kind        string
	WindowStart time.Time
	AuthID      string
	OwnerType   string
	OwnerID     string
	ResourceID  string
	ModelID     string
	ServingMode string
	Reason      string
}

// Key returns the row's ParkedKey.
func (p Parked) Key() ParkedKey {
	return ParkedKey{Kind: p.Kind, WindowStart: p.WindowStart.UTC(), AuthID: p.AuthID, OwnerType: p.OwnerType,
		OwnerID: p.OwnerID, ResourceID: p.ResourceID, ModelID: p.ModelID, ServingMode: p.ServingMode, Reason: p.Reason}
}

// ErrParkedRowNotUnresolved: SettleParked found no unresolved row with the key
// (it was resolved or settled in the meantime, or never existed).
var ErrParkedRowNotUnresolved = errors.New("rating: no unresolved parked row with that key")

// SettleParked records that an operator settled one unresolved parked row by
// hand (Hugo, 2026-10-27). It keeps the row and, in one UPDATE, sets
// resolved_at (the row stops paging, and token-push re-sends the hour without
// the identity, as for any resolved row) with settled_at, settled_by and
// settle_reason. The caller decides whether the row may be settled; this only
// refuses a row that is not unresolved (ErrParkedRowNotUnresolved).
func (s *PostgresStore) SettleParked(ctx context.Context, k ParkedKey, by, reason string) (time.Time, error) {
	table := "parked_usage"
	switch k.Kind {
	case KindToken:
	case KindVideo:
		table = "parked_video_usage"
	default:
		return time.Time{}, fmt.Errorf("rating: unknown parked kind %q", k.Kind)
	}
	var at time.Time
	err := s.db.QueryRowContext(ctx, `UPDATE `+table+`
		   SET resolved_at = now(), settled_at = now(), settled_by = $9, settle_reason = $10
		 WHERE window_start = $1 AND auth_id = $2 AND owner_type = $3 AND owner_id = $4
		   AND resource_id = $5 AND model_id = $6 AND serving_mode = $7 AND reason = $8
		   AND resolved_at IS NULL
		RETURNING settled_at`,
		k.WindowStart.UTC(), k.AuthID, k.OwnerType, k.OwnerID, k.ResourceID, k.ModelID, k.ServingMode, k.Reason,
		by, reason).Scan(&at)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, ErrParkedRowNotUnresolved
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("rating: settle parked row: %w", err)
	}
	return at.UTC(), nil
}
