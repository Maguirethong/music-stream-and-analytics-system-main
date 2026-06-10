-- includes/sql/agg/load_agg_hourly_dow.sql
-- Full rebuild heatmap giờ x ngày trong tuần (nhẹ, chạy weekly)

TRUNCATE dw.agg_hourly_dow_plays;

INSERT INTO dw.agg_hourly_dow_plays (day_of_week, hour, play_count, unique_users)
SELECT
    EXTRACT(ISODOW FROM ph.played_at)::SMALLINT  AS day_of_week,
    EXTRACT(HOUR   FROM ph.played_at)::SMALLINT  AS hour,
    COUNT(*)                                      AS play_count,
    COUNT(DISTINCT ph.user_id)                    AS unique_users
FROM play_history ph
GROUP BY 1, 2;


-- ─────────────────────────────────────────────────────
-- includes/sql/agg/load_agg_monthly_genre.sql
-- Tính cho tháng %(year_month)s  (VD: '2025-03')
-- ─────────────────────────────────────────────────────

INSERT INTO dw.agg_monthly_genre_plays (
    year_month, genre_id, genre_name, play_count, unique_users
)
SELECT
    TO_CHAR(ph.played_at, 'YYYY-MM')    AS year_month,
    s.genre_id,
    g.name                              AS genre_name,
    COUNT(*)                            AS play_count,
    COUNT(DISTINCT ph.user_id)          AS unique_users
FROM play_history ph
JOIN songs  s ON s.song_id  = ph.song_id
JOIN genres g ON g.genre_id = s.genre_id
WHERE TO_CHAR(ph.played_at, 'YYYY-MM') = %(year_month)s
  AND s.genre_id IS NOT NULL
GROUP BY 1, 2, 3
ON CONFLICT (year_month, genre_id) DO UPDATE SET
    play_count   = EXCLUDED.play_count,
    unique_users = EXCLUDED.unique_users;


-- ─────────────────────────────────────────────────────
-- includes/sql/agg/load_agg_monthly_revenue.sql
-- ─────────────────────────────────────────────────────

INSERT INTO dw.agg_monthly_revenue (
    year_month, plan_key, payment_count, total_amount, unique_users
)
SELECT
    TO_CHAR(p.paid_at, 'YYYY-MM')   AS year_month,
    p.plan                           AS plan_key,
    COUNT(*)                         AS payment_count,
    SUM(p.amount)                    AS total_amount,
    COUNT(DISTINCT p.user_id)        AS unique_users
FROM payments p
WHERE TO_CHAR(p.paid_at, 'YYYY-MM') = %(year_month)s
  AND p.status = 'success'
GROUP BY 1, 2
ON CONFLICT (year_month, plan_key) DO UPDATE SET
    payment_count = EXCLUDED.payment_count,
    total_amount  = EXCLUDED.total_amount,
    unique_users  = EXCLUDED.unique_users;


-- ─────────────────────────────────────────────────────
-- includes/sql/agg/load_agg_user_segment.sql
-- Snapshot user segment hôm nay theo hành vi 30 ngày gần nhất
-- ─────────────────────────────────────────────────────

WITH user_stats AS (
    SELECT
        u.user_id,
        COUNT(DISTINCT ph.play_id)                         AS total_plays,
        COUNT(DISTINCT ph.played_at::DATE)                 AS active_days,
        COALESCE(SUM(ph.duration_played), 0) / 3600.0     AS total_hours_per_day,
        MAX(ph.played_at)                                  AS last_played_at
    FROM users u
    LEFT JOIN play_history ph
        ON ph.user_id = u.user_id
        AND ph.played_at >= NOW() - INTERVAL '30 days'
    GROUP BY u.user_id
),
segmented AS (
    SELECT
        user_id,
        CASE
            WHEN last_played_at IS NULL
              OR last_played_at < NOW() - INTERVAL '14 days'   THEN 'churned'
            WHEN last_played_at < NOW() - INTERVAL '7 days'    THEN 'at_risk'
            WHEN total_hours_per_day / NULLIF(active_days, 0) >= 2
                                                               THEN 'heavy'
            WHEN active_days >= 20                             THEN 'regular'
            WHEN active_days >= 5                              THEN 'casual'
            ELSE 'occasional'
        END AS segment
    FROM user_stats
)
INSERT INTO dw.agg_daily_user_segment (snapshot_date, segment, user_count, pct_total)
SELECT
    CURRENT_DATE                             AS snapshot_date,
    segment,
    COUNT(*)                                 AS user_count,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS pct_total
FROM segmented
GROUP BY segment
ON CONFLICT (snapshot_date, segment) DO UPDATE SET
    user_count = EXCLUDED.user_count,
    pct_total  = EXCLUDED.pct_total;
