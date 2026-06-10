-- ============================================================
-- admin/populate_admin_mart.sql
-- Populate Admin Overview mart — chạy daily
-- ============================================================

-- ── C1. admin_daily_kpi ───────────────────────────────────

INSERT INTO dw_admin.admin_daily_kpi (
    kpi_date,
    total_users, free_users, premium_users,
    new_users_today, new_users_week,
    total_songs, total_albums, total_artists,
    plays_today, plays_this_week, plays_this_month,
    revenue_this_month, refreshed_at
)
SELECT
    CURRENT_DATE,
    -- Users
    COUNT(DISTINCT u.user_id),
    COUNT(DISTINCT u.user_id) FILTER (WHERE u.plan = 'free'),
    COUNT(DISTINCT u.user_id) FILTER (WHERE u.plan = 'premium'),
    COUNT(DISTINCT u.user_id) FILTER (WHERE u.created_at::DATE = CURRENT_DATE),
    COUNT(DISTINCT u.user_id) FILTER (WHERE u.created_at::DATE >= CURRENT_DATE - 7),
    -- Content (từ OLTP)
    (SELECT COUNT(*) FROM songs  WHERE is_active = true),
    (SELECT COUNT(*) FROM albums WHERE is_active = true),
    (SELECT COUNT(*) FROM artists WHERE is_active = true),
    -- Plays từ DW
    (SELECT COUNT(*) FROM dw.fact_play fp
     JOIN dw.dim_date dd ON dd.date_id = fp.date_id
     WHERE dd.full_date = CURRENT_DATE),
    (SELECT COUNT(*) FROM dw.fact_play fp
     JOIN dw.dim_date dd ON dd.date_id = fp.date_id
     WHERE dd.full_date >= CURRENT_DATE - 7),
    (SELECT COUNT(*) FROM dw.fact_play fp
     JOIN dw.dim_date dd ON dd.date_id = fp.date_id
     WHERE TO_CHAR(dd.full_date,'YYYY-MM') = TO_CHAR(CURRENT_DATE,'YYYY-MM')),
    -- Revenue tháng này
    (SELECT COALESCE(SUM(amount), 0) FROM payments
     WHERE TO_CHAR(paid_at, 'YYYY-MM') = TO_CHAR(CURRENT_DATE, 'YYYY-MM')
       AND status = 'success'),
    NOW()
FROM users u
ON CONFLICT (kpi_date) DO UPDATE SET
    total_users         = EXCLUDED.total_users,
    free_users          = EXCLUDED.free_users,
    premium_users       = EXCLUDED.premium_users,
    new_users_today     = EXCLUDED.new_users_today,
    new_users_week      = EXCLUDED.new_users_week,
    total_songs         = EXCLUDED.total_songs,
    total_albums        = EXCLUDED.total_albums,
    total_artists       = EXCLUDED.total_artists,
    plays_today         = EXCLUDED.plays_today,
    plays_this_week     = EXCLUDED.plays_this_week,
    plays_this_month    = EXCLUDED.plays_this_month,
    revenue_this_month  = EXCLUDED.revenue_this_month,
    refreshed_at        = NOW();


-- ── C2. admin_monthly_new_users ───────────────────────────

INSERT INTO dm_admin.admin_monthly_new_users (
    year_month, new_users, new_free, new_premium, refreshed_at
)
SELECT
    TO_CHAR(created_at, 'YYYY-MM') AS year_month,
    COUNT(*)                        AS new_users,
    COUNT(*) FILTER (WHERE plan = 'free'),
    COUNT(*) FILTER (WHERE plan = 'premium'),
    NOW()
FROM users
GROUP BY TO_CHAR(created_at, 'YYYY-MM')
ON CONFLICT (year_month) DO UPDATE SET
    new_users    = EXCLUDED.new_users,
    new_free     = EXCLUDED.new_free,
    new_premium  = EXCLUDED.new_premium,
    refreshed_at = NOW();


-- ── C3. admin_monthly_plays ───────────────────────────────

INSERT INTO dm_admin.admin_monthly_plays (
    year_month, play_count, unique_listeners, total_listen_sec, refreshed_at
)
SELECT
    TO_CHAR(dd.full_date, 'YYYY-MM') AS year_month,
    COUNT(*)                          AS play_count,
    COUNT(DISTINCT fp.user_id)        AS unique_listeners,
    SUM(fp.duration_played)           AS total_listen_sec,
    NOW()
FROM dw.fact_play fp
JOIN dw.dim_date  dd ON dd.date_id = fp.date_id
GROUP BY TO_CHAR(dd.full_date, 'YYYY-MM')
ON CONFLICT (year_month) DO UPDATE SET
    play_count       = EXCLUDED.play_count,
    unique_listeners = EXCLUDED.unique_listeners,
    total_listen_sec = EXCLUDED.total_listen_sec,
    refreshed_at     = NOW();


-- ============================================================
-- ua/populate_ua_mart.sql
-- User Analytics mart — chạy daily
-- ============================================================

-- ── D1. ua_active_users (DAU/WAU/MAU) ────────────────────

INSERT INTO dm_user_analytics.ua_active_users (
    snapshot_date, dau, wau, mau, dau_mau_ratio, refreshed_at
)
SELECT
    CURRENT_DATE,
    (SELECT COUNT(DISTINCT user_id) FROM play_history
     WHERE played_at::DATE = CURRENT_DATE),
    (SELECT COUNT(DISTINCT user_id) FROM play_history
     WHERE played_at >= CURRENT_DATE - 7),
    (SELECT COUNT(DISTINCT user_id) FROM play_history
     WHERE played_at >= CURRENT_DATE - 30),
    ROUND(
        (SELECT COUNT(DISTINCT user_id) FROM play_history WHERE played_at::DATE = CURRENT_DATE)
        ::NUMERIC /
        NULLIF(
            (SELECT COUNT(DISTINCT user_id) FROM play_history WHERE played_at >= CURRENT_DATE - 30)
        , 0)
    , 4),
    NOW()
ON CONFLICT (snapshot_date) DO UPDATE SET
    dau           = EXCLUDED.dau,
    wau           = EXCLUDED.wau,
    mau           = EXCLUDED.mau,
    dau_mau_ratio = EXCLUDED.dau_mau_ratio,
    refreshed_at  = NOW();


-- ── D2. ua_plan_distribution ──────────────────────────────

INSERT INTO dm_user_analytics.ua_plan_distribution (
    snapshot_date, plan_key, user_count, pct_total, refreshed_at
)
SELECT
    CURRENT_DATE,
    plan,
    COUNT(*),
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2),
    NOW()
FROM users
WHERE is_active = true
GROUP BY plan
ON CONFLICT (snapshot_date, plan_key) DO UPDATE SET
    user_count   = EXCLUDED.user_count,
    pct_total    = EXCLUDED.pct_total,
    refreshed_at = NOW();


-- ── D3. ua_daily_active ───────────────────────────────────
-- Tính lại 30 ngày gần nhất (để bắt kịp data muộn)

DELETE FROM dm_user_analytics.ua_daily_active
WHERE activity_date >= CURRENT_DATE - 30;

INSERT INTO dm_user_analytics.ua_daily_active (
    activity_date, active_users, free_active, premium_active, refreshed_at
)
SELECT
    ph.played_at::DATE          AS activity_date,
    COUNT(DISTINCT ph.user_id)  AS active_users,
    COUNT(DISTINCT ph.user_id) FILTER (WHERE u.plan = 'free')    AS free_active,
    COUNT(DISTINCT ph.user_id) FILTER (WHERE u.plan = 'premium') AS premium_active,
    NOW()
FROM play_history ph
JOIN users u ON u.user_id = ph.user_id
WHERE ph.played_at >= CURRENT_DATE - 30
GROUP BY ph.played_at::DATE
ON CONFLICT (activity_date) DO UPDATE SET
    active_users    = EXCLUDED.active_users,
    free_active     = EXCLUDED.free_active,
    premium_active  = EXCLUDED.premium_active,
    refreshed_at    = NOW();


-- ── D4. ua_top_listeners (top 20, 30 ngày qua) ───────────

TRUNCATE dm_user_analytics.ua_top_listeners;

INSERT INTO dm_user_analytics.ua_top_listeners (
    rank, user_id, display_name, plan_key,
    plays_30d, listen_hours_30d, refreshed_at
)
SELECT
    ROW_NUMBER() OVER (ORDER BY COUNT(*) DESC) AS rank,
    ph.user_id,
    u.display_name,
    u.plan,
    COUNT(*)                                    AS plays_30d,
    ROUND(SUM(ph.duration_played) / 3600.0, 2) AS listen_hours_30d,
    NOW()
FROM play_history ph
JOIN users u ON u.user_id = ph.user_id
WHERE ph.played_at >= CURRENT_DATE - 30
GROUP BY ph.user_id, u.display_name, u.plan
ORDER BY plays_30d DESC
LIMIT 20;


-- ── D5. ua_avg_session ────────────────────────────────────

INSERT INTO dm_user_analytics.ua_avg_session (
    snapshot_date, plan_key,
    avg_session_sec, avg_sessions_per_day, refreshed_at
)
SELECT
    CURRENT_DATE,
    u.plan,
    ROUND(AVG(sess.session_length), 2)          AS avg_session_sec,
    ROUND(AVG(sess.sessions_per_day), 2)        AS avg_sessions_per_day,
    NOW()
FROM (
    -- Tính session mỗi user mỗi ngày (gap > 30 phút = phiên mới)
    SELECT
        user_id,
        play_date,
        COUNT(DISTINCT session_num)              AS sessions_per_day,
        SUM(duration_played) / NULLIF(COUNT(DISTINCT session_num), 0) AS session_length
    FROM (
        SELECT
            ph.user_id,
            ph.played_at::DATE AS play_date,
            ph.duration_played,
            SUM(is_new_session) OVER (
                PARTITION BY ph.user_id, ph.played_at::DATE
                ORDER BY ph.played_at
            ) AS session_num
        FROM (
            SELECT *,
                CASE
                    WHEN played_at - LAG(played_at) OVER (
                        PARTITION BY user_id ORDER BY played_at
                    ) > INTERVAL '30 minutes'
                    OR LAG(played_at) OVER (
                        PARTITION BY user_id ORDER BY played_at
                    ) IS NULL
                    THEN 1 ELSE 0
                END AS is_new_session
            FROM play_history
            WHERE played_at >= CURRENT_DATE - 30
        ) ph
    ) daily
    GROUP BY user_id, play_date
) sess
JOIN users u ON u.user_id = sess.user_id
GROUP BY u.plan
ON CONFLICT (snapshot_date, plan_key) DO UPDATE SET
    avg_session_sec      = EXCLUDED.avg_session_sec,
    avg_sessions_per_day = EXCLUDED.avg_sessions_per_day,
    refreshed_at         = NOW();


-- ── D6. ua_segment_stats ──────────────────────────────────

INSERT INTO dm_user_analytics.ua_segment_stats (
    snapshot_date, segment, user_count, pct_total,
    avg_plays_per_day, avg_listen_hours, refreshed_at
)
WITH base AS (
    SELECT
        u.user_id,
        COUNT(ph.play_id)                          AS total_plays,
        COUNT(DISTINCT ph.played_at::DATE)          AS active_days,
        COALESCE(SUM(ph.duration_played), 0) / 3600.0 AS total_hours,
        MAX(ph.played_at)                           AS last_played_at
    FROM users u
    LEFT JOIN play_history ph
        ON ph.user_id = u.user_id
        AND ph.played_at >= CURRENT_DATE - 30
    GROUP BY u.user_id
),
segmented AS (
    SELECT *,
        CASE
            WHEN last_played_at IS NULL
              OR last_played_at < NOW() - INTERVAL '14 days'  THEN 'churned'
            WHEN last_played_at < NOW() - INTERVAL '7 days'   THEN 'at_risk'
            WHEN total_hours / NULLIF(active_days, 0) >= 2    THEN 'heavy'
            WHEN active_days >= 20                            THEN 'regular'
            WHEN active_days >= 5                             THEN 'casual'
            ELSE 'occasional'
        END AS segment
    FROM base
)
SELECT
    CURRENT_DATE,
    segment,
    COUNT(*)                                          AS user_count,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS pct_total,
    ROUND(AVG(total_plays::NUMERIC / NULLIF(active_days, 0)), 2) AS avg_plays_per_day,
    ROUND(AVG(total_hours), 2)                        AS avg_listen_hours,
    NOW()
FROM segmented
GROUP BY segment
ON CONFLICT (snapshot_date, segment) DO UPDATE SET
    user_count         = EXCLUDED.user_count,
    pct_total          = EXCLUDED.pct_total,
    avg_plays_per_day  = EXCLUDED.avg_plays_per_day,
    avg_listen_hours   = EXCLUDED.avg_listen_hours,
    refreshed_at       = NOW();


-- ============================================================
-- revenue/populate_revenue_mart.sql
-- Revenue mart — chạy daily
-- ============================================================

-- ── E1. rev_monthly ───────────────────────────────────────

INSERT INTO dm_revenue.rev_monthly (
    year_month, plan_key,
    payment_count, total_amount, unique_payers, arpu, refreshed_at
)
SELECT
    TO_CHAR(paid_at, 'YYYY-MM')  AS year_month,
    plan                          AS plan_key,
    COUNT(*)                      AS payment_count,
    SUM(amount)                   AS total_amount,
    COUNT(DISTINCT user_id)       AS unique_payers,
    ROUND(SUM(amount) / NULLIF(COUNT(DISTINCT user_id), 0), 2) AS arpu,
    NOW()
FROM payments
WHERE status = 'success'
GROUP BY TO_CHAR(paid_at, 'YYYY-MM'), plan
ON CONFLICT (year_month, plan_key) DO UPDATE SET
    payment_count = EXCLUDED.payment_count,
    total_amount  = EXCLUDED.total_amount,
    unique_payers = EXCLUDED.unique_payers,
    arpu          = EXCLUDED.arpu,
    refreshed_at  = NOW();


-- ── E2. rev_arpu_summary ──────────────────────────────────

INSERT INTO dm_revenue.rev_arpu_summary (
    year_month, total_revenue, total_premium_users, arpu, refreshed_at
)
SELECT
    TO_CHAR(p.paid_at, 'YYYY-MM')   AS year_month,
    SUM(p.amount)                    AS total_revenue,
    COUNT(DISTINCT p.user_id)        AS total_premium_users,
    ROUND(SUM(p.amount) / NULLIF(COUNT(DISTINCT p.user_id), 0), 2) AS arpu,
    NOW()
FROM payments p
WHERE p.status = 'success'
GROUP BY TO_CHAR(p.paid_at, 'YYYY-MM')
ON CONFLICT (year_month) DO UPDATE SET
    total_revenue       = EXCLUDED.total_revenue,
    total_premium_users = EXCLUDED.total_premium_users,
    arpu                = EXCLUDED.arpu,
    refreshed_at        = NOW();
