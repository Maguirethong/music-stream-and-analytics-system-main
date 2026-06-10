-- includes/sql/agg/load_agg_daily_user_activity.sql
-- Tính activity của từng user trong ngày %(target_date)s
-- Session = khoảng gap > 30 phút giữa 2 lần play được tính là phiên mới

WITH sessions AS (
    -- Đánh dấu bắt đầu phiên mới khi gap > 30 phút so với play trước
    SELECT
        ph.user_id,
        ph.played_at,
        ph.duration_played,
        ph.song_id,
        CASE
            WHEN ph.played_at - LAG(ph.played_at) OVER (
                PARTITION BY ph.user_id ORDER BY ph.played_at
            ) > INTERVAL '30 minutes'
            OR LAG(ph.played_at) OVER (
                PARTITION BY ph.user_id ORDER BY ph.played_at
            ) IS NULL
            THEN 1 ELSE 0
        END AS is_new_session
    FROM play_history ph
    WHERE ph.played_at::DATE = %(target_date)s::DATE
),
session_numbered AS (
    SELECT
        user_id, played_at, duration_played, song_id,
        SUM(is_new_session) OVER (
            PARTITION BY user_id ORDER BY played_at
        ) AS session_num
    FROM sessions
),
session_lengths AS (
    SELECT
        user_id,
        session_num,
        SUM(duration_played) AS session_length
    FROM session_numbered
    GROUP BY user_id, session_num
)
INSERT INTO dw.agg_daily_user_activity (
    date_id, user_id, plan_key,
    play_count, unique_songs, total_duration,
    session_count, avg_session_length
)
SELECT
    TO_CHAR(%(target_date)s::DATE, 'YYYYMMDD')::INTEGER  AS date_id,
    sn.user_id,
    COALESCE(u.plan, 'free')                              AS plan_key,
    COUNT(*)                                              AS play_count,
    COUNT(DISTINCT sn.song_id)                            AS unique_songs,
    SUM(sn.duration_played)                               AS total_duration,
    COUNT(DISTINCT sn.session_num)                        AS session_count,
    ROUND(AVG(sl.session_length), 2)                      AS avg_session_length
FROM session_numbered sn
JOIN users u ON u.user_id = sn.user_id
JOIN session_lengths sl
    ON sl.user_id = sn.user_id AND sl.session_num = sn.session_num
GROUP BY sn.user_id, u.plan
ON CONFLICT (date_id, user_id) DO UPDATE SET
    plan_key           = EXCLUDED.plan_key,
    play_count         = EXCLUDED.play_count,
    unique_songs       = EXCLUDED.unique_songs,
    total_duration     = EXCLUDED.total_duration,
    session_count      = EXCLUDED.session_count,
    avg_session_length = EXCLUDED.avg_session_length;
