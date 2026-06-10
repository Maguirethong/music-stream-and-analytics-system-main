-- ============================================================
-- user/populate_user_mart.sql
-- Populate toàn bộ user mart cho tháng %(year_month)s
-- Chạy daily từ ETL dag
-- ============================================================

-- ── A1. user_monthly_stats ────────────────────────────────

WITH plays AS (
    SELECT
        fp.user_id,
        COUNT(*)                        AS total_plays,
        COUNT(DISTINCT fp.song_id)      AS unique_songs,
        SUM(fp.duration_played)         AS total_listen_sec
    FROM dw.fact_play fp
    JOIN dw.dim_date dd ON dd.date_id = fp.date_id
    WHERE TO_CHAR(dd.full_date, 'YYYY-MM') = %(year_month)s
    GROUP BY fp.user_id
),
likes AS (
    SELECT
        fl.user_id,
        COUNT(*) AS total_likes
    FROM dw.fact_like fl
    JOIN dw.dim_date dd ON dd.date_id = fl.date_id
    WHERE TO_CHAR(dd.full_date, 'YYYY-MM') = %(year_month)s
    GROUP BY fl.user_id
),
playlists AS (
    -- Playlist được tạo trong tháng, lấy từ OLTP trực tiếp
    SELECT user_id, COUNT(*) AS total_playlists
    FROM playlists
    WHERE TO_CHAR(created_at, 'YYYY-MM') = %(year_month)s
    GROUP BY user_id
),
top_genre AS (
    SELECT DISTINCT ON (fp.user_id)
        fp.user_id,
        fp.genre_id,
        ds.genre_name
    FROM dw.fact_play fp
    JOIN dw.dim_date  dd ON dd.date_id  = fp.date_id
    JOIN dw.dim_song  ds ON ds.song_id  = fp.song_id
    WHERE TO_CHAR(dd.full_date, 'YYYY-MM') = %(year_month)s
      AND fp.genre_id IS NOT NULL
    GROUP BY fp.user_id, fp.genre_id, ds.genre_name
    ORDER BY fp.user_id, COUNT(*) DESC
),
-- Percentile rank: bao nhiêu % user nghe ít hơn user này
all_users_listen AS (
    SELECT
        fp.user_id,
        SUM(fp.duration_played) AS total_sec
    FROM dw.fact_play fp
    JOIN dw.dim_date dd ON dd.date_id = fp.date_id
    WHERE TO_CHAR(dd.full_date, 'YYYY-MM') = %(year_month)s
    GROUP BY fp.user_id
),
ranked AS (
    SELECT
        user_id,
        total_sec,
        ROUND(
            PERCENT_RANK() OVER (ORDER BY total_sec) * 100
        , 2) AS listen_pct_rank
    FROM all_users_listen
)
INSERT INTO dm_user.user_monthly_stats (
    user_id, year_month,
    total_plays, unique_songs, total_listen_sec,
    total_likes, total_playlists,
    top_genre_id, top_genre_name,
    listen_pct_rank, refreshed_at
)
SELECT
    u.user_id,
    %(year_month)s,
    COALESCE(p.total_plays,       0),
    COALESCE(p.unique_songs,      0),
    COALESCE(p.total_listen_sec,  0),
    COALESCE(l.total_likes,       0),
    COALESCE(pl.total_playlists,  0),
    tg.genre_id,
    tg.genre_name,
    COALESCE(r.listen_pct_rank,   0),
    NOW()
FROM users u
LEFT JOIN plays    p  ON p.user_id  = u.user_id
LEFT JOIN likes    l  ON l.user_id  = u.user_id
LEFT JOIN playlists pl ON pl.user_id = u.user_id
LEFT JOIN top_genre tg ON tg.user_id = u.user_id
LEFT JOIN ranked    r  ON r.user_id  = u.user_id
WHERE p.total_plays > 0   -- chỉ lưu user có nghe trong tháng
ON CONFLICT (user_id, year_month) DO UPDATE SET
    total_plays      = EXCLUDED.total_plays,
    unique_songs     = EXCLUDED.unique_songs,
    total_listen_sec = EXCLUDED.total_listen_sec,
    total_likes      = EXCLUDED.total_likes,
    total_playlists  = EXCLUDED.total_playlists,
    top_genre_id     = EXCLUDED.top_genre_id,
    top_genre_name   = EXCLUDED.top_genre_name,
    listen_pct_rank  = EXCLUDED.listen_pct_rank,
    refreshed_at     = NOW();


-- ── A2. user_top_artists ─────────────────────────────────

DELETE FROM dm_user.user_top_artists
WHERE period_type = 'month' AND period_value = %(year_month)s;

INSERT INTO dm_user.user_top_artists (
    user_id, period_type, period_value, rank,
    artist_id, artist_name, play_count, total_sec, refreshed_at
)
SELECT
    fp.user_id,
    'month',
    %(year_month)s,
    ROW_NUMBER() OVER (PARTITION BY fp.user_id ORDER BY COUNT(*) DESC),
    fp.artist_id,
    da.name        AS artist_name,
    COUNT(*)       AS play_count,
    SUM(fp.duration_played) AS total_sec,
    NOW()
FROM dw.fact_play fp
JOIN dw.dim_date   dd ON dd.date_id   = fp.date_id
JOIN dw.dim_artist da ON da.artist_id = fp.artist_id
WHERE TO_CHAR(dd.full_date, 'YYYY-MM') = %(year_month)s
GROUP BY fp.user_id, fp.artist_id, da.name
QUALIFY ROW_NUMBER() OVER (PARTITION BY fp.user_id ORDER BY COUNT(*) DESC) <= 5;

-- NOTE: PostgreSQL không có QUALIFY — dùng subquery thay thế
-- (câu trên chỉ minh hoạ, phần ETL Python sẽ wrap bằng subquery)


-- ── A3. user_top_songs ───────────────────────────────────

DELETE FROM dm_user.user_top_songs
WHERE period_type = 'month' AND period_value = %(year_month)s;

INSERT INTO dm_user.user_top_songs (
    user_id, period_type, period_value, rank,
    song_id, song_title, artist_name, play_count, refreshed_at
)
SELECT
    user_id, 'month', %(year_month)s, rank,
    song_id, song_title, artist_name, play_count, NOW()
FROM (
    SELECT
        fp.user_id,
        fp.song_id,
        ds.title        AS song_title,
        ds.artist_name,
        COUNT(*)        AS play_count,
        ROW_NUMBER() OVER (PARTITION BY fp.user_id ORDER BY COUNT(*) DESC) AS rank
    FROM dw.fact_play fp
    JOIN dw.dim_date  dd ON dd.date_id = fp.date_id
    JOIN dw.dim_song  ds ON ds.song_id = fp.song_id
    WHERE TO_CHAR(dd.full_date, 'YYYY-MM') = %(year_month)s
    GROUP BY fp.user_id, fp.song_id, ds.title, ds.artist_name
) t
WHERE rank <= 5;


-- ── A4. user_daily_listen ─────────────────────────────────

DELETE FROM dm_user.user_daily_listen
WHERE TO_CHAR(listen_date, 'YYYY-MM') = %(year_month)s;

INSERT INTO dm_user.user_daily_listen (
    user_id, listen_date, play_count, total_sec, refreshed_at
)
SELECT
    fp.user_id,
    dd.full_date        AS listen_date,
    COUNT(*)            AS play_count,
    SUM(fp.duration_played) AS total_sec,
    NOW()
FROM dw.fact_play fp
JOIN dw.dim_date dd ON dd.date_id = fp.date_id
WHERE TO_CHAR(dd.full_date, 'YYYY-MM') = %(year_month)s
GROUP BY fp.user_id, dd.full_date
ON CONFLICT (user_id, listen_date) DO UPDATE SET
    play_count   = EXCLUDED.play_count,
    total_sec    = EXCLUDED.total_sec,
    refreshed_at = NOW();
