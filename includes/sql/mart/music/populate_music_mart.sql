-- ============================================================
-- music/populate_music_mart.sql
-- Populate Music Analytics mart
-- Params: %(period_type)s, %(period_value)s, %(target_date)s
-- ============================================================

-- ── B1. music_top_songs ───────────────────────────────────

DELETE FROM dm_music.music_top_songs
WHERE period_type = %(period_type)s AND period_value = %(period_value)s;

INSERT INTO dm_music.music_top_songs (
    period_type, period_value, rank,
    song_id, song_title, artist_id, artist_name,
    genre_id, genre_name,
    play_count, unique_listeners, avg_completion, refreshed_at
)
SELECT
    %(period_type)s,
    %(period_value)s,
    ROW_NUMBER() OVER (ORDER BY COUNT(*) DESC) AS rank,
    fp.song_id,
    ds.title            AS song_title,
    fp.artist_id,
    ds.artist_name,
    fp.genre_id,
    ds.genre_name,
    COUNT(*)            AS play_count,
    COUNT(DISTINCT fp.user_id) AS unique_listeners,
    ROUND(AVG(fp.completion_rate), 2) AS avg_completion,
    NOW()
FROM dw.fact_play fp
JOIN dw.dim_date  dd ON dd.date_id = fp.date_id
JOIN dw.dim_song  ds ON ds.song_id = fp.song_id
WHERE
    CASE %(period_type)s
        WHEN 'week'  THEN TO_CHAR(dd.full_date, 'IYYY-"W"IW')
        WHEN 'month' THEN TO_CHAR(dd.full_date, 'YYYY-MM')
        ELSE 'all'
    END = %(period_value)s
GROUP BY fp.song_id, ds.title, fp.artist_id, ds.artist_name, fp.genre_id, ds.genre_name
ORDER BY play_count DESC
LIMIT 10;


-- ── B2. music_top_artists ─────────────────────────────────

DELETE FROM dm_music.music_top_artists
WHERE period_type = %(period_type)s AND period_value = %(period_value)s;

INSERT INTO dm_music.music_top_artists (
    period_type, period_value, rank,
    artist_id, artist_name,
    play_count, unique_listeners, unique_songs, refreshed_at
)
SELECT
    %(period_type)s,
    %(period_value)s,
    ROW_NUMBER() OVER (ORDER BY COUNT(*) DESC),
    fp.artist_id,
    da.name             AS artist_name,
    COUNT(*)            AS play_count,
    COUNT(DISTINCT fp.user_id)   AS unique_listeners,
    COUNT(DISTINCT fp.song_id)   AS unique_songs,
    NOW()
FROM dw.fact_play fp
JOIN dw.dim_date   dd ON dd.date_id   = fp.date_id
JOIN dw.dim_artist da ON da.artist_id = fp.artist_id
WHERE
    CASE %(period_type)s
        WHEN 'week'  THEN TO_CHAR(dd.full_date, 'IYYY-"W"IW')
        WHEN 'month' THEN TO_CHAR(dd.full_date, 'YYYY-MM')
        ELSE 'all'
    END = %(period_value)s
GROUP BY fp.artist_id, da.name
ORDER BY play_count DESC
LIMIT 10;


-- ── B3. music_genre_distribution ─────────────────────────

DELETE FROM dm_music.music_genre_distribution
WHERE period_type = %(period_type)s AND period_value = %(period_value)s;

INSERT INTO dm_music.music_genre_distribution (
    period_type, period_value,
    genre_id, genre_name, play_count, pct_total, refreshed_at
)
SELECT
    %(period_type)s,
    %(period_value)s,
    fp.genre_id,
    dg.name             AS genre_name,
    COUNT(*)            AS play_count,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS pct_total,
    NOW()
FROM dw.fact_play fp
JOIN dw.dim_date  dd ON dd.date_id  = fp.date_id
JOIN dw.dim_genre dg ON dg.genre_id = fp.genre_id
WHERE fp.genre_id IS NOT NULL
  AND CASE %(period_type)s
        WHEN 'week'  THEN TO_CHAR(dd.full_date, 'IYYY-"W"IW')
        WHEN 'month' THEN TO_CHAR(dd.full_date, 'YYYY-MM')
        ELSE 'all'
      END = %(period_value)s
GROUP BY fp.genre_id, dg.name;


-- ── B4. music_top_albums ──────────────────────────────────

DELETE FROM dm_music.music_top_albums
WHERE period_type = %(period_type)s AND period_value = %(period_value)s;

INSERT INTO dm_music.music_top_albums (
    period_type, period_value, rank,
    album_id, album_title, artist_name,
    play_count, unique_listeners, refreshed_at
)
SELECT
    %(period_type)s,
    %(period_value)s,
    ROW_NUMBER() OVER (ORDER BY COUNT(*) DESC),
    ds.album_id,
    dal.title           AS album_title,
    ds.artist_name,
    COUNT(*)            AS play_count,
    COUNT(DISTINCT fp.user_id) AS unique_listeners,
    NOW()
FROM dw.fact_play fp
JOIN dw.dim_date  dd  ON dd.date_id  = fp.date_id
JOIN dw.dim_song  ds  ON ds.song_id  = fp.song_id
JOIN dw.dim_album dal ON dal.album_id = ds.album_id
WHERE ds.album_id IS NOT NULL
  AND CASE %(period_type)s
        WHEN 'week'  THEN TO_CHAR(dd.full_date, 'IYYY-"W"IW')
        WHEN 'month' THEN TO_CHAR(dd.full_date, 'YYYY-MM')
        ELSE 'all'
      END = %(period_value)s
GROUP BY ds.album_id, dal.title, ds.artist_name
ORDER BY play_count DESC
LIMIT 20;


-- ── B5. music_song_growth (tuần này vs tuần trước) ────────
-- %(current_week)s = 'YYYY-Www', %(prev_week)s = tuần trước

DELETE FROM dm_music.music_song_growth WHERE snapshot_week = %(current_week)s;

INSERT INTO dm_music.music_song_growth (
    snapshot_week, song_id, song_title, artist_name,
    plays_this_week, plays_last_week, growth_pct, rank_by_growth, refreshed_at
)
SELECT
    %(current_week)s,
    song_id, song_title, artist_name,
    plays_this_week,
    plays_last_week,
    CASE
        WHEN plays_last_week = 0 THEN 100
        ELSE ROUND((plays_this_week - plays_last_week) * 100.0 / plays_last_week, 2)
    END AS growth_pct,
    ROW_NUMBER() OVER (
        ORDER BY (plays_this_week - plays_last_week) DESC
    ) AS rank_by_growth,
    NOW()
FROM (
    SELECT
        ds.song_id,
        ds.title        AS song_title,
        ds.artist_name,
        COUNT(*) FILTER (
            WHERE TO_CHAR(dd.full_date, 'IYYY-"W"IW') = %(current_week)s
        )               AS plays_this_week,
        COUNT(*) FILTER (
            WHERE TO_CHAR(dd.full_date, 'IYYY-"W"IW') = %(prev_week)s
        )               AS plays_last_week
    FROM dw.fact_play fp
    JOIN dw.dim_date dd ON dd.date_id = fp.date_id
    JOIN dw.dim_song  ds ON ds.song_id = fp.song_id
    WHERE TO_CHAR(dd.full_date, 'IYYY-"W"IW') IN (%(current_week)s, %(prev_week)s)
    GROUP BY ds.song_id, ds.title, ds.artist_name
    HAVING COUNT(*) FILTER (
        WHERE TO_CHAR(dd.full_date, 'IYYY-"W"IW') = %(current_week)s
    ) > 0
) t;


-- ── B6. music_completion_rate (all-time, daily refresh) ───

TRUNCATE dm_music.music_completion_rate;

INSERT INTO dm_music.music_completion_rate (
    song_id, song_title, artist_name,
    total_plays, avg_completion_pct, completed_plays, refreshed_at
)
SELECT
    fp.song_id,
    ds.title        AS song_title,
    ds.artist_name,
    COUNT(*)        AS total_plays,
    ROUND(AVG(fp.completion_rate), 2) AS avg_completion_pct,
    COUNT(*) FILTER (WHERE fp.is_completed = true) AS completed_plays,
    NOW()
FROM dw.fact_play fp
JOIN dw.dim_song ds ON ds.song_id = fp.song_id
GROUP BY fp.song_id, ds.title, ds.artist_name;


-- ── B7. music_yoy_genre ───────────────────────────────────
-- So sánh tháng này năm %(year_current)s vs năm %(year_prev)s

DELETE FROM dm_music.music_yoy_genre WHERE year_current = %(year_current)s::SMALLINT;

INSERT INTO dm_music.music_yoy_genre (
    genre_id, genre_name, month_num,
    year_current, year_prev,
    plays_current, plays_prev, yoy_growth_pct, refreshed_at
)
SELECT
    genre_id, genre_name, month_num,
    %(year_current)s::SMALLINT,
    %(year_prev)s::SMALLINT,
    plays_current,
    plays_prev,
    CASE
        WHEN plays_prev = 0 THEN 100
        ELSE ROUND((plays_current - plays_prev) * 100.0 / plays_prev, 2)
    END AS yoy_growth_pct,
    NOW()
FROM (
    SELECT
        fp.genre_id,
        dg.name         AS genre_name,
        dd.month        AS month_num,
        COUNT(*) FILTER (WHERE dd.year = %(year_current)s::SMALLINT) AS plays_current,
        COUNT(*) FILTER (WHERE dd.year = %(year_prev)s::SMALLINT)    AS plays_prev
    FROM dw.fact_play fp
    JOIN dw.dim_date  dd ON dd.date_id  = fp.date_id
    JOIN dw.dim_genre dg ON dg.genre_id = fp.genre_id
    WHERE dd.year IN (%(year_current)s::SMALLINT, %(year_prev)s::SMALLINT)
      AND fp.genre_id IS NOT NULL
    GROUP BY fp.genre_id, dg.name, dd.month
) t;
