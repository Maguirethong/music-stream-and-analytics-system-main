-- includes/sql/agg/load_agg_daily_song_plays.sql
-- Tính lại toàn bộ ngày hôm qua (idempotent upsert)
-- %(target_date)s = 'YYYY-MM-DD' của ngày cần tính (thường là hôm qua)

INSERT INTO dw.agg_daily_song_plays (
    date_id, song_id, artist_id, genre_id,
    play_count, unique_users, total_duration, avg_completion
)
SELECT
    fp.date_id,
    fp.song_id,
    fp.artist_id,
    fp.genre_id,
    COUNT(*)                                    AS play_count,
    COUNT(DISTINCT fp.user_id)                  AS unique_users,
    SUM(fp.duration_played)                     AS total_duration,
    ROUND(AVG(fp.completion_rate), 2)           AS avg_completion
FROM dw.fact_play fp
JOIN dw.dim_date dd ON dd.date_id = fp.date_id
WHERE dd.full_date = %(target_date)s::DATE
GROUP BY fp.date_id, fp.song_id, fp.artist_id, fp.genre_id
ON CONFLICT (date_id, song_id) DO UPDATE SET
    play_count     = EXCLUDED.play_count,
    unique_users   = EXCLUDED.unique_users,
    total_duration = EXCLUDED.total_duration,
    avg_completion = EXCLUDED.avg_completion;
