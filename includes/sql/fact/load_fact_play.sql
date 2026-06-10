-- includes/sql/fact/load_fact_play.sql
-- Incremental: chỉ load play_history mới hơn watermark
-- %(watermark)s được truyền từ Python (datetime string)

INSERT INTO dw.fact_play (
    play_id, date_id, time_id,
    user_id, song_id, artist_id, album_id, genre_id,
    plan_key,
    duration_played, song_duration, completion_rate,
    is_completed, is_skipped, source, device_type
)
SELECT
    ph.play_id,
    TO_CHAR(ph.played_at, 'YYYYMMDD')::INTEGER          AS date_id,
    EXTRACT(HOUR FROM ph.played_at)::SMALLINT            AS time_id,
    ph.user_id,
    ph.song_id,
    s.artist_id,
    s.album_id,
    s.genre_id,
    COALESCE(u.plan, 'free')                             AS plan_key,
    ph.duration_played,
    s.duration                                           AS song_duration,
    CASE
        WHEN s.duration > 0
        THEN ROUND((ph.duration_played::NUMERIC / s.duration) * 100, 2)
        ELSE 0
    END                                                  AS completion_rate,
    ph.is_completed,
    ph.is_skipped,
    ph.source,
    ph.device_type
FROM play_history ph
JOIN songs   s ON s.song_id = ph.song_id
JOIN users   u ON u.user_id = ph.user_id
WHERE ph.played_at > %(watermark)s
ON CONFLICT (play_id) DO NOTHING;
