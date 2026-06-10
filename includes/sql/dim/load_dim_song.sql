-- includes/sql/dim/load_dim_song.sql
-- Full refresh upsert dim_song (denormalized: kèm artist_name, album_title, genre_name)

INSERT INTO dw.dim_song (
    song_id, title, artist_id, artist_name,
    album_id, album_title, genre_id, genre_name,
    duration, language, mood, release_date, is_active, dw_updated_at
)
SELECT
    s.song_id,
    s.title,
    s.artist_id,
    a.name          AS artist_name,
    s.album_id,
    al.title        AS album_title,
    s.genre_id,
    g.name          AS genre_name,
    s.duration,
    s.language,
    s.mood,
    s.release_date,
    s.is_active,
    NOW()
FROM songs s
LEFT JOIN artists a  ON a.artist_id = s.artist_id
LEFT JOIN albums  al ON al.album_id = s.album_id
LEFT JOIN genres  g  ON g.genre_id  = s.genre_id
ON CONFLICT (song_id) DO UPDATE SET
    title        = EXCLUDED.title,
    artist_name  = EXCLUDED.artist_name,
    album_title  = EXCLUDED.album_title,
    genre_name   = EXCLUDED.genre_name,
    language     = EXCLUDED.language,
    mood         = EXCLUDED.mood,
    is_active    = EXCLUDED.is_active,
    dw_updated_at = NOW();
