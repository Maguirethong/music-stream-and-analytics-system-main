-- includes/sql/dim/load_dim_artist.sql

INSERT INTO dw.dim_artist (artist_id, name, country, is_active, dw_updated_at)
SELECT artist_id, name, country, is_active, NOW()
FROM artists
ON CONFLICT (artist_id) DO UPDATE SET
    name         = EXCLUDED.name,
    country      = EXCLUDED.country,
    is_active    = EXCLUDED.is_active,
    dw_updated_at = NOW();


-- ─────────────────────────────────────────────────────
-- includes/sql/dim/load_dim_album.sql
-- ─────────────────────────────────────────────────────

INSERT INTO dw.dim_album (album_id, title, artist_id, artist_name, release_date, total_tracks, dw_updated_at)
SELECT
    al.album_id,
    al.title,
    al.artist_id,
    a.name AS artist_name,
    al.release_date,
    al.total_tracks,
    NOW()
FROM albums al
LEFT JOIN artists a ON a.artist_id = al.artist_id
ON CONFLICT (album_id) DO UPDATE SET
    title        = EXCLUDED.title,
    artist_name  = EXCLUDED.artist_name,
    release_date = EXCLUDED.release_date,
    total_tracks = EXCLUDED.total_tracks,
    dw_updated_at = NOW();


-- ─────────────────────────────────────────────────────
-- includes/sql/dim/load_dim_genre.sql
-- ─────────────────────────────────────────────────────

INSERT INTO dw.dim_genre (genre_id, name, dw_updated_at)
SELECT genre_id, name, NOW()
FROM genres
ON CONFLICT (genre_id) DO UPDATE SET
    name          = EXCLUDED.name,
    dw_updated_at = NOW();


-- ─────────────────────────────────────────────────────
-- includes/sql/dim/load_dim_plan.sql
-- ─────────────────────────────────────────────────────

INSERT INTO dw.dim_plan (plan_key, plan_label, is_paid)
VALUES
    ('free',    'Free',    FALSE),
    ('premium', 'Premium', TRUE)
ON CONFLICT (plan_key) DO NOTHING;
