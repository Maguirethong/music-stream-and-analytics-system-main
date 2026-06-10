-- includes/sql/fact/load_fact_like.sql
-- Incremental load fact_like

INSERT INTO dw.fact_like (
    like_id, date_id, user_id, song_id, artist_id, genre_id, plan_key
)
SELECT
    l.like_id,
    TO_CHAR(l.liked_at, 'YYYYMMDD')::INTEGER    AS date_id,
    l.user_id,
    l.song_id,
    s.artist_id,
    s.genre_id,
    COALESCE(u.plan, 'free')                     AS plan_key
FROM likes l
JOIN songs  s ON s.song_id = l.song_id
JOIN users  u ON u.user_id = l.user_id
WHERE l.liked_at > %(watermark)s
ON CONFLICT (like_id) DO NOTHING;


-- ─────────────────────────────────────────────────────
-- includes/sql/fact/load_fact_follow.sql
-- ─────────────────────────────────────────────────────

INSERT INTO dw.fact_follow (
    follow_id, date_id, user_id, artist_id, plan_key
)
SELECT
    f.follow_id,
    TO_CHAR(f.followed_at, 'YYYYMMDD')::INTEGER  AS date_id,
    f.user_id,
    f.artist_id,
    COALESCE(u.plan, 'free')                      AS plan_key
FROM follows f
JOIN users u ON u.user_id = f.user_id
WHERE f.followed_at > %(watermark)s
ON CONFLICT (follow_id) DO NOTHING;


-- ─────────────────────────────────────────────────────
-- includes/sql/fact/load_fact_payment.sql
-- ─────────────────────────────────────────────────────

INSERT INTO dw.fact_payment (
    payment_id, date_id, user_id, plan_key,
    amount, currency, duration_days, status
)
SELECT
    p.payment_id,
    TO_CHAR(p.paid_at, 'YYYYMMDD')::INTEGER  AS date_id,
    p.user_id,
    p.plan                                    AS plan_key,
    p.amount,
    p.currency,
    p.duration_days,
    p.status
FROM payments p
WHERE p.paid_at > %(watermark)s
ON CONFLICT (payment_id) DO NOTHING;

