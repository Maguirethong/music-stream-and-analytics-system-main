-- ============================================================
-- api_queries.sql
-- Query mẫu cho từng trang — backend gọi trực tiếp vào dw_mart
-- ============================================================


-- ══════════════════════════════════════════════════════════
-- TRANG #19 — Thống kê cá nhân
-- ══════════════════════════════════════════════════════════

-- Tổng hợp tháng (KPI cards + % cộng đồng)
SELECT
    total_plays,
    unique_songs,
    ROUND(total_listen_sec / 3600.0, 1)  AS listen_hours,
    total_likes,
    total_playlists,
    top_genre_name,
    listen_pct_rank  -- "Bạn nghe nhiều hơn X% người dùng"
FROM dm_user.user_monthly_stats
WHERE user_id = :user_id AND year_month = :year_month;

-- Top 5 nghệ sĩ tháng này
SELECT rank, artist_name, play_count,
       ROUND(total_sec / 3600.0, 1) AS listen_hours
FROM dm_user.user_top_artists
WHERE user_id = :user_id
  AND period_type = 'month'
  AND period_value = :year_month
ORDER BY rank;

-- Top 5 bài hát tháng này
SELECT rank, song_title, artist_name, play_count
FROM dm_user.user_top_songs
WHERE user_id = :user_id
  AND period_type = 'month'
  AND period_value = :year_month
ORDER BY rank;

-- Line chart: lượt nghe theo ngày trong tháng
SELECT
    listen_date,
    play_count,
    ROUND(total_sec / 3600.0, 2) AS listen_hours
FROM dm_user.user_daily_listen
WHERE user_id = :user_id
  AND TO_CHAR(listen_date, 'YYYY-MM') = :year_month
ORDER BY listen_date;


-- ══════════════════════════════════════════════════════════
-- TRANG #23 — Admin Overview
-- ══════════════════════════════════════════════════════════

-- 4 KPI cards
SELECT
    total_users, free_users, premium_users,
    new_users_today, new_users_week,
    plays_today, plays_this_week, plays_this_month,
    revenue_this_month
FROM dm_admin.admin_daily_kpi
WHERE kpi_date = CURRENT_DATE;

-- Bảng: user mới đăng ký theo tháng (12 tháng gần nhất)
SELECT year_month, new_users, new_free, new_premium
FROM dm_admin.admin_monthly_new_users
WHERE year_month >= TO_CHAR(CURRENT_DATE - INTERVAL '11 months', 'YYYY-MM')
ORDER BY year_month;

-- Biểu đồ cột: lượt nghe theo tháng
SELECT year_month, play_count, unique_listeners
FROM dm_admin.admin_monthly_plays
WHERE year_month >= TO_CHAR(CURRENT_DATE - INTERVAL '11 months', 'YYYY-MM')
ORDER BY year_month;


-- ══════════════════════════════════════════════════════════
-- TRANG #24 — Music Analytics
-- ══════════════════════════════════════════════════════════

-- Top 10 bài hát (period_type: 'week'|'month'|'all')
SELECT rank, song_title, artist_name, genre_name,
       play_count, unique_listeners, avg_completion
FROM dm_music.music_top_songs
WHERE period_type = :period_type AND period_value = :period_value
ORDER BY rank;

-- Top 10 nghệ sĩ
SELECT rank, artist_name, play_count, unique_listeners, unique_songs
FROM dm_music.music_top_artists
WHERE period_type = :period_type AND period_value = :period_value
ORDER BY rank;

-- Pie chart: phân bố genre
SELECT genre_name, play_count, pct_total
FROM dm_music.music_genre_distribution
WHERE period_type = :period_type AND period_value = :period_value
ORDER BY play_count DESC;

-- Album ranking
SELECT rank, album_title, artist_name, play_count, unique_listeners
FROM dm_music.music_top_albums
WHERE period_type = :period_type AND period_value = :period_value
ORDER BY rank;

-- Song growth (fastest growing this week)
SELECT rank_by_growth, song_title, artist_name,
       plays_this_week, plays_last_week, growth_pct
FROM dm_music.music_song_growth
WHERE snapshot_week = :current_week
ORDER BY rank_by_growth
LIMIT 10;

-- Completion rate
SELECT song_title, artist_name, total_plays,
       avg_completion_pct, completed_plays
FROM dm_music.music_completion_rate
ORDER BY avg_completion_pct DESC
LIMIT 20;

-- Heatmap (từ dw trực tiếp — nhẹ, không cần mart riêng)
SELECT day_of_week, hour, play_count, unique_users
FROM dw.agg_hourly_dow_plays
ORDER BY day_of_week, hour;

-- YoY genre (xu hướng theo mùa)
SELECT genre_name, month_num,
       plays_current, plays_prev, yoy_growth_pct
FROM dm_music.music_yoy_genre
WHERE year_current = :year_current
ORDER BY genre_name, month_num;


-- ══════════════════════════════════════════════════════════
-- TRANG #25 — User Analytics
-- ══════════════════════════════════════════════════════════

-- DAU / WAU / MAU + stickiness
SELECT dau, wau, mau, dau_mau_ratio
FROM dm_user_analytics.ua_active_users
WHERE snapshot_date = CURRENT_DATE;

-- Donut chart: Free vs Premium
SELECT plan_key, user_count, pct_total
FROM dm_user_analytics.ua_plan_distribution
WHERE snapshot_date = CURRENT_DATE;

-- Line chart: active users theo ngày (30 ngày)
SELECT activity_date, active_users, free_active, premium_active
FROM dm_user_analytics.ua_daily_active
ORDER BY activity_date;

-- Top listeners
SELECT rank, display_name, plan_key, plays_30d, listen_hours_30d
FROM dm_user_analytics.ua_top_listeners
ORDER BY rank;

-- Avg session length theo plan
SELECT plan_key, avg_session_sec, avg_sessions_per_day
FROM dm_user_analytics.ua_avg_session
WHERE snapshot_date = CURRENT_DATE;

-- User segmentation
SELECT segment, user_count, pct_total,
       avg_plays_per_day, avg_listen_hours
FROM dm_user_analytics.ua_segment_stats
WHERE snapshot_date = CURRENT_DATE
ORDER BY user_count DESC;


-- ══════════════════════════════════════════════════════════
-- TRANG #26 — Revenue Analytics
-- ══════════════════════════════════════════════════════════

-- Biểu đồ cột: doanh thu 12 tháng gần nhất
SELECT year_month, SUM(total_amount) AS revenue, SUM(payment_count) AS payments
FROM dm_revenue.rev_monthly
WHERE year_month >= TO_CHAR(CURRENT_DATE - INTERVAL '11 months', 'YYYY-MM')
GROUP BY year_month
ORDER BY year_month;

-- Pie chart: doanh thu theo gói
SELECT plan_key, total_amount, unique_payers
FROM dm_revenue.rev_monthly
WHERE year_month = TO_CHAR(CURRENT_DATE, 'YYYY-MM');

-- ARPU theo tháng
SELECT year_month, total_revenue, total_premium_users, arpu
FROM dm_revenue.rev_arpu_summary
WHERE year_month >= TO_CHAR(CURRENT_DATE - INTERVAL '11 months', 'YYYY-MM')
ORDER BY year_month;
