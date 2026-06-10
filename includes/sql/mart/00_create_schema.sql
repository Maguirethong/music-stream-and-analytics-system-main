-- ============================================================
-- 00_create_schema.sql
-- Tạo schema dw_mart và toàn bộ bảng data mart
-- Chạy 1 lần khi khởi tạo hệ thống
-- ============================================================

CREATE SCHEMA IF NOT EXISTS dw_mart;

-- ============================================================
-- A. USER MART  (phục vụ trang thống kê cá nhân #19)
-- ============================================================

-- A1. Thống kê tổng hợp theo tháng của từng user
--     → Dùng cho: tổng giờ nghe, unique songs, likes, playlists,
--                 top artists, top songs, top genre, line chart theo ngày,
--                 so sánh với cộng đồng
CREATE TABLE dw_mart.user_monthly_stats (
    user_id             INTEGER     NOT NULL,
    year_month          CHAR(7)     NOT NULL,   -- 'YYYY-MM'
    -- Số liệu tổng
    total_plays         INTEGER     DEFAULT 0,
    unique_songs        INTEGER     DEFAULT 0,
    total_listen_sec    BIGINT      DEFAULT 0,  -- giây → FE chia 3600 ra giờ
    total_likes         INTEGER     DEFAULT 0,
    total_playlists     INTEGER     DEFAULT 0,
    -- Top genre (lưu thẳng để tránh join thêm)
    top_genre_id        INTEGER,
    top_genre_name      VARCHAR(100),
    -- Percentile so với cộng đồng (0-100)
    -- "Bạn nghe nhiều hơn X% người dùng tháng này"
    listen_pct_rank     NUMERIC(5,2) DEFAULT 0,
    -- Metadata
    refreshed_at        TIMESTAMP   DEFAULT NOW(),
    PRIMARY KEY (user_id, year_month)
);

-- A2. Top 5 nghệ sĩ của user theo tháng / năm
CREATE TABLE dw_mart.user_top_artists (
    user_id         INTEGER     NOT NULL,
    period_type     VARCHAR(10) NOT NULL,  -- 'month' | 'year'
    period_value    VARCHAR(7)  NOT NULL,  -- 'YYYY-MM' hoặc 'YYYY'
    rank            SMALLINT    NOT NULL,  -- 1..5
    artist_id       INTEGER     NOT NULL,
    artist_name     VARCHAR(255),
    play_count      INTEGER     DEFAULT 0,
    total_sec       BIGINT      DEFAULT 0,
    refreshed_at    TIMESTAMP   DEFAULT NOW(),
    PRIMARY KEY (user_id, period_type, period_value, rank)
);

-- A3. Top 5 bài hát của user theo tháng / năm
CREATE TABLE dw_mart.user_top_songs (
    user_id         INTEGER     NOT NULL,
    period_type     VARCHAR(10) NOT NULL,
    period_value    VARCHAR(7)  NOT NULL,
    rank            SMALLINT    NOT NULL,
    song_id         INTEGER     NOT NULL,
    song_title      VARCHAR(255),
    artist_name     VARCHAR(255),
    play_count      INTEGER     DEFAULT 0,
    refreshed_at    TIMESTAMP   DEFAULT NOW(),
    PRIMARY KEY (user_id, period_type, period_value, rank)
);

-- A4. Lượt nghe theo từng ngày trong tháng (cho line chart)
CREATE TABLE dw_mart.user_daily_listen (
    user_id         INTEGER     NOT NULL,
    listen_date     DATE        NOT NULL,
    play_count      INTEGER     DEFAULT 0,
    total_sec       INTEGER     DEFAULT 0,
    refreshed_at    TIMESTAMP   DEFAULT NOW(),
    PRIMARY KEY (user_id, listen_date)
);

-- ============================================================
-- B. MUSIC MART  (phục vụ trang Music Analytics #24)
-- ============================================================

-- B1. Top bài hát theo tuần / tháng / all-time  (có bộ lọc)
CREATE TABLE dw_mart.music_top_songs (
    period_type     VARCHAR(10) NOT NULL,   -- 'week' | 'month' | 'all'
    period_value    VARCHAR(10) NOT NULL,   -- 'YYYY-Www' | 'YYYY-MM' | 'all'
    rank            SMALLINT    NOT NULL,
    song_id         INTEGER     NOT NULL,
    song_title      VARCHAR(255),
    artist_id       INTEGER,
    artist_name     VARCHAR(255),
    genre_id        INTEGER,
    genre_name      VARCHAR(100),
    play_count      INTEGER     DEFAULT 0,
    unique_listeners INTEGER    DEFAULT 0,
    avg_completion  NUMERIC(5,2) DEFAULT 0,
    refreshed_at    TIMESTAMP   DEFAULT NOW(),
    PRIMARY KEY (period_type, period_value, rank)
);

-- B2. Top nghệ sĩ được nghe nhiều nhất
CREATE TABLE dw_mart.music_top_artists (
    period_type     VARCHAR(10) NOT NULL,
    period_value    VARCHAR(10) NOT NULL,
    rank            SMALLINT    NOT NULL,
    artist_id       INTEGER     NOT NULL,
    artist_name     VARCHAR(255),
    play_count      INTEGER     DEFAULT 0,
    unique_listeners INTEGER    DEFAULT 0,
    unique_songs    INTEGER     DEFAULT 0,
    refreshed_at    TIMESTAMP   DEFAULT NOW(),
    PRIMARY KEY (period_type, period_value, rank)
);

-- B3. Phân bố lượt nghe theo thể loại (cho pie chart)
CREATE TABLE dw_mart.music_genre_distribution (
    period_type     VARCHAR(10) NOT NULL,
    period_value    VARCHAR(10) NOT NULL,
    genre_id        INTEGER     NOT NULL,
    genre_name      VARCHAR(100),
    play_count      INTEGER     DEFAULT 0,
    pct_total       NUMERIC(5,2) DEFAULT 0,  -- % trong kỳ đó
    refreshed_at    TIMESTAMP   DEFAULT NOW(),
    PRIMARY KEY (period_type, period_value, genre_id)
);

-- B4. Xếp hạng album nghe nhiều nhất
CREATE TABLE dw_mart.music_top_albums (
    period_type     VARCHAR(10) NOT NULL,
    period_value    VARCHAR(10) NOT NULL,
    rank            SMALLINT    NOT NULL,
    album_id        INTEGER     NOT NULL,
    album_title     VARCHAR(255),
    artist_name     VARCHAR(255),
    play_count      INTEGER     DEFAULT 0,
    unique_listeners INTEGER    DEFAULT 0,
    refreshed_at    TIMESTAMP   DEFAULT NOW(),
    PRIMARY KEY (period_type, period_value, rank)
);

-- B5. Tốc độ tăng trưởng bài hát (tuần này vs tuần trước)
CREATE TABLE dw_mart.music_song_growth (
    snapshot_week       CHAR(8)     NOT NULL,   -- 'YYYY-Www'
    song_id             INTEGER     NOT NULL,
    song_title          VARCHAR(255),
    artist_name         VARCHAR(255),
    plays_this_week     INTEGER     DEFAULT 0,
    plays_last_week     INTEGER     DEFAULT 0,
    growth_pct          NUMERIC(8,2) DEFAULT 0, -- ((this-last)/last)*100
    rank_by_growth      SMALLINT,
    refreshed_at        TIMESTAMP   DEFAULT NOW(),
    PRIMARY KEY (snapshot_week, song_id)
);

-- B6. Completion rate từng bài (all-time, cập nhật daily)
CREATE TABLE dw_mart.music_completion_rate (
    song_id             INTEGER     PRIMARY KEY,
    song_title          VARCHAR(255),
    artist_name         VARCHAR(255),
    total_plays         INTEGER     DEFAULT 0,
    avg_completion_pct  NUMERIC(5,2) DEFAULT 0,
    completed_plays     INTEGER     DEFAULT 0,  -- is_completed = true
    refreshed_at        TIMESTAMP   DEFAULT NOW()
);

-- B7. So sánh YoY theo tháng x genre (xu hướng theo mùa)
CREATE TABLE dw_mart.music_yoy_genre (
    genre_id            INTEGER     NOT NULL,
    genre_name          VARCHAR(100),
    month_num           SMALLINT    NOT NULL,   -- 1..12
    year_current        SMALLINT    NOT NULL,
    year_prev           SMALLINT    NOT NULL,
    plays_current       INTEGER     DEFAULT 0,
    plays_prev          INTEGER     DEFAULT 0,
    yoy_growth_pct      NUMERIC(8,2) DEFAULT 0,
    refreshed_at        TIMESTAMP   DEFAULT NOW(),
    PRIMARY KEY (genre_id, month_num, year_current)
);

-- B8. Heatmap nghe nhạc theo giờ x ngày trong tuần
--     (đã có trong dw.agg_hourly_dow_plays, mart chỉ cần view — xem phần ETL)

-- ============================================================
-- C. ADMIN OVERVIEW MART  (#23)
-- ============================================================

-- C1. KPI snapshot hàng ngày (cho 4 KPI cards + biểu đồ cột lượt nghe)
CREATE TABLE dw_mart.admin_daily_kpi (
    kpi_date            DATE        PRIMARY KEY,
    -- Users
    total_users         INTEGER     DEFAULT 0,
    free_users          INTEGER     DEFAULT 0,
    premium_users       INTEGER     DEFAULT 0,
    new_users_today     INTEGER     DEFAULT 0,
    new_users_week      INTEGER     DEFAULT 0,
    -- Content
    total_songs         INTEGER     DEFAULT 0,
    total_albums        INTEGER     DEFAULT 0,
    total_artists       INTEGER     DEFAULT 0,
    -- Plays
    plays_today         INTEGER     DEFAULT 0,
    plays_this_week     INTEGER     DEFAULT 0,
    plays_this_month    INTEGER     DEFAULT 0,
    -- Revenue
    revenue_this_month  NUMERIC(12,2) DEFAULT 0,
    refreshed_at        TIMESTAMP   DEFAULT NOW()
);

-- C2. User mới đăng ký theo tháng (cho bảng trong Overview)
CREATE TABLE dw_mart.admin_monthly_new_users (
    year_month          CHAR(7)     PRIMARY KEY,
    new_users           INTEGER     DEFAULT 0,
    new_free            INTEGER     DEFAULT 0,
    new_premium         INTEGER     DEFAULT 0,
    refreshed_at        TIMESTAMP   DEFAULT NOW()
);

-- C3. Lượt nghe theo tháng (cho biểu đồ cột)
CREATE TABLE dw_mart.admin_monthly_plays (
    year_month          CHAR(7)     PRIMARY KEY,
    play_count          INTEGER     DEFAULT 0,
    unique_listeners    INTEGER     DEFAULT 0,
    total_listen_sec    BIGINT      DEFAULT 0,
    refreshed_at        TIMESTAMP   DEFAULT NOW()
);

-- ============================================================
-- D. USER ANALYTICS MART  (#25)
-- ============================================================

-- D1. DAU / WAU / MAU snapshot hàng ngày
CREATE TABLE dw_mart.ua_active_users (
    snapshot_date       DATE        PRIMARY KEY,
    dau                 INTEGER     DEFAULT 0,  -- active hôm đó
    wau                 INTEGER     DEFAULT 0,  -- active trong 7 ngày qua
    mau                 INTEGER     DEFAULT 0,  -- active trong 30 ngày qua
    dau_mau_ratio       NUMERIC(5,4) DEFAULT 0, -- stickiness = DAU/MAU
    refreshed_at        TIMESTAMP   DEFAULT NOW()
);

-- D2. Tỷ lệ Free vs Premium theo ngày (cho donut chart)
CREATE TABLE dw_mart.ua_plan_distribution (
    snapshot_date       DATE        NOT NULL,
    plan_key            VARCHAR(20) NOT NULL,
    user_count          INTEGER     DEFAULT 0,
    pct_total           NUMERIC(5,2) DEFAULT 0,
    refreshed_at        TIMESTAMP   DEFAULT NOW(),
    PRIMARY KEY (snapshot_date, plan_key)
);

-- D3. User active theo ngày (cho line chart)
CREATE TABLE dw_mart.ua_daily_active (
    activity_date       DATE        PRIMARY KEY,
    active_users        INTEGER     DEFAULT 0,
    free_active         INTEGER     DEFAULT 0,
    premium_active      INTEGER     DEFAULT 0,
    refreshed_at        TIMESTAMP   DEFAULT NOW()
);

-- D4. Top user nghe nhiều nhất (top 20, refresh daily)
CREATE TABLE dw_mart.ua_top_listeners (
    rank                SMALLINT    PRIMARY KEY,
    user_id             INTEGER     NOT NULL,
    display_name        VARCHAR(100),
    plan_key            VARCHAR(20),
    plays_30d           INTEGER     DEFAULT 0,
    listen_hours_30d    NUMERIC(8,2) DEFAULT 0,
    refreshed_at        TIMESTAMP   DEFAULT NOW()
);

-- D5. Average session length theo nhóm plan
CREATE TABLE dw_mart.ua_avg_session (
    snapshot_date       DATE        NOT NULL,
    plan_key            VARCHAR(20) NOT NULL,
    avg_session_sec     NUMERIC(10,2) DEFAULT 0,
    avg_sessions_per_day NUMERIC(6,2) DEFAULT 0,
    refreshed_at        TIMESTAMP   DEFAULT NOW(),
    PRIMARY KEY (snapshot_date, plan_key)
);

-- D6. User segmentation snapshot
--     (đã có dw.agg_daily_user_segment, mart add thêm avg stats per segment)
CREATE TABLE dw_mart.ua_segment_stats (
    snapshot_date       DATE        NOT NULL,
    segment             VARCHAR(50) NOT NULL,
    user_count          INTEGER     DEFAULT 0,
    pct_total           NUMERIC(5,2) DEFAULT 0,
    avg_plays_per_day   NUMERIC(6,2) DEFAULT 0,
    avg_listen_hours    NUMERIC(6,2) DEFAULT 0,
    refreshed_at        TIMESTAMP   DEFAULT NOW(),
    PRIMARY KEY (snapshot_date, segment)
);

-- ============================================================
-- E. REVENUE MART  (#26)
-- ============================================================

-- E1. Doanh thu theo tháng (12 tháng gần nhất, cho biểu đồ cột)
CREATE TABLE dw_mart.rev_monthly (
    year_month          CHAR(7)     NOT NULL,
    plan_key            VARCHAR(20) NOT NULL,
    payment_count       INTEGER     DEFAULT 0,
    total_amount        NUMERIC(12,2) DEFAULT 0,
    unique_payers       INTEGER     DEFAULT 0,
    arpu                NUMERIC(10,2) DEFAULT 0,  -- total_amount / unique_payers
    refreshed_at        TIMESTAMP   DEFAULT NOW(),
    PRIMARY KEY (year_month, plan_key)
);

-- E2. ARPU tổng hợp theo tháng (tất cả plan gộp lại)
CREATE TABLE dw_mart.rev_arpu_summary (
    year_month          CHAR(7)     PRIMARY KEY,
    total_revenue       NUMERIC(12,2) DEFAULT 0,
    total_premium_users INTEGER     DEFAULT 0,
    arpu                NUMERIC(10,2) DEFAULT 0,
    refreshed_at        TIMESTAMP   DEFAULT NOW()
);

-- ============================================================
-- Indexes hỗ trợ query nhanh từ API
-- ============================================================

CREATE INDEX ON dw_mart.user_monthly_stats (user_id, year_month);
CREATE INDEX ON dw_mart.user_top_artists   (user_id, period_type, period_value);
CREATE INDEX ON dw_mart.user_top_songs     (user_id, period_type, period_value);
CREATE INDEX ON dw_mart.user_daily_listen  (user_id, listen_date);

CREATE INDEX ON dw_mart.music_top_songs    (period_type, period_value);
CREATE INDEX ON dw_mart.music_song_growth  (snapshot_week, rank_by_growth);
CREATE INDEX ON dw_mart.music_yoy_genre    (genre_id, month_num);

CREATE INDEX ON dw_mart.admin_daily_kpi    (kpi_date);
CREATE INDEX ON dw_mart.ua_active_users    (snapshot_date);
CREATE INDEX ON dw_mart.ua_daily_active    (activity_date);
CREATE INDEX ON dw_mart.rev_monthly        (year_month);
