-- includes/sql/dim/load_dim_user.sql
-- Full refresh (upsert) — SCD Type 1: ghi đè khi plan/role thay đổi

INSERT INTO dw.dim_user (
    user_id, email, display_name, role, plan, is_active,
    country, gender, age_group, registered_date, dw_updated_at
)
SELECT
    u.user_id,
    u.email,
    u.display_name,
    u.role,
    u.plan,
    u.is_active,
    up.country,
    up.gender,
    CASE
        WHEN up.date_of_birth IS NULL THEN 'unknown'
        WHEN EXTRACT(YEAR FROM AGE(up.date_of_birth)) < 18  THEN 'under-18'
        WHEN EXTRACT(YEAR FROM AGE(up.date_of_birth)) < 25  THEN '18-24'
        WHEN EXTRACT(YEAR FROM AGE(up.date_of_birth)) < 35  THEN '25-34'
        WHEN EXTRACT(YEAR FROM AGE(up.date_of_birth)) < 45  THEN '35-44'
        WHEN EXTRACT(YEAR FROM AGE(up.date_of_birth)) < 55  THEN '45-54'
        ELSE '55+'
    END                                AS age_group,
    u.created_at::DATE                 AS registered_date,
    NOW()                              AS dw_updated_at
FROM users u
LEFT JOIN user_profiles up ON up.user_id = u.user_id
ON CONFLICT (user_id) DO UPDATE SET
    email            = EXCLUDED.email,
    display_name     = EXCLUDED.display_name,
    role             = EXCLUDED.role,
    plan             = EXCLUDED.plan,
    is_active        = EXCLUDED.is_active,
    country          = EXCLUDED.country,
    gender           = EXCLUDED.gender,
    age_group        = EXCLUDED.age_group,
    dw_updated_at    = NOW();
