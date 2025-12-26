CREATE DATABASE IF NOT EXISTS raw;
CREATE DATABASE IF NOT EXISTS stg;
CREATE DATABASE IF NOT EXISTS dm;

-- RAW
CREATE TABLE raw.events (
    event_id UInt64,
    event_ts Nullable(DateTime),
    user_id UInt64,
    merchant_id UInt64,
    event_type String,
    amount String,
    updated_at DateTime
) ENGINE = MergeTree()
ORDER BY event_id;

CREATE TABLE raw.users (
    user_id UInt64,
    city String,
    created_at DateTime
) ENGINE = MergeTree()
ORDER BY user_id;

-- STG
CREATE TABLE stg.events (
    event_id UInt64,
    event_date Date,
    user_id UInt64,
    merchant_id UInt64,
    event_type String,
    amount Float64,
    updated_at DateTime
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY event_id;

-- DM
CREATE TABLE dm.daily_merchant (
    date Date,
    merchant_id UInt64,
    city String,
    opens UInt64,
    add_to_cart UInt64,
    purchases UInt64,
    revenue Float64,
    conversion Float64
) ENGINE = MergeTree()
ORDER BY (date, merchant_id);
