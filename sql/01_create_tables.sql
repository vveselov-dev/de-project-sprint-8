CREATE TABLE IF NOT EXISTS public.subscribers_restaurants (
    id INTEGER,
    client_id VARCHAR,
    restaurant_id VARCHAR
);

CREATE TABLE IF NOT EXISTS public.subscribers_feedback (
    id SERIAL PRIMARY KEY,
    restaurant_id TEXT NOT NULL,
    adv_campaign_id TEXT NOT NULL,
    adv_campaign_content TEXT NOT NULL,
    adv_campaign_owner TEXT NOT NULL,
    adv_campaign_owner_contact TEXT NOT NULL,
    adv_campaign_datetime_start BIGINT NOT NULL,
    adv_campaign_datetime_end BIGINT NOT NULL,
    datetime_created BIGINT NOT NULL,
    client_id TEXT NOT NULL,
    trigger_datetime_created INTEGER NOT NULL,
    feedback VARCHAR
);