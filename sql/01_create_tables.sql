CREATE TABLE IF NOT EXISTS public.subscribers_restaurants (
    id SERIAL4 NOT NULL,
    client_id VARCHAR NOT NULL,
    restaurant_id VARCHAR NOT NULL,
    CONSTRAINT pk_subscribers_restaurants PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS public.subscribers_feedback (
    id SERIAL4 NOT NULL,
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
    feedback VARCHAR NULL,
    CONSTRAINT subscribers_feedback_pk PRIMARY KEY (id)
);