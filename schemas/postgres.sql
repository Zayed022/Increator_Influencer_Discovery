
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

CREATE TABLE creators (
    creator_id uuid PRIMARY KEY DEFAULT uuid_generate_v4(),
    primary_handle text NOT NULL,
    display_name text,
    primary_platform text NOT NULL CHECK (primary_platform IN ('instagram', 'youtube', 'tiktok', 'x')),
    country text,
    city text,
    language text,
    niches text[] DEFAULT '{}',
    audience_clusters jsonb,
    brand_safety_score double precision,
    fake_follower_risk_score double precision,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX idx_creators_country_niches
    ON creators (country, primary_platform);

CREATE INDEX idx_creators_niches_gin
    ON creators USING gin (niches);

CREATE TABLE platform_profiles (
    platform_profile_id bigserial PRIMARY KEY,
    creator_id uuid NOT NULL REFERENCES creators (creator_id) ON DELETE CASCADE,
    platform text NOT NULL CHECK (platform IN ('instagram', 'youtube', 'tiktok', 'x')),
    platform_user_id text NOT NULL,
    username text NOT NULL,
    display_name text,
    bio text,
    followers_count bigint,
    following_count bigint,
    posts_count bigint,
    avg_views numeric,
    avg_engagement_rate numeric,
    audience_geo jsonb,
    audience_gender jsonb,
    audience_age jsonb,
    last_synced_at timestamptz,
    last_content_synced_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (platform, platform_user_id)
);

CREATE INDEX idx_platform_profiles_creator_id
    ON platform_profiles (creator_id);

CREATE TABLE content_items (
    content_id bigserial PRIMARY KEY,
    creator_id uuid NOT NULL REFERENCES creators (creator_id) ON DELETE CASCADE,
    platform text NOT NULL CHECK (platform IN ('instagram', 'youtube', 'tiktok', 'x')),
    platform_content_id text NOT NULL,
    url text,
    short_caption text,
    likes bigint,
    comments bigint,
    shares bigint,
    views bigint,
    published_at timestamptz,
    embedding_vector_id text, -- key to vector index metadata if we need
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (platform, platform_content_id)
);

CREATE INDEX idx_content_items_creator_platform
    ON content_items (creator_id, platform);

CREATE TABLE identity_links (
    id bigserial PRIMARY KEY,
    source_platform_profile_id bigint NOT NULL REFERENCES platform_profiles (platform_profile_id) ON DELETE CASCADE,
    target_platform_profile_id bigint NOT NULL REFERENCES platform_profiles (platform_profile_id) ON DELETE CASCADE,
    link_type text NOT NULL,
    confidence numeric NOT NULL CHECK (confidence >= 0 AND confidence <= 1),
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX idx_identity_links_source
    ON identity_links (source_platform_profile_id);

CREATE INDEX idx_identity_links_target
    ON identity_links (target_platform_profile_id);

CREATE TABLE tenants (
    tenant_id uuid PRIMARY KEY DEFAULT uuid_generate_v4(),
    name text NOT NULL,
    plan text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE tenant_creator_overrides (
    tenant_id uuid NOT NULL REFERENCES tenants (tenant_id) ON DELETE CASCADE,
    creator_id uuid NOT NULL REFERENCES creators (creator_id) ON DELETE CASCADE,
    tags text[],
    notes text,
    custom_score numeric,
    blocked boolean DEFAULT false,
    PRIMARY KEY (tenant_id, creator_id)
);
