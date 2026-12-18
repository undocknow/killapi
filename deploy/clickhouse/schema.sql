CREATE DATABASE IF NOT EXISTS kb;

CREATE TABLE IF NOT EXISTS kb.kills (
    killmail_id UInt32,
    killmail_time DateTime('UTC'),
    solar_system_id UInt32,
    constellation_id UInt32,
    region_id UInt32,
    war_id UInt32,
    victim_character_id UInt64,
    victim_corporation_id UInt64,
    victim_alliance_id UInt64,
    victim_faction_id UInt32,
    victim_ship_type_id UInt32,
    victim_ship_group_id UInt32,
    victim_ship_category_id UInt32,
    damage_taken UInt32,
    attackers_count UInt16,
    npc_only UInt8,
    solo UInt8,
    fb_character_id UInt64,
    fb_corporation_id UInt64,
    fb_alliance_id UInt64,
    fb_faction_id UInt32,
    fb_ship_type_id UInt32,
    fb_weapon_type_id UInt32,
    pos_x Nullable(Float64),
    pos_y Nullable(Float64),
    pos_z Nullable(Float64),
    items_count UInt32,
    value_total Nullable(Float64),
    fmt UInt16,
    extractor_version UInt16,
    seq UInt64,
    INDEX killmail_id_idx killmail_id TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(killmail_time)
ORDER BY (killmail_time, killmail_id)
SETTINGS non_replicated_deduplication_window = 10000;

CREATE TABLE IF NOT EXISTS kb.attackers (
    killmail_id UInt32,
    killmail_time DateTime('UTC'),
    character_id UInt64,
    corporation_id UInt64,
    alliance_id UInt64,
    faction_id UInt32,
    ship_type_id UInt32,
    weapon_type_id UInt32,
    damage_done UInt32,
    final_blow UInt8,
    security_status Float32
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(killmail_time)
ORDER BY (killmail_time, killmail_id)
SETTINGS non_replicated_deduplication_window = 10000;

CREATE TABLE IF NOT EXISTS kb.items (
    killmail_id UInt32,
    killmail_time DateTime('UTC'),
    flag UInt16,
    item_type_id UInt32,
    quantity_destroyed UInt64,
    quantity_dropped UInt64,
    singleton UInt8,
    depth UInt8
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(killmail_time)
ORDER BY (killmail_time, killmail_id)
SETTINGS non_replicated_deduplication_window = 10000;

CREATE TABLE IF NOT EXISTS kb.dim_system (
    id UInt32,
    constellation_id UInt32,
    region_id UInt32,
    name String
) ENGINE = MergeTree ORDER BY id;

CREATE TABLE IF NOT EXISTS kb.dim_constellation (
    id UInt32,
    region_id UInt32,
    name String
) ENGINE = MergeTree ORDER BY id;

CREATE TABLE IF NOT EXISTS kb.dim_region (
    id UInt32,
    name String
) ENGINE = MergeTree ORDER BY id;

CREATE TABLE IF NOT EXISTS kb.dim_type (
    id UInt32,
    group_id UInt32,
    name String
) ENGINE = MergeTree ORDER BY id;

CREATE TABLE IF NOT EXISTS kb.dim_group (
    id UInt32,
    category_id UInt32,
    name String
) ENGINE = MergeTree ORDER BY id;

CREATE TABLE IF NOT EXISTS kb.dim_category (
    id UInt32,
    name String
) ENGINE = MergeTree ORDER BY id;

CREATE DICTIONARY IF NOT EXISTS kb.system_names (
    id UInt32,
    name String DEFAULT ''
)
PRIMARY KEY id
SOURCE(CLICKHOUSE(DB 'kb' TABLE 'dim_system'))
LAYOUT(HASHED())
LIFETIME(MIN 60 MAX 60);

CREATE DICTIONARY IF NOT EXISTS kb.type_names (
    id UInt32,
    name String DEFAULT ''
)
PRIMARY KEY id
SOURCE(CLICKHOUSE(DB 'kb' TABLE 'dim_type'))
LAYOUT(HASHED())
LIFETIME(MIN 60 MAX 60);
