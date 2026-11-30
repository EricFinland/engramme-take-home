-- The whole service state. Everything below `items` is derived and can be rebuilt from it.
--
-- Work tracking is level-triggered: an item needs processing while version > applied_version,
-- a topic needs a summary rebuild while gen > built_gen. There is no separate job queue to lose
-- or duplicate, so crash recovery is "find what is behind and catch it up".

-- One row per source item, ever. Holds the newest version seen, and doubles as the tombstone
-- when the user forgets the item (forgotten = true, content erased, key kept).
CREATE TABLE IF NOT EXISTS items (
    user_id         text        NOT NULL,
    source_id       text        NOT NULL,
    item_id         text        NOT NULL,
    version         bigint      NOT NULL,          -- newest accepted version (upsert or upstream delete)
    kind            text        NOT NULL,          -- 'upsert' | 'delete'
    content         text,                          -- NULL for deletes and forgotten items
    content_hash    text,
    applied_version bigint      NOT NULL DEFAULT 0, -- version whose facts are in item_facts
    applied_hash    text,                          -- content hash behind applied_version
    forgotten       boolean     NOT NULL DEFAULT false,
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, source_id, item_id)
);
CREATE INDEX IF NOT EXISTS items_pending ON items (user_id, source_id) WHERE version > applied_version;
-- Finds another item of the user whose identical content is already applied, to reuse its facts.
CREATE INDEX IF NOT EXISTS items_by_applied_hash ON items (user_id, applied_hash) WHERE applied_hash IS NOT NULL;

-- Lineage, item -> fact. The only place lineage lives; memory lineage is read from here.
CREATE TABLE IF NOT EXISTS item_facts (
    user_id   text NOT NULL,
    source_id text NOT NULL,
    item_id   text NOT NULL,
    fact_key  text NOT NULL,
    PRIMARY KEY (user_id, source_id, item_id, fact_key)
);
CREATE INDEX IF NOT EXISTS item_facts_by_fact ON item_facts (user_id, fact_key);
CREATE INDEX IF NOT EXISTS item_facts_by_source ON item_facts (user_id, source_id);

-- One atomic memory per (user, fact_key). The row exists while at least one item_facts edge does.
CREATE TABLE IF NOT EXISTS atomics (
    user_id   text  NOT NULL,
    fact_key  text  NOT NULL,
    id        text  NOT NULL UNIQUE,
    topic     text  NOT NULL,
    text      text  NOT NULL,
    embedding bytea NOT NULL,
    PRIMARY KEY (user_id, fact_key)
);
CREATE INDEX IF NOT EXISTS atomics_by_topic ON atomics (user_id, topic);

-- One summary per (user, topic), built from exactly the facts in fact_keys.
CREATE TABLE IF NOT EXISTS summaries (
    user_id       text   NOT NULL,
    topic         text   NOT NULL,
    id            text   NOT NULL UNIQUE,
    text          text   NOT NULL,
    fact_keys     text[] NOT NULL,
    fact_set_hash text   NOT NULL,
    embedding     bytea  NOT NULL,
    PRIMARY KEY (user_id, topic)
);

-- Summary bookkeeping. gen moves whenever the topic's live fact set may have changed.
CREATE TABLE IF NOT EXISTS topics (
    user_id   text   NOT NULL,
    topic     text   NOT NULL,
    gen       bigint NOT NULL DEFAULT 1,
    built_gen bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (user_id, topic)
);
CREATE INDEX IF NOT EXISTS topics_dirty ON topics (user_id) WHERE gen > built_gen;

-- A row here hides every item of that source from reads until the user reconnects it.
CREATE TABLE IF NOT EXISTS disconnected_sources (
    user_id   text NOT NULL,
    source_id text NOT NULL,
    PRIMARY KEY (user_id, source_id)
);
