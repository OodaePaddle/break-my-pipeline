-- Latest state of each page.
CREATE TABLE pages (
    page_key   text PRIMARY KEY,
    wiki       text NOT NULL,
    title      text NOT NULL,
    editor     text NOT NULL,
    comment    text NOT NULL,
    version    bigint NOT NULL,
    updated_at timestamptz NOT NULL
);

-- Every change, written in the same transaction as pages.
-- Debezium watches this table; column names follow its outbox router defaults.
CREATE SEQUENCE outbox_id_seq;
CREATE TABLE outbox (
    id            bigint PRIMARY KEY,
    event_id      text NOT NULL UNIQUE,
    aggregatetype text NOT NULL DEFAULT 'page',
    aggregateid   text NOT NULL,
    type          text NOT NULL DEFAULT 'edit',
    payload       jsonb NOT NULL
);

-- Where the Wikipedia stream was up to (Last-Event-ID).
CREATE TABLE stream_position (
    id            int PRIMARY KEY,
    last_event_id text NOT NULL
);
