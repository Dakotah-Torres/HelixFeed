-- HelixFeed v2 schema. What each table is for, and which program writes it:
-- docs/v2/schema.md

-- Raw layer (written by helixfeed): every message exactly as received.
-- One partition per UTC day; `partitions` creates them ahead of time and drops
-- finished ones, so this table never needs DELETE.
CREATE TABLE raw_messages (
    day        DATE   NOT NULL,
    seq        BIGINT GENERATED ALWAYS AS IDENTITY,
    recv_ns    BIGINT NOT NULL,
    session_id BIGINT NOT NULL,
    venue      TEXT   NOT NULL,
    source     TEXT   NOT NULL CHECK (source IN ('ws', 'rest')),
    channel    TEXT,
    instrument TEXT,
    -- TEXT, not JSONB: JSONB re-encodes, and Kraken's checksum needs the original text
    payload    TEXT   COMPRESSION lz4 NOT NULL,
    PRIMARY KEY (day, seq)
) PARTITION BY RANGE (day);

-- Safety net: if a day's partition is missing, rows land here instead of the insert failing.
-- It should always be empty; `partitions` exits with an error while it isn't.
CREATE TABLE raw_messages_default PARTITION OF raw_messages DEFAULT;

-- One id per connection attempt (or REST poller start), stamped on every raw row from it.
CREATE SEQUENCE session_id_seq;

-- Integrity layer, live half (written by helixfeed): what happened to each connection.
-- Append-only.
CREATE TABLE session_events (
    session_id BIGINT NOT NULL,
    ts_ns      BIGINT NOT NULL,
    venue      TEXT   NOT NULL,
    source     TEXT   NOT NULL CHECK (source IN ('ws', 'rest')),
    channel    TEXT,
    instrument TEXT,
    event      TEXT   NOT NULL CHECK (event IN (
        'connecting', 'connected', 'subscribed', 'subscribe_error',
        'stale_timeout', 'disconnected', 'token_error', 'poll_error'
    )),
    detail     TEXT
);
CREATE INDEX session_events_venue_ts_idx ON session_events (venue, ts_ns);

-- Integrity layer, batch half (written by normalize): problems found in a closed day.
-- normalize replaces a day's rows when it re-runs that day.
CREATE TABLE integrity_findings (
    day        DATE   NOT NULL,
    venue      TEXT   NOT NULL,
    instrument TEXT,
    channel    TEXT,
    kind       TEXT   NOT NULL CHECK (kind IN (
        'trade_id_gap', 'checksum_mismatch', 'sequence_gap', 'disconnected', 'silent'
    )),
    start_ns   BIGINT NOT NULL,
    end_ns     BIGINT NOT NULL,
    detail     JSONB  NOT NULL DEFAULT '{}'
);
CREATE INDEX integrity_findings_day_venue_idx ON integrity_findings (day, venue);

-- Hand-off table (written by every batch job): one row per finished (day, venue, step).
CREATE TABLE day_status (
    day         DATE        NOT NULL,
    venue       TEXT        NOT NULL,
    step        TEXT        NOT NULL CHECK (step IN ('normalize', 'derive', 'archive')),
    status      TEXT        NOT NULL CHECK (status IN ('ok', 'failed')),
    finished_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    rows_in     BIGINT,
    rows_out    BIGINT,
    detail      TEXT,
    PRIMARY KEY (day, venue, step)
);

-- Reference data (read by normalize): how to convert each venue's symbol into base units.
CREATE TABLE instruments (
    venue         TEXT             NOT NULL,
    venue_symbol  TEXT             NOT NULL,
    instrument    TEXT             NOT NULL,
    contract_size DOUBLE PRECISION NOT NULL,
    tick_size     DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (venue, venue_symbol)
);

-- Values checked against each venue's API on 2026-12-01 (docs/v2/providers/).
INSERT INTO instruments (venue, venue_symbol, instrument, contract_size, tick_size) VALUES
    ('kraken',   'PF_XBTUSD',       'BTC-PERP', 1,    1),
    ('kraken',   'PF_ETHUSD',       'ETH-PERP', 1,    0.1),
    ('coinbase', 'BIP-20DEC30-CDE', 'BTC-PERP', 0.01, 5),
    ('coinbase', 'ETP-20DEC30-CDE', 'ETH-PERP', 0.1,  0.5);
