-- Tables of the clean layer (DATA_SPEC section 5). Safe to run on every start.

CREATE TABLE IF NOT EXISTS model_prices (
    model        VARCHAR PRIMARY KEY,
    input_price  DOUBLE NOT NULL,   -- USD per 1 million prompt tokens
    output_price DOUBLE NOT NULL    -- USD per 1 million completion tokens
);

-- One row per valid call. The primary key makes a duplicate trace_id impossible.
CREATE TABLE IF NOT EXISTS clean_traces (
    trace_id          VARCHAR PRIMARY KEY,
    ts                TIMESTAMPTZ NOT NULL,
    source            VARCHAR NOT NULL,
    feature           VARCHAR NOT NULL,
    model             VARCHAR NOT NULL,
    prompt_tokens     BIGINT NOT NULL,
    completion_tokens BIGINT NOT NULL,
    latency_ms        DOUBLE NOT NULL,
    status            VARCHAR NOT NULL,
    error_type        VARCHAR,
    quality_score     DOUBLE,
    cost_usd          DOUBLE NOT NULL,   -- fixed at load time, from the prices of that moment
    source_file       VARCHAR NOT NULL,  -- path inside raw/, e.g. dt=2026-11-01/part-...-1-main.parquet
    ingested_at       TIMESTAMPTZ NOT NULL
);

-- One row per bad row, kept exactly as it arrived, with the reason.
CREATE TABLE IF NOT EXISTS quarantine (
    trace_id          VARCHAR,
    ts                TIMESTAMPTZ,
    source            VARCHAR,
    feature           VARCHAR,
    model             VARCHAR,
    prompt_tokens     BIGINT,
    completion_tokens BIGINT,
    latency_ms        DOUBLE,
    status            VARCHAR,
    error_type        VARCHAR,
    quality_score     DOUBLE,
    reason            VARCHAR NOT NULL,
    source_file       VARCHAR NOT NULL,
    row_number        BIGINT NOT NULL,   -- position in the raw file, starting at 0
    ingested_at       TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (source_file, row_number)
);

-- One row per loaded file.
CREATE TABLE IF NOT EXISTS ingest_manifest (
    source_file      VARCHAR PRIMARY KEY,
    file_hash        VARCHAR NOT NULL,   -- SHA-256 of the file's bytes
    rows_raw         BIGINT NOT NULL,
    rows_clean       BIGINT NOT NULL,
    rows_quarantined BIGINT NOT NULL,
    rows_duplicate   BIGINT NOT NULL,
    ingested_at      TIMESTAMPTZ NOT NULL
);
