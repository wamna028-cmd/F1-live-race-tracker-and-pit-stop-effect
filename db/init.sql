-- PitWall schema. Executed once by the postgres image (docker-entrypoint-initdb.d).
CREATE TABLE IF NOT EXISTS batches (
    batch_id    TEXT PRIMARY KEY,
    source      TEXT NOT NULL,
    kind        TEXT NOT NULL,
    file_path   TEXT NOT NULL,
    status      TEXT NOT NULL DEFAULT 'pending'
                CHECK (status IN ('pending','processing','done','failed')),
    metadata    JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_batches_status ON batches (status);
CREATE INDEX IF NOT EXISTS idx_batches_created ON batches (created_at);

CREATE TABLE IF NOT EXISTS drivers (
    driver_number INT PRIMARY KEY,
    name_acronym  TEXT NOT NULL,
    team_name     TEXT
);

CREATE TABLE IF NOT EXISTS laps (
    session_key      INT NOT NULL,
    driver_number    INT NOT NULL,
    lap_number       INT NOT NULL,
    lap_time_s       DOUBLE PRECISION NOT NULL,
    sector1_s        DOUBLE PRECISION,
    sector2_s        DOUBLE PRECISION,
    sector3_s        DOUBLE PRECISION,
    position         INT,
    gap_to_leader_s  DOUBLE PRECISION,
    tyre_compound    TEXT,
    tyre_age         INT,
    is_fastest_lap   BOOLEAN NOT NULL DEFAULT FALSE,
    -- extra derived / source fields
    delta_to_best_s  DOUBLE PRECISION,
    is_pit_lap       BOOLEAN NOT NULL DEFAULT FALSE,
    is_pit_out_lap   BOOLEAN NOT NULL DEFAULT FALSE,
    speed_trap_kmh   DOUBLE PRECISION,
    date_start       TIMESTAMPTZ,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (session_key, driver_number, lap_number)
);
CREATE INDEX IF NOT EXISTS idx_laps_session_lap ON laps (session_key, lap_number);
CREATE INDEX IF NOT EXISTS idx_laps_session_driver ON laps (session_key, driver_number, lap_number DESC);
CREATE INDEX IF NOT EXISTS idx_laps_updated ON laps (updated_at DESC);

CREATE TABLE IF NOT EXISTS stints (
    session_key        INT NOT NULL,
    driver_number      INT NOT NULL,
    stint_number       INT NOT NULL,
    compound           TEXT,
    lap_start          INT NOT NULL,
    lap_end            INT,
    tyre_age_at_start  INT,
    PRIMARY KEY (session_key, driver_number, stint_number)
);

-- OpenF1 /position time series: a row each time a driver's race position changes
CREATE TABLE IF NOT EXISTS positions (
    session_key   INT NOT NULL,
    driver_number INT NOT NULL,
    date          TIMESTAMPTZ NOT NULL,
    position      INT NOT NULL,
    PRIMARY KEY (session_key, driver_number, date)
);

CREATE TABLE IF NOT EXISTS pit_stops (
    session_key       INT NOT NULL,
    driver_number     INT NOT NULL,
    lap_number        INT NOT NULL,
    pit_duration_s    DOUBLE PRECISION,
    position_before   INT,
    position_after    INT,
    positions_change  INT,          -- positive = positions gained
    avg_lap_before_s  DOUBLE PRECISION,
    avg_lap_after_s   DOUBLE PRECISION,
    UNIQUE (session_key, driver_number, lap_number)
);
CREATE INDEX IF NOT EXISTS idx_pit_session_lap ON pit_stops (session_key, lap_number DESC);

CREATE TABLE IF NOT EXISTS race_results (
    season        INT NOT NULL,
    round         INT NOT NULL,
    driver_number INT,
    driver_code   TEXT,
    position      INT NOT NULL,
    points        DOUBLE PRECISION,
    status        TEXT,
    laps          INT,
    PRIMARY KEY (season, round, position)
);

CREATE TABLE IF NOT EXISTS dead_letter_batches (
    id             BIGSERIAL PRIMARY KEY,
    batch_id       TEXT NOT NULL,
    error_message  TEXT,
    retry_count    INT NOT NULL,
    failed_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_dead_batch ON dead_letter_batches (batch_id);

-- raw rows that cleaning rejected (a sample of at most 20 per batch; exact per-reason counts are in Prometheus rows_rejected)
CREATE TABLE IF NOT EXISTS rejected_rows (
    id          BIGSERIAL PRIMARY KEY,
    batch_id    TEXT NOT NULL,
    kind        TEXT NOT NULL,
    reason      TEXT NOT NULL,
    raw_row     JSONB NOT NULL,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_rejected_batch ON rejected_rows (batch_id);
CREATE INDEX IF NOT EXISTS idx_rejected_reason ON rejected_rows (reason, rejected_at DESC);

-- small key/value table: replay progress, ingestor cumulative counters
CREATE TABLE IF NOT EXISTS kv_state (
    key        TEXT PRIMARY KEY,
    value      JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
