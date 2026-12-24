-- +goose Up
CREATE TABLE candles
(
    scope           text   NOT NULL,
    event_id        text   NOT NULL,
    run_id          text   NOT NULL,
    instrument      text   NOT NULL,
    sequence_number bigint NOT NULL,
    event           jsonb  NOT NULL,
    received_order  bigint GENERATED ALWAYS AS IDENTITY,
    PRIMARY KEY (scope, event_id)
);
CREATE INDEX candles_progress ON candles (scope, received_order DESC);

CREATE TABLE recommendations
(
    scope           text  NOT NULL,
    source_event_id text  NOT NULL,
    event_id        text  NOT NULL,
    event           jsonb NOT NULL,
    published_at    timestamptz,
    PRIMARY KEY (scope, source_event_id),
    UNIQUE (scope, event_id),
    FOREIGN KEY (scope, source_event_id) REFERENCES candles (scope, event_id)
);

CREATE TABLE strategy_state
(
    scope      text  NOT NULL,
    run_id     text  NOT NULL,
    instrument text  NOT NULL,
    state      jsonb NOT NULL,
    PRIMARY KEY (scope, run_id, instrument)
);

CREATE TABLE kafka_checkpoints
(
    scope        text    NOT NULL,
    topic        text    NOT NULL,
    partition_id integer NOT NULL,
    next_offset  bigint  NOT NULL CHECK (next_offset >= 0),
    PRIMARY KEY (scope, topic, partition_id)
);

-- +goose Down
DROP TABLE kafka_checkpoints, strategy_state, recommendations, candles;
