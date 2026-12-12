-- Where the engine resumes reading each partition after a restart.
-- Offsets live here, not in Kafka, so they commit together with engine state.
CREATE TABLE stream_offsets (
    topic       text    NOT NULL,
    partition   integer NOT NULL,
    next_offset bigint  NOT NULL,
    PRIMARY KEY (topic, partition)
);
