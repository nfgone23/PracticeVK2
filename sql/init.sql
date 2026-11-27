-- Сырые события после дедупликации. PRIMARY KEY по event_id — последний рубеж против дублей.
CREATE TABLE IF NOT EXISTS events (
    event_id    text PRIMARY KEY,
    device_id   text             NOT NULL,
    metric      text,
    value       double precision NOT NULL,
    seq         bigint           NOT NULL,
    event_time  timestamp        NOT NULL,           -- event-time: когда событие произошло
    ingest_time timestamp        NOT NULL,           -- processing-time: когда попало в Kafka
    late_flag   boolean          NOT NULL DEFAULT false, -- задержка ingest - event > порога
    loaded_at   timestamp        NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS events_event_time_idx ON events (event_time);
CREATE INDEX IF NOT EXISTS events_device_seq_idx ON events (device_id, seq);

-- Живой мониторинг: 1-минутные окна по event_time.
CREATE TABLE IF NOT EXISTS live_metrics (
    window_start timestamp        NOT NULL,
    device_id    text             NOT NULL,
    metric       text             NOT NULL,
    cnt          bigint           NOT NULL,
    avg_value    double precision,
    max_value    double precision,
    updated_at   timestamp        NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, device_id, metric)
);

-- Суточный отчёт (batch). UPSERT -> перезапуск за любой день безопасен.
CREATE TABLE IF NOT EXISTS daily_report (
    report_date date             NOT NULL,
    device_id   text             NOT NULL,
    metric      text             NOT NULL,
    cnt         bigint           NOT NULL,
    avg_value   double precision,
    min_value   double precision,
    max_value   double precision,
    late_cnt    bigint           NOT NULL,
    computed_at timestamp        NOT NULL DEFAULT now(),
    PRIMARY KEY (report_date, device_id, metric)
);
