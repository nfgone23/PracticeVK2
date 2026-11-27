-- Запуск: docker compose exec postgres psql -U iot -d iot -f /sql/verify.sql

\echo '1) Нет дублей: rows_total должно равняться ids_unique'
SELECT count(*) AS rows_total, count(DISTINCT event_id) AS ids_unique FROM events;

\echo '2) Нет потерь: устройства с дырами в seq (пусто = всё хорошо)'
SELECT device_id,
       count(*)                        AS received,
       max(seq) - min(seq) + 1         AS expected,
       (max(seq) - min(seq) + 1) - count(*) AS missing
FROM events
GROUP BY device_id
HAVING (max(seq) - min(seq) + 1) - count(*) <> 0;

\echo '3) Поздние события (задержка > порога) попали в таблицу, а не потерялись'
SELECT count(*) FILTER (WHERE late_flag) AS late_events, count(*) AS total FROM events;

\echo '4) Живой мониторинг: последние окна'
SELECT window_start, device_id, metric, cnt, round(avg_value::numeric, 2) AS avg_value
FROM live_metrics
ORDER BY window_start DESC, device_id
LIMIT 5;

\echo '5) Согласованность live и events: live_sum должна равняться events_cnt'
SELECT (SELECT sum(cnt) FROM live_metrics) AS live_sum,
       (SELECT count(*) FROM events)       AS events_cnt;
