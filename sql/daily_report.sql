-- Суточный отчёт (batch) по event-time.
-- Запуск:  psql -U iot -d iot -v report_date=2026-11-27 -f /sql/daily_report.sql
-- Идемпотентен: повторный запуск (например, на следующий день, чтобы подхватить самые поздние
-- события) просто перезаписывает строки за эту дату.
INSERT INTO daily_report (report_date, device_id, metric, cnt, avg_value, min_value, max_value, late_cnt, computed_at)
SELECT event_time::date,
       device_id,
       metric,
       count(*),
       avg(value),
       min(value),
       max(value),
       count(*) FILTER (WHERE late_flag),
       now()
FROM events
WHERE event_time >= :'report_date'::date
  AND event_time <  (:'report_date'::date + 1)
GROUP BY 1, 2, 3
ON CONFLICT (report_date, device_id, metric) DO UPDATE
  SET cnt         = EXCLUDED.cnt,
      avg_value   = EXCLUDED.avg_value,
      min_value   = EXCLUDED.min_value,
      max_value   = EXCLUDED.max_value,
      late_cnt    = EXCLUDED.late_cnt,
      computed_at = now();

-- Итог за день: сумма по отчёту должна совпасть с числом событий в events за эту дату.
SELECT :'report_date'::date                                        AS report_date,
       (SELECT sum(cnt) FROM daily_report WHERE report_date = :'report_date'::date) AS report_total,
       (SELECT count(*) FROM events
         WHERE event_time >= :'report_date'::date
           AND event_time <  (:'report_date'::date + 1))           AS events_total;
