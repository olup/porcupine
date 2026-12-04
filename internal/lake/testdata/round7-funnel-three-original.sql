WITH starts AS (
  SELECT person_id,min(event_time) AS t FROM events
  WHERE event=$start_event AND nullif(person_id,'') IS NOT NULL GROUP BY person_id
), signups AS (
  SELECT e.person_id,min(e.event_time) AS t,s.t AS start_time
  FROM events e JOIN starts s ON e.person_id=s.person_id
  WHERE e.event=$middle_event AND e.event_time>=s.t
    AND e.event_time<=s.t+INTERVAL '10 minutes'
  GROUP BY e.person_id,s.t
), conversions AS (
  SELECT DISTINCT e.person_id FROM events e JOIN signups s ON e.person_id=s.person_id
  WHERE e.event=$end_event AND e.event_time>=s.t
    AND e.event_time<=s.start_time+INTERVAL '10 minutes'
)
SELECT (SELECT count(*) FROM starts) AS entered,
       (SELECT count(*) FROM signups) AS signed_up,
       (SELECT count(*) FROM conversions) AS converted
