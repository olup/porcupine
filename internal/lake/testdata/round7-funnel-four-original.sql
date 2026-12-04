WITH starts AS (
  SELECT person_id,min(event_time) AS t FROM events
  WHERE event=$start_event AND nullif(person_id,'') IS NOT NULL GROUP BY person_id
), signups AS (
  SELECT e.person_id,min(e.event_time) AS t,s.t AS start_time
  FROM events e JOIN starts s ON e.person_id=s.person_id
  WHERE e.event=$middle_event AND e.event_time>=s.t
    AND e.event_time<=s.t+INTERVAL '10 minutes'
  GROUP BY e.person_id,s.t
), checkouts AS (
  SELECT e.person_id,min(e.event_time) AS t,s.start_time
  FROM events e JOIN signups s ON e.person_id=s.person_id
  WHERE e.event=$checkout_event AND e.event_time>=s.t
    AND e.event_time<=s.start_time+INTERVAL '10 minutes'
  GROUP BY e.person_id,s.start_time
), conversions AS (
  SELECT DISTINCT e.person_id FROM events e JOIN checkouts c ON e.person_id=c.person_id
  WHERE e.event=$end_event AND e.event_time>=c.t
    AND e.event_time<=c.start_time+INTERVAL '10 minutes'
)
SELECT (SELECT count(*) FROM starts) AS entered,
       (SELECT count(*) FROM signups) AS signed_up,
       (SELECT count(*) FROM checkouts) AS checked_out,
       (SELECT count(*) FROM conversions) AS converted
