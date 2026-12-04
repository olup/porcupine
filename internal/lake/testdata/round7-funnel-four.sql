WITH event_starts AS (
  SELECT person_id,event,event_time,
         min(event_time) FILTER (WHERE event=$start_event)
           OVER (PARTITION BY person_id) AS start_time
  FROM events
  WHERE event IN ($start_event,$middle_event,$checkout_event,$end_event)
    AND nullif(person_id,'') IS NOT NULL
), event_signups AS (
  SELECT person_id,event,event_time,
         min(event_time) FILTER (WHERE event=$middle_event)
           OVER (PARTITION BY person_id) AS signup_time
  FROM event_starts
  WHERE event_time BETWEEN start_time AND start_time+INTERVAL '10 minutes'
     OR (start_time IS NULL AND event=$start_event)
), people AS (
  SELECT person_id,signup_time,
         min(event_time) FILTER (WHERE event=$checkout_event AND event_time>=signup_time) AS checkout_time,
         max(event_time) FILTER (WHERE event=$end_event) AS purchase_time
  FROM event_signups
  GROUP BY person_id,signup_time
)
SELECT count(*) AS entered,
       count(signup_time) AS signed_up,
       count(checkout_time) AS checked_out,
       count(*) FILTER (WHERE purchase_time>=checkout_time) AS converted
FROM people
