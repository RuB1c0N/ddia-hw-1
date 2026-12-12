SELECT user_id, sum(amount) AS total
FROM events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY total DESC, user_id
LIMIT 10;
