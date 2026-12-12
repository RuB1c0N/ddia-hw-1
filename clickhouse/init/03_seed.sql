INSERT INTO events
WITH
    rand(1) % 100 AS weight,
    multiIf(weight < 55, 'view', weight < 80, 'click', weight < 92, 'add_to_cart',
            weight < 99, 'purchase', 'refund') AS kind,
    1 + rand(2) % 100000 AS uid
SELECT
    toDateTime('2026-09-01 00:00:00') + rand(3) % (91 * 86400),
    kind,
    uid,
    ['RU', 'KZ', 'BY', 'AM', 'UZ', 'GE'][1 + cityHash64(uid) % 6],
    if(kind IN ('view', 'click'), 0, round(10 + 5000 * pow(rand(4) / 4294967296, 4), 2))
FROM numbers(10000000)
WHERE (SELECT count() FROM events) = 0;
