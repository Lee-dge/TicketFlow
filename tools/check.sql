SELECT e.id,e.remaining,COUNT(o.id) AS reserved,COUNT(DISTINCT o.buyer) AS buyers,
       SUM(CASE WHEN o.state='CONFIRMED' THEN 1 ELSE 0 END) AS confirmed,
       e.remaining+COUNT(o.id) AS initial_stock
FROM events e LEFT JOIN orders o ON e.id=o.event_id GROUP BY e.id,e.remaining;
SELECT COUNT(*) AS unpublished FROM outbox;
EXPLAIN SELECT id FROM orders WHERE event_id=1 AND buyer=10000;
