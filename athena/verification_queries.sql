 -- 1. Partition pruning — scans ~KB
SELECT 
    COUNT(*) 
FROM rental_curated.rental_enriched
WHERE rental_dt = '2022-05-24';

-- 2. No duplicates from re-runs
SELECT 
    rental_id, 
    COUNT(*) 
FROM rental_curated.rental_enriched
GROUP BY rental_id 
HAVING COUNT(*) > 1;

-- 3. Row count + NULL audit (expect 16,044)
SELECT 
    COUNT(*), 
    COUNT(customer_id),
    MIN(rental_date), 
    MAX(rental_date)
FROM rental_curated.rental_enriched;