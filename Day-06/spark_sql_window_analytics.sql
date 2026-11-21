-- Day-06: Spark SQL window analytics on card transactions
-- Assumes: CREATE OR REPLACE TEMP VIEW txns AS SELECT * FROM parquet.`/data/bank/curated/transactions`
-- Columns: txn_id, customer_id, merchant, category, txn_ts, txn_date, amount, channel

-- 1) Ranking functions: top merchants per customer per month
WITH monthly AS (
  SELECT customer_id, merchant, date_trunc('month', txn_date) AS month, SUM(amount) AS spend
  FROM txns
  GROUP BY customer_id, merchant, date_trunc('month', txn_date)
)
SELECT *
FROM (
  SELECT customer_id, merchant, month, spend,
         ROW_NUMBER() OVER w AS rn,
         RANK()       OVER w AS rnk,
         DENSE_RANK() OVER w AS drnk,
         NTILE(4)     OVER (PARTITION BY month ORDER BY spend DESC) AS spend_quartile
  FROM monthly
  WINDOW w AS (PARTITION BY customer_id, month ORDER BY spend DESC)
) t
WHERE drnk <= 3;

-- 2) Lag/Lead: day-over-day change per customer
SELECT customer_id, txn_date, daily_spend,
       LAG(daily_spend, 1)  OVER (PARTITION BY customer_id ORDER BY txn_date) AS prev_day_spend,
       daily_spend - LAG(daily_spend, 1, 0.0) OVER (PARTITION BY customer_id ORDER BY txn_date) AS dod_change,
       LEAD(daily_spend, 1) OVER (PARTITION BY customer_id ORDER BY txn_date) AS next_day_spend
FROM (SELECT customer_id, txn_date, SUM(amount) AS daily_spend FROM txns GROUP BY customer_id, txn_date);

-- 3) Rolling 7-row and 7-day windows
SELECT customer_id, txn_date, daily_spend,
       AVG(daily_spend) OVER (PARTITION BY customer_id ORDER BY txn_date
                              ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS rolling_7_rows_avg,
       SUM(daily_spend) OVER (PARTITION BY customer_id ORDER BY CAST(txn_date AS TIMESTAMP)
                              RANGE BETWEEN INTERVAL 7 DAYS PRECEDING AND CURRENT ROW) AS rolling_7_day_sum
FROM (SELECT customer_id, txn_date, SUM(amount) AS daily_spend FROM txns GROUP BY customer_id, txn_date);

-- 4) Running totals and share of customer's total
SELECT customer_id, txn_id, txn_ts, amount,
       SUM(amount) OVER (PARTITION BY customer_id ORDER BY txn_ts
                         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_total,
       ROUND(100 * amount / SUM(amount) OVER (PARTITION BY customer_id), 2) AS pct_of_customer_total,
       FIRST_VALUE(merchant) OVER (PARTITION BY customer_id ORDER BY txn_ts) AS first_merchant
FROM txns;

-- 5) Velocity feature: transactions in the preceding 10 minutes
SELECT txn_id, customer_id, txn_ts, amount,
       COUNT(*) OVER (PARTITION BY customer_id ORDER BY unix_timestamp(txn_ts)
                      RANGE BETWEEN 600 PRECEDING AND CURRENT ROW) AS txn_count_10m
FROM txns;

-- 6) Inspect the plan
EXPLAIN FORMATTED
SELECT customer_id, RANK() OVER (PARTITION BY category ORDER BY amount DESC) FROM txns;
