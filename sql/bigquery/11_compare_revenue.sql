-- Fails if the revenue computed in BigQuery differs from the Spark report in any row or column.
-- FULL OUTER JOIN: also catches a group that exists on one side only.
ASSERT (
  SELECT COUNT(*)
  FROM billing_dw.v_monthly_revenue AS b
  FULL OUTER JOIN billing_dw.spark_monthly_revenue AS s USING (month, country, currency)
  WHERE b.invoice_count IS DISTINCT FROM s.invoice_count
     OR b.amount_net    IS DISTINCT FROM s.amount_net
     OR b.tax_amount    IS DISTINCT FROM s.tax_amount
     OR b.amount_gross  IS DISTINCT FROM s.amount_gross
) = 0 AS 'BigQuery and Spark revenue differ';
