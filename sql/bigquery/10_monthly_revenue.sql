-- Revenue per month, country and currency, computed in BigQuery (ELT). Same rules as the Spark MonthlyRevenueJob:
-- ISSUED and PAID only; tax is rounded per invoice, then summed. ROUND on NUMERIC rounds halves away from zero,
-- like Spark's round on decimals.
CREATE OR REPLACE VIEW billing_dw.v_monthly_revenue AS
WITH taxed AS (
  SELECT
    FORMAT_DATE('%Y-%m', i.issue_date) AS month,
    i.country,
    i.currency,
    i.amount_net,
    ROUND(i.amount_net * t.tax_rate, 2) AS tax_amount
  FROM billing_dw.invoices AS i
  JOIN billing_dw.tax_rates AS t USING (country)
  WHERE i.status IN ('ISSUED', 'PAID')
)
SELECT
  month,
  country,
  currency,
  COUNT(*)                     AS invoice_count,
  SUM(amount_net)              AS amount_net,
  SUM(tax_amount)              AS tax_amount,
  SUM(amount_net + tax_amount) AS amount_gross
FROM taxed
GROUP BY month, country, currency;
