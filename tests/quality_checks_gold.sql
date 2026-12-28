/*
====================================================================================
Quality checks
====================================================================================
Script purpose:
        This script performs quality checks to validate the integrity, cosistency,
        and accuracy of the gold layer. These checks ensure:
        - Uniqueness of surrogate keys in dimension tables.
        - Referential Integrity between fact and dimension tables.
        - Validation of relationships in the data model for analytical purposes.
Usage Notes:
    - Run these checks after data loading silver layer
    - Investigate and resolve any discrepancies found during the checks
===================================================================================
*/
-- ================================================================================
-- Checkng 'gold.dim_customers'
-- ================================================================================
-- Check for uniqueness of customer key in gold.dim_customers
-- Expectation: No results
SELECT 
    customer_key,
    COUNT(*) AS duplicate_count
FROM gold.dim_customers
GROUP BY customer_key
HAVING COUNT(*)>1;

-- ================================================================================
-- Checkng 'gold.product_key'
-- ================================================================================
-- Check for uniqueness of product key in gold.dim_products
-- Expectation: No results
SELECT 
    product_key,
    COUNT(*) AS duplicate_count
FROM gold.dim_products
GROUP BY product_key
HAVING COUNT(*)>1;

-- ================================================================================
-- Checkng 'gold.fact_sales'
-- ================================================================================
-- Check model connectivity between fact and dimensions
SELECT * 
FROM gold.fact_sales f
LEFT JOIN gold.dim_customers c
ON f.customer_key = c.customer_key
LEFT JOIN gold.dim_products p
ON f.product_key = p.product_key
WHERE c.customer_key IS NULL OR p.product_key IS NULL


