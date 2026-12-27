/*
======================================================================================================
Stored Procedure: Load silver layer (Bronze -> Silver)
======================================================================================================
Script purpose:
    This stored procedure performs the ETL (Extract, Transform, Load) process to 
    populate the 'silver' schema tables from the 'bronze' schema.
  Actions performed:
    - Truncates silver tables
    - Inserts transformed and cleansed data from bronze into silver tables.
Parameters:
    None.
    This stored procedure does not accept any parameters or return any values.
Usage Example:
    EXEC silver.load_silver
*/
CREATE OR ALTER PROCEDURE silver.load_silver AS
	BEGIN
		DECLARE @start_time DATETIME, @end_time DATETIME, @batch_start_time DATETIME, @batch_end_time DATETIME
		BEGIN TRY
			SET @batch_start_time = GETDATE();
			PRINT '======================================';
			PRINT 'Loading the silver layer';
			PRINT '======================================';
	
			PRINT '--------------------------------------';
			PRINT 'Loading CRM Tables'
			PRINT '--------------------------------------';
	
			SET @start_time = GETDATE();
			-- Script for cleaning and loading silver crm_cust_info table --
			PRINT'>> Truncating table silver.crm_cust_info';
			TRUNCATE TABLE silver.crm_cust_info;
			PRINT'>> Inserting data into: silver.crm_cust_info';
			INSERT INTO silver.crm_cust_info(
			cst_id,
			cst_key,
			cst_firstname,
			cst_lastname,
			cst_marital_status,
			cst_gndr,
			cst_create_date)

			SELECT  cst_id,
					cst_key,
					TRIM(cst_firstname) AS cst_firstname, -- Remove unwanted spaces (data consistency)
					TRIM(cst_lastname) AS cst_lastname,
					CASE -- Data Normalization & Standardization --
						WHEN UPPER(TRIM(cst_marital_status)) = 'M' THEN 'Married'
						WHEN UPPER(TRIM(cst_marital_status)) = 'S' THEN 'Single'
						ELSE 'n/a' -- Handling missing data by adding default value (data cleansing)
					END cst_marital_status, -- Normalize marital status values to readable format
					CASE 
						WHEN UPPER(TRIM(cst_gndr)) = 'M' THEN 'Male'
						WHEN UPPER(TRIM(cst_gndr)) = 'F' THEN 'Female'
						ELSE 'n/a'
					END cst_gndr, -- Normalize gender values to readable format
					cst_create_date
			FROM (
			SELECT *,
				ROW_NUMBER() OVER (PARTITION BY cst_id ORDER BY cst_create_date DESC) AS flag_last
				FROM bronze.crm_cust_info WHERE cst_id IS NOT NULL -- Remove duplicates by identifying most relevant row (data filtering) --
			)t 
			WHERE flag_last = 1 -- select the most recent record --
			SET @end_time = GETDATE();
			PRINT '>> Load duration: '+ CAST(DATEDIFF(second,@start_time,@end_time) AS NVARCHAR) +' seconds';

			-- Script for cleaning and building table crm_prd_info
			PRINT'>> Truncating table silver.crm_prd_info';
			TRUNCATE TABLE silver.crm_prd_info;
			PRINT'>> Inserting data into: silver.crm_prd_info';
			INSERT INTO silver.crm_prd_info(
					prd_id,
					cat_id,
					prd_key,
					prd_nm,
					prd_cost,
					prd_line,
					prd_start_dt,
					prd_end_dt
			)
			SELECT  prd_id,
					REPLACE(SUBSTRING(prd_key,1,5) , '-','_') AS cat_id, -- Extract category Id, Need to join with other erp table (Derived Columns)
					SUBSTRING(prd_key,7,LEN(prd_key)) AS prd_key, -- Extract prd_key, Need to join with other table sales_details (Derived Columns)
					prd_nm,
					ISNULL(prd_cost,0) AS prd_cost, -- Replace nulls with 0 (Handling missing info)
					CASE WHEN UPPER(TRIM(prd_line)) = 'M' THEN 'Mountain'
						 WHEN UPPER(TRIM(prd_line)) = 'R' THEN 'Road'
						 WHEN UPPER(TRIM(prd_line)) = 'S' THEN 'Other Sales'
						 WHEN UPPER(TRIM(prd_line)) = 'T' THEN 'Touring'
						 ELSE 'n/a' -- (Handling missing data)
					END AS prd_line, -- Map product line codes to descriptive values (Data Normalization)
					CAST(prd_start_dt AS DATE) AS prd_start_dt, -- As there is no time info (Data typecasting)
					CAST
					(
						LEAD(prd_start_dt) OVER(PARTITION BY prd_key ORDER BY prd_start_dt ASC) - 1 
						AS DATE
					) 
					AS prd_end_dt -- Calculate end date as one day before the next start date (Data enrichment - adding new, relevant data to enhance the dataset for analysis)
			FROM bronze.crm_prd_info


			--- Script for cleaning and loading data to silver table crm_sales_details ---
			PRINT'>> Truncating table silver.crm_sales_details';
			TRUNCATE TABLE silver.crm_sales_details;
			PRINT'>> Inserting data into: silver.crm_sales_details';
			INSERT INTO silver.crm_sales_details(
			sls_ord_num,
			sls_prd_key,
			sls_cust_id,
			sls_order_dt,
			sls_ship_dt,
			sls_due_dt,
			sls_sales,
			sls_quantity,
			sls_price
			)
			SELECT sls_ord_num,
			sls_prd_key,
			sls_cust_id,
			CASE WHEN sls_order_dt = 0 OR LEN(sls_order_dt) != 8 THEN NULL 
				 ELSE CAST(CAST(sls_order_dt AS VARCHAR) AS DATE) -- INT cannot be casted to date directly , go through VARCHAR (handling invalid data)
			END AS sls_order_dt,
			CASE WHEN sls_ship_dt = 0 OR LEN(sls_ship_dt) != 8 THEN NULL -- (handling invalid data)
				 ELSE CAST(CAST(sls_ship_dt AS VARCHAR) AS DATE) 
			END AS sls_ship_dt,
			CASE WHEN sls_due_dt = 0 OR LEN(sls_due_dt) != 8 THEN NULL -- (handling invalid data)
				 ELSE CAST(CAST(sls_due_dt AS VARCHAR) AS DATE) 
			END AS sls_due_dt,
			CASE WHEN sls_sales IS NULL OR sls_sales<=0 OR sls_sales != sls_quantity*ABS(sls_price) 
				 THEN sls_quantity*ABS(sls_price) -- Derive from quantity and price (Handling missing and invalid data by deriving from existing columns)
				 ELSE sls_sales
				 END AS sls_sales,
			sls_quantity,
			CASE WHEN sls_price IS NULL OR sls_price<=0
				 THEN sls_sales/NULLIF(sls_quantity,0) -- Derive from sales and price (Handling missing and invalid data by deriving from existing columns)
				 ELSE sls_price
				 END AS sls_price
			FROM bronze.crm_sales_details

			PRINT '--------------------------------------';
			PRINT 'Loading ERP Tables'
			PRINT '--------------------------------------';
			---Script for cleaning and loading silver table erp_cust_az12 ---
			PRINT'>> Truncating table silver.erp_cust_az12';
			TRUNCATE TABLE silver.erp_cust_az12;
			PRINT'>> Inserting data into: silver.erp_cust_az12';
			INSERT INTO silver.erp_cust_az12(
			cid,
			bdate,
			gen
			)
			SELECT
				   CASE WHEN cid LIKE 'NAS%' THEN SUBSTRING(cid,4,LEN(cid)) -- Remove 'NAS' prefix if present (Handling invalid values)
						ELSE cid
				   END cid,
				   CASE WHEN bdate > GETDATE() THEN NULL -- Set future birthdates to NULL (Handling invalid values)
						ELSE bdate
				   END AS bdate,
				   CASE WHEN UPPER(TRIM(gen)) IN ('F','FEMALE') THEN 'Female' 
						WHEN UPPER(TRIM(gen)) IN ('M','MALE') THEN 'Male'
						ELSE 'n/a'
				   END AS gen -- Normalize gender values and handle unknown cases (Data normalization and handling missing values)
			FROM bronze.erp_cust_az12


			---Script for cleaning and loading silver table erp_loc_a101 ---
			PRINT'>> Truncating table silver.erp_loc_a101';
			TRUNCATE TABLE silver.erp_loc_a101;
			PRINT'>> Inserting data into: silver.erp_loc_a101';
			INSERT INTO silver.erp_loc_a101(
			cid,
			cntry
			)
			SELECT 
			REPLACE(cid,'-','') AS cid, -- Handling invalid values
			CASE WHEN TRIM(cntry) = 'DE' THEN 'Germany'
				 WHEN TRIM(cntry) IN ('US','USA') THEN 'United States'
				 WHEN TRIM(cntry) = '' OR cntry IS NULL THEN 'n/a'
				 ELSE TRIM(cntry) -- Removed unwanted spaces
			END AS cntry --  Normalize and handling missing or blank country codes (Data normalization)
			FROM  bronze.erp_loc_a101


			--- Script to clean and load data to silver table erp_px_cat_g1v2 ---
			PRINT'>> Truncating table silver.erp_px_cat_g1v2';
			TRUNCATE TABLE silver.erp_px_cat_g1v2;
			PRINT'>> Inserting data into: silver.erp_px_cat_g1v2';
			INSERT INTO silver.erp_px_cat_g1v2(
			ID,
			CAT,
			SUBCAT,
			MAINTENANCE
			)
			SELECT  ID,
					CAT, 
					SUBCAT,
					MAINTENANCE
			FROM bronze.erp_px_cat_g1v2
			SET @batch_end_time = GETDATE();
			PRINT '======================================';
			PRINT 'Loading the silver layer is completed';
			PRINT '======================================';
			PRINT '>> Total load duration: '+ CAST(DATEDIFF(second,@batch_start_time,@batch_end_time) AS NVARCHAR) +' seconds';
		END TRY
		BEGIN CATCH
		 PRINT '====================================================='
		 PRINT 'Error occured during loading silver layer'
		 PRINT 'Error Message'+ERROR_MESSAGE();
		 PRINT 'Error Number'+CAST(ERROR_NUMBER() AS NVARCHAR);
		 PRINT 'Error State'+CAST(ERROR_STATE() AS NVARCHAR);
		 PRINT '====================================================='
		END CATCH
	END
