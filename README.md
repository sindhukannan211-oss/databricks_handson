
# Retail Data Engineering Project

## Project Overview
This project implements an end-to-end retail data
pipeline using Databricks and PySpark.

## Architecture

Bronze -> Silver -> Gold

### Bronze Layer
Stores the raw customer, order, payment and product data.

### Silver Layer
Cleans and transforms the raw data.
Removes unnecessary ingestion metadata.

### Gold Layer
Creates business-level aggregated tables for analytics.

## Gold Tables
- gold_customer_summary
- gold_sales_summary
- gold_product_summary
- gold_payment_summary

## Technologies Used
- Databricks
- PySpark
- Unity Catalog
- Lakeflow Declarative Pipelines
- Git and GitHub

## Repository Structure
- src/pipelines: Pipeline transformation code
- notebooks: Development notebooks
- data: Source data (local development only)
- tests: Test scripts
