-- create DB + schema
-- CREATE OR REPLACE DATABASE real_estate_db;
-- USE DATABASE real_estate_db;
-- CREATE OR REPLACE SCHEMA public;

-- create the final table
CREATE OR REPLACE TABLE public.transactions (
  id STRING,
  status STRING,
  price NUMBER(12,2),
  bedrooms INTEGER,
  bathrooms FLOAT,
  square_feet INTEGER,
  address_line_1 STRING,
  address_line_2 STRING,
  street_number STRING,
  street_name STRING,
  street_type STRING,
  pre_direction STRING,
  unit_type STRING,
  unit_number STRING,
  city STRING,
  state STRING,
  zip_code STRING,
  latitude FLOAT,
  longitude FLOAT,
  compass_property_id STRING,
  property_type STRING,
  year_built INTEGER,
  presented_by STRING,
  presented_by_first_name STRING,
  presented_by_middle_name STRING,
  presented_by_last_name STRING,
  presented_by_mobile STRING,
  brokered_by STRING,
  mls STRING,
  list_date TIMESTAMP_NTZ,
  pending_date TIMESTAMP_NTZ,
  oh_startTime TIMESTAMP_NTZ,
  oh_company STRING,
  oh_contactName STRING,
  email_1 STRING,
  email_2 STRING,
  page_link STRING,
  scraped_date TIMESTAMP_NTZ,
  full_address STRING
);
