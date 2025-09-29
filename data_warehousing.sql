USE DATABASE real_estate_db;

CREATE OR REPLACE STAGE my_s3_stage
  URL='s3://real-estate-transactions-dev/processed'
  CREDENTIALS = (AWS_KEY_ID='AWS_KEY' AWS_SECRET_KEY='AWS_Secret')
  FILE_FORMAT = (TYPE = CSV FIELD_OPTIONALLY_ENCLOSED_BY='"' SKIP_HEADER = 1 NULL_IF=(''));

-- Example load command (loads all CSVs in the processed/ prefix)
COPY INTO public.transactions
FROM @my_s3_stage
FILE_FORMAT = (TYPE = CSV FIELD_OPTIONALLY_ENCLOSED_BY='"' SKIP_HEADER = 1)
ON_ERROR = 'CONTINUE';
