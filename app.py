# app.py (Lambda handler) -- paste into Lambda console (Python 3.10)
import os
import csv
import json
import re
import io
import boto3
import pandas as pd
from urllib.parse import unquote_plus

s3 = boto3.client('s3')

# S3 bucket & prefixes
BUCKET = "real-estate-transactions-dev"
PROCESSED_PREFIX = os.environ.get('PROCESSED_PREFIX', 'processed/')
ARCHIVE_PREFIX = os.environ.get('ARCHIVE_PREFIX', 'archive/')
INCOMING_PREFIX = os.environ.get('INCOMING_PREFIX', 'incoming/')

# Column rename mapping (as required)
RENAME_MAP = {
    "propertyStatus": "status",
    "numberOfBeds": "bedrooms",
    "numberOfBaths": "bathrooms",
    "sqft": "square_feet",
    "addr1": "address_line_1",
    "addr2": "address_line_2",
    "streetNumber": "street_number",
    "streetName": "street_name",
    "streetType": "street_type",
    "preDirection": "pre_direction",
    "unitType": "unit_type",
    "unitNumber": "unit_number",
    "zipcode": "zip_code",
    "propertyType": "property_type",
    "yearBuilt": "year_built",
    "presentedBy": "presented_by",
    "brokeredBy": "brokered_by",
    "realtorMobile": "presented_by_mobile",
    "sourcePropertyId": "mls",
    "openHouse": "open_house",
    "compassPropertyId": "compass_property_id",
    "pageLink": "page_link"
}

# Status mapping
STATUS_MAPPING = {
    "Active Under Contract": "Pending",
    "New": "Active",
    "Closed": "Sold"
}

# Final output schema for Snowflake
FINAL_COLUMNS = [
    "id", "status", "price", "bedrooms", "bathrooms", "square_feet",
    "address_line_1", "address_line_2", "street_number", "street_name", "street_type",
    "pre_direction", "unit_type", "unit_number", "city", "state", "zip_code",
    "latitude", "longitude", "compass_property_id", "property_type", "year_built",
    "presented_by", "presented_by_first_name", "presented_by_middle_name", "presented_by_last_name",
    "presented_by_mobile", "brokered_by", "mls", "list_date", "pending_date", "oh_startTime",
    "oh_company", "oh_contactName", "email_1", "email_2", "page_link", "scraped_date", "full_address"
]

# ---------- helper functions ----------
def slugify(text):
    if not text:
        return ''
    text = str(text).lower()
    text = re.sub(r'[^a-z0-9\s-]', '', text)
    text = re.sub(r'\s+', '-', text.strip())
    text = re.sub(r'-+', '-', text)
    return text[:200]

def clean_phone(phone):
    if phone is None:
        return None
    digits = re.sub(r'\D', '', str(phone))
    if len(digits) == 0:
        return None
    return digits[-10:]

def split_emails(email_field):
    if not email_field:
        return (None, None)
    parts = re.split(r'[;,/|\s]+', str(email_field).strip())
    parts = [p for p in parts if p]
    if len(parts) == 0:
        return (None, None)
    return (parts[0], parts[1] if len(parts) > 1 else None)

def parse_presented_by(name):
    if not name or str(name).strip() == '':
        return (None, None, None)
    parts = str(name).strip().split()
    if len(parts) == 1:
        return (parts[0], None, None)
    if len(parts) == 2:
        return (parts[0], parts[1], None)
    return (parts[0], parts[-1], " ".join(parts[1:-1]))

def parse_open_house_field(oh):
    if not oh or str(oh).strip() == '':
        return (None, None, None)
    try:
        obj = json.loads(oh) if isinstance(oh, str) else oh
        start = obj.get('startTime') or obj.get('oh_startTime')
        company = obj.get('company') or obj.get('oh_company')
        contact = obj.get('contactName') or obj.get('oh_contactName')
        return (start, company, contact)
    except Exception:
        return (None, None, None)

def combine_address(row):
    parts = []
    for k in ['address_line_1', 'address_line_2', 'city', 'state', 'zip_code']:
        v = row.get(k)
        if v is not None and str(v).strip() != '':
            parts.append(str(v).strip())
    return ', '.join(parts)

# ---------- row transformer ----------
def transform_row(row):
    new = {}
    for k, v in row.items():
        target = RENAME_MAP.get(k, k)
        new[target] = v if v != '' else None

    for src, tgt in RENAME_MAP.items():
        if tgt not in new:
            new[tgt] = None

    if new.get('status') in STATUS_MAPPING:
        new['status'] = STATUS_MAPPING[new['status']]

    first, last, middle = parse_presented_by(new.get('presented_by'))
    new['presented_by_first_name'] = first
    new['presented_by_last_name'] = last
    new['presented_by_middle_name'] = middle

    oh_start, oh_company, oh_contact = parse_open_house_field(new.get('open_house'))
    new['oh_startTime'] = oh_start
    new['oh_company'] = oh_company
    new['oh_contactName'] = oh_contact
    if 'open_house' in new:
        del new['open_house']

    e1, e2 = split_emails(new.get('email'))
    new['email_1'] = e1
    new['email_2'] = e2

    new['presented_by_mobile'] = clean_phone(new.get('presented_by_mobile'))
    new['full_address'] = combine_address(new)

    id_parts = [
        str(new.get('mls') or ''),
        str(new.get('address_line_1') or ''),
        str(new.get('address_line_2') or ''),
        str(new.get('city') or ''),
        str(new.get('state') or ''),
        str(new.get('zip_code') or '')
    ]
    new['id'] = slugify("-".join([p for p in id_parts if p and str(p).strip()]))

    for col in FINAL_COLUMNS:
        if col not in new:
            new[col] = None
    return new

# ---------- Lambda entrypoint ----------
def lambda_handler(event, context):
    try:
        records = event.get('Records', [])
        if not records:
            return {"status": "no_records"}

        for rec in records:
            bucket = rec['s3']['bucket']['name']
            key = unquote_plus(rec['s3']['object']['key'])
            print(f"Processing s3://{bucket}/{key}")

            if not key.lower().endswith('.csv'):
                print("Skipping non-csv:", key)
                continue

            obj = s3.get_object(Bucket=bucket, Key=key)
            body_stream = io.TextIOWrapper(obj['Body'], encoding="utf-8")

            # process CSV in chunks using pandas streaming
            chunk_size = 10000
            reader = pd.read_csv(body_stream, chunksize=chunk_size, dtype=str)

            processed_buffer = io.StringIO()
            writer = csv.DictWriter(processed_buffer, fieldnames=FINAL_COLUMNS, extrasaction='ignore')
            writer.writeheader()

            for i, chunk in enumerate(reader, start=1):
                for _, row in chunk.iterrows():
                    tr = transform_row(row.to_dict())
                    writer.writerow({k: ('' if tr.get(k) is None else tr.get(k)) for k in FINAL_COLUMNS})
                print(f"Processed chunk {i} with {len(chunk)} rows")

            if key.startswith(INCOMING_PREFIX):
                processed_key = key.replace(INCOMING_PREFIX, PROCESSED_PREFIX, 1)
                archive_key = key.replace(INCOMING_PREFIX, ARCHIVE_PREFIX, 1)
            else:
                processed_key = PROCESSED_PREFIX + key.split('/')[-1]
                archive_key = ARCHIVE_PREFIX + key.split('/')[-1]

            s3.put_object(Bucket=bucket, Key=processed_key, Body=processed_buffer.getvalue().encode('utf-8'))
            print(f"Wrote transformed file to s3://{bucket}/{processed_key}")

            s3.copy_object(Bucket=bucket, CopySource={'Bucket': bucket, 'Key': key}, Key=archive_key)
            s3.delete_object(Bucket=bucket, Key=key)
            print(f"Archived original file to s3://{bucket}/{archive_key}")

            # --- PLACEHOLDER for Snowflake & Elasticsearch integration ---
            # At this point, you could:
            #   - Push processed rows to Snowflake (using snowflake-connector-python).
            #   - Send JSON docs to OpenSearch (via Firehose or boto3).
            # For now, we only store back to S3.

        return {"status": "ok", "processed_files": len(records)}
    except Exception as e:
        print("Error:", str(e))
        raise
