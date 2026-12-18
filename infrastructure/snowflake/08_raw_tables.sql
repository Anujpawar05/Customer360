USE ROLE C360_ADMIN;
USE DATABASE CUSTOMER360;
USE SCHEMA RAW;

-- WEB EVENTS

CREATE TABLE IF NOT EXISTS RAW_WEB_EVENTS (
    event_time              VARCHAR,
    event_type              VARCHAR,
    product_id              VARCHAR,
    category_id             VARCHAR,
    category_code           VARCHAR,
    brand                   VARCHAR,
    price                   VARCHAR,
    user_id                 VARCHAR,
    user_session            VARCHAR,

    source_system           VARCHAR NOT NULL,
    is_synthetic            BOOLEAN NOT NULL,
    contract_version        VARCHAR NOT NULL,
    batch_id                VARCHAR(64) NOT NULL,
    source_locator          VARCHAR NOT NULL,
    source_occurrence_key   VARCHAR(64) NOT NULL,
    source_file_sha256      VARCHAR(64) NOT NULL,
    source_record_ordinal   NUMBER(19,0) NOT NULL,
    warnings                VARCHAR,

    staged_file             VARCHAR NOT NULL,
    staged_row_number       NUMBER(19,0) NOT NULL,
    ingested_at             TIMESTAMP_NTZ(6) NOT NULL
);


-- CRM CUSTOMERS

CREATE TABLE IF NOT EXISTS RAW_CRM_CUSTOMERS (
    crm_customer_id         VARCHAR,
    web_user_id             VARCHAR,
    customer_name           VARCHAR,
    email                   VARCHAR,
    city                    VARCHAR,
    loyalty_id              VARCHAR,
    loyalty_tier            VARCHAR,
    created_at              VARCHAR,
    updated_at              VARCHAR,

    source_system           VARCHAR NOT NULL,
    is_synthetic            BOOLEAN NOT NULL,
    contract_version        VARCHAR NOT NULL,
    batch_id                VARCHAR(64) NOT NULL,
    source_locator          VARCHAR NOT NULL,
    source_occurrence_key   VARCHAR(64) NOT NULL,

    staged_file             VARCHAR NOT NULL,
    staged_row_number       NUMBER(19,0) NOT NULL,
    ingested_at             TIMESTAMP_NTZ(6) NOT NULL
);


-- POS TRANSACTIONS

CREATE TABLE IF NOT EXISTS RAW_POS_TRANSACTIONS (
    transaction_id          VARCHAR,
    line_id                 VARCHAR,
    pos_customer_id         VARCHAR,
    loyalty_id              VARCHAR,
    store_id                VARCHAR,
    product_id              VARCHAR,
    quantity                VARCHAR,
    unit_price              VARCHAR,
    transaction_time        VARCHAR,

    source_system           VARCHAR NOT NULL,
    is_synthetic            BOOLEAN NOT NULL,
    contract_version        VARCHAR NOT NULL,
    batch_id                VARCHAR(64) NOT NULL,
    source_locator          VARCHAR NOT NULL,
    source_occurrence_key   VARCHAR(64) NOT NULL,
    source_file_sha256      VARCHAR(64) NOT NULL,
    source_record_ordinal   NUMBER(19,0) NOT NULL,
    business_key            VARCHAR(64) NOT NULL,
    warnings                VARCHAR,

    staged_file             VARCHAR NOT NULL,
    staged_row_number       NUMBER(19,0) NOT NULL,
    ingested_at             TIMESTAMP_NTZ(6) NOT NULL
);


-- MOBILE EVENTS

CREATE TABLE IF NOT EXISTS RAW_MOBILE_EVENTS (
    payload                 VARIANT NOT NULL,

    source_system           VARCHAR NOT NULL,
    is_synthetic            BOOLEAN NOT NULL,
    contract_version        VARCHAR NOT NULL,
    batch_id                VARCHAR(64) NOT NULL,
    source_locator          VARCHAR NOT NULL,
    source_occurrence_key   VARCHAR(64) NOT NULL,
    source_file_sha256      VARCHAR(64) NOT NULL,
    source_record_ordinal   NUMBER(19,0) NOT NULL,
    business_key            VARCHAR(64) NOT NULL,
    warnings                VARCHAR,

    staged_file             VARCHAR NOT NULL,
    staged_row_number       NUMBER(19,0) NOT NULL,
    ingested_at             TIMESTAMP_NTZ(6) NOT NULL
);


-- INGESTION AND DOWNSTREAM TRANSFORMATION ACCESS

GRANT SELECT, INSERT ON TABLE RAW_WEB_EVENTS
TO ROLE C360_INGEST;

GRANT SELECT, INSERT ON TABLE RAW_CRM_CUSTOMERS
TO ROLE C360_INGEST;

GRANT SELECT, INSERT ON TABLE RAW_POS_TRANSACTIONS
TO ROLE C360_INGEST;

GRANT SELECT, INSERT ON TABLE RAW_MOBILE_EVENTS
TO ROLE C360_INGEST;

GRANT SELECT ON TABLE RAW_WEB_EVENTS
TO ROLE C360_TRANSFORM;

GRANT SELECT ON TABLE RAW_CRM_CUSTOMERS
TO ROLE C360_TRANSFORM;

GRANT SELECT ON TABLE RAW_POS_TRANSACTIONS
TO ROLE C360_TRANSFORM;

GRANT SELECT ON TABLE RAW_MOBILE_EVENTS
TO ROLE C360_TRANSFORM;
