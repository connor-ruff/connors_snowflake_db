-- Returns (does NOT run) a CREATE OR REPLACE TABLE statement for a JSON-sourced RAW table, built from
-- BOOKS.CONFIG.CROSSWALK. Differs from CREATE_RAW_DDL_FROM_CROSSWALK (CSV):
--   * Columns are named as TARGET_COLUMN_NAME (RAW_COLUMN_NAME is the JSON key, so it is not used here)
--   * Source columns (not IS_DP_COLUMN) are all VARCHAR
--   * DP_ columns use TARGET_DATA_TYPE, and come from the crosswalk rather than being appended
--   * The crosswalk has no column numbers for JSON, so columns are alphabetical: source columns, then DP_ columns
-- Returns NULL if the crosswalk has no rows for the given raw table.
--
-- Usage:
--   SELECT BOOKS.CONFIG.CREATE_RAW_DDL_FROM_CROSSWALK_JSON('RAW.META_ADS_STAGE');
CREATE OR REPLACE FUNCTION BOOKS.CONFIG.CREATE_RAW_DDL_FROM_CROSSWALK_JSON(P_RAW_TABLE_NAME VARCHAR)
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
    SELECT
        'CREATE OR REPLACE TABLE BOOKS.' || MAX(RAW_TABLE_NAME) || ' (\n'
        || LISTAGG('    ' || TARGET_COLUMN_NAME || ' ' || IFF(COALESCE(IS_DP_COLUMN, FALSE), TARGET_DATA_TYPE, 'VARCHAR'), ',\n')
               WITHIN GROUP (ORDER BY COALESCE(IS_DP_COLUMN, FALSE), TARGET_COLUMN_NAME)
        || '\n);'
    FROM BOOKS.CONFIG.CROSSWALK
    WHERE RAW_TABLE_NAME = P_RAW_TABLE_NAME
$$;
