-- Counterpart of MERGE_RAW_TO_FINAL_GENERAL for JSON sources. Run after COPY_JSON_S3_TO_RAW_GENERAL.
-- Differences from the CSV proc:
--   * The raw columns are already named as TARGET_COLUMN_NAME (all VARCHAR), so they are cast from that name
--   * DP_SOURCE_JSON_ROW is carried over along with the other DP_ columns
--   * TIMESTAMP_NTZ values arrive like 2026-12-02T16:32:53-0800; the local time is kept and the offset dropped
-- Target rows whose DELETE_KEY_COLUMN (e.g. ID) appears in the raw table are replaced; all other rows are kept.
CREATE OR REPLACE PROCEDURE BOOKS.CONFIG.MERGE_JSON_RAW_TO_FINAL_GENERAL(TARGET_TABLE_NAME VARCHAR)
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
DECLARE
    v_raw_table_name    VARCHAR;
    v_delete_key_column VARCHAR;
    v_insert_col_list   VARCHAR;
    v_select_col_list   VARCHAR;
    v_sql               VARCHAR;
    v_deleted           INT;
    v_inserted          INT;
BEGIN

    -- MAX() so that an unknown table gives NULLs rather than no row
    SELECT MAX(RAW_TABLE_NAME), MAX(DELETE_KEY_COLUMN)
    INTO   :v_raw_table_name, :v_delete_key_column
    FROM   BOOKS.CONFIG.SOURCE_TABLE_INFO
    WHERE  TARGET_TABLE_NAME = :TARGET_TABLE_NAME;

    IF (v_raw_table_name IS NULL OR v_delete_key_column IS NULL) THEN
        RETURN 'ERROR: No raw table/delete key in SOURCE_TABLE_INFO for ' || :TARGET_TABLE_NAME || '. No changes made.';
    END IF;

    SELECT
        LISTAGG(TARGET_COLUMN_NAME, ',\n') WITHIN GROUP (ORDER BY TARGET_COLUMN_NAME),
        LISTAGG(
            CASE
                WHEN CUSTOM_TRANSFORMATION_LOGIC IS NOT NULL THEN CUSTOM_TRANSFORMATION_LOGIC
                WHEN IS_DP_COLUMN AND TARGET_COLUMN_NAME IN ('DP_SOURCE_JSON_ROW', 'DP_RUN_ID', 'DP_SOURCE_FILE_NAME') THEN TARGET_COLUMN_NAME
                WHEN IS_DP_COLUMN AND TARGET_COLUMN_NAME = 'DP_LOAD_TIMESTAMP' THEN 'CURRENT_TIMESTAMP()'
                WHEN IS_DP_COLUMN THEN '!!!ERROR!!!'
                WHEN TARGET_DATA_TYPE = 'DATE' THEN 'TO_DATE(NULLIF(TRIM(' || TARGET_COLUMN_NAME || '), \'\'), \'YYYY-MM-DD\')'
                WHEN TARGET_DATA_TYPE ILIKE 'TIMESTAMP_NTZ%' THEN 'TO_TIMESTAMP_TZ(NULLIF(TRIM(' || TARGET_COLUMN_NAME || '), \'\'), \'YYYY-MM-DD"T"HH24:MI:SSTZHTZM\')::TIMESTAMP_NTZ'
                WHEN TARGET_DATA_TYPE ILIKE 'NUMBER%' THEN 'TO_NUMBER(NULLIF(TRIM(' || TARGET_COLUMN_NAME || '), \'\'), ' || REGEXP_SUBSTR(TARGET_DATA_TYPE, '\\d+', 1, 1) || ', ' || REGEXP_SUBSTR(TARGET_DATA_TYPE, '\\d+', 1, 2) || ')'
                WHEN TARGET_DATA_TYPE ILIKE 'VARCHAR%' THEN TARGET_COLUMN_NAME
                ELSE '!!!ERROR!!!'
            END, ',\n'
        ) WITHIN GROUP (ORDER BY TARGET_COLUMN_NAME)
    INTO :v_insert_col_list, :v_select_col_list
    FROM BOOKS.CONFIG.CROSSWALK
    WHERE TARGET_TABLE_NAME = :TARGET_TABLE_NAME;

    IF (v_select_col_list = '' OR POSITION('!!!ERROR!!!', :v_select_col_list) > 0) THEN
        RETURN 'ERROR: Missing or invalid column mapping in crosswalk for table ' || :TARGET_TABLE_NAME || '. No changes made.';
    END IF;

    -- 1) Stage the transformed rows in a temp table. A failing cast errors here, BEFORE the target is touched.
    v_sql := 'CREATE OR REPLACE TEMPORARY TABLE TEMP_STAGED LIKE BOOKS.' || :TARGET_TABLE_NAME;
    EXECUTE IMMEDIATE :v_sql;

    v_sql := 'INSERT INTO TEMP_STAGED (' || :v_insert_col_list || ') SELECT ' || :v_select_col_list || ' FROM BOOKS.' || :v_raw_table_name;
    EXECUTE IMMEDIATE :v_sql;
    v_inserted := SQLROWCOUNT;

    -- 2) Replace the target rows for every key value present in the staged data.
    BEGIN TRANSACTION;

    v_sql := 'DELETE FROM BOOKS.' || :TARGET_TABLE_NAME || ' WHERE ' || :v_delete_key_column ||
             ' IN (SELECT DISTINCT ' || :v_delete_key_column || ' FROM TEMP_STAGED)';
    EXECUTE IMMEDIATE :v_sql;
    v_deleted := SQLROWCOUNT;

    -- By name, so the target's column order does not matter
    v_sql := 'INSERT INTO BOOKS.' || :TARGET_TABLE_NAME || ' (' || :v_insert_col_list || ') SELECT ' || :v_insert_col_list || ' FROM TEMP_STAGED';
    EXECUTE IMMEDIATE :v_sql;

    COMMIT;

    RETURN 'SUCCESS: Deleted ' || :v_deleted::VARCHAR || ' row(s), inserted ' || :v_inserted::VARCHAR || ' row(s) into BOOKS.' || :TARGET_TABLE_NAME || '.';

EXCEPTION
    WHEN OTHER THEN
        ROLLBACK;
        RETURN 'ERROR: ' || SQLERRM || ' (no changes made to BOOKS.' || :TARGET_TABLE_NAME || ')';
END;
$$;
