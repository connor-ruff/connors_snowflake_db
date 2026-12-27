-- Loads JSON files from a raw table's stage into that table (stage and file format come from SOURCE_TABLE_INFO).
-- Each element of a file's top-level array becomes one row. The COPY fills the DP_ columns, then an UPDATE fills the
-- other columns by pulling each CROSSWALK RAW_COLUMN_NAME key from DP_SOURCE_JSON_ROW into TARGET_COLUMN_NAME.
--
-- Waits for the pull's manifest (<stage>/manifest.json) to read
-- SUCCESS, then truncates the table and reloads it from that manifest's run folder (<stage>/<run_id>/) only.
-- Errors if the manifest reads FAILED, or is still not SUCCESS after about 6 minutes (the lambda times out at 5).
-- PURGE = TRUE: data files are deleted from S3 once loaded, so a run can only be loaded once.
CREATE OR REPLACE PROCEDURE BOOKS.CONFIG.COPY_JSON_S3_TO_RAW_GENERAL(RAW_TABLE_NAME VARCHAR, DP_RUN_ID VARCHAR DEFAULT NULL)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    v_stage_name    VARCHAR;
    v_file_format   VARCHAR;
    v_source_run_id VARCHAR;
    v_status        VARCHAR;
    v_error         VARCHAR;
    v_file_count    NUMBER;
    v_files_found   NUMBER;
    v_attempts      NUMBER DEFAULT 0;
    v_run_id        VARCHAR;
    v_sql           VARCHAR;
    v_set_list      VARCHAR;
BEGIN

    v_run_id := COALESCE(:DP_RUN_ID, 'manual-' || CURRENT_TIMESTAMP()::VARCHAR);

    -- MAX() so that an unknown table gives NULLs rather than no row
    SELECT MAX(S3_STAGE_NAME), MAX(FILE_FORMAT_NAME)
    INTO   :v_stage_name, :v_file_format
    FROM   BOOKS.CONFIG.SOURCE_TABLE_INFO
    WHERE  RAW_TABLE_NAME = :RAW_TABLE_NAME;

    IF (v_stage_name IS NULL OR v_file_format IS NULL) THEN
        CALL BOOKS.CONFIG.RAISE_ERROR('No stage/file format in SOURCE_TABLE_INFO for ' || :RAW_TABLE_NAME);
    END IF;

    LOOP
        -- MAX() so that a manifest that does not exist yet gives NULLs rather than no row
        v_sql := 'SELECT MAX($1:status::VARCHAR) AS STATUS, MAX($1:run_id::VARCHAR) AS RUN_ID,
                         MAX($1:error::VARCHAR) AS ERROR, MAX(ARRAY_SIZE($1:files)) AS FILE_COUNT
                  FROM @BOOKS.' || v_stage_name || '/manifest.json';
        EXECUTE IMMEDIATE :v_sql;

        SELECT STATUS, RUN_ID, ERROR, FILE_COUNT
        INTO   :v_status, :v_source_run_id, :v_error, :v_file_count
        FROM   TABLE(RESULT_SCAN(LAST_QUERY_ID()));

        IF (v_status = 'SUCCESS') THEN
            BREAK;
        END IF;
        IF (v_status = 'FAILED') THEN
            CALL BOOKS.CONFIG.RAISE_ERROR('Pull ' || :v_source_run_id || ' failed: ' || COALESCE(:v_error, 'no error given'));
        END IF;

        v_attempts := v_attempts + 1;
        IF (v_attempts >= 36) THEN
            CALL BOOKS.CONFIG.RAISE_ERROR('Timed out waiting on manifest.json for ' || :RAW_TABLE_NAME
                                          || ' (last status: ' || COALESCE(:v_status, 'no manifest') || ')');
        END IF;
        CALL SYSTEM$WAIT(10);
    END LOOP;

    -- Checked before the truncate: after a purge, loading the same run again must not empty the table
    v_sql := 'LIST @BOOKS.' || v_stage_name || '/' || v_source_run_id || '/';
    EXECUTE IMMEDIATE :v_sql;

    SELECT COUNT(*)
    INTO   :v_files_found
    FROM   TABLE(RESULT_SCAN(LAST_QUERY_ID()));

    IF (v_files_found < v_file_count) THEN
        CALL BOOKS.CONFIG.RAISE_ERROR('Run ' || :v_source_run_id || ' has missing data files (already loaded and purged?)');
    END IF;

    v_sql := 'TRUNCATE TABLE BOOKS.' || RAW_TABLE_NAME;
    EXECUTE IMMEDIATE :v_sql;

    v_sql :=
'COPY INTO BOOKS.' || RAW_TABLE_NAME || ' (
    DP_SOURCE_JSON_ROW,
    DP_RUN_ID,
    DP_SOURCE_FILE_NAME,
    DP_LOAD_TIMESTAMP
)
FROM (
    SELECT
        $1::OBJECT,
        ''' || v_run_id || ''',
        METADATA$FILENAME,
        CURRENT_TIMESTAMP()
    FROM @BOOKS.' || v_stage_name || '/' || v_source_run_id || '/
)
FILE_FORMAT = (FORMAT_NAME = ''BOOKS.' || v_file_format || ''')
PURGE = TRUE
';

    EXECUTE IMMEDIATE :v_sql;

    -- GET_PATH also handles nested keys (e.g. a.b); a key missing from a row gives NULL
    SELECT LISTAGG(TARGET_COLUMN_NAME || ' = GET_PATH(DP_SOURCE_JSON_ROW, ''' || RAW_COLUMN_NAME || ''')::VARCHAR', ', ')
    INTO   :v_set_list
    FROM   BOOKS.CONFIG.CROSSWALK
    WHERE  RAW_TABLE_NAME = :RAW_TABLE_NAME
      AND  COALESCE(IS_DP_COLUMN, FALSE) = FALSE
      AND  RAW_COLUMN_NAME IS NOT NULL;

    -- Every row is from this load (the table was truncated), so no WHERE clause
    IF (v_set_list <> '') THEN
        v_sql := 'UPDATE BOOKS.' || RAW_TABLE_NAME || ' SET ' || v_set_list;
        EXECUTE IMMEDIATE :v_sql;
    END IF;

    RETURN 'SUCCESS: COPY INTO BOOKS.' || RAW_TABLE_NAME || ' complete from run ' || v_source_run_id || '.';
END;
$$;
