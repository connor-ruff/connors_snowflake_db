-- Returns (does NOT run) a CREATE TABLE IF NOT EXISTS statement for a JSON-sourced final/target table, built from
-- BOOKS.CONFIG.CROSSWALK. Counterpart of CREATE_TARGET_DDL_FROM_CROSSWALK (CSV):
--   * Source columns (not IS_DP_COLUMN) and then DP_ columns, both typed with TARGET_DATA_TYPE
--   * The crosswalk has no column numbers for JSON, so each group is alphabetical (same order as the raw table)
-- Returns NULL if the crosswalk has no rows for the given target table.
--
-- Usage:
--   SELECT BOOKS.CONFIG.CREATE_TARGET_DDL_FROM_CROSSWALK_JSON('META.ADS');
CREATE OR REPLACE FUNCTION BOOKS.CONFIG.CREATE_TARGET_DDL_FROM_CROSSWALK_JSON(P_TARGET_TABLE_NAME VARCHAR)
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
    SELECT
        'CREATE TABLE IF NOT EXISTS BOOKS.' || MAX(TARGET_TABLE_NAME) || ' (\n'
        || LISTAGG('    ' || TARGET_COLUMN_NAME || ' ' || TARGET_DATA_TYPE, ',\n')
               WITHIN GROUP (ORDER BY COALESCE(IS_DP_COLUMN, FALSE), TARGET_COLUMN_NAME)
        || '\n);'
    FROM BOOKS.CONFIG.CROSSWALK
    WHERE TARGET_TABLE_NAME = P_TARGET_TABLE_NAME
$$;
