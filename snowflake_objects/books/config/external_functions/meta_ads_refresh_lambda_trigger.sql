-- Triggers lambda-meta-ads-api-to-sf (via API Gateway: POST /lambda-meta-ads-refresh), which pulls Jen's Meta Marketing API
-- data and drops raw JSON files in s3://connors-misc-blob-for-blobs/books/meta/<mode>/.
--
-- ASYNCHRONOUS: the function returns 'STARTED' immediately (API Gateway cuts off at 29s, the pulls take longer). The lambda
-- keeps working in the background and writes <stem>_manifest.json to the same S3 folder LAST (status SUCCESS or FAILED, plus
-- the list of data files and row count). Poll for the manifest to know the pull is done; do NOT expect 'SUCCESS' back here.
-- An invalid mode or bad input comes back as an error from this call, since it is validated before the worker starts.
--
-- Arguments (the lambda reads them positionally: MODE, then INPUT_FIELD_1..5):
--   MODE           'campaigns' | 'adsets' | 'ads'  : full snapshot of every status (incl. archived/deleted); no inputs
--                  'insights'                      : daily insights
--                    INPUT_FIELD_1 = since (YYYY-MM-DD), INPUT_FIELD_2 = until (YYYY-MM-DD), INPUT_FIELD_3 = level
--                    (account | campaign | adset | ad). All optional; defaults = last 30 days at ad level.
--   INPUT_FIELD_4/5 are unused (kept so every external function in this account has the same shape).
--
-- Usage:
--   SELECT CONFIG.META_ADS_REFRESH_LAMBDA_TRIGGER('campaigns', NULL, NULL, NULL, NULL, NULL);
--   SELECT CONFIG.META_ADS_REFRESH_LAMBDA_TRIGGER('insights', '2026-12-01', '2026-12-11', 'ad', NULL, NULL);
--
-- Output files are bare JSON arrays of row objects (load with STRIP_OUTER_ARRAY = TRUE); match data files with
-- '.*_p[0-9]+[.]json$' so the manifests are skipped.
CREATE OR REPLACE EXTERNAL FUNCTION CONFIG.META_ADS_REFRESH_LAMBDA_TRIGGER(
    MODE VARCHAR,
    INPUT_FIELD_1 VARCHAR,
    INPUT_FIELD_2 VARCHAR,
    INPUT_FIELD_3 VARCHAR,
    INPUT_FIELD_4 VARCHAR,
    INPUT_FIELD_5 VARCHAR
)
    RETURNS VARIANT
    API_INTEGRATION = AWS_LAMBDA_EXTERNAL_FUNCTIONS_GENERAL
    AS 'https://1dmrv6cveg.execute-api.us-east-2.amazonaws.com/prod/lambda-meta-ads-refresh'
;
