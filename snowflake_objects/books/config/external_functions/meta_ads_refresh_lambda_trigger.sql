-- Triggers lambda-meta-ads-api-to-sf (via API Gateway: POST /lambda-meta-ads-refresh), which pulls Jen's Meta Marketing API
-- data and drops raw JSON files in s3://connors-misc-blob-for-blobs/books/meta/<mode>/<run_id>/.
--
-- ASYNCHRONOUS: the function returns {"status": "STARTED", "run_id": ..., "manifest_key": ...} immediately (API Gateway
-- cuts off at 29s, the pulls take longer). The manifest lives at a fixed path that each run overwrites:
-- books/meta/<mode>/manifest.json. It already reads IN_PROGRESS with this run_id when
-- the call returns, and the lambda overwrites it LAST with SUCCESS (plus the list of data files and row count) or FAILED.
-- Poll until it leaves IN_PROGRESS, with a timeout (~6 min): a lambda timeout or crash leaves it IN_PROGRESS. A run_id
-- that differs from yours means a later run overwrote it.
-- An invalid mode or bad input comes back as an error from this call, since it is validated before the worker starts.
--
-- Arguments (the lambda reads them positionally: MODE, then INPUT_FIELD_1..5):
--   MODE           'campaigns' | 'adsets' | 'ads'  : full snapshot of every status (incl. archived/deleted); no inputs
--                  'creatives'                     : the account's ad creatives (text, media and link details); no inputs
--                  'insights_ad_daily' | 'insights_adset_daily' | 'insights_campaign_daily' | 'insights_account_daily'
--                                                  : daily insights at that level
--                    INPUT_FIELD_1 = since (YYYY-MM-DD), INPUT_FIELD_2 = until (YYYY-MM-DD). Both optional;
--                    default = last 30 days. INPUT_FIELD_3 is unused.
--   INPUT_FIELD_4/5 are unused (kept so every external function in this account has the same shape).
--
-- Usage:
--   SELECT CONFIG.META_ADS_REFRESH_LAMBDA_TRIGGER('campaigns', NULL, NULL, NULL, NULL, NULL);
--   SELECT CONFIG.META_ADS_REFRESH_LAMBDA_TRIGGER('insights_ad_daily', '2026-12-01', '2026-12-11', NULL, NULL, NULL);
--
-- Output files are bare JSON arrays of row objects (load with STRIP_OUTER_ARRAY = TRUE); match data files with
-- '.*_p[0-9]+[.]json$' so the manifests are skipped. Older run folders are kept, so load only the files the manifest lists.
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
