-- JSON files whose top level is an array of row objects (e.g. the Meta Ads dumps in s3://.../books/meta/<mode>/):
-- each element of the outer array loads as its own row.
CREATE FILE FORMAT IF NOT EXISTS BOOKS.CONFIG.JSON_STRIP_OUTER_ARRAY
TYPE = 'JSON'
STRIP_OUTER_ARRAY = TRUE
COMPRESSION = 'AUTO'
;
