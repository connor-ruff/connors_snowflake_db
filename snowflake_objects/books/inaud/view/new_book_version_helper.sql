
CREATE OR REPLACE VIEW INAUD.NEW_BOOK_VERSION_HELPER AS
SELECT 
    I.ISBN AS BOOK_VERSION_UNIQUE_ID,
    'ISBN' AS BOOK_VERSION_UNIQUE_ID_TYPE,  
    I.TITLE AS VERSION_TITLE,
    I.SALE_TERRITORY AS MARKETPLACE,

    -- For INAUD entries, the version language is always English
    'EN' AS VERSION_LANGUAGE,
    'Audio' AS VERSION_TYPE,

    '(' ||
   '<BOOK_SID>, ' ||
   '\'' || I.ISBN || '\', ' ||
   '\'' || 'ISBN' || '\', ' ||
   '$$' || I.TITLE || '$$, ' || 
   '\'' || 'Audio' || '\', ' ||
   '\'' || 'EN' || '\'' ||
   '),'
   AS DML_TEMPLATE
FROM INAUD.ROYALTY_REPORT_ALL_TABS I 
LEFT JOIN CONFIG.BOOK_VERSIONS BV ON I.ISBN = BV.BOOK_VERSION_UNIQUE_ID
WHERE BV.BOOK_VERSION_UNIQUE_ID IS NULL
GROUP BY ALL
;

