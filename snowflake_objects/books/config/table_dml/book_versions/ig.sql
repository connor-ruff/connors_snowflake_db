DELETE FROM BOOKS.CONFIG.BOOK_VERSIONS
WHERE BOOK_VERSION_SOURCE = 'IG';

INSERT INTO BOOKS.CONFIG.BOOK_VERSIONS (
    BOOK_SID,  BOOK_VERSION_UNIQUE_ID, BOOK_VERSION_SOURCE, BOOK_VERSION_UNIQUE_ID_TYPE,
    VERSION_TITLE, VERSION_TYPE, VERSION_LANGUAGE
)
VALUES 
(1, '9781733957007', 'IG', 'ISBN', $$The Numbers Killer$$, 'Print', 'EN'),
(2, '9781733957038', 'IG', 'ISBN', $$Pretty Little Girls$$, 'Print', 'EN'),
(15, '9781733957052', 'IG', 'ISBN', $$Only One Cure: A Medical Thriller$$, 'Print', 'EN'),
(3, '9781733957076', 'IG', 'ISBN', $$When They Find Us$$, 'Print', 'EN'),
(18, '9781954447011', 'IG', 'ISBN', $$Lauren's Secret: Full-Out$$, 'Print', 'EN'),
(4, '9781954447028', 'IG', 'ISBN', $$Ripple of Doubt$$, 'Print', 'EN'),
(4, '9781954447073', 'IG', 'ISBN', $$Ripple of Doubt$$, 'Print', 'EN'),
(14, '9781954447080', 'IG', 'ISBN', $$Only Wrong Once$$, 'Print', 'EN'),
(13, '9781954447097', 'IG', 'ISBN', $$The Intern$$, 'Print', 'EN'),
(12, '9781954447103', 'IG', 'ISBN', $$Rothaker$$, 'Print', 'EN'),
(11, '9781954447110', 'IG', 'ISBN', $$Everett$$, 'Print', 'EN'),
(16, '9781954447134', 'IG', 'ISBN', $$Only One Wave: The Tsunami Effect$$, 'Print', 'EN'),
(16, '9781954447158', 'IG', 'ISBN', $$Only One Wave: The Tsunami Effect$$, 'Print', 'EN'),
(16, '9781954447165', 'IG', 'ISBN', $$Only One Wave: The Tsunami Effect$$, 'Print', 'EN'),
(5, '9781954447172', 'IG', 'ISBN', $$The Groom Went Missing$$, 'Print', 'EN'),
(5, '9781954447196', 'IG', 'ISBN', $$The Groom Went Missing$$, 'Print', 'EN'),
(6, '9781954447226', 'IG', 'ISBN', $$Vanished On Vacation$$, 'Print', 'EN'),
(6, '9781954447233', 'IG', 'ISBN', $$Vanished On Vacation$$, 'Print', 'EN'),
(7, '9781954447240', 'IG', 'ISBN', $$The Atonement Murders$$, 'Print', 'EN'),
(7, '9781954447257', 'IG', 'ISBN', $$The Atonement Murders$$, 'Print', 'EN'),
(9, '9781954447301', 'IG', 'ISBN', $$The Bad Neighbor$$, 'Print', 'EN'),
(8, '9781954447318', 'IG', 'ISBN', $$The Ones They Buried$$, 'Print', 'EN'),
(8, '9781954447325', 'IG', 'ISBN', $$The Ones They Buried$$, 'Print', 'EN'),
(9, '9781954447356', 'IG', 'ISBN', $$The Bad Neighbor$$, 'Print', 'EN'),
(17, '9781954447370', 'IG', 'ISBN', $$When She Escaped: A Thriller$$, 'Print', 'EN'),
(10, '9781954447400', 'IG', 'ISBN', $$LIES IN THE SNOW$$, 'Print', 'EN'),
(19, '9781954447530', 'IG', 'ISBN', $$The Last Seat: A Thriller$$, 'Print', 'EN'),
(24, '9781954447578', 'IG', 'ISBN', $$SOMEONE HAS TO CONFESS$$, 'Print', 'EN'),
(25, '9781954447585', 'IG', 'ISBN', $$Under The Tree: A Christmas Thriller$$, 'Print', 'EN')
;


UPDATE BOOKS.CONFIG.BOOK_VERSIONS
    SET BOOK_TITLE = LU.TITLE
    FROM BOOKS.CONFIG.BOOKS LU
    WHERE BOOK_VERSIONS.BOOK_SID = LU.BOOK_SID
    ;

-- Check:
select COUNT(*), COUNT(DISTINCT BOOK_VERSION_UNIQUE_ID, BOOK_VERSION_SOURCE), COUNT(DISTINCT BOOK_VERSION_SID) 
from CONFIG.BOOK_VERSIONS;