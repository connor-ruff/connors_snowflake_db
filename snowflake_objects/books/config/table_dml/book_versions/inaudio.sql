DELETE FROM BOOKS.CONFIG.BOOK_VERSIONS
WHERE BOOK_VERSION_SOURCE = 'INAUDIO';

INSERT INTO BOOKS.CONFIG.BOOK_VERSIONS (
    BOOK_SID,  BOOK_VERSION_UNIQUE_ID, BOOK_VERSION_SOURCE, BOOK_VERSION_UNIQUE_ID_TYPE,
    VERSION_TITLE, VERSION_TYPE, VERSION_LANGUAGE
)
VALUES 

(12, '9780466142759', 'INAUDIO', 'ISBN', $$Rothaker$$, 'Audio', 'EN'),
(11, '9780466411169', 'INAUDIO', 'ISBN', $$Everett$$, 'Audio', 'EN'),
(22, '9780466446550', 'INAUDIO', 'ISBN', $$FBI & CDC Medical Thriller Series Books 1-3$$, 'Audio', 'EN'),
(24, '9780466823139', 'INAUDIO', 'ISBN', $$SOMEONE HAS TO CONFESS$$, 'Audio', 'EN'),
(13, '9780466884338', 'INAUDIO', 'ISBN', $$Intern, The$$, 'Audio', 'EN'),
(14, '9780466982140', 'INAUDIO', 'ISBN', $$Only Wrong Once$$, 'Audio', 'EN'),
(15, '9781954447059', 'INAUDIO', 'ISBN', $$Only One Cure$$, 'Audio', 'EN'),
(4, '9781954447066', 'INAUDIO', 'ISBN', $$Ripple of Doubt$$, 'Audio', 'EN'),
(16, '9781954447141', 'INAUDIO', 'ISBN', $$Only One Wave$$, 'Audio', 'EN'),
(5, '9781954447219', 'INAUDIO', 'ISBN', $$Groom Went Missing, The$$, 'Audio', 'EN'),
(7, '9781954447240', 'INAUDIO', 'ISBN', $$The Atonement Murders$$, 'Audio', 'EN'),
(7, '9781954447271', 'INAUDIO', 'ISBN', $$Atonement Murders, The$$, 'Audio', 'EN'),
(9, '9781954447301', 'INAUDIO', 'ISBN', $$The Bad Neighbor$$, 'Audio', 'EN'),
(9, '9781954447332', 'INAUDIO', 'ISBN', $$Bad Neighbor, The$$, 'Audio', 'EN'),
(17, '9781954447394', 'INAUDIO', 'ISBN', $$When She Escaped$$, 'Audio', 'EN'),
(10, '9781954447455', 'INAUDIO', 'ISBN', $$LIES IN THE SNOW$$, 'Audio', 'EN'),
(19, '9781954447554', 'INAUDIO', 'ISBN', $$Last Seat, The$$, 'Audio', 'EN'),
(2, '9798260818831', 'INAUDIO', 'ISBN', $$Pretty Little Girls$$, 'Audio', 'EN'),
(1, '9798260837054', 'INAUDIO', 'ISBN', $$Numbers Killer, The$$, 'Audio', 'EN')

;


UPDATE BOOKS.CONFIG.BOOK_VERSIONS
    SET BOOK_TITLE = LU.TITLE
    FROM BOOKS.CONFIG.BOOKS LU
    WHERE BOOK_VERSIONS.BOOK_SID = LU.BOOK_SID
    ;

-- Check:
select COUNT(*), COUNT(DISTINCT BOOK_VERSION_UNIQUE_ID, BOOK_VERSION_SOURCE), COUNT(DISTINCT BOOK_VERSION_SID) 
from CONFIG.BOOK_VERSIONS;