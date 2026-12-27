
DELETE FROM BOOKS.CONFIG.BOOK_VERSIONS
WHERE BOOK_VERSION_SOURCE = 'ACX';

INSERT INTO BOOKS.CONFIG.BOOK_VERSIONS (
    BOOK_SID,  BOOK_VERSION_UNIQUE_ID, BOOK_VERSION_SOURCE, BOOK_VERSION_UNIQUE_ID_TYPE,
    VERSION_TITLE, VERSION_TYPE, VERSION_LANGUAGE
)
VALUES 
(14, 'ACX-BK_ACX0_109794', 'ACX', 'Royalty Earner', $$Only Wrong Once: A Suspense Thriller (Unabridged)$$, 'Audio', 'EN'),
(11, 'ACX-BK_ACX0_132819', 'ACX', 'Royalty Earner', $$Everett: A Dark Psychological Suspense Novel (Brooke Walton Series Book 1) (Unabridged)$$, 'Audio', 'EN'),
(12, 'ACX-BK_ACX0_139978', 'ACX', 'Royalty Earner', $$Rothaker: A Dark Psychological Suspense Novel: Brooke Walton Series, Book 2 (Unabridged)$$, 'Audio', 'EN'),
(13, 'ACX-BK_ACX0_142975', 'ACX', 'Royalty Earner', $$The Intern: A Dark Thriller: Brooke Walton, Book 3 (Unabridged)$$, 'Audio', 'EN'),
(15, 'ACX-BK_ACX0_205311', 'ACX', 'Royalty Earner', $$Only One Cure: FBI and CDC Thriller Series, Book 2 (Unabridged)$$, 'Audio', 'EN'),
(3, 'ACX-BK_ACX0_221318', 'ACX', 'Royalty Earner', $$When They Find Us: Agent Victoria Heslin Thriller, Book 3 (Unabridged)$$, 'Audio', 'EN'),
(16, 'ACX-BK_ACX0_287671', 'ACX', 'Royalty Earner', $$Only One Wave: The Tsunami Effect (FBI and CDC Medical Thriller, Book 3) (Unabridged)$$, 'Audio', 'EN'),
(5, 'ACX-BK_ACX0_308042', 'ACX', 'Royalty Earner', $$The Groom Went Missing: Agent Victoria Heslin Series, Book 5 (Unabridged)$$, 'Audio', 'EN'),
(6, 'ACX-BK_ACX0_326295', 'ACX', 'Royalty Earner', $$Vanished on Vacation: Agent Victoria Heslin Series, Book 6 (Unabridged)$$, 'Audio', 'EN'),
(7, 'ACX-BK_ACX0_348175', 'ACX', 'Royalty Earner', $$The Atonement Murders: Agent Victoria Heslin Series, Book 7 (Unabridged)$$, 'Audio', 'EN'),
(8, 'ACX-BK_ACX0_368747', 'ACX', 'Royalty Earner', $$The Ones They Buried: Agent Victoria Heslin Series, Book 8 (Unabridged)$$, 'Audio', 'EN'),
(9, 'ACX-BK_ACX0_416232', 'ACX', 'Royalty Earner', $$The Bad Neighbor: Agent Victoria Heslin Series, Book 9 (Unabridged)$$, 'Audio', 'EN'),
(1, 'ACX-BK_ACX0_442979', 'ACX', 'Royalty Earner', $$The Numbers Killer: Agent Victoria Heslin Series, Book 1 (Unabridged)$$, 'Audio', 'EN'),
(2, 'ACX-BK_ACX0_442984', 'ACX', 'Royalty Earner', $$Pretty Little Girls: Agent Victoria Heslin Series, Book 2 (Unabridged)$$, 'Audio', 'EN'),
(21, 'ACX-BK_ACX0_447010', 'ACX', 'Royalty Earner', $$Agent Victoria Heslin Thriller Series, Books 1-3 (Unabridged)$$, 'Audio', 'EN'),
(17, 'ACX-BK_ACX0_453185', 'ACX', 'Royalty Earner', $$When She Escaped: A Thriller (Unabridged)$$, 'Audio', 'EN'),
(10, 'ACX-BK_ACX0_481138', 'ACX', 'Royalty Earner', $$Lies in the Snow: Agent Victoria Heslin Series, Book 10 (Unabridged)$$, 'Audio', 'EN'),
(19, 'ACX-BK_ACX0_502512', 'ACX', 'Royalty Earner', $$The Last Seat: A Thriller (Unabridged)$$, 'Audio', 'EN'),
(14, 'ACX-BK_ACX0_511022', 'ACX', 'Royalty Earner', $$Only Wrong Once: FBI and CDC Medical Thriller, Book 1 (Unabridged)$$, 'Audio', 'EN'),
(11, 'ACX-BK_ACX0_511028', 'ACX', 'Royalty Earner', $$Everett: A Dark Psychological Suspense Novel (Brooke Walton, Book 1) (Unabridged)$$, 'Audio', 'EN'),
(12, 'ACX-BK_ACX0_511031', 'ACX', 'Royalty Earner', $$Rothaker: A Dark Psychological Suspense Novel (Brooke Walton, Book 2) (Unabridged)$$, 'Audio', 'EN'),
(13, 'ACX-BK_ACX0_511035', 'ACX', 'Royalty Earner', $$The Intern: A Dark Thriller (Brooke Walton, Book 3) (Unabridged)$$, 'Audio', 'EN'),
(20, 'ACX-BK_ACX0_511229', 'ACX', 'Royalty Earner', $$Brooke Walton : Series 1-3 (Unabridged)$$, 'Audio', 'EN'),
(24, 'ACX-BK_ACX0_537121', 'ACX', 'Royalty Earner', $$SOMEONE HAS TO CONFESS$$, 'Audio', 'EN'),
(22, 'ACX-BK_ACX0_542097', 'ACX', 'Royalty Earner', $$FBI & CDC Thriller Series Books 1-3$$, 'Audio', 'EN')
;


UPDATE BOOKS.CONFIG.BOOK_VERSIONS
    SET BOOK_TITLE = LU.TITLE
    FROM BOOKS.CONFIG.BOOKS LU
    WHERE BOOK_VERSIONS.BOOK_SID = LU.BOOK_SID
    ;

-- Check:
select COUNT(*), COUNT(DISTINCT BOOK_VERSION_UNIQUE_ID, BOOK_VERSION_SOURCE), COUNT(DISTINCT BOOK_VERSION_SID) 
from CONFIG.BOOK_VERSIONS;