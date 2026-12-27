DELETE FROM BOOKS.CONFIG.BOOK_VERSIONS
WHERE BOOK_VERSION_SOURCE = 'SPOTIFY';


INSERT INTO BOOKS.CONFIG.BOOK_VERSIONS (
    BOOK_SID,  BOOK_VERSION_UNIQUE_ID, BOOK_VERSION_SOURCE, BOOK_VERSION_UNIQUE_ID_TYPE,
    VERSION_TITLE, VERSION_TYPE, VERSION_LANGUAGE
)
VALUES 

(8, 'CD1266808', 'SPOTIFY', 'Display Number', $$Ones They Buried, The$$, 'Audio', 'EN'),
(15, 'CD2740978', 'SPOTIFY', 'Display Number', $$Only One Cure$$, 'Audio', 'EN'),
(4, 'CD2741462', 'SPOTIFY', 'Display Number', $$Ripple of Doubt$$, 'Audio', 'EN'),
(16, 'CD3178421', 'SPOTIFY', 'Display Number', $$Only One Wave$$, 'Audio', 'EN'),
(5, 'CD3553678', 'SPOTIFY', 'Display Number', $$Groom Went Missing, The$$, 'Audio', 'EN'),
(6, 'CD4071305', 'SPOTIFY', 'Display Number', $$Vanished on Vacation$$, 'Audio', 'EN'),
(7, 'CD4707074', 'SPOTIFY', 'Display Number', $$Atonement Murders, The$$, 'Audio', 'EN'),
(9, 'CD5092900', 'SPOTIFY', 'Display Number', $$Bad Neighbor, The$$, 'Audio', 'EN'),
(17, 'CD5275075', 'SPOTIFY', 'Display Number', $$When She Escaped$$, 'Audio', 'EN'),
(10, 'CD5417765', 'SPOTIFY', 'Display Number', $$LIES IN THE SNOW$$, 'Audio', 'EN'),
(2, 'CD5482047', 'SPOTIFY', 'Display Number', $$Pretty Little Girls$$, 'Audio', 'EN'),
(1, 'CD5482048', 'SPOTIFY', 'Display Number', $$Numbers Killer, The$$, 'Audio', 'EN'),
(19, 'CD5541424', 'SPOTIFY', 'Display Number', $$Last Seat, The$$, 'Audio', 'EN'),
(11, 'CD5574645', 'SPOTIFY', 'Display Number', $$Everett$$, 'Audio', 'EN'),
(13, 'CD5574652', 'SPOTIFY', 'Display Number', $$Intern, The$$, 'Audio', 'EN'),
(12, 'CD5574653', 'SPOTIFY', 'Display Number', $$Rothaker$$, 'Audio', 'EN'),
(14, 'CD5574654', 'SPOTIFY', 'Display Number', $$Only Wrong Once$$, 'Audio', 'EN')
;


UPDATE BOOKS.CONFIG.BOOK_VERSIONS
    SET BOOK_TITLE = LU.TITLE
    FROM BOOKS.CONFIG.BOOKS LU
    WHERE BOOK_VERSIONS.BOOK_SID = LU.BOOK_SID
    ;

-- Check:
select COUNT(*), COUNT(DISTINCT BOOK_VERSION_UNIQUE_ID, BOOK_VERSION_SOURCE), COUNT(DISTINCT BOOK_VERSION_SID) 
from CONFIG.BOOK_VERSIONS;