/*
THIS query file creates the dependent variable for the CH3 of the thesis
It is: [# citations made by a patent family at final patent date - China to Non-china] - [# citations made by a patent family at first patent date - China to Non-china]
For placebo:
[# citations made by a patent family at final patent date - Non-china to Non-china] - [# citations made by a patent family at first patent date - non-china to Non-china]



--- STEP 2a: bring publication number, fam id, filing date, and assignee country (drop if multiple assignee countries but keep the nulls) 


CREATE TABLE `sc-patent-networks.sc_chapter3.temp_table2aa` AS

WITH country_counts AS (
  SELECT
    publication_number,
    COUNT(DISTINCT assignee_country) AS n_nonnull_countries
  FROM `sc-patent-networks.sc_chapter3.pub_assignee`
  WHERE assignee_country IS NOT NULL
  GROUP BY publication_number
)

SELECT
  c.citing_pub_number,
  g.filing_date,
  a.assignee_country,
  g.family_id,
  c.receiving_pub_number

FROM `sc-patent-networks.sc_chapter3.citation_map_pub` c

LEFT JOIN `sc-patent-networks.sc_chapter3.pub_general` g
  ON c.citing_pub_number = g.publication_number

LEFT JOIN `sc-patent-networks.sc_chapter3.pub_assignee` a
  ON c.citing_pub_number = a.publication_number

LEFT JOIN country_counts cc
  ON c.citing_pub_number = cc.publication_number

-- keep:
--  • 0 non-null countries (all NULL)
--  • 1 non-null country
-- drop:
--  • >1 non-null country
WHERE COALESCE(cc.n_nonnull_countries, 0) <= 1;



--step 2b: do the same thing with inventor country - 
--bring publication number, inventor country (drop if multiple assignee countries but keep the nulls) 

CREATE TABLE sc-patent-networks.sc_chapter3.temp_table_2b AS
WITH inv_clean AS (
  SELECT
    publication_number,
    NULLIF(TRIM(inventor_country), '') AS inventor_country
  FROM `sc-patent-networks.sc_chapter3.pub_inventor`
),
inv_counts AS (
  SELECT
    publication_number,
    COUNT(DISTINCT inventor_country) AS n_countries
  FROM inv_clean
  GROUP BY publication_number
)
SELECT
  i.publication_number,
  i.inventor_country,
  c.n_countries
FROM inv_clean i
JOIN inv_counts c
  USING (publication_number)
WHERE c.n_countries = 1
  AND i.inventor_country IS NOT NULL;

  --step 2d: fill in missing assignee country with inventor country, if available

CREATE TABLE sc-patent-networks.sc_chapter3.temp_table_2d AS
SELECT
  t.citing_pub_number,
  t.filing_date,
  IFNULL(t.assignee_country, b.inventor_country) AS assignee_country,
  t.family_id,
  t.receiving_pub_number
FROM sc-patent-networks.sc_chapter3.temp_table2aa t
LEFT JOIN sc-patent-networks.sc_chapter3.temp_table_2b b
  ON t.citing_pub_number = b.publication_number
WHERE
  assignee_country IS NOT NULL
  AND TRIM(assignee_country) != '';


-- step  2e: merge in known assignee countries for the RECEIVING PATENT 
-- REVISIT THIS STEP!! RECEIVING PATENT DOESN'T HAVE TO BE IN SEMICONDUCTOR SAMPLE. SO ASSIGNEES ARE MISSING. 
-- USE THE FULL ORIGINAL DATA. -- BUT WILL REQUIRE MORE CLEANING TO GET THIS SO FOR NOW USE ONLY SC ASSIGNEES AND DROP REST 
-- POSSIBLE TO KEEP IT LIKE THIS ANYWAY - INTERPRETATION IS THAT WE'RE INVESTIGATING FLOWS OF KNOWLEDGE IN SC INDUSTRY BECAUSE THAT'S THE PRODUCTION SIDE
CREATE TABLE sc-patent-networks.sc_chapter3.temp_table_2e AS
WITH e AS (
  SELECT DISTINCT
    citing_pub_number AS publication_number,
    assignee_country
  FROM sc-patent-networks.sc_chapter3.temp_table_2d
)
SELECT
  d.*,
  e.assignee_country AS receiving_assignee_country
FROM sc-patent-networks.sc_chapter3.temp_table_2d d
LEFT JOIN e
  ON d.receiving_pub_number = e.publication_number
WHERE
  e.assignee_country IS NOT NULL
  AND TRIM(e.assignee_country) != '';



#indicators for china and non china

CREATE TABLE `sc-patent-networks.sc_chapter3.temp_table_2f` AS
SELECT
  *,
  
  -- Indicator for citing assignee country
  CASE 
    WHEN assignee_country = 'CN' THEN 1
    ELSE 0
  END AS china,

  -- Indicator for receiving assignee country
  CASE 
    WHEN receiving_assignee_country = 'CN' THEN 1
    ELSE 0
  END AS receiving_china

FROM `sc-patent-networks.sc_chapter3.temp_table_2e`;


--step 2g: keep only the citations where china and receiving_china indicators are consistent within (CITING) patent family
-- after this step each citing patent family will be either china or not china
CREATE TABLE `sc-patent-networks.sc_chapter3.citation-map-formatted` AS

WITH fam_check AS (
  SELECT
    family_ID,
    COUNT(DISTINCT china) AS n_china_values,
  FROM `sc-patent-networks.sc_chapter3.temp_table_2f`
  GROUP BY family_ID
),

valid_families AS (
  SELECT family_ID
  FROM fam_check
  WHERE n_china_values = 1
)

SELECT
  t.family_ID,
  t.citing_pub_number,
  t.filing_date as citing_filing_date,
  t.china AS assignee_china,
  t.receiving_pub_number,
  t.receiving_china AS receiving_assignee_china

FROM `sc-patent-networks.sc_chapter3.temp_table_2f` t
JOIN valid_families v
  ON t.family_ID = v.family_ID;



CREATE TABLE `sc-patent-networks.sc_chapter3.citation_priority_year` AS
WITH earliest AS (
  SELECT
    family_ID,
    MIN(citing_filing_date) AS earliest_filing_date
  FROM `sc-patent-networks.sc_chapter3.citation-map-formatted`
  GROUP BY family_ID
),
filtered AS (
  SELECT
    t.*
  FROM `sc-patent-networks.sc_chapter3.citation-map-formatted` t
  JOIN earliest e
    ON t.family_ID = e.family_ID
   AND t.citing_filing_date = e.earliest_filing_date
)
SELECT
  family_ID,
  citing_filing_date,

  -- constant within family_ID by construction in citation-map-formatted
  ANY_VALUE(assignee_china) AS citing_assignee_china,

  COUNT(DISTINCT receiving_pub_number) AS n_distinct_papers_cited_first_date_total,
  COUNT(DISTINCT IF(receiving_assignee_china = 1, receiving_pub_number, NULL)) AS n_distinct_papers_cited_first_date_china,
  COUNT(DISTINCT IF(receiving_assignee_china = 0, receiving_pub_number, NULL)) AS n_distinct_papers_cited_first_date_nonchina

FROM filtered
GROUP BY family_ID, citing_filing_date;



CREATE TABLE `sc-patent-networks.sc_chapter3.citation_final_year` AS
SELECT
  family_ID,

  -- latest citing filing date within family
  MAX(citing_filing_date) AS citing_final_date,

  -- constant within family_ID by construction
  ANY_VALUE(assignee_china) as citing_assignee_china,

  -- counts of receiving publications (distinct)
  COUNT(DISTINCT receiving_pub_number) AS n_distinct_papers_cited_alltime_total,
  COUNT(DISTINCT IF(receiving_assignee_china = 1, receiving_pub_number, NULL)) AS n_distinct_papers_cited_alltime_china,
  COUNT(DISTINCT IF(receiving_assignee_china = 0, receiving_pub_number, NULL)) AS n_distinct_papers_cited_alltime_nonchina

FROM `sc-patent-networks.sc_chapter3.citation-map-formatted`
GROUP BY family_ID;


CREATE TABLE `sc-patent-networks.sc_chapter3.citation-withinfamily-dep-variable` AS

SELECT
  e.family_ID,
  e.citing_assignee_china,
  -- keep timing info if useful
  e.citing_filing_date ,
  l.citing_final_date,

  -- earliest counts
  e.n_distinct_papers_cited_first_date_total,
  e.n_distinct_papers_cited_first_date_china,
  e.n_distinct_papers_cited_first_date_nonchina,

  -- latest counts
  l.n_distinct_papers_cited_alltime_total,
  l.n_distinct_papers_cited_alltime_china,
  l.n_distinct_papers_cited_alltime_nonchina,

  -- differences
  l.n_distinct_papers_cited_alltime_total - e.n_distinct_papers_cited_first_date_total  AS diff_total,
  l.n_distinct_papers_cited_alltime_china - e.n_distinct_papers_cited_first_date_china  AS diff_china,
  l.n_distinct_papers_cited_alltime_nonchina - e.n_distinct_papers_cited_first_date_nonchina  AS diff_nonchina,


FROM `sc-patent-networks.sc_chapter3.citation_priority_year` e
JOIN `sc-patent-networks.sc_chapter3.citation_final_year` l
  ON e.family_ID = l.family_ID;
*/

-- clean up all the temp tables that were created

DROP TABLE IF EXISTS `sc-patent-networks.sc_chapter3.temp_table2aa`;
DROP TABLE IF EXISTS `sc-patent-networks.sc_chapter3.temp_table_2b`;
DROP TABLE IF EXISTS `sc-patent-networks.sc_chapter3.temp_table_2c`;
DROP TABLE IF EXISTS `sc-patent-networks.sc_chapter3.temp_table_2d`;
DROP TABLE IF EXISTS `sc-patent-networks.sc_chapter3.temp_table_2e`;
DROP TABLE IF EXISTS `sc-patent-networks.sc_chapter3.temp_table_2f`;
DROP TABLE IF EXISTS `sc-patent-networks.sc_chapter3.temp_table_2g`;



