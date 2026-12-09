-- Filmes "em alta": quem mais ganhou votos desde o snapshot anterior.
-- O IMDb só publica a foto do momento; a tendência só existe porque a Silver
-- guarda o histórico diário (silver.ratings_history).
DELETE FROM gold.trending_movies WHERE snapshot_date = %(sd)s;

WITH prev AS (
    SELECT max(snapshot_date) AS d
    FROM silver.ratings_history
    WHERE snapshot_date < %(sd)s
),
delta AS (
    SELECT c.tconst,
           prev.d               AS previous_snapshot,
           p.num_votes          AS votes_before,
           c.num_votes          AS votes_now,
           c.num_votes - p.num_votes AS votes_delta,
           p.average_rating     AS rating_before,
           c.average_rating     AS rating_now
    FROM silver.ratings_history c
    CROSS JOIN prev
    JOIN silver.ratings_history p
      ON p.tconst = c.tconst AND p.snapshot_date = prev.d
    WHERE c.snapshot_date = %(sd)s
      AND c.num_votes > p.num_votes
      AND p.num_votes >= 1000          -- ignora ruído de filmes quase sem votos
),
ranked AS (
    SELECT d.*, m.primary_title, m.start_year,
           row_number() OVER (ORDER BY d.votes_delta DESC, d.tconst) AS rk
    FROM delta d
    JOIN silver.movies m USING (tconst)
    WHERE NOT m.is_adult
)
INSERT INTO gold.trending_movies
    (snapshot_date, rank, tconst, title, start_year, previous_snapshot, votes_before,
     votes_now, votes_delta, votes_growth_pct, rating_before, rating_now)
SELECT %(sd)s, rk, tconst, primary_title, start_year, previous_snapshot, votes_before,
       votes_now, votes_delta, round(100.0 * votes_delta / votes_before, 2),
       rating_before, rating_now
FROM ranked
WHERE rk <= %(trending_n)s;
