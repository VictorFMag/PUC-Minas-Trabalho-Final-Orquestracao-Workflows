-- Top N filmes por gênero pela nota ponderada (fórmula bayesiana do IMDb Top 250):
--   WR = v/(v+m) * R + m/(v+m) * C
-- Evita que um filme com nota 9.8 e 40 votos passe na frente de um clássico.
DELETE FROM gold.top_movies_by_genre WHERE snapshot_date = %(sd)s;

WITH r AS (
    SELECT tconst, average_rating AS rating, num_votes AS votes
    FROM silver.ratings_history
    WHERE snapshot_date = %(sd)s
),
c AS (  -- média global de referência (filmes com volume mínimo de votos)
    SELECT avg(rating) AS mean_rating FROM r WHERE votes >= 1000
),
scored AS (
    SELECT r.tconst, g.genre, m.primary_title, m.start_year, r.rating, r.votes,
           (r.votes::numeric / (r.votes + %(m)s)) * r.rating
         + (%(m)s::numeric / (r.votes + %(m)s)) * c.mean_rating AS wr
    FROM r
    JOIN silver.movies m       USING (tconst)
    JOIN silver.movie_genres g USING (tconst)
    CROSS JOIN c
    WHERE r.votes >= %(min_votes)s
      AND NOT m.is_adult
),
ranked AS (
    SELECT *, row_number() OVER (PARTITION BY genre ORDER BY wr DESC, votes DESC, tconst) AS rk
    FROM scored
)
INSERT INTO gold.top_movies_by_genre
    (snapshot_date, genre, rank, tconst, title, start_year, average_rating, num_votes, weighted_rating)
SELECT %(sd)s, genre, rk, tconst, primary_title, start_year, rating, votes, round(wr, 3)
FROM ranked
WHERE rk <= %(top_n)s;
