-- Diretores mais consistentes: média das notas de filmes relevantes
-- (pelo menos N filmes, cada um com volume mínimo de votos).
DELETE FROM gold.director_ranking WHERE snapshot_date = %(sd)s;

WITH films AS (
    SELECT d.nconst, m.tconst, m.primary_title, r.average_rating, r.num_votes
    FROM silver.movie_directors d
    JOIN silver.movies m          USING (tconst)
    JOIN silver.ratings_history r
      ON r.tconst = m.tconst AND r.snapshot_date = %(sd)s
    WHERE r.num_votes >= %(dir_min_votes)s
      AND NOT m.is_adult
),
agg AS (
    SELECT nconst,
           count(*)                   AS n_movies,
           avg(average_rating)        AS avg_rating,
           sum(num_votes)             AS total_votes
    FROM films
    GROUP BY nconst
    HAVING count(*) >= %(dir_min_movies)s
),
best AS (
    SELECT DISTINCT ON (nconst) nconst, primary_title, average_rating
    FROM films
    ORDER BY nconst, average_rating DESC, num_votes DESC
),
ranked AS (
    SELECT a.*, p.primary_name, b.primary_title AS best_title, b.average_rating AS best_rating,
           row_number() OVER (ORDER BY a.avg_rating DESC, a.total_votes DESC, a.nconst) AS rk
    FROM agg a
    JOIN best b          USING (nconst)
    JOIN silver.people p USING (nconst)
)
INSERT INTO gold.director_ranking
    (snapshot_date, rank, nconst, director, n_movies, avg_rating, total_votes, best_title, best_rating)
SELECT %(sd)s, rk, nconst, primary_name, n_movies, round(avg_rating, 2), total_votes,
       best_title, best_rating
FROM ranked
WHERE rk <= 100;
