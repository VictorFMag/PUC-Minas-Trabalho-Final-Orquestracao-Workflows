-- Panorama por década x gênero: produção, nota média, engajamento e duração.
DELETE FROM gold.genre_decade_stats WHERE snapshot_date = %(sd)s;

WITH base AS (
    SELECT (m.start_year / 10) * 10 AS decade,
           g.genre,
           m.runtime_minutes,
           r.average_rating,
           r.num_votes
    FROM silver.movies m
    JOIN silver.movie_genres g USING (tconst)
    LEFT JOIN silver.ratings_history r
           ON r.tconst = m.tconst AND r.snapshot_date = %(sd)s
    WHERE m.start_year IS NOT NULL
      AND m.start_year <= extract(year FROM %(sd)s::date)
      AND NOT m.is_adult
)
INSERT INTO gold.genre_decade_stats
    (snapshot_date, decade, genre, n_movies, n_rated_movies, avg_rating, total_votes, median_runtime_min)
SELECT %(sd)s,
       decade,
       genre,
       count(*),
       count(average_rating) FILTER (WHERE num_votes >= 100),
       round(avg(average_rating) FILTER (WHERE num_votes >= 100), 2),
       COALESCE(sum(num_votes), 0),
       percentile_cont(0.5) WITHIN GROUP (ORDER BY runtime_minutes)
FROM base
GROUP BY decade, genre;
