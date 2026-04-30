SELECT a.category, AVG(f.popularity) AS avg_popularity
FROM fact_track_award f
JOIN dim_award a ON a.award_key = f.award_key
GROUP BY a.category
ORDER BY avg_popularity DESC;

SELECT award_year, COUNT(*) AS winners
FROM dim_award
WHERE winner = TRUE
GROUP BY award_year
ORDER BY award_year;

SELECT ar.artist_name, AVG(f.popularity) AS avg_popularity
FROM fact_track_award f
JOIN dim_track t ON t.track_key = f.track_key
JOIN dim_artist ar ON ar.artist_key = t.artist_key
GROUP BY ar.artist_name
ORDER BY avg_popularity DESC
LIMIT 10;

SELECT award_year, COUNT(*) AS winners
FROM dim_award
WHERE winner = TRUE
GROUP BY award_year
ORDER BY award_year;

SELECT a.award_year, AVG(f.popularity) AS avg_popularity
FROM fact_track_award f
JOIN dim_award a ON a.award_key = f.award_key
GROUP BY a.award_year
ORDER BY a.award_year;

SELECT t.track_name, ar.artist_name, f.danceability, f.energy, f.popularity
FROM fact_track_award f
JOIN dim_track t ON t.track_key = f.track_key
JOIN dim_artist ar ON ar.artist_key = t.artist_key
ORDER BY f.popularity DESC;
