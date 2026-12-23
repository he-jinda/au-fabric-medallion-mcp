-- Every stop_id ever published, whatever the capture date.
SELECT DISTINCT stop_id
FROM ({{ bronze_rows("raw_tfnsw_static_stops", {"stop_id": "VARCHAR"}) }})
WHERE stop_id IS NOT NULL
