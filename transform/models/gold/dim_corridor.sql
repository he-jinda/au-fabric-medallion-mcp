-- One row per weather corridor, and one for every other place.
SELECT corridor_code, corridor_name, corridor_sort
FROM {{ source("gold_input", "corridor_names") }}
