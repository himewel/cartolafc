MSCK REPAIR TABLE silver.atletas;

TRUNCATE TABLE gold.atletas;

INSERT INTO gold.atletas (
    atletaID,
    apelido,
    temporada
)
SELECT
    atletaID,
    apelido,
    temporada
FROM (
    SELECT
        atletaID,
        apelido,
        temporada,
        ROW_NUMBER() OVER(
            PARTITION BY atletaid
            ORDER BY temporada DESC
        ) as rownumber
    FROM silver.atletas
) gold_row_numbers
WHERE rownumber = 1;

MSCK REPAIR TABLE gold.atletas;
