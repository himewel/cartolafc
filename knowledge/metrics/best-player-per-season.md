---
type: Metric
title: Best player per season
description: Highest single-round Cartola score in each season.
tags: [metric, scouts, ranking]
status: stable
generated: { by: grok-build/okf, at: "2026-12-30T18:10:00Z" }
sources:
  - id: gold-ddl
    resource: https://github.com/himewel/cartolafc/blob/main/hive/scripts/create_managed_tables.hql
    title: Gold managed table DDL
---

# Definition

For each `temporada`, rank [gold.scouts](../tables/scouts.md) by `pontos` and keep rank 1. Ties can return more than one player per season because the query uses `RANK()`.[^gold-ddl]

# Examples

```sql
SELECT temporada, rodada, clube, jogador, pontos, media
FROM (
    SELECT
        scouts.temporada,
        partidas.rodada,
        clubes.nome AS clube,
        atletas.apelido AS jogador,
        scouts.pontos,
        scouts.pontosmedia AS media,
        RANK() OVER (
            PARTITION BY scouts.temporada
            ORDER BY scouts.pontos DESC
        ) AS scoutrank
    FROM gold.scouts AS scouts
    JOIN gold.clubes AS clubes
        ON clubes.clubeid  = scouts.clubeid
    JOIN gold.partidas AS partidas
        ON partidas.partidaid = scouts.partidaid
    JOIN gold.atletas AS atletas
        ON atletas.atletaid = scouts.atletaid
) ranked_scouts
WHERE ranked_scouts.scoutrank = 1
ORDER BY ranked_scouts.pontos DESC;
```

[^gold-ddl]: Gold managed table DDL
