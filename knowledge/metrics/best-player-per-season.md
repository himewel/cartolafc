---
type: Metric
title: Best player per season
description: Highest single-round Cartola score in each season.
tags: [metric, scouts, ranking]
status: stable
generated: { by: grok-build/okf, at: "2026-12-30T13:40:00Z" }
sources:
  - id: best-players-sql
    resource: https://github.com/himewel/cartolafc/blob/main/docs/sql/best_players.sql
    title: Best players SQL
---

# Definition

For each `temporada`, rank [gold.scouts](../tables/scouts.md) by `pontos` and keep rank 1. Ties can return more than one player per season because the query uses `RANK()`.[^best-players-sql]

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

[^best-players-sql]: Best players SQL
