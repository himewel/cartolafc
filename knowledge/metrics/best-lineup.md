---
type: Metric
title: Best lineup by position
description: Top-scoring players per Cartola lineup slot across all seasons since 2014.
tags: [metric, lineup, scouts]
status: stable
generated: { by: grok-build/okf, at: "2026-12-30T18:10:00Z" }
sources:
  - id: gold-ddl
    resource: https://github.com/himewel/cartolafc/blob/main/hive/scripts/create_managed_tables.hql
    title: Gold managed table DDL
---

# Definition

Rank [gold.scouts](../tables/scouts.md) by `pontos` inside each `posicaoid`, then keep:

- 1 goalkeeper (`gol`) and 1 coach (`tec`)
- 3 midfielders (`mei`) and 3 forwards (`ata`)
- 2 centre-backs (`zag`) and 2 full-backs (`lat`)

The query joins [partidas](../tables/partidas.md), [clubes](../tables/clubes.md), [atletas](../tables/atletas.md), and [posicoes](../tables/posicoes.md).[^gold-ddl]

# Examples

```sql
SELECT temporada, rodada, clube, jogador, pontos, media, posicao
FROM (
    SELECT
        scouts.temporada, partidas.rodada, clubes.nome AS clube,
        atletas.apelido AS jogador, scouts.pontos, scouts.pontosmedia AS media,
        posicoes.abreviacao AS posicao,
        RANK() OVER (PARTITION BY scouts.posicaoid ORDER BY scouts.pontos DESC) AS scoutsrank
    FROM gold.scouts
    JOIN gold.clubes ON scouts.clubeid = clubes.clubeid
    JOIN gold.partidas ON scouts.partidaid = partidas.partidaid
    JOIN gold.atletas ON scouts.atletaid = atletas.atletaid
    JOIN gold.posicoes ON scouts.posicaoid = posicoes.posicaoid
) ranked_players
WHERE
    (posicao IN ('gol', 'tec') AND scoutsrank = 1) OR
    (posicao IN ('mei', 'ata') AND scoutsrank <= 3) OR
    (posicao IN ('zag', 'lat') AND scoutsrank <= 2);
```

# Notes

- Filter on gold `posicoes.abreviacao`, which is lowercase in this query.
- Do not reuse `scouts_full.posicao` here; that view uppercases the abbreviation.

[^gold-ddl]: Gold managed table DDL
