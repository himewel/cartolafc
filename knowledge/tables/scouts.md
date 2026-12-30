---
type: Hive Table
title: scouts
description: One row per player in one match, with Cartola points, price, and scout stats.
resource: hive://hive:10000/gold/scouts
tags: [gold, scouts, performance]
status: stable
generated: { by: grok-build/okf, at: "2026-12-30T13:40:00Z" }
sources:
  - id: gold-ddl
    resource: https://github.com/himewel/cartolafc/blob/main/hive/scripts/create_managed_tables.hql
    title: Gold managed table DDL
  - id: silver-ddl
    resource: https://github.com/himewel/cartolafc/blob/main/hive/scripts/create_external_tables.hql
    title: Silver external table DDL
  - id: schema-yaml
    resource: https://github.com/himewel/cartolafc/blob/main/airflow/include/schema.yaml
    title: Silver Parquet schema
  - id: daily-transformer
    resource: https://github.com/himewel/cartolafc/blob/main/airflow/include/transformers/transformer_2021.py
    title: Daily scouts transformer
---

# Schema

| Column | Type | Description |
| --- | --- | --- |
| `partidaid` | STRING | UUID da partida |
| `atletaid` | INT | ID do atleta |
| `clubeid` | INT | ID do clube do atleta |
| `posicaoid` | INT | ID da posição do atleta |
| `pontos` | DOUBLE | Pontuação do atleta nesta rodada |
| `pontosmedia` | DOUBLE | Média de pontos do atleta até esta rodada, including the current round |
| `preco` | DOUBLE | Preço do atleta nesta rodada |
| `precovariacao` | DOUBLE | Variação do preço da rodada passada para esta |
| `fs` | DOUBLE | Faltas sofridas |
| `pe` | DOUBLE | Passes errados |
| `a` | DOUBLE | Assistências |
| `ft` | DOUBLE | Finalizações na trave |
| `fd` | DOUBLE | Finalizações defendidas |
| `ff` | DOUBLE | Finalizações para fora |
| `g` | DOUBLE | Gols |
| `i` | DOUBLE | Impedimentos |
| `pp` | DOUBLE | Penaltis perdidos |
| `rb` | DOUBLE | Roubadas de bola |
| `fc` | DOUBLE | Faltas cometidas |
| `gc` | DOUBLE | Gols contras |
| `ca` | DOUBLE | Cartões amarelos |
| `cv` | DOUBLE | Cartões vermelhos |
| `sg` | DOUBLE | Jogo sem sofrer gols |
| `dd` | DOUBLE | Defesas difíceis |
| `dp` | DOUBLE | Defesa de pênaltis |
| `gs` | DOUBLE | Gols sofridos |
| `temporada` | INT | Temporada da partida. Partition key. |

DDL uses camelCase (`partidaID`, `pontosMedia`). Hive returns lowercase names in queries.[^gold-ddl][^silver-ddl][^schema-yaml]

# Joins

- [partidas](partidas.md) on `partidaid` for `rodada` and match context.
- [atletas](atletas.md) on `atletaid` for `apelido`.
- [clubes](clubes.md) on `clubeid` for club name.
- [posicoes](posicoes.md) on `posicaoid` for position abbreviation.
- Prefer [scouts_full](../views/scouts_full.md) when the question needs names rather than IDs.

# Notes

- Grain: one player in one match.
- History seasons keep players who participated (`Participou > 0`).
- Daily silver scouts keep only players with `entrou_em_campo`. `pontosMedia`, `preco`, `precoVariacao`, and `DD` are written as `0`. API fields `PI` and `DS` become `PE` and `RB`.[^daily-transformer]
- Daily gold is not refreshed by [cartolafc_daily](../pipelines/cartolafc-daily.md).
- Canonical analyses: [best lineup](../metrics/best-lineup.md), [best player per season](../metrics/best-player-per-season.md), [season row counts](../metrics/season-row-counts.md).

[^gold-ddl]: Gold managed table DDL
[^silver-ddl]: Silver external table DDL
[^schema-yaml]: Silver Parquet schema
[^daily-transformer]: Daily scouts transformer
