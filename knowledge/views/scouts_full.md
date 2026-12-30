---
type: Hive View
title: scouts_full
description: Player-round view that joins gold scouts to match, club, player, and position names.
resource: hive://hive:10000/superset/scouts_full
tags: [superset, scouts, view]
status: stable
generated: { by: grok-build/okf, at: "2026-12-30T13:40:00Z" }
sources:
  - id: view-ddl
    resource: https://github.com/himewel/cartolafc/blob/main/hive/scripts/create_view_tables.hql
    title: Superset view DDL
---

# Schema

| Column | Description |
| --- | --- |
| `temporada` | Temporada da partida |
| `rodada` | Rodada em que a partida ocorreu |
| `clube` | Nome do clube |
| `jogador` | Nome do atleta (`atletas.apelido`) |
| `posicao` | Uppercased position abbreviation |
| `pontos` | Pontuação do atleta nesta rodada |
| `media` | Média de pontos até esta rodada |
| `preco` | Preço do atleta nesta rodada |
| `variacao` | Variação do preço |
| `fs` ... `gs` | Same scout stats as [gold.scouts](../tables/scouts.md) |

[^view-ddl]

# Joins

Built from [gold.scouts](../tables/scouts.md) left-joined to [gold.partidas](../tables/partidas.md), [gold.clubes](../tables/clubes.md), [gold.atletas](../tables/atletas.md), and [gold.posicoes](../tables/posicoes.md).[^view-ddl]

# Notes

- Use this view for player-performance questions that need names.
- Canonical ranking SQL in [best lineup](../metrics/best-lineup.md) and [best player per season](../metrics/best-player-per-season.md) queries gold tables directly, not this view.
- `posicao` is `UPPER(posicoes.abreviacao)`, so it is `GOL` rather than `gol`.
- Because gold `atletas` keeps only the latest season per player, historical scout rows still join to the latest nickname.

[^view-ddl]: Superset view DDL
