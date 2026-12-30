---
type: Hive View
title: partidas_full
description: Match view that joins gold partidas to club names for the clubs dashboard.
resource: hive://hive:10000/superset/partidas_full
tags: [superset, partidas, view]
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
| `mandante` | Nome do clube mandante |
| `placarmandante` | Placar do clube mandante |
| `placarvisitante` | Placar do clube visitante |
| `visitante` | Nome do clube visitante |
| `resultado` | `Casa`, `Visitante`, or `Empate` |

The view DDL names the home score `placarMandate`. Hive exposes it lowercased.[^view-ddl]

# Joins

Built from [gold.partidas](../tables/partidas.md) left-joined to [gold.clubes](../tables/clubes.md) twice, once for the home club and once for the away club.[^view-ddl]

# Notes

- Use this view for dashboard-style match questions that need club names.
- Use [gold.partidas](../tables/partidas.md) for the canonical win/draw counts in [home victories](../metrics/home-victories.md), [visitor victories](../metrics/visitor-victories.md), and [draws](../metrics/draws.md).
- `resultado` keeps the same values as gold: `Casa`, `Visitante`, `Empate`.

[^view-ddl]: Superset view DDL
