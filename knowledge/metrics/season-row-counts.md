---
type: Metric
title: Season row counts
description: Scout rows and distinct players and matches per season.
tags: [metric, scouts, quality]
status: stable
generated: { by: grok-build/okf, at: "2026-12-30T18:10:00Z" }
sources:
  - id: gold-ddl
    resource: https://github.com/himewel/cartolafc/blob/main/hive/scripts/create_managed_tables.hql
    title: Gold managed table DDL
---

# Definition

Group [gold.scouts](../tables/scouts.md) by `temporada` and count scout rows, distinct `atletaid`, and distinct `partidaid`.[^gold-ddl]

# Examples

```sql
SELECT
    temporada,
    COUNT(1) AS scouts,
    COUNT(DISTINCT(atletaid)) AS atletas,
    COUNT(DISTINCT(partidaid)) AS partidas
FROM gold.scouts
GROUP BY temporada
```

[^gold-ddl]: Gold managed table DDL
