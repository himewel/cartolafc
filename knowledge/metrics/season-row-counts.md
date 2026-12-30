---
type: Metric
title: Season row counts
description: Scout rows and distinct players and matches per season.
tags: [metric, scouts, quality]
status: stable
generated: { by: grok-build/okf, at: "2026-12-30T13:40:00Z" }
sources:
  - id: row-count-sql
    resource: https://github.com/himewel/cartolafc/blob/main/docs/sql/row_count.sql
    title: Row count SQL
---

# Definition

Group [gold.scouts](../tables/scouts.md) by `temporada` and count scout rows, distinct `atletaid`, and distinct `partidaid`.[^row-count-sql]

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

[^row-count-sql]: Row count SQL
