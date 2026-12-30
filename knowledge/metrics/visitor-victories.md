---
type: Metric
title: Visitor victories
description: Count of matches won by the away club.
tags: [metric, partidas, resultado]
status: stable
generated: { by: grok-build/okf, at: "2026-12-30T18:10:00Z" }
sources:
  - id: gold-ddl
    resource: https://github.com/himewel/cartolafc/blob/main/hive/scripts/create_managed_tables.hql
    title: Gold managed table DDL
---

# Definition

Count rows in [gold.partidas](../tables/partidas.md) where `resultado = 'Visitante'`.[^gold-ddl]

# Examples

```sql
SELECT COUNT(1)
FROM gold.partidas
WHERE resultado = 'Visitante'
```

[^gold-ddl]: Gold managed table DDL
