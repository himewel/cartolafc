---
type: Metric
title: Draws
description: Count of drawn matches.
tags: [metric, partidas, resultado]
status: stable
generated: { by: grok-build/okf, at: "2026-12-30T13:40:00Z" }
sources:
  - id: draws-sql
    resource: https://github.com/himewel/cartolafc/blob/main/docs/sql/draws.sql
    title: Draws SQL
---

# Definition

Count rows in [gold.partidas](../tables/partidas.md) where `resultado = 'Empate'`.[^draws-sql]

# Examples

```sql
SELECT COUNT(1)
FROM gold.partidas
WHERE resultado = 'Empate'
```

[^draws-sql]: Draws SQL
