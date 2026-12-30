---
type: Metric
title: Visitor victories
description: Count of matches won by the away club.
tags: [metric, partidas, resultado]
status: stable
generated: { by: grok-build/okf, at: "2026-12-30T13:40:00Z" }
sources:
  - id: visitor-victories-sql
    resource: https://github.com/himewel/cartolafc/blob/main/docs/sql/visitor_victories.sql
    title: Visitor victories SQL
---

# Definition

Count rows in [gold.partidas](../tables/partidas.md) where `resultado = 'Visitante'`.[^visitor-victories-sql]

# Examples

```sql
SELECT COUNT(1)
FROM gold.partidas
WHERE resultado = 'Visitante'
```

[^visitor-victories-sql]: Visitor victories SQL
