---
type: Metric
title: Home victories
description: Count of matches won by the home club.
tags: [metric, partidas, resultado]
status: stable
generated: { by: grok-build/okf, at: "2026-12-30T13:40:00Z" }
sources:
  - id: home-victories-sql
    resource: https://github.com/himewel/cartolafc/blob/main/docs/sql/home_victories.sql
    title: Home victories SQL
---

# Definition

Count rows in [gold.partidas](../tables/partidas.md) where `resultado = 'Casa'`.[^home-victories-sql]

# Examples

```sql
SELECT COUNT(1)
FROM gold.partidas
WHERE resultado = 'Casa'
```

[^home-victories-sql]: Home victories SQL
