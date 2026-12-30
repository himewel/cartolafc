---
type: Metric
title: Home teams
description: Count of distinct clubs that appear as the home side.
tags: [metric, partidas, clubes]
status: stable
generated: { by: grok-build/okf, at: "2026-12-30T18:10:00Z" }
sources:
  - id: gold-ddl
    resource: https://github.com/himewel/cartolafc/blob/main/hive/scripts/create_managed_tables.hql
    title: Gold managed table DDL
---

# Definition

Count distinct `clubemandanteid` values in [gold.partidas](../tables/partidas.md).[^gold-ddl]

# Examples

```sql
SELECT COUNT(DISTINCT(clubemandanteid))
FROM gold.partidas
```

[^gold-ddl]: Gold managed table DDL
