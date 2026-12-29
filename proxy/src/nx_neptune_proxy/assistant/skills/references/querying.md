# Neptune openCypher Querying

openCypher patterns and limits for Neptune Analytics, the only query language
this app runs.

## Common patterns

```cypher
// find a node
MATCH (p:Person {name: 'Alice'}) RETURN p

// traverse one hop
MATCH (p:Person {name: 'Alice'})-[:KNOWS]->(friend) RETURN friend.name

// two hops, excluding the start node
MATCH (p:Person {name: 'Alice'})-[:KNOWS]->(friend)-[:KNOWS]->(fof)
WHERE fof <> p
RETURN DISTINCT fof.name
```

⚠️ Neptune openCypher does **not** support all Neo4j Cypher features:

- No `apoc` procedures
- No full-text index integration via Cypher
- `WITH` clause has limitations
- **Neptune Analytics silently drops label predicates inside `CASE` / `WHEN`.** Patterns like `CASE WHEN n:PhoneNumber THEN 'phone' WHEN n:Email THEN 'email' END` parse and run without error, but every branch evaluates to null — so downstream aggregations return 0 rows against a graph that actually matches. Use `labels(n)[0]` (returns the first label as a string) or a count-based aggregation:

  ```cypher
  // ❌ Silent fail on Neptune Analytics — returns 0 rows against a seeded graph
  MATCH (a1:Account)-[:USES]->(shared)<-[:USES]-(a2:Account)
  WHERE a1.id < a2.id
  WITH a1, a2, collect(DISTINCT CASE
      WHEN shared:PhoneNumber THEN 'phone'
      WHEN shared:Email THEN 'email'
    END) AS types
  WHERE size(types) >= 2
  RETURN a1.id, a2.id, types

  // ✅ Use labels(shared)[0] — returns the label as a string, aggregates correctly
  MATCH (a1:Account)-[:USES]->(shared)<-[:USES]-(a2:Account)
  WHERE a1.id < a2.id
  WITH a1, a2, collect(DISTINCT labels(shared)[0]) AS types
  WHERE size(types) >= 2
  RETURN a1.id, a2.id, types
  ```

`CALL { }` subqueries **are** supported (read-only; previously listed as incompatible in older migration guides).

## Common Mistakes

1. **Assuming full Cypher support** — Neptune openCypher is a subset of Neo4j.

## Additional Resources

- AWS docs: "Neptune openCypher reference"
