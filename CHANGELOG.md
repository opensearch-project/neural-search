# CHANGELOG
All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html). See the [CONTRIBUTING guide](./CONTRIBUTING.md#Changelog) for instructions on how to add changelog entries.

## [Unreleased 3.x](https://github.com/opensearch-project/neural-search/compare/main...HEAD)

### Features

### Enhancements
* [Hybrid Query] Allow `sort: [_score, <field>]` without `collapse` and page it with `search_after`, also fixes per-sub-query windows for field sorts, #2042 ([#2082](https://github.com/opensearch-project/neural-search/pull/2082))

### Bug Fixes
* [Hybrid Query] Fix fused mode merging two documents that share an `_id` on different shards of one index under custom routing: fusion now keys each document by its shard as well, and round 2 scores each document only on its own shard, so both come back with their own scores and a page past the ranked documents drops the one that was not ranked, #1952 ([#2118](https://github.com/opensearch-project/neural-search/pull/2118))
* [Hybrid Query] Reject a classic hybrid query inside a `boosting` query instead of silently skipping score normalization. These requests returned HTTP 200 with un-normalized scores and now fail with HTTP 400: a `boosting` query with a hybrid at any depth in its `positive` or `negative` clause (for example `boosting > bool > hybrid`), also when a `wrapper` or `template` query holds the hybrid. The `negative` clause is checked by the coordinating node wherever the `boosting` query sits, the sub-queries of a top-level hybrid included, and `_explain` and `_validate/query` (`valid: false`) refuse it too; this applies on a node as soon as it is upgraded. The `positive` clause is checked by the shard, which now finds a wrapped hybrid through Lucene's query visitor instead of a list of wrapper types, and so is a hybrid wrapped inside a sub-query of a top-level hybrid in classic mode (for example `hybrid > function_score > hybrid` or `hybrid > boosting > hybrid`), both only once every node runs 3.11, so a rolling upgrade does not answer with failed shards and partial hits. With the same switch, a hybrid under a `nested` query inside a `script_score` query, refused before, is served like any other hybrid under a `nested` query, which is otherwise unchanged, #517 ([#2117](https://github.com/opensearch-project/neural-search/pull/2117))
* [Hybrid Query] Fix `explain: true` on a field-sorted hybrid query ordering the explanations by score, and filtering them by `min_score`, when the first shard result is empty: the explain step now uses the sort of the combination step ([#2114](https://github.com/opensearch-project/neural-search/pull/2114))
* [Hybrid Query] Fix `explain: true` changing the `_score` values and, for `z_score`, the hit order of a classic hybrid query: scores are now normalized once, and the explanation's top node matches its children ([#2104](https://github.com/opensearch-project/neural-search/pull/2104))
* [Hybrid Query] Point the `sort: [_score, <field>]` without `collapse` version gate at the release that ships it, so a rolling upgrade no longer accepts the shape while a node that cannot order such a page is still in the cluster ([#2103](https://github.com/opensearch-project/neural-search/pull/2103))
* [Hybrid Query] Fix concurrent segment search changing hybrid query results: each shard now keeps at most `pagination_depth` (or `size`) hits per sub-query. Score-ordered, field-sorted and default-mode `collapse` results no longer depend on the segment layout, `rescore` runs once per shard, single-shard requests fetch only the kept hits, and pages beyond `pagination_depth` return "Reached end of result"; distinct-groups collapse not affected ([#2093](https://github.com/opensearch-project/neural-search/pull/2093))
* [Hybrid Query] Fix concurrent sorted hybrid queries returning wrong documents or failing with runtime exception ([#2089](https://github.com/opensearch-project/neural-search/pull/2089))
* [Hybrid Query] Resolve the index default search pipeline as core does when a targeted index sets it to `_none`, for `fusion: "pipeline"` and top-level `weights` ([#2084](https://github.com/opensearch-project/neural-search/pull/2084))
* [Hybrid Query] Fixed hybrid query without search pipeline, it runs run fusion mode with default techniques ([#2084](https://github.com/opensearch-project/neural-search/pull/2084))
* [Hybrid Query] Fix inaccurate hits.total.value on hybrid queries with a small size, caused by top-k heap eviction feeding min-competitive-score pruning before track_total_hits' threshold was reached ([opensearch-project/OpenSearch#22823](https://github.com/opensearch-project/OpenSearch/issues/22823))

### Infrastructure
* Fix flaky hybrid collapse collector tests by keeping insertion order when the test index is force-merged ([#2075](https://github.com/opensearch-project/neural-search/issues/2075))
* Add a multi-segment index writer helper to the hybrid collapse collector tests ([#2095](https://github.com/opensearch-project/neural-search/pull/2095))
* Hold the hybrid query's fused-mode version gate at the release that shipped it, instead of at the version under development, so the guard test stops failing once the branch version moves ahead ([#2101](https://github.com/opensearch-project/neural-search/pull/2101))
* Classify `SearchRequest#skipIndexAwareProcessors`, added upstream by [opensearch-project/OpenSearch#23708](https://github.com/opensearch-project/OpenSearch/pull/23708), as not propagated to a fused-mode leg, so the `CandidateScope` guard test stops failing once the 3.11 snapshot carries the new field ([#2116](https://github.com/opensearch-project/neural-search/pull/2116))

### Documentation

### Maintenance

### Refactoring
