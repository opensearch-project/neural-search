# CHANGELOG
All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html). See the [CONTRIBUTING guide](./CONTRIBUTING.md#Changelog) for instructions on how to add changelog entries.

## [Unreleased 3.x](https://github.com/opensearch-project/neural-search/compare/main...HEAD)

### Features

### Enhancements
* [Seismic] Reduce per-document allocations during sparse search and preserve document ID order beyond 2^24 ([#2141](https://github.com/opensearch-project/neural-search/pull/2141))
* [Hybrid Query] Allow `sort: [_score, <field>]` without `collapse` and page it with `search_after`, also fixes per-sub-query windows for field sorts, #2042 ([#2082](https://github.com/opensearch-project/neural-search/pull/2082))
* [Seismic] Allocate the merge's doc ID mapping arrays once per clustering batch instead of once per term, #2120 ([#2121](https://github.com/opensearch-project/neural-search/pull/2121))

### Bug Fixes
* [Hybrid Query] Fix hybrid queries that target one shard (a one-shard index, `routing`, or `preference=_shards`) failing with HTTP 500 or returning wrong documents when the shard request cache answers them, #2136 ([#2142](https://github.com/opensearch-project/neural-search/pull/2142))
* [Hybrid Query] Keep fused-hybrid profile labels contiguous when an outer fused hybrid is nested below a compound query ([#2132](https://github.com/opensearch-project/neural-search/pull/2132))
* [Text Chunking] Fix `fixed_char_length` splitting surrogate pairs (e.g. CJK Extension B characters and emoji) at chunk boundaries; `char_limit` now counts code points ([#2061](https://github.com/opensearch-project/neural-search/pull/2061))
* [Hybrid Query] Fix fused mode merging two documents that share an `_id` on different shards of one index under custom routing: fusion now keys each document by its shard as well, and round 2 scores each document only on its own shard, so both come back with their own scores and a page past the ranked documents drops the one that was not ranked, #1952 ([#2118](https://github.com/opensearch-project/neural-search/pull/2118))
* [Hybrid Query] Reject a classic hybrid query in a `boosting` query's `positive` clause or wrapped inside a sub-query of a top-level hybrid query with HTTP 400, instead of possibly returning un-normalized scores, #517 ([#2117](https://github.com/opensearch-project/neural-search/pull/2117))
* [Hybrid Query] Fix `explain: true` on a field-sorted hybrid query ordering the explanations by score, and filtering them by `min_score`, when the first shard result is empty: the explain step now uses the sort of the combination step ([#2114](https://github.com/opensearch-project/neural-search/pull/2114))
* [Hybrid Query] Fix `explain: true` changing the `_score` values and, for `z_score`, the hit order of a classic hybrid query: scores are now normalized once, and the explanation's top node matches its children ([#2104](https://github.com/opensearch-project/neural-search/pull/2104))
* [Hybrid Query] Fix `hits.total.relation` reporting `eq` instead of `gte` when more documents match than `track_total_hits` and a shard stops counting at that value ([#2100](https://github.com/opensearch-project/neural-search/pull/2100))
* [Hybrid Query] Point the `sort: [_score, <field>]` without `collapse` version gate at the release that ships it, so a rolling upgrade no longer accepts the shape while a node that cannot order such a page is still in the cluster ([#2103](https://github.com/opensearch-project/neural-search/pull/2103))
* [Hybrid Query] Fix concurrent segment search changing hybrid query results: each shard now keeps at most `pagination_depth` (or `size`) hits per sub-query. Score-ordered, field-sorted and default-mode `collapse` results no longer depend on the segment layout, `rescore` runs once per shard, single-shard requests fetch only the kept hits, and pages beyond `pagination_depth` return "Reached end of result"; distinct-groups collapse not affected ([#2093](https://github.com/opensearch-project/neural-search/pull/2093))
* [Hybrid Query] Fix concurrent sorted hybrid queries returning wrong documents or failing with runtime exception ([#2089](https://github.com/opensearch-project/neural-search/pull/2089))
* [Hybrid Query] Resolve the index default search pipeline as core does when a targeted index sets it to `_none`, for `fusion: "pipeline"` and top-level `weights` ([#2084](https://github.com/opensearch-project/neural-search/pull/2084))
* [Hybrid Query] Fixed hybrid query without search pipeline, it runs run fusion mode with default techniques ([#2084](https://github.com/opensearch-project/neural-search/pull/2084))
* [Hybrid Query] Fix inaccurate hits.total.value on hybrid queries with a small size, caused by top-k heap eviction feeding min-competitive-score pruning before track_total_hits' threshold was reached ([opensearch-project/OpenSearch#22823](https://github.com/opensearch-project/OpenSearch/issues/22823))
* [Seismic] Fix seismic search skipping documents or scoring them with another document's vector on a forward-index cache miss, and returning no hits on OpenSearch 3.11 ([#2130](https://github.com/opensearch-project/neural-search/pull/2130))
* [Hybrid Query] Keep collecting competitive collapse groups after reaching the `track_total_hits` threshold ([#2137](https://github.com/opensearch-project/neural-search/pull/2137))
* [Hybrid Query] Prevent lost updates to the shared hit counter from delaying pruning and early termination during concurrent segment search ([#2144](https://github.com/opensearch-project/neural-search/pull/2144))

### Infrastructure
- Add SPDX license header checker and missing headers ([#1970](https://github.com/opensearch-project/neural-search/pull/1970))
* Expect the security plugin to refuse a term suggester on a DLS-restricted hybrid request, as it now does since [opensearch-project/security#6840](https://github.com/opensearch-project/security/pull/6840) ([#2125](https://github.com/opensearch-project/neural-search/pull/2125))
* Fix flaky hybrid collapse collector tests by keeping insertion order when the test index is force-merged ([#2075](https://github.com/opensearch-project/neural-search/issues/2075))
* Add a multi-segment index writer helper to the hybrid collapse collector tests ([#2095](https://github.com/opensearch-project/neural-search/pull/2095))
* Hold the hybrid query's fused-mode version gate at the release that shipped it, instead of at the version under development, so the guard test stops failing once the branch version moves ahead ([#2101](https://github.com/opensearch-project/neural-search/pull/2101))
* Classify `SearchRequest#skipIndexAwareProcessors`, added upstream by [opensearch-project/OpenSearch#23708](https://github.com/opensearch-project/OpenSearch/pull/23708), as not propagated to a fused-mode leg, so the `CandidateScope` guard test stops failing once the 3.11 snapshot carries the new field ([#2116](https://github.com/opensearch-project/neural-search/pull/2116))
* Expect the security plugin to refuse a term suggester on a DLS-restricted hybrid request, as it now does since [opensearch-project/security#6840](https://github.com/opensearch-project/security/pull/6840) ([#2125](https://github.com/opensearch-project/neural-search/pull/2125))
* Stop the hybrid query explain tests from asserting the segment-local Lucene doc id that Lucene embeds in a term weight explanation, so a background merge that packs two documents of one shard into a single segment no longer fails them ([#2124](https://github.com/opensearch-project/neural-search/pull/2124))

### Documentation

### Maintenance
* Bump `org.json:json` from 20231013 to 20261213 to address CVE-2026-59171 ([#2134](https://github.com/opensearch-project/neural-search/pull/2134))

### Refactoring
* Decouple hybrid query builder tests from k-NN types ([#2131](https://github.com/opensearch-project/neural-search/pull/2131))
