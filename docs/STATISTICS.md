# Communication statistics

## Local fixture

These figures came from the completed 12-row edge-case runs. Each configuration counted 22 retained occurrences and produced five scored trigrams. The measurements predate the current combiner cap, Job 2 equal-count coalescing, and Job 3 distinct-key counter.

| Configuration | Job | Records to reducers | Shuffle bytes | Distinct keys |
|---|---|---:|---:|---:|
| Pairs, combiner off | 1 · Counts | 9 | 305 | 6 |
| Pairs, combiner off | 2 · Bucket statistics | 9 | 384 | 5 |
| Pairs, combiner on | 1 · Counts | 6 | 207 | 6 |
| Pairs, combiner on | 2 · Bucket statistics | 5 | 216 | 5 |
| Stripes, combiner off | 1 · Counts | 9 | 350 | 3 |
| Stripes, combiner off | 2 · Bucket statistics | 9 | 384 | 5 |
| Stripes, combiner on | 1 · Counts | 3 | 189 | 3 |
| Stripes, combiner on | 2 · Bucket statistics | 5 | 216 | 5 |
| All four configurations | 3 · Scoring join | 11 | 430 | 9 |
| All four configurations | 4 · Final sort | 5 | 151 | 4 |

For Job 3, the original Hadoop logs reported six reducer groups. The fixture has five statistics keys for frequencies 1 through 5, plus four trigram keys for 2, 3, 5, and 7. That gives nine distinct tagged keys. Job 1’s distinct keys are trigrams in pairs and two-word prefixes in stripes.

With aggregation on, pairs sent six records and stripes sent three. With aggregation off, each sent nine records and stripes used 45 more shuffle bytes on this fixture. Stripes packages the counts in a map, so the benefit depends on how many continuations it can combine before the shuffle.

## Real SequenceFile measurements

| Input | Configuration | Job 1 records | Job 1 shuffle bytes | Final scored rows |
|---|---|---:|---:|---:|
| 200,000 rows | Pairs, combiner on | 2,207 | 35,367 | 1,902 |
| 10,000,000 rows | Pairs, combiner on | 65,336 | 1,047,708 | 63,805 |

Stripes with the combiner on reproduced all 1,902 rows from the same 200,000-row SequenceFile. See the [benchmark](EMR_BENCHMARK.md) for runtime measurements on the larger sample.

## Full corpus

The full-corpus report requires four completed runs with the current counters. [Generate the report from the run manifests](SUBMISSION.md).
