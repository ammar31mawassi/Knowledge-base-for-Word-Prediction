# MapReduce Pipeline

## Job 1 — Pairs: Trigram Counts

**Purpose:** Filter input records and aggregate each trigram's occurrence counts in the two corpus parts.

```mermaid
flowchart TD
    A["Input Records<br/>coffee black strong — 3<br/>coffee black strong — 2<br/>coffee black hot — 1<br/>the black cat — 5<br/>broken line"]
    A --> B["Mapper: Parse and Filter"]
    B --> X["Discarded<br/>the black cat<br/>broken line"]
    B --> C["CorpusSplit<br/>Part 0 or Part 1"]
    C --> D["Mapper Output<br/>strong → (3,0)<br/>strong → (0,2)<br/>hot → (1,0)"]
    C --> N["Global Counter<br/>N = 3 + 2 + 1 = 6"]
    D --> E{"Combiner enabled?"}
    E -->|Yes| F["Optional Local Aggregation<br/>strong → (3,2)<br/>hot → (1,0)"]
    E -->|No| G["Shuffle and Sort"]
    F --> G
    G --> H["Group by Full Trigram<br/>All values for the same key"]
    H --> I["Reducer<br/>Sum c0 and c1"]
    I --> J["SequenceFile Output<br/>coffee black hot → (1,0)<br/>coffee black strong → (3,2)"]
    J --> K["Job 2"]
    N --> L["Driver reads N for Job 3"]
    classDef rejected fill:#fee2e2,stroke:#dc2626,color:#991b1b
    classDef output fill:#dcfce7,stroke:#16a34a,color:#166534
    classDef counter fill:#dbeafe,stroke:#2563eb,color:#1e40af
    class X rejected
    class J output
    class N,L counter
```

### Data flow

| Stage | Key | Value |
|---|---|---|
| Input | LongWritable | Text |
| Mapper | Full trigram (Text) | CountPair (c0, c1) |
| Combiner (optional) | Full trigram (Text) | Partial CountPair |
| Reducer | Full trigram (Text) | Total CountPair |

### Local test result

| Trigram | c0 | c1 | Total |
|---|---:|---:|---:|
| coffee black hot | 1 | 0 | 1 |
| coffee black strong | 3 | 2 | 5 |

**N = 6** (counted in the Mapper after filtering).

- The diagram abbreviates the trigram keys to their third word in intermediate nodes only. Actual keys are full trigrams.
- The illustrated combiner output assumes the two matching records are aggregated locally. Hadoop may skip the combiner or invoke it multiple times.
- Local splitting uses byte-offset parity; the real dataset key semantics still need verification on EMR.
- The reducer uses two running sums, requiring O(1) auxiliary memory per key.
- Job 1 writes typed SequenceFile records for Job 2. Passing N to Job 3 is planned, not yet implemented.
- Verified: local output with combiner enabled. Pending: comparison without combiner and EMR input test.
