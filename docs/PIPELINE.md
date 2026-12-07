# Word Prediction — System Pipeline

## Overall System Architecture

```mermaid
flowchart TD
    A["Google 3-Gram Dataset — Amazon S3"]
    A --> B["Job 1 — Trigram Counting"]

    B --> C["Pairs Implementation"]
    B --> D["Stripes Implementation"]

    C --> E["Trigram Counts<br/>trigram → (c0, c1)"]
    D --> E

    E --> F["Job 2 — Frequency Statistics"]
    F --> G["Statistics per r<br/>r → (N0, N1, T01, T10)"]

    E --> H["Job 3 — Probability Calculation"]
    G --> H
    B --> N["Global Counter N"]
    N --> H

    H --> I["Trigram Probabilities"]
    I --> J["Job 4 — Global Sorting"]
    J --> K["Final Word Prediction Knowledge Base"]

    style A fill:#dbeafe,color:#000
    style B fill:#dcfce7,color:#000
    style C fill:#fef3c7,color:#000
    style D fill:#fef3c7,color:#000
    style F fill:#dcfce7,color:#000
    style H fill:#dcfce7,color:#000
    style J fill:#dcfce7,color:#000
    style K fill:#dbeafe,color:#000
```

Pairs and Stripes are alternative implementations of Job 1.
Jobs 2–4 are shared by both implementations.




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











## Job 2 — Frequency Statistics

```mermaid
flowchart TD
    A["Job 1 Output — SequenceFile<br/>black tea leaves → (1,0)<br/>coffee black hot → (1,0)<br/>coffee black strong → (7,2)<br/>green tea leaves → (1,0)<br/>hot tea cup → (1,0)"]

    A --> B["StatsMapper<br/>Emit contributions for c0 and c1<br/>Skip zero counts"]

    B --> C["1 → (1,0,0,0)<br/>1 → (1,0,0,0)<br/>7 → (1,0,2,0)<br/>2 → (0,1,0,7)<br/>1 → (1,0,0,0)<br/>1 → (1,0,0,0)"]

    C --> D{"Combiner enabled?"}

    D -->|Yes| E["Optional local aggregation<br/>Sum contributions per r"]
    D -->|No| F["Shuffle & Sort<br/>Group records by r"]
    E --> F

    F --> G["r = 1"]
    F --> H["r = 2"]
    F --> I["r = 7"]

    G --> J["StatsReducer<br/>Component-wise sum<br/>O(1) memory"]
    H --> J
    I --> J

    J --> K["Job 2 Output — SequenceFile<br/>1 → (4,0,0,0)<br/>2 → (0,1,0,7)<br/>7 → (1,0,2,0)"]

    K --> L["Job 3 — Probability Calculation"]

    style A fill:#dbeafe,color:#000
    style B fill:#dcfce7,color:#000
    style D fill:#fef3c7,color:#000
    style E fill:#fef3c7,color:#000
    style J fill:#dcfce7,color:#000
    style K fill:#dbeafe,color:#000
```

**Statistics format:** `(N0, N1, T01, T10)`

**Memory complexity:** O(1) per reduce call.

**Local test:** Passed.




## Job 3 — Probability Join

```mermaid
flowchart TD
    A["Job 1 Output<br/>Trigram → (c0, c1)"]
    B["Job 2 Output<br/>r → (N0, N1, T01, T10)"]
    N["Driver<br/>N = 24"]

    A --> C["TrigramMapper<br/>r = c0 + c1"]
    B --> D["StatsMapper"]

    C --> E["(r, 1) → Trigram"]
    D --> F["(r, 0) → Stats"]

    E --> G["Partitioner<br/>Partition by r"]
    F --> G

    G --> H["Sort<br/>By r, then tag"]
    H --> I["Grouping Comparator<br/>Group by r only"]

    I --> J["ProbReducer<br/>One reduce call per r"]
    N --> J

    J --> K{"First value is Stats?"}
    K -->|No| L["Skip group<br/>0/0"]
    K -->|Yes| M["Compute P once<br/>P = (T01 + T10) / (N × (N0 + N1))"]

    M --> O["Stream each trigram<br/>O(1) auxiliary memory"]
    O --> P["SequenceFile Output<br/>(w1, w2, P) → w3"]
    P --> Q["Job 4 — Global Sorting"]

    style A fill:#dbeafe,color:#1e3a5f
    style B fill:#dbeafe,color:#1e3a5f
    style C fill:#fef3c7,color:#78350f
    style D fill:#fef3c7,color:#78350f
    style G fill:#ede9fe,color:#4c1d95
    style H fill:#ede9fe,color:#4c1d95
    style I fill:#ede9fe,color:#4c1d95
    style J fill:#dcfce7,color:#14532d
    style L fill:#fee2e2,color:#991b1b
    style P fill:#dcfce7,color:#14532d
```




## Job 4 — Global Sorting

```mermaid
flowchart TD
    A["Job 3 Output<br/>Key: (w1, w2, P)<br/>Value: w3"]

    A --> B["InputSampler<br/>Sample input keys"]
    B --> C["Sort sampled keys<br/>Determine partition boundaries"]
    C --> D["Partition File"]

    A --> E["Identity Mapper<br/>Emit records unchanged"]
    E --> F["TotalOrderPartitioner"]
    D --> F

    F --> G["Partition 0"]
    F --> H["Partition 1"]

    G --> I["Shuffle & Sort<br/>w1, w2 ASC - P DESC"]
    H --> J["Shuffle & Sort<br/>w1, w2 ASC - P DESC"]

    I --> K["FinalReducer 0"]
    J --> L["FinalReducer 1"]

    K --> M["part-r-00000<br/>black tea leaves<br/>coffee black hot<br/>green tea leaves<br/>hot tea cup"]

    L --> N["part-r-00001<br/>red apple pie<br/>red apple juice<br/>sweet apple tart"]

    M --> O["Final Knowledge Base<br/>Globally sorted text output"]
    N --> O
```