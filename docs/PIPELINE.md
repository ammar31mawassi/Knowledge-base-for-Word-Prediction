# Word Prediction — System Pipeline

## Color Legend

| Color | Meaning |
|---|---|
| Blue | Input / Output data |
| Yellow | Mapper / Combiner |
| Purple | Sampling / Partitioning / Shuffle / Sort / Grouping |
| Green | Reducer / MapReduce Job |
| Red | Discarded / Skipped records |
| Cyan | Driver / Counter / Configuration |
| Gray | Intermediate records / Decisions |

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

    classDef data fill:#dbeafe,stroke:#2563eb,color:#1e3a5f
    classDef mapper fill:#fef3c7,stroke:#d97706,color:#78350f
    classDef reducer fill:#dcfce7,stroke:#16a34a,color:#14532d
    classDef control fill:#cffafe,stroke:#0891b2,color:#164e63

    class A,E,G,I,K data
    class B,C,D,F,H,J reducer
    class N control
```

Pairs and Stripes are alternative implementations of Job 1.
Jobs 2–4 are shared by both implementations.

---


## Job 1 — Trigram Counts

**Purpose:** Count the occurrences of each trigram
in both corpus parts.

Two implementations:
- Pairs
- Stripes

Both produce the same output: `(Text, CountPair)`.

### Job 1.1 — Pairs

```mermaid
flowchart TD
    A["Input Records<br/>coffee black strong — 3 — Part 0<br/>coffee black strong — 2 — Part 1<br/>coffee black hot — 1 — Part 0<br/>the black cat — 5<br/>broken line"]

    B["PairsMapper<br/>Parse and filter records"]
    X["Discarded Records<br/>Stop words / Invalid format"]
    C["CorpusSplit<br/>part = key % 2"]

    D["Mapper Output<br/>coffee black strong → (3,0)<br/>coffee black strong → (0,2)<br/>coffee black hot → (1,0)"]

    N["Counter N<br/>3 + 2 + 1 = 6"]

    E{"Combiner enabled?"}

    F["PairsReducer as Combiner<br/>Local aggregation"]

    F1["Combined Output<br/>coffee black strong → (3,2)<br/>coffee black hot → (1,0)"]

    G["Partition / Shuffle / Sort<br/>By full trigram: w1 w2 w3"]

    H1["Group 1<br/>coffee black hot<br/>[(1,0)]"]
    H2["Group 2<br/>coffee black strong<br/>[(3,2)]"]

    I1["PairsReducer<br/>Sum c0 and c1"]
    I2["PairsReducer<br/>Sum c0 and c1"]

    J["SequenceFile Output<br/>coffee black hot → (1,0)<br/>coffee black strong → (3,2)"]

    K["Job 2 — Frequency Statistics"]
    L["Driver reads N<br/>Passes N to Job 3"]

    A --> B
    B --> X
    B --> C
    C --> D
    D --> N
    N --> L

    D --> E
    E -->|Yes| F
    F --> F1
    F1 --> G
    E -->|No| G

    G --> H1
    G --> H2
    H1 --> I1
    H2 --> I2
    I1 --> J
    I2 --> J
    J --> K

    classDef data fill:#dbeafe,stroke:#2563eb,color:#1e3a5f
    classDef mapper fill:#fef3c7,stroke:#d97706,color:#78350f
    classDef shuffle fill:#ede9fe,stroke:#7c3aed,color:#4c1d95
    classDef reducer fill:#dcfce7,stroke:#16a34a,color:#14532d
    classDef rejected fill:#fee2e2,stroke:#dc2626,color:#991b1b
    classDef control fill:#cffafe,stroke:#0891b2,color:#164e63
    classDef intermediate fill:#f3f4f6,stroke:#6b7280,color:#374151

    class A,J data
    class B,C,F mapper
    class G shuffle
    class I1,I2,K reducer
    class X rejected
    class N,L control
    class D,E,F1,H1,H2 intermediate
```

#### Key and Value Types

| Component | Key | Value |
|---|---|---|
| Mapper | Full trigram | CountPair |
| Combiner | Full trigram | CountPair |
| Reducer | Full trigram | CountPair |

#### Important Notes

- Each full trigram is a separate key.
- Identical trigrams reach the same reducer.
- Different trigrams may reach different reducers.
- The reducer maintains only two counters.
- Reducer auxiliary memory: O(1).
- The same reducer class is used as the combiner.
- N is counted in the mapper.
- The combiner is optional.

---

### Job 1.2 — Stripes

```mermaid
flowchart TD
    A["Input Records<br/>coffee black strong — 3 — Part 0<br/>coffee black strong — 2 — Part 1<br/>coffee black hot — 1 — Part 0<br/>the black cat — 5<br/>broken line"]

    B["StripesMapper<br/>Parse and filter records"]
    X["Discarded Records<br/>Stop words / Invalid format"]
    C["CorpusSplit<br/>part = key % 2"]

    D["Mapper Output<br/>coffee black → {strong: (3,0)}<br/>coffee black → {strong: (0,2)}<br/>coffee black → {hot: (1,0)}"]

    N["Counter N<br/>3 + 2 + 1 = 6"]

    E{"Combiner enabled?"}

    F["StripesCombiner<br/>Merge local stripes using Hsum"]

    F1["Combined Output<br/>coffee black →<br/>{strong: (3,2), hot: (1,0)}"]

    G["Partition / Shuffle / Sort<br/>By prefix: w1 w2"]

    H["Single Group<br/>Key: coffee black<br/>All stripes of this prefix"]

    I["StripesReducer<br/>Merge all received stripes"]

    HS["Hsum in Memory<br/>strong → (3,2)<br/>hot → (1,0)"]

    FL["Flatten Hsum<br/>Reconstruct full trigrams"]

    J["SequenceFile Output<br/>coffee black hot → (1,0)<br/>coffee black strong → (3,2)"]

    K["Job 2 — Frequency Statistics"]
    L["Driver reads N<br/>Passes N to Job 3"]

    A --> B
    B --> X
    B --> C
    C --> D
    D --> N
    N --> L

    D --> E
    E -->|Yes| F
    F --> F1
    F1 --> G
    E -->|No| G

    G --> H
    H --> I
    I --> HS
    HS --> FL
    FL --> J
    J --> K

    classDef data fill:#dbeafe,stroke:#2563eb,color:#1e3a5f
    classDef mapper fill:#fef3c7,stroke:#d97706,color:#78350f
    classDef shuffle fill:#ede9fe,stroke:#7c3aed,color:#4c1d95
    classDef reducer fill:#dcfce7,stroke:#16a34a,color:#14532d
    classDef rejected fill:#fee2e2,stroke:#dc2626,color:#991b1b
    classDef control fill:#cffafe,stroke:#0891b2,color:#164e63
    classDef intermediate fill:#f3f4f6,stroke:#6b7280,color:#374151

    class A,J data
    class B,C,F mapper
    class G shuffle
    class I,HS,FL,K reducer
    class X rejected
    class N,L control
    class D,E,F1,H intermediate
```

#### Key and Value Types

| Component | Key | Value |
|---|---|---|
| Mapper | Prefix (w1 w2) | Stripe |
| Combiner | Prefix (w1 w2) | Stripe |
| Reducer | Full trigram | CountPair |

#### Important Notes

- Each mapper output contains a single-entry stripe.
- All trigrams sharing a prefix reach the same reducer.
- The combiner merges stripes locally.
- The reducer builds Hsum for the current prefix.
- Hsum is cleared before processing the next prefix.
- Reducer auxiliary memory: O(k), where k is the
  number of distinct third words for the current prefix.
- The combiner and reducer are separate classes
  because their output types differ.
- The reducer flattens Hsum into full trigram records.
- N is counted in the mapper.

---

### Job 1 — Pairs vs. Stripes

| Property | Pairs | Stripes |
|---|---|---|
| Mapper key | w1 w2 w3 | w1 w2 |
| Mapper value | CountPair | Stripe |
| Grouping | Full trigram | Prefix |
| Local aggregation | Identical trigrams | Identical prefixes |
| Combiner | PairsReducer | StripesCombiner |
| Reducer memory | O(1) | O(k) |
| Reducer output | Text, CountPair | Text, CountPair |
| Counter N | Same | Same |
| Jobs 2–4 | Unchanged | Unchanged |

Both implementations produce the same logical output,
regardless of whether the combiner is enabled.

The combiner examples assume that all illustrated
records are available in the same local aggregation
group. Hadoop does not guarantee combiner execution.

---


## Job 2 — Frequency Statistics

**Purpose:** Calculate the four frequency statistics for each r.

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

    classDef data fill:#dbeafe,stroke:#2563eb,color:#1e3a5f
    classDef mapper fill:#fef3c7,stroke:#d97706,color:#78350f
    classDef shuffle fill:#ede9fe,stroke:#7c3aed,color:#4c1d95
    classDef reducer fill:#dcfce7,stroke:#16a34a,color:#14532d
    classDef intermediate fill:#f3f4f6,stroke:#6b7280,color:#374151

    class A,K data
    class B,E mapper
    class F shuffle
    class J,L reducer
    class C,D,G,H,I intermediate
```

**Statistics format:** `(N0, N1, T01, T10)`

**Memory complexity:** O(1) auxiliary memory per reduce call.

**Local test:** Passed.

---

## Job 3 — Probability Join

**Purpose:** Join trigram counts with frequency statistics and calculate each trigram's probability.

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

    classDef data fill:#dbeafe,stroke:#2563eb,color:#1e3a5f
    classDef mapper fill:#fef3c7,stroke:#d97706,color:#78350f
    classDef shuffle fill:#ede9fe,stroke:#7c3aed,color:#4c1d95
    classDef reducer fill:#dcfce7,stroke:#16a34a,color:#14532d
    classDef rejected fill:#fee2e2,stroke:#dc2626,color:#991b1b
    classDef control fill:#cffafe,stroke:#0891b2,color:#164e63
    classDef intermediate fill:#f3f4f6,stroke:#6b7280,color:#374151

    class A,B,P data
    class C,D mapper
    class G,H,I shuffle
    class J,M,O,Q reducer
    class L rejected
    class N control
    class E,F,K intermediate
```

**Join method:** Reduce-side join using secondary sorting.

**Partitioning:** By r only.

**Sorting:** By r, then tag (Stats = 0, Trigram = 1).

**Grouping:** By r only.

**Memory complexity:** O(1) auxiliary memory per reduce call.

**Local test:** Passed for positive probabilities, zero probabilities, and missing statistics.

---

## Job 4 — Global Sorting

**Purpose:** Globally sort trigrams by their first two words in ascending order, followed by probability in descending order.

```mermaid
flowchart TD
    A["Job 3 Output — SequenceFile<br/>Key: (w1, w2, P)<br/>Value: w3"]

    A --> B["InputSampler<br/>Sample input keys"]
    B --> C["Sort sampled keys<br/>Determine partition boundaries"]
    C --> D["Partition File"]

    A --> E["Identity Mapper<br/>Emit records unchanged"]
    E --> F["TotalOrderPartitioner"]
    D --> F

    F --> G["Partition 0"]
    F --> H["Partition 1"]

    G --> I["Shuffle & Sort<br/>w1, w2 ASC — P DESC"]
    H --> J["Shuffle & Sort<br/>w1, w2 ASC — P DESC"]

    I --> K["FinalReducer 0"]
    J --> L["FinalReducer 1"]

    K --> M["part-r-00000<br/>black tea leaves — 0.01333<br/>coffee black hot — 0.01333<br/>green tea leaves — 0.01333<br/>hot tea cup — 0.01333"]

    L --> N["part-r-00001<br/>red apple pie — 0.01333<br/>red apple juice — 0.0<br/>sweet apple tart — 0.0"]

    M --> O["Final Knowledge Base<br/>Globally sorted text output"]
    N --> O

    classDef data fill:#dbeafe,stroke:#2563eb,color:#1e3a5f
    classDef mapper fill:#fef3c7,stroke:#d97706,color:#78350f
    classDef shuffle fill:#ede9fe,stroke:#7c3aed,color:#4c1d95
    classDef reducer fill:#dcfce7,stroke:#16a34a,color:#14532d
    classDef control fill:#cffafe,stroke:#0891b2,color:#164e63

    class A,M,N,O data
    class E mapper
    class B,C,F,G,H,I,J shuffle
    class K,L reducer
    class D control
```

**Mapper:** Identity Mapper.

**Partitioning:** TotalOrderPartitioner using sampled key boundaries.

**Sorting order:**
1. w1 ascending.
2. w2 ascending.
3. Probability descending.

**Output format:** `w1 w2 w3<TAB>P`

**Memory complexity:** O(1) auxiliary memory per reduce call.

**Local test:** Passed.

- Global ordering verified across two reducer output files.
- Descending probability order verified for the same word pair.
- Sampling determines partition boundaries only. All input records are processed.
- The probabilities shown in the diagram are rounded for readability.
- Reading the output files in reducer order preserves the global sort order.