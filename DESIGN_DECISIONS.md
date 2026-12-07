# Assignment 2 – Knowledge Base for Word Prediction

**Due:** 16/12 · **Repo:** ammar31mawassi/Knowledge-base-for-Word-Prediction

## 1. Project goal
Build a MapReduce system on Amazon EMR that computes the probability of every word trigram (w1 w2 w3) in the Google Books 3-gram corpus, using the **deleted estimation** method. The output is sorted by w1w2 (ascending), then by probability (descending). We deliver two implementations (Pairs and Stripes), communication statistics with and without local aggregation, and an analysis of 10 word pairs.

**Formula:** P = (T_r^01 + T_r^10) / (N · (N_r^0 + N_r^1))
- The corpus is split into part 0 and part 1. Each trigram gets a count in each part: c0 and c1.
- N_r^0 = number of trigrams that appear r times in part 0. T_r^01 = how many times those trigrams appear in part 1 (and the same in the other direction).
- N = total number of trigram occurrences in the whole corpus.

---

## 2. Design decisions

| # | Decision | Why |
|---|---|---|
| **D1** | r = c0 + c1, and the same r is used in all four terms of the formula. | **Lecturer's clarification** (Meni, 02/12). |
| **D2** | Trigrams that get 0/0 (no stats for their r) are dropped from the output. | **Lecturer's clarification:** "ignore 0/0 cases". |
| **D3** | Input is a SequenceFile: key = row number, value = `ngram \t year \t occurrences \t pages \t books`. One line per (trigram, year). | Checked in the file header on S3. |
| **D4** | Split: a line goes to part (row number mod 2). | Simple, gives the same split every run, and both parts come out practically equal in size. Can be switched later to a per-occurrence random split if needed. |
| **D5** | Drop a trigram if **any** of its 3 words is a stop word. Everything is case-insensitive: all words are lowercased (`Locale.ROOT`) when a line is parsed, so filtering **and counting** ignore case ("The Cat" = "the cat"). We use the provided list as is. | **Lecturer's clarification** (Meni, 07/12): filter every word/pair/triple containing a stop word; don't distinguish upper/lower case. |
| **D6** | Local aggregation = a Combiner, turned on/off by a flag. | Needs no memory assumption; the Reducer class doubles as the Combiner. |
| **D7** | Statistics to report: reduce input records, reduce shuffle bytes, reduce input groups. | These measure what actually reaches the reducers (after the combiner). |
| **D8** | Local testing on small text files. | The real data is LZO-compressed and hard to read locally. Note: locally the key is a byte offset, not a row number, so the split isn't balanced locally. |
| **D9** | N = all trigram occurrences in both parts, after stop-word filtering. | **Lecturer's clarification.** |
| **D10** | Pairs and Stripes differ only in Job 1. | That's the only job grouped by w1w2. Jobs 2–4 are shared. |
| **D11** | Fixes: (a) Job 2 doesn't emit records for count 0; (b) 0/0 groups are detected and skipped in Job 3; (c) N is counted in the Job 1 Mapper and passed by the driver to Job 3; (d) Job 3 is slow on small r (most trigrams are rare) – documented, not fixed. | No redundant key-value pairs; correct N; simple. |
| **D12** | Global sort with TotalOrderPartitioner. Job 3 writes its output already keyed as (w1, w2, P) so Job 4 can sample it directly. | Correct global order with several reducers; scales. |

---

## 3. The four jobs

| Job | Input | What it does | Output |
|---|---|---|---|
| **1 – Counts** | Google 3-gram corpus | Drops broken lines and stop words, splits each line into part 0 or 1, sums counts per trigram. Counts N. | (trigram → c0, c1) |
| **2 – Stats per r** | Job 1 output | For each count value r: how many trigrams have it in each part (N_r^0, N_r^1) and how often they appear in the other part (T_r^01, T_r^10). | (r → N_r^0, N_r^1, T_r^01, T_r^10) |
| **3 – Probability** | Job 1 + Job 2 outputs, and N | Joins each trigram with the stats for its r = c0 + c1 and computes P. Skips 0/0. | ((w1, w2, P) → w3) |
| **4 – Final sort** | Job 3 output | Sorts globally: w1w2 ascending, P descending. | Final list: w1 w2 w3 P |

All four jobs run from one driver, one after the other.

---

## 4. Pairs vs Stripes (Job 1 only)
- **Pairs:** key = (w1, w2, w3), value = (c0, c1). Many small records. The reducer needs no memory.
- **Stripes:** key = (w1, w2), value = map {w3 → (c0, c1)}. Fewer, bigger records. The reducer merges the maps into one table (Hsum) in memory – the assignment explicitly allows this.
- Both produce exactly the same Job 1 output, so Jobs 2–4 are shared.

---

## 5. Phases and timeline

| Phase | Dates | Status |
|---|---|---|
| 0 – Understand the formula and data | 6–7/12 | ✅ Done |
| 1 – Design the jobs on paper | 7–8/12 | ✅ Done |
| 2 – Project setup | 8/12 | ✅ Done |
| 3 – Implement Pairs (Jobs 1–4) + local tests | 9–11/12 | 🔄 Jobs 1–2 done, Job 3 in progress |
| 4 – Implement Stripes (Job 1) | 11–12/12 | ⏳ |
| 5 – EMR runs: small sample, then full corpus; 4 runs (Pairs/Stripes × with/without combiner) | 12–14/12 | ⏳ |
| 6 – Reports: statistics, analysis of 10 word pairs, README | 14–15/12 | ⏳ |
| 7 – Buffer, prepare for grading, delete all AWS resources | 15–16/12 | ⏳ |

---

## 6. Current progress
- **Setup:** Maven project (Java 8, Hadoop 2.10.1 to match EMR 5.36.2), folder structure, stop-word list.
- **Shared helpers:** stop-word check, line parser, corpus split, (c0, c1) value type, N counter.
- **Job 1 (Pairs):** Mapper, Reducer/Combiner, job setup – passed local tests (N, counts, and merging of trigrams that differ only in case).
- **Job 2:** Mapper, Reducer/Combiner, job setup – passed local tests (per-r rows, including several trigrams summed into the same r).
- **Job 3:** in progress – join key/value, the two mappers, partitioner and grouping comparator written; reducer, output key and job setup remaining.
- **Driver:** runs Job 1, reads N, runs Job 2.
- **Local testing:** `run-local.sh` compiles, runs all jobs on `test/input.txt` and prints every job's output.

## 7. Remaining tasks
- Finish Job 3, then Job 4 (+ local tests)
- Stripes version of Job 1
- EMR launcher; runs on a small sample, then on the full corpus
- Statistics report, analysis of 10 word pairs, README
- Delete all AWS resources at the end

---

## 8. Pending decisions and clarifications

**From the lecturer (confirmed):**
- r = c0 + c1 (total over both parts).
- N = total over both parts.
- Ignore 0/0 cases.
- Drop any trigram that contains a stop word.
- Case-insensitive (filtering and counting).

**Still open:**
- Check real input records on EMR: field layout, and that the key is a usable row number (D3, D4).
- Confirm the statistics counters (D7).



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