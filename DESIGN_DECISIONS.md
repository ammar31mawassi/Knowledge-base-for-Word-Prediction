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
| **D5** | Drop a trigram if **any** of its 3 words is a stop word. The check ignores case. We use the provided list as is. | The PDF says stop words must not be counted. May still confirm with Meni. |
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
| 3 – Implement Pairs (Jobs 1–4) + local tests | 9–11/12 | 🔄 Job 1 done |
| 4 – Implement Stripes (Job 1) | 11–12/12 | ⏳ |
| 5 – EMR runs: small sample, then full corpus; 4 runs (Pairs/Stripes × with/without combiner) | 12–14/12 | ⏳ |
| 6 – Reports: statistics, analysis of 10 word pairs, README | 14–15/12 | ⏳ |
| 7 – Buffer, prepare for grading, delete all AWS resources | 15–16/12 | ⏳ |

---

## 6. Current progress
- **Setup:** Maven project (Java 8, Hadoop 2.10.1 to match EMR 5.36.2), folder structure, stop-word list.
- **Shared helpers:** stop-word check, line parser, corpus split, (c0, c1) value type, N counter.
- **Job 1 (Pairs):** Mapper, Reducer/Combiner, job setup – passed a local test (N and counts correct).
- **Driver:** runs Job 1 and prints N.

## 7. Remaining tasks
- Jobs 2, 3, 4 (+ local tests)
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

**Still open:**
- Check real input records on EMR: field layout, and that the key is a usable row number (D3, D4).
- Should trigrams that differ only in case ("The cat sat" / "the cat sat") count as one trigram? (waiting for an answer)
- Stop-word interpretation – possibly confirm with Meni (D5).
- Confirm the statistics counters (D7).
