# EMR benchmark on 10 million rows

Measured December 10, 2026. Both runs used the same 10,000,000-row Google Books SequenceFile in `us-east-1`. The sample preserved the source keys and block LZO compression and occupied 96,950,885 bytes in S3. Each run used pairs with the combiner enabled on a separate EMR 5.36.2 cluster with two `m4.large` instances.

The only pipeline change was the Job 1 parser. The trial scanned the required fields directly, normalized each word once, and filtered stop words before parsing the occurrence count.

| Measurement | Original parser | Parser trial |
|---|---:|---:|
| Entire pipeline step | 258.27 s | 366.17 s |
| Job 1 counts | 59.66 s | 143.99 s |
| Job 2 bucket statistics | 34.41 s | 39.37 s |
| Job 3 scoring | 40.36 s | 47.52 s |
| Job 4 sort | 106.18 s | 121.76 s |
| Job 1 CPU time, mappers and reducers combined | 38.95 s | 42.77 s |
| Job 1 elapsed time summed across map tasks | 61.82 s | 88.81 s |

The pipeline step time is measured from EMR's step start and end timestamps. It excludes cluster provisioning and the baseline's 26.27-second sample creation step. The individual job times are measured from Hadoop's job-start and job-success messages. The baseline was `j-006708838DU20KYTBIL8` and the trial was `j-016308110IQBJQRTMMZ1`.

Both runs reported `N = 30,533,479` and produced exactly the same 63,805 scored trigram rows after sorting their exported text for comparison. The parser trial matched the original on 10,910 direct parser checks and passed all five local Hadoop checks.

Job 1 took roughly 10 seconds to log its first progress line on the baseline cluster and 81 seconds on the trial cluster. That difference accounts for about 70 seconds of the 108-second pipeline gap. The single comparison provides no evidence of a speedup from the parser change, so the original parser was restored.

The next experiment should isolate bounded in-mapper aggregation. On this sample, Job 1 emitted 3,113,119 records before the Hadoop combiner and 65,336 after it. Combining repeated counts earlier could reduce serialization and sort work. Run the original and the next variant on the same warmed cluster with the same sample. Compare scored rows, Job 1 CPU, mapper output records, and elapsed time.
