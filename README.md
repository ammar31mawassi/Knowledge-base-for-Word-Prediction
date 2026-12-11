# Knowledge Base for Word Prediction

**Distributed Systems Programming · Homework 2**

Ammar Mawassi and Mohammad Egbaria

This Java Hadoop project scores English trigrams from Google Books using deleted estimation. It implements **pairs** and **stripes** for trigram counting, supports local aggregation in either mode, and writes a globally sorted prediction table on Amazon EMR.

![Four-stage Hadoop pipeline from Google Books counts to a sorted knowledge base](docs/system_pipeline.png)

## Pipeline

| Job | What it does |
|---|---|
| 1 · Count trigrams | Lowercase the input, discard trigrams with a stop word in any position, split retained records by the original row-key parity, and sum occurrence counts `(c0, c1)`. |
| 2 · Collect bucket statistics | Determine how many distinct trigrams have each count in either half and sum their occurrences in the opposite half. |
| 3 · Apply deleted estimation | Look up the statistics at `r = c0 + c1` and score each trigram. The join counts trigrams whose lookup has no statistics and skips those undefined scores. |
| 4 · Sort | Order by the first two words ascending, then by score descending. Read `part-r-*` files in filename order. |

The score for bucket `r` is `(T01 + T10) / (N × (N0 + N1))`. Here `N` is the total retained occurrence count across both halves. `N0` and `N1` count the trigram types in the bucket in each half. `T01` and `T10` sum their occurrences in the opposite halves. The output uses the direct score.

Pairs sends one trigram per key. Its reducer streams counts using two running totals. Stripes sends a two-word prefix and a map of continuations to counts. Its combiner flushes a partial stripe at 8,192 continuations. Its reducer holds one prefix’s complete continuation map, as allowed by the assignment. The scoring join streams the trigrams for a frequency bucket after receiving its statistics. See the [stage diagrams](docs/PIPELINE.md) and [design notes](DESIGN_DECISIONS.md).

## Run locally

The project targets Java 8 and Hadoop 2.10.1. On Windows, the fixture runner uses Python 3, Maven, and Linux Docker. It checks all four mode/combiner combinations and a one-key sort without contacting AWS.

```powershell
python .\test\run-edge-cases.py
```

To benchmark real rows locally, extract the first million rows from the public homework object. The extractor uses Python and `liblzo2` in Linux or WSL. It preserves the original keys and writes an uncompressed SequenceFile so Hadoop can read it locally without the EMR codec. The preview shows the original keys and the first 20 values.

```powershell
wsl -d Ubuntu -- python3 tools/fetch-google-sample.py --rows 1000000
python .\test\run-edge-cases.py --sample .\target\google-ngrams\us-trigrams.seq --jobs 1
python .\test\run-edge-cases.py --sample .\target\google-ngrams\us-trigrams.seq --jobs 2
```

Both runs check the final sort and require identical scores across pairs and stripes with the combiner on and off. The displayed suite time includes setup and verification. Use the pipeline time in each case’s `driver.log` when comparing the Hadoop computations.

## Run on EMR

Use an active AWS CLI session, a writable S3 bucket in `us-east-1`, and EMR roles that can read the corpus and write to that bucket. The PowerShell launcher builds the JAR, uploads it, and creates a cluster configured to terminate after its steps finish. The launcher supports `-ServiceRole`, `-InstanceProfile`, and `-SubnetId`.

```powershell
$bucket = Read-Host 'Writable S3 bucket name'
$sample = & .\emr\run-sample.ps1 -Bucket $bucket -Rows 200000 -Implementation pairs
$sample | Format-List
```

Run one full configuration at a time. Choose instance and reducer counts that fit the lab and use the same settings for all four measurements. Pass `-DisableCombiner` for the off runs and `-Implementation stripes` for stripes.

```powershell
$instances = [int](Read-Host 'EMR instance count, including the primary node')
$reducers = [int](Read-Host 'Reducer count for Jobs 1 through 3')
$full = & .\emr\run-sample.ps1 -Bucket $bucket -FullCorpus `
    -Implementation pairs -Instances $instances -Reducers $reducers
$full | Format-List

aws emr list-steps --cluster-id $full.ClusterId --region $full.Region `
    --query 'Steps[].{Name:Name,State:Status.State}' --output table
aws s3 ls $full.OutputUri --region $full.Region
```

A successful run has a `COMPLETED` pipeline step and a Job 4 `_SUCCESS` marker. The launcher saves the cluster ID, input, output, settings, and log URI in `target/hw2-*-run.json`.

## Results and submission

Both implementations matched on the 200,000-row real-data sample. The 10-million-row experiment and historical local measurements are documented below. The first full-corpus attempt was interrupted during Job 1, so the final corpus output and four full-corpus measurements are pending.

- [Communication statistics from completed sample runs](docs/STATISTICS.md)
- [Ten-prefix sample prediction analysis](docs/PREDICTION_ANALYSIS.md)
- [10-million-row EMR benchmark](docs/EMR_BENCHMARK.md)
- [Generate the full reports and package the ZIP](docs/SUBMISSION.md)
