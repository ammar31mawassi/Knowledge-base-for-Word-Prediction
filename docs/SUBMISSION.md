# Prepare the submission

The ZIP requires the source, both reports, and an extensionless `README` with each student’s name, course username, and ID. It can reference the grader-accessible S3 output directory instead of putting the full corpus output in the ZIP.

## 1. Collect the four full-corpus runs

Use the [EMR launcher](../README.md#run-on-emr) with the same cluster settings for all four cases. Wait for one run to complete before starting the next.

| Case | Launcher flags in addition to `-FullCorpus` |
|---|---|
| Pairs, aggregation off | `-Implementation pairs -DisableCombiner` |
| Pairs, aggregation on | `-Implementation pairs` |
| Stripes, aggregation off | `-Implementation stripes -DisableCombiner` |
| Stripes, aggregation on | `-Implementation stripes` |

The launcher prints a run manifest and saves it as `target/hw2-full-*-run.json`. In PowerShell, set `$pairsOff`, `$pairsOn`, `$stripesOff`, and `$stripesOn` to the **manifest file paths** for the four completed runs. The statistics collector checks the input dataset, matching settings, successful pipeline steps, and final S3 success markers. It uses the current AWS CLI session to read the archived logs.

```powershell
python .\emr\collect-stats.py $pairsOff $pairsOn $stripesOff $stripesOn
```

In `target/submission/statistics.md`, add a brief interpretation of the measurements. Compare the effect of local aggregation within each implementation, then compare the two implementations for the same aggregation setting.

## 2. Analyze ten word pairs

Choose one completed full output. Download its `part-r-*` files to `target/full-predictions` with sufficient local disk space. Choose ten distinct two-word prefixes. The analysis tool keeps only the top five rows per requested prefix while reading the parts, and reports any prefix with fewer than five continuations.

```powershell
$chosen = Get-Content -Raw $pairsOn | ConvertFrom-Json
aws s3 cp $chosen.OutputUri .\target\full-predictions --recursive `
    --exclude '*' --include 'part-r-*' --region $chosen.Region

$prefixes = @('african american', 'british government', 'civil war', 'democratic party',
              'english language', 'foreign office', 'forest service', 'human nature',
              'public health', 'united states')
python .\tools\top-five.py .\target\full-predictions @prefixes
```

Replace any prefix with too few results. In `target/submission/analysis.md`, fill in each judgment using the actual full-run predictions. Explain which words fit the prefix and what looks surprising. The [sample analysis](PREDICTION_ANALYSIS.md) shows the expected level of detail.

## 3. Build the ZIP

Verify that the grader can read the selected S3 results. Run this from the committed checkout you intend to submit. The packager takes the source from the current Git commit and adds the two completed reports and the final `README`. Enter student details at the prompts so the IDs stay out of the Git repository.

```powershell
$amUsername = Read-Host 'Ammar course username'
$amId = Read-Host 'Ammar student ID'
$moUsername = Read-Host 'Mohammad course username'
$moId = Read-Host 'Mohammad student ID'
python .\tools\package-submission.py `
    --ammar-username $amUsername --ammar-id $amId `
    --mohammad-username $moUsername --mohammad-id $moId `
    --output-uri $chosen.OutputUri
```

The ZIP is written to `target/assignment2.zip`. Inspect it for the `README`, source files, and both final reports. Keep the submitted S3 output available for grading.
