[CmdletBinding(DefaultParameterSetName = 'NewSample')]
param(
    [Parameter(Mandatory)]
    [ValidatePattern('^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$')]
    [string]$Bucket,

    [Parameter(ParameterSetName = 'NewSample')]
    [ValidateRange(1, 10000000)]
    [int]$Rows = 200000,

    [Parameter(Mandatory, ParameterSetName = 'ExistingSample')]
    [ValidatePattern('^s3://[^/]+/.+$')]
    [string]$ExistingSample,

    [Parameter(Mandatory, ParameterSetName = 'FullCorpus')]
    [switch]$FullCorpus,

    [ValidateSet('pairs', 'stripes')]
    [string]$Implementation = 'pairs',
    [switch]$DisableCombiner,

    [ValidateRange(2, 100)]
    [int]$Instances = 2,
    [ValidateRange(1, 1000)]
    [int]$Reducers,

    [string]$InstanceType = 'm4.large',
    [string]$ServiceRole = 'EMR_DefaultRole',
    [string]$InstanceProfile = 'EMR_EC2_DefaultRole',
    [string]$SubnetId
)

$ErrorActionPreference = 'Stop'
$region = 'us-east-1'
$source = 's3://datasets.elasticmapreduce/ngrams/books/20090715/eng-us-all/3gram/data'
$root = Split-Path -Parent $PSScriptRoot
$runId = '{0}-{1}' -f (Get-Date -Format 'yyyyMMdd-HHmmss'), ([guid]::NewGuid().ToString('N').Substring(0, 8))
$scope = if ($FullCorpus) { 'full' } else { 'sample' }
$runName = "hw2-$scope"
$runUri = "s3://$Bucket/$runName/$runId"
$jarUri = "$runUri/word-prediction.jar"
$inputUri = switch ($PSCmdlet.ParameterSetName) {
    'FullCorpus' { $source }
    'ExistingSample' { $ExistingSample }
    'NewSample' { "$runUri/input/sample.seq" }
}
$combiner = if ($DisableCombiner) { 'off' } else { 'on' }
$useCombiner = if ($DisableCombiner) { 'false' } else { 'true' }
$outputUri = "$runUri/$Implementation-combiner-$combiner"
$logUri = "$runUri/logs/"

Push-Location -LiteralPath $root
try {
    & mvn -B -DskipTests package | Out-Host
    if ($LASTEXITCODE -ne 0) { throw 'Maven packaging failed.' }

    $steps = @(
        if ($PSCmdlet.ParameterSetName -eq 'NewSample') {
            @{
                Name = 'Copy real SequenceFile sample'
                Type = 'CUSTOM_JAR'
                ActionOnFailure = 'TERMINATE_CLUSTER'
                Jar = $jarUri
                MainClass = 'dsp.ass2.EmrSequenceSample'
                Args = @($source, $inputUri, "$Rows")
            }
        }
        @{
            Name = "Run $Implementation (combiner $combiner) in seq mode"
            Type = 'CUSTOM_JAR'
            ActionOnFailure = 'TERMINATE_CLUSTER'
            Jar = $jarUri
            MainClass = 'dsp.ass2.Driver'
            Args = @($inputUri, $outputUri, $useCombiner, 'seq', $Implementation)
        }
    )
    $stepsFile = Join-Path $root "target/$runName-$runId-steps.json"
    ConvertTo-Json -InputObject $steps -Depth 5 |
        Set-Content -LiteralPath $stepsFile -Encoding Ascii

    & aws s3 cp 'target/word-prediction-1.0.jar' $jarUri --region $region --only-show-errors | Out-Host
    if ($LASTEXITCODE -ne 0) { throw "JAR upload failed for $jarUri." }

    $ec2Attributes = "InstanceProfile=$InstanceProfile"
    if ($SubnetId) { $ec2Attributes += ",SubnetId=$SubnetId" }
    $clusterArgs = @(
        'emr', 'create-cluster',
        '--name', "$runName-$runId",
        '--release-label', 'emr-5.36.2',
        '--applications', 'Name=Hadoop',
        '--instance-type', $InstanceType, '--instance-count', "$Instances",
        '--service-role', $ServiceRole, '--ec2-attributes', $ec2Attributes,
        '--log-uri', $logUri, '--steps', "file://$stepsFile",
        '--auto-terminate', '--region', $region,
        '--query', 'ClusterId', '--output', 'text', '--no-cli-pager'
    )
    if ($PSBoundParameters.ContainsKey('Reducers')) {
        $configFile = Join-Path $root "target/$runName-$runId-config.json"
        $config = @(@{
            Classification = 'mapred-site'
            Properties = @{ 'mapreduce.job.reduces' = "$Reducers" }
        })
        ConvertTo-Json -InputObject $config -Depth 5 |
            Set-Content -LiteralPath $configFile -Encoding Ascii
        $clusterArgs += @('--configurations', "file://$configFile")
    }
    $clusterId = & aws @clusterArgs
    if ($LASTEXITCODE -ne 0 -or $clusterId -notmatch '^j-[A-Z0-9]+$') {
        throw "EMR cluster creation failed or did not return a cluster ID. Run prefix: $runUri"
    }
    $run = [pscustomobject]@{
        ClusterId = $clusterId
        Region = $region
        InputUri = $inputUri
        OutputUri = "$outputUri/job4/"
        LogUri = $logUri
        Implementation = $Implementation
        CombinerEnabled = -not $DisableCombiner.IsPresent
        Instances = $Instances
        InstanceType = $InstanceType
        Reducers = $(if ($PSBoundParameters.ContainsKey('Reducers')) { $Reducers })
    }
    $run | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $root "target/$runName-$runId-run.json") -Encoding Ascii
    $run
}
finally {
    Pop-Location
}
