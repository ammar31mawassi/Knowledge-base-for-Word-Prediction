#!/bin/bash
# Local test run: compile, run all jobs, print each job's output
set -e  # stop on the first error

JAVA8=/usr/lib/jvm/java-8-openjdk-amd64

IMPL=${1:-pairs}   # first argument: pairs (default) or stripes

COMBINER=${2:-true}   # second argument: true (default) or false

# 1. Compile + save the Hadoop classpath
JAVA_HOME=$JAVA8 mvn -q compile dependency:build-classpath -Dmdep.outputFile=cp.txt

# 2. Delete the previous output (Hadoop won't overwrite it)
rm -rf test/out

# 3. Run the Driver on the test file, combiner on
$JAVA8/bin/java -cp "local-conf:target/classes:$(cat cp.txt)" \
    dsp.ass2.Driver test/input.txt test/out $COMBINER text $IMPL

# 4. Print the output of every job that ran
for dir in test/out/job*; do
    echo "===== $dir ====="
    $JAVA8/bin/java -cp "local-conf:target/classes:$(cat cp.txt)" \
        org.apache.hadoop.fs.FsShell -text "$dir/part-r-*"
done