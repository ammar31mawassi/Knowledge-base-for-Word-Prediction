package dsp.ass2;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.InputFormat;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.TaskCounter;

import dsp.ass2.common.Counters;
import dsp.ass2.job1.PairsJob1;
import dsp.ass2.job2.FreqStats;
import dsp.ass2.job3.ProbabilityJoin;
import dsp.ass2.job4.FinalSort;
import dsp.ass2.job1.StripesJob1;


// Executes all MapReduce jobs sequentially
public class Driver {

        // args: <input> <outputBase> <useCombiner> <seq|text> <pairs|stripes>
    public static void main(String[] args) throws Exception {
        if (args.length < 5) {
            System.err.println("Usage: Driver <input> <outputBase> <useCombiner> <seq|text> <pairs|stripes>");
            System.exit(1);
        }

        Path input = new Path(args[0]);
        String outBase = args[1];
        boolean useCombiner = Boolean.parseBoolean(args[2]);

        // SequenceFile for EMR, text for local testing
        Class<? extends InputFormat> inputFormat =
                args[3].equals("seq") ? SequenceFileInputFormat.class : TextInputFormat.class;

        // Load Hadoop configuration.
        Configuration conf = new Configuration();

        // D10: choose Pairs or Stripes for Job 1 (Jobs 2-4 are shared)
        boolean stripes = args[4].equals("stripes");
        Job job1 = stripes
                ? StripesJob1.createJob(conf, input, new Path(outBase, "job1"), inputFormat, useCombiner)
                : PairsJob1.createJob(conf, input, new Path(outBase, "job1"), inputFormat, useCombiner);

        // Run Job 1, wait for completion and exit on failure.
        if (!job1.waitForCompletion(true)) {
            System.exit(1);
        }
        printStats(job1, TaskCounter.REDUCE_INPUT_GROUPS);


        // Retrieve the global N counter after Job 1 completes
        long n = job1.getCounters().findCounter(Counters.N).getValue();
        System.out.println("N = " + n);


        // Job 2: compute statistics for each r
        // Use Job 1 output as input.
        Job job2 = FreqStats.createJob(conf,
            new Path(outBase, "job1"),
            new Path(outBase, "job2"),
            useCombiner
        );

        // Run Job 2 and exit on failure.
        if (!job2.waitForCompletion(true)) {
            System.exit(1);
        }
        printStats(job2, TaskCounter.REDUCE_INPUT_GROUPS);


        // Job 3: join trigrams with their r row, compute P
        Job job3 = ProbabilityJoin.createJob(conf, new Path(outBase, "job1"), new Path(outBase, "job2"),
                                             new Path(outBase, "job3"), n);
        if (!job3.waitForCompletion(true)) {
            System.exit(1);
        }
        printStats(job3, Counters.JOIN_DISTINCT_KEYS);
        System.out.println("Trigrams without stats:    "
                + job3.getCounters().findCounter(Counters.TRIGRAMS_WITHOUT_STATS).getValue());


        // Configure sorting based on the execution environment.
        boolean local = args[3].equals("text");

        int numReducers = local ? 2 : 10;
        double sampleFreq = local ? 1.0 : 0.01;

        // Run Job 4 using Job 3 output
        Job job4 = FinalSort.createJob(conf,
                new Path(outBase, "job3"),
                new Path(outBase, "job4"),
                new Path(outBase, "_partitions"),
                numReducers,
                sampleFreq
        );

        // Stop if Job 4 fails.
        if (!job4.waitForCompletion(true)) {
            System.exit(1);
        }
        printStats(job4, TaskCounter.REDUCE_INPUT_GROUPS);
    }



    // D7: print the communication statistics of a finished job
    private static void printStats(Job job, Enum<?> distinctKeysCounter) throws Exception {
        // Full name: our own class is also called Counters
        org.apache.hadoop.mapreduce.Counters c = job.getCounters();
        System.out.println("=== " + job.getJobName() + " ===");
        System.out.println("Records sent to reducers: "
                + c.findCounter(TaskCounter.REDUCE_INPUT_RECORDS).getValue());
        System.out.println("Bytes sent to reducers:   "
                + c.findCounter(TaskCounter.REDUCE_SHUFFLE_BYTES).getValue());
        System.out.println("Distinct keys:            "
                + c.findCounter(distinctKeysCounter).getValue());
    }

}
