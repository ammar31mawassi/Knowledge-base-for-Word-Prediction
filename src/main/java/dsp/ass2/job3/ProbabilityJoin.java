package dsp.ass2.job3;

import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import dsp.ass2.common.CountPair;
import dsp.ass2.common.Counters;
import dsp.ass2.common.JoinKey;
import dsp.ass2.common.JoinValue;
import dsp.ass2.common.RStats;
import dsp.ass2.common.TrigramProbKey;

import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableComparator;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.MultipleInputs;
import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.SequenceFileOutputFormat;





// Job 3: join trigrams with their frequency statistics.
public class ProbabilityJoin {

    // Read statistics from Job 2
    public static class StatsMapper extends Mapper<LongWritable, RStats, JoinKey, JoinValue> {

        private final JoinKey outKey = new JoinKey();
        private final JoinValue outValue = new JoinValue();

        @Override
        protected void map(LongWritable r, RStats stats, Context context)
                throws IOException, InterruptedException {

            // Tag 0: statistics come first.
            outKey.set(r.get(), JoinKey.TAG_STATS);
            outValue.setStats(stats);

            context.write(outKey, outValue);
        }
    }

    // Read trigram counts from Job 1
    public static class TrigramMapper extends Mapper<Text, CountPair, JoinKey, JoinValue> {

        private final JoinKey outKey = new JoinKey();
        private final JoinValue outValue = new JoinValue();

        @Override
        protected void map(Text trigram, CountPair counts, Context context)
                throws IOException, InterruptedException {

            // Calculate the total frequency.
            long r = counts.getC0() + counts.getC1();

            // Tag 1: trigrams come after statistics.
            outKey.set(r, JoinKey.TAG_TRIGRAM);
            outValue.setTrigram(trigram);

            context.write(outKey, outValue);
        }
    }



    // Send all records with the same r to the same reducer.
    public static class RPartitioner extends Partitioner<JoinKey, JoinValue> {

        @Override
        public int getPartition(JoinKey key, JoinValue value, int numPartitions) {

            // Calculate a non-negative partition index
            return (Long.hashCode(key.getR()) & Integer.MAX_VALUE) % numPartitions;
        }
    }


    // Group records by r, ignoring the tag
    public static class RGroupingComparator extends WritableComparator {

        public RGroupingComparator() {
            
            // Enable JoinKey object creation for comparison.
            super(JoinKey.class, true);
        }

        @Override
        public int compare(WritableComparable a, WritableComparable b) {
            return Long.compare(((JoinKey) a).getR(), ((JoinKey) b).getR());
        }
    }




    // Compute the probability once per r
    public static class ProbReducer extends Reducer<JoinKey, JoinValue, TrigramProbKey, Text> {

        public static final String N_CONF = "dsp.ass2.N";

        private long n;
        private final TrigramProbKey outKey = new TrigramProbKey();
        private final Text outValue = new Text();

        // Read the global N from the configuration
        @Override
        protected void setup(Context context) {
            n = context.getConfiguration().getLong(N_CONF, 0);
        }

        @Override
        protected void reduce(JoinKey key, Iterable<JoinValue> values, Context context)
                throws IOException, InterruptedException {

            boolean hasStats = false;
            boolean hasTrigrams = false;
            long missing = 0;
            double prob = 0;

            for (JoinValue v : values) {
                if (v.isStats()) {
                    // Secondary sort puts the bucket statistics before the trigrams.
                    RStats s = v.getStats();
                    double numerator = (double) (s.getT01() + s.getT10());
                    double denominator = (double) n * (s.getN0() + s.getN1());
                    prob = numerator / denominator;
                    hasStats = true;
                    continue;
                }
                hasTrigrams = true;
                if (!hasStats) {
                    missing++;
                    continue;
                }

                // Emit each trigram with its probability.
                String[] w = v.getTrigram().toString().split(" ");
                outKey.set(w[0], w[1], prob);
                outValue.set(w[2]);

                context.write(outKey, outValue);
            }
            // The grouping comparator ignores the tag, so one group can contain two keys.
            context.getCounter(Counters.JOIN_DISTINCT_KEYS)
                    .increment((hasStats ? 1 : 0) + (hasTrigrams ? 1 : 0));
            if (missing > 0) {
                context.getCounter(Counters.TRIGRAMS_WITHOUT_STATS).increment(missing);
            }
        }
    }

    


    // Configure Job 3 using the outputs of Jobs 1 and 2.
    public static Job createJob(Configuration conf, Path job1Out, Path job2Out,
                                Path output, long n) throws IOException {

        Job job = Job.getInstance(conf, "Job3-ProbabilityJoin");
        job.setJarByClass(ProbabilityJoin.class);

        // Pass the global N to all reducers.
        job.getConfiguration().setLong(ProbReducer.N_CONF, n);

        // Assign a mapper to each input path.
        MultipleInputs.addInputPath(job, job2Out, SequenceFileInputFormat.class, StatsMapper.class);
        MultipleInputs.addInputPath(job, job1Out, SequenceFileInputFormat.class, TrigramMapper.class);

        // Intermediate key and value types.
        job.setMapOutputKeyClass(JoinKey.class);
        job.setMapOutputValueClass(JoinValue.class);

        // Partition and group by r.
        job.setPartitionerClass(RPartitioner.class);
        job.setGroupingComparatorClass(RGroupingComparator.class);

        job.setReducerClass(ProbReducer.class);

        // Output types for Job 4.
        job.setOutputKeyClass(TrigramProbKey.class);
        job.setOutputValueClass(Text.class);

        job.setOutputFormatClass(SequenceFileOutputFormat.class);
        FileOutputFormat.setOutputPath(job, output);

        return job;
    }
}
