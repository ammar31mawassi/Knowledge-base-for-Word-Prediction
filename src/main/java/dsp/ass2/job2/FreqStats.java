package dsp.ass2.job2;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.SequenceFileOutputFormat;

import dsp.ass2.common.CountPair;
import dsp.ass2.common.RStats;


// Job 2: compute frequency statistics for each r
public class FreqStats {

    // Input: (trigram, (c0, c1))
    // Output: (r, (n0, n1, t01, t10))
    public static class StatsMapper extends Mapper<Text, CountPair, LongWritable, RStats> {

        // Reusable output objects
        private final LongWritable outKey = new LongWritable();
        private final RStats outValue = new RStats();

        @Override
        protected void map(Text trigram, CountPair counts, Context context)
                throws IOException, InterruptedException {

            // Get the trigram count in each corpus part
            long c0 = counts.getC0();
            long c1 = counts.getC1();

            if (c0 > 0 && c0 == c1) {
                outKey.set(c0);
                outValue.set(1, 1, c1, c0);
                context.write(outKey, outValue);
                return;
            }

            // Part 0: r = c0, increment N0 by 1 and T01 by c1
            if (c0 > 0) {
                outKey.set(c0);
                outValue.set(1, 0, c1, 0);
                context.write(outKey, outValue);
            }

            // Part 1: r = c1, increment N1 by 1 and T10 by c0
            if (c1 > 0) {
                outKey.set(c1);
                outValue.set(0, 1, 0, c0);
                context.write(outKey, outValue);
            }
        }
    }

    // Aggregate statistics per r. Also used as the Combiner
    public static class StatsReducer extends Reducer<LongWritable, RStats, LongWritable, RStats> {

        private final RStats outValue = new RStats();

        @Override
        protected void reduce(LongWritable r, Iterable<RStats> values, Context context)
                throws IOException, InterruptedException {

            // Initialize the four counters for the current r
            long n0 = 0, n1 = 0, t01 = 0, t10 = 0;

            // Sum contributions without storing them (O(1) memory)
            for (RStats v : values) {
                n0 += v.getN0();
                n1 += v.getN1();
                t01 += v.getT01();
                t10 += v.getT10();
            }

            // Emit the final statistics for r
            outValue.set(n0, n1, t01, t10);
            context.write(r, outValue);
        }
    }


    // Configure Job 2 without executing it
    public static Job createJob(Configuration conf, Path input, Path output,
                                boolean useCombiner) throws IOException {

        Job job = Job.getInstance(conf, "Job2-FreqStats");
        job.setJarByClass(FreqStats.class);

        // Register the Mapper and Reducer
        job.setMapperClass(StatsMapper.class);
        job.setReducerClass(StatsReducer.class);

        // Enable local aggregation if requested
        if (useCombiner) {
            job.setCombinerClass(StatsReducer.class);
        }

        // Mapper and Reducer output types are identical.
        job.setOutputKeyClass(LongWritable.class);
        job.setOutputValueClass(RStats.class);

        // Read typed records from Job 1.
        job.setInputFormatClass(SequenceFileInputFormat.class);
        FileInputFormat.addInputPath(job, input);

        // Write typed statistics for Job 3.
        job.setOutputFormatClass(SequenceFileOutputFormat.class);
        FileOutputFormat.setOutputPath(job, output);

        return job;
    }
}
