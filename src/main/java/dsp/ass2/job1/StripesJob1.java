package dsp.ass2.job1;

import java.io.IOException;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.InputFormat;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.SequenceFileOutputFormat;

import dsp.ass2.common.CorpusSplit;
import dsp.ass2.common.CountPair;
import dsp.ass2.common.Counters;
import dsp.ass2.common.NgramRecord;
import dsp.ass2.common.StopWords;
import dsp.ass2.common.Stripe;

// Job 1: aggregate trigram counts using stripes.
public class StripesJob1 {

    public static class StripesMapper extends
            Mapper<LongWritable, Text, Text, Stripe> {

        private StopWords stopWords;
        private final Text outKey = new Text();
        private final Stripe outValue = new Stripe();

        @Override
        protected void setup(Context context) throws IOException {
            stopWords = new StopWords();
        }

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            // Parse and filter input records.
            NgramRecord rec = NgramRecord.parse(value.toString());
            if (rec == null) {
                return;
            }
            if (stopWords.containsStopWord(rec.w1, rec.w2, rec.w3)) {
                return;
            }

            int part = CorpusSplit.partOf(key.get());

            // Create a single-entry stripe
            outValue.clear();
            if (part == 0) {
                outValue.add(rec.w3, rec.count, 0);
            } else {
                outValue.add(rec.w3, 0, rec.count);
            }

            // Emit the prefix and its stripe.
            outKey.set(rec.w1 + " " + rec.w2);
            context.write(outKey, outValue);

            // Count valid trigram occurrences.
            context.getCounter(Counters.N).increment(rec.count);
        }
    }


    // Merge stripes locally without changing their types.
    public static class StripesCombiner extends
            Reducer<Text, Stripe, Text, Stripe> {

        private static final int MAX_CONTINUATIONS = 8192;
        private final Stripe hsum = new Stripe();

        @Override
        protected void reduce(Text prefix, Iterable<Stripe> stripes,
                              Context context)
                throws IOException, InterruptedException {

            hsum.clear();

            for (Stripe stripe : stripes) {
                for (Map.Entry<String, long[]> continuation : stripe.getMap().entrySet()) {
                    long[] counts = continuation.getValue();
                    hsum.add(continuation.getKey(), counts[0], counts[1]);
                    if (hsum.getMap().size() == MAX_CONTINUATIONS) {
                        context.write(prefix, hsum);
                        hsum.clear();
                    }
                }
            }

            if (!hsum.getMap().isEmpty()) {
                context.write(prefix, hsum);
            }
        }
    }



    // Aggregate stripes and emit full trigram counts.
    public static class StripesReducer extends
            Reducer<Text, Stripe, Text, CountPair> {

        private final Stripe hsum = new Stripe();
        private final Text outKey = new Text();
        private final CountPair outValue = new CountPair();

        @Override
        protected void reduce(Text prefix, Iterable<Stripe> stripes,
                              Context context)
                throws IOException, InterruptedException {

            // Build Hsum for the current prefix.
            hsum.clear();

            for (Stripe s : stripes) {
                hsum.merge(s);
            }

            // Flatten Hsum into individual trigram records
            for (Map.Entry<String, long[]> e : hsum.getMap().entrySet()) {
                outKey.set(prefix.toString() + " " + e.getKey());
                outValue.set(e.getValue()[0], e.getValue()[1]);

                context.write(outKey, outValue);
            }
        }
    }




    // Configure Job 1 using the stripes implementation.
    public static Job createJob(Configuration conf, Path input, Path output,
                                Class<? extends InputFormat> inputFormat,
                                boolean useCombiner) throws IOException {

        Job job = Job.getInstance(conf, "Job1-Stripes");
        job.setJarByClass(StripesJob1.class);

        job.setMapperClass(StripesMapper.class);
        job.setReducerClass(StripesReducer.class);

        if (useCombiner) {
            job.setCombinerClass(StripesCombiner.class);
        }

        // Intermediate output: prefix and stripe.
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Stripe.class);

        // Final output: trigram and count pair.
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(CountPair.class);

        job.setInputFormatClass(inputFormat);
        FileInputFormat.addInputPath(job, input);

        job.setOutputFormatClass(SequenceFileOutputFormat.class);
        FileOutputFormat.setOutputPath(job, output);

        return job;
    }
}
