package dsp.ass2.job4;

import java.io.IOException;
import java.util.Set;
import java.util.TreeSet;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.mapreduce.lib.partition.InputSampler;
import org.apache.hadoop.mapreduce.lib.partition.TotalOrderPartitioner;

import dsp.ass2.common.TrigramProbKey;


// Job 4: globally sort the final knowledge base
public class FinalSort {

    // Write each trigram and its probability
    public static class FinalReducer extends
            Reducer<TrigramProbKey, Text, Text, DoubleWritable> {

        private final Text outKey = new Text();
        private final DoubleWritable outValue = new DoubleWritable();

        @Override
        protected void reduce(TrigramProbKey key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            // Emit all trigrams sharing the same sorting key.
            for (Text w3 : values) {
                outKey.set(key.getW1() + " " + key.getW2() + " " + w3);
                outValue.set(key.getProb());

                context.write(outKey, outValue);
            }
        }
    }

    // Configure the global sorting job
    public static Job createJob(Configuration conf, Path input, Path output, Path partitionFile,
                                int numReducers, double sampleFreq) throws Exception {

        Job job = Job.getInstance(conf, "Job4-FinalSort");
        job.setJarByClass(FinalSort.class);

        // Pass input records through unchanged.
        job.setMapperClass(Mapper.class);
        job.setReducerClass(FinalReducer.class);

        // Intermediate and final output types.
        job.setMapOutputKeyClass(TrigramProbKey.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(DoubleWritable.class);

        // Read Job 3 output.
        job.setInputFormatClass(SequenceFileInputFormat.class);
        FileInputFormat.addInputPath(job, input);

        // Write the final plain-text output.
        job.setOutputFormatClass(TextOutputFormat.class);
        FileOutputFormat.setOutputPath(job, output);

        int reducers = numReducers;
        if (reducers > 1) {
            InputSampler.Sampler<TrigramProbKey, Text> sampler =
                    new InputSampler.RandomSampler<>(sampleFreq, 10000, 100);
            Object[] sample = sampler.getSample(new SequenceFileInputFormat<>(), job);
            Set<TrigramProbKey> distinctKeys = new TreeSet<>();
            for (Object key : sample) {
                distinctKeys.add((TrigramProbKey) key);
            }

            // The range partitioner needs strictly increasing split points.
            // With one reducer, Hadoop can sort the whole input directly.
            reducers = Math.max(1, Math.min(reducers, distinctKeys.size()));
            if (reducers > 1) {
                TrigramProbKey[] boundariesSample = distinctKeys.toArray(new TrigramProbKey[0]);
                job.setNumReduceTasks(reducers);
                job.setPartitionerClass(TotalOrderPartitioner.class);
                TotalOrderPartitioner.setPartitionFile(job.getConfiguration(), partitionFile);
                InputSampler.<TrigramProbKey, Text>writePartitionFile(
                        job, (format, context) -> boundariesSample);
            }
        }
        job.setNumReduceTasks(reducers);

        return job;
    }
}
