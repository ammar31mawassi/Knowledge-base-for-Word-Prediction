package dsp.ass2.job4;

import java.io.IOException;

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
        job.setNumReduceTasks(numReducers);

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

        // Partition keys into ordered ranges.
        job.setPartitionerClass(TotalOrderPartitioner.class);
        TotalOrderPartitioner.setPartitionFile(
                job.getConfiguration(), partitionFile);

        // Sample keys to determine partition boundaries.
        InputSampler.Sampler<TrigramProbKey, Text> sampler =
                new InputSampler.RandomSampler<>(sampleFreq, 10000, 100);

        InputSampler.writePartitionFile(job, sampler);

        return job;
    }
}