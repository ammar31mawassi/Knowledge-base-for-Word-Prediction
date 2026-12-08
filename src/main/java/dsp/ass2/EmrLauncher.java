package dsp.ass2;

import com.amazonaws.regions.Regions;
import com.amazonaws.services.elasticmapreduce.AmazonElasticMapReduce;
import com.amazonaws.services.elasticmapreduce.AmazonElasticMapReduceClientBuilder;
import com.amazonaws.services.elasticmapreduce.model.Application;
import com.amazonaws.services.elasticmapreduce.model.HadoopJarStepConfig;
import com.amazonaws.services.elasticmapreduce.model.JobFlowInstancesConfig;
import com.amazonaws.services.elasticmapreduce.model.RunJobFlowRequest;
import com.amazonaws.services.elasticmapreduce.model.RunJobFlowResult;
import com.amazonaws.services.elasticmapreduce.model.StepConfig;

// Launches an EMR cluster to execute the MapReduce pipeline.
public class EmrLauncher {

    // S3 bucket and uploaded application JAR
    private static final String BUCKET = "s3://dsp-ass2-egbaria-2026";
    private static final String JAR = BUCKET + "/jars/word-prediction-1.0.jar";

    public static void main(String[] args) {

        // Validate the number of arguments
        if (args.length < 5) {
            System.err.println("Usage: EmrLauncher <pairs|stripes> <useCombiner> <seq|text> <input> <instances>");
            System.exit(1);
        }

        // Read execution parameters.
        String impl = args[0];
        String useCombiner = args[1];
        String inputType = args[2];
        String input = args[3];
        int instances = Integer.parseInt(args[4]);

        // Generate a unique S3 output path for each run.
        String outBase = BUCKET + "/output/" + impl + "-"
                + useCombiner + "-" + System.currentTimeMillis();

        // Create an EMR client using the default AWS credentials.
        AmazonElasticMapReduce emr = AmazonElasticMapReduceClientBuilder.standard()
                .withRegion(Regions.US_EAST_1)
                .build();

        // Configure the JAR, main class and Driver arguments.
        HadoopJarStepConfig jarStep = new HadoopJarStepConfig()
                .withJar(JAR)
                .withMainClass("dsp.ass2.Driver")
                .withArgs(input, outBase, useCombiner, inputType, impl);

        // Define the EMR step and terminate the cluster on failure.
        StepConfig step = new StepConfig()
                .withName("word-prediction-" + impl)
                .withHadoopJarStep(jarStep)
                .withActionOnFailure("TERMINATE_JOB_FLOW");

        // Configure one master and (instances - 1) core nodes.
        JobFlowInstancesConfig cluster = new JobFlowInstancesConfig()
                .withInstanceCount(instances)
                .withMasterInstanceType("m4.large")
                .withSlaveInstanceType("m4.large")

                // Automatically terminate after all steps finish.
                .withKeepJobFlowAliveWhenNoSteps(false);

        // Configure the EMR cluster creation request.
        RunJobFlowRequest request = new RunJobFlowRequest()
                .withName("ass2-" + impl + "-" + useCombiner)
                .withReleaseLabel("emr-5.36.2")
                .withApplications(new Application().withName("Hadoop"))
                .withInstances(cluster)
                .withSteps(step)

                // IAM roles for EMR and EC2 instances.
                .withServiceRole("EMR_DefaultRole")
                .withJobFlowRole("EMR_EC2_DefaultRole")

                // Store cluster and job logs in S3.
                .withLogUri(BUCKET + "/logs/");

        // Submit the request and launch the cluster.
        RunJobFlowResult result = emr.runJobFlow(request);

        // Print the cluster ID and output location.
        System.out.println("Cluster id: " + result.getJobFlowId());
        System.out.println("Output:     " + outBase);
    }
}