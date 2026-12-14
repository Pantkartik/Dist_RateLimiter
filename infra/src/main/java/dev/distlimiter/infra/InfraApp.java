package dev.distlimiter.infra;

import software.amazon.awscdk.App;
import software.amazon.awscdk.Environment;
import software.amazon.awscdk.StackProps;

/**
 * Synthesizes the DistLimiter stack. Synthesis needs no AWS credentials and creates nothing: it only writes
 * CloudFormation to cdk.out. Deploying is a separate, explicit step (docs/DEPLOY.md).
 */
public final class InfraApp {

    private InfraApp() {}

    public static void main(String[] args) {
        App app = new App();
        String account = System.getenv("CDK_DEFAULT_ACCOUNT");
        String region = System.getenv("CDK_DEFAULT_REGION");
        StackProps.Builder props = StackProps.builder().description("DistLimiter demo: ALB, one EC2 service host, one Redis node");
        if (account != null && region != null) props.env(Environment.builder().account(account).region(region).build());
        new DistLimiterStack(app, "DistLimiter", props.build());
        app.synth();
    }
}
