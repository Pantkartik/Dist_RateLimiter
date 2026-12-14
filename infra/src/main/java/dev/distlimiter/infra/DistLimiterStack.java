package dev.distlimiter.infra;

import software.amazon.awscdk.CfnOutput;
import software.amazon.awscdk.Duration;
import software.amazon.awscdk.RemovalPolicy;
import software.amazon.awscdk.Stack;
import software.amazon.awscdk.StackProps;
import software.amazon.awscdk.Tags;
import software.amazon.awscdk.services.budgets.CfnBudget;
import software.amazon.awscdk.services.ec2.*;
import software.amazon.awscdk.services.ecr.Repository;
import software.amazon.awscdk.services.elasticache.CfnCacheCluster;
import software.amazon.awscdk.services.elasticache.CfnSubnetGroup;
import software.amazon.awscdk.services.elasticloadbalancingv2.*;
import software.amazon.awscdk.services.elasticloadbalancingv2.targets.InstanceTarget;
import software.amazon.awscdk.services.iam.ManagedPolicy;
import software.amazon.awscdk.services.iam.Role;
import software.amazon.awscdk.services.iam.ServicePrincipal;
import software.constructs.Construct;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * One public ALB, N small EC2 hosts running the service container, and one single-node ElastiCache Redis in isolated
 * subnets. Chosen to stay cheap and to be removable with one {@code cdk destroy}: public subnets only (no NAT gateway,
 * which would be the largest fixed cost), no data to keep.
 *
 * <p>Context values: {@code allowedCidr} (required, who may reach the ALB), {@code instanceType} (t3.micro),
 * {@code instances} (1), {@code redisNodeType} (cache.t3.micro), {@code imageTag} (latest), {@code limit},
 * {@code window}, {@code failPolicy}, {@code budgetUsd} and {@code budgetEmail} (optional monthly budget alert).
 */
public class DistLimiterStack extends Stack {

    public DistLimiterStack(Construct scope, String id, StackProps props) {
        super(scope, id, props);

        String allowedCidr = ctx("allowedCidr", null);
        if (allowedCidr == null || allowedCidr.isBlank()) {
            throw new IllegalArgumentException("pass -c allowedCidr=<ip>/32 (or 0.0.0.0/0 on purpose): who may reach the load balancer");
        }
        String instanceType = ctx("instanceType", "t3.micro");
        int instances = Integer.parseInt(ctx("instances", "1"));
        String redisNodeType = ctx("redisNodeType", "cache.t3.micro");
        String imageTag = ctx("imageTag", "latest");

        Vpc vpc = Vpc.Builder.create(this, "Vpc").maxAzs(2).natGateways(0)
                .subnetConfiguration(List.of(
                        SubnetConfiguration.builder().name("public").subnetType(SubnetType.PUBLIC).cidrMask(24).build(),
                        SubnetConfiguration.builder().name("redis").subnetType(SubnetType.PRIVATE_ISOLATED).cidrMask(24).build()))
                .build();

        Repository repo = Repository.Builder.create(this, "Repo").removalPolicy(RemovalPolicy.DESTROY).emptyOnDelete(true)
                .imageScanOnPush(true).build();

        SecurityGroup albSg = SecurityGroup.Builder.create(this, "AlbSg").vpc(vpc).allowAllOutbound(true)
                .description("Load balancer: HTTP from the allowed CIDR only").build();
        albSg.addIngressRule(Peer.ipv4(allowedCidr), Port.tcp(80), "HTTP from the allowed CIDR");

        SecurityGroup appSg = SecurityGroup.Builder.create(this, "AppSg").vpc(vpc).allowAllOutbound(true)
                .description("Service hosts: port 8080 from the load balancer only, no SSH").build();
        appSg.addIngressRule(albSg, Port.tcp(8080), "service port from the load balancer");

        SecurityGroup redisSg = SecurityGroup.Builder.create(this, "RedisSg").vpc(vpc).allowAllOutbound(false)
                .description("Redis: 6379 from the service hosts only").build();
        redisSg.addIngressRule(appSg, Port.tcp(6379), "Redis from the service hosts");

        CfnSubnetGroup subnets = CfnSubnetGroup.Builder.create(this, "RedisSubnets").description("isolated subnets for Redis")
                .subnetIds(vpc.getIsolatedSubnets().stream().map(ISubnet::getSubnetId).toList()).build();
        CfnCacheCluster redis = CfnCacheCluster.Builder.create(this, "Redis").engine("redis").cacheNodeType(redisNodeType)
                .numCacheNodes(1).cacheSubnetGroupName(subnets.getRef())
                .vpcSecurityGroupIds(List.of(redisSg.getSecurityGroupId())).build();

        Role role = Role.Builder.create(this, "HostRole").assumedBy(new ServicePrincipal("ec2.amazonaws.com"))
                .managedPolicies(List.of(
                        ManagedPolicy.fromAwsManagedPolicyName("AmazonSSMManagedInstanceCore"),   // shell access without SSH
                        ManagedPolicy.fromAwsManagedPolicyName("AmazonEC2ContainerRegistryReadOnly"))).build();

        ApplicationLoadBalancer alb = ApplicationLoadBalancer.Builder.create(this, "Alb").vpc(vpc).internetFacing(true)
                .securityGroup(albSg).dropInvalidHeaderFields(true).build();

        List<InstanceTarget> targets = new ArrayList<>();
        for (int i = 0; i < instances; i++) {
            Instance host = Instance.Builder.create(this, "Host" + i).vpc(vpc)
                    .vpcSubnets(SubnetSelection.builder().subnetType(SubnetType.PUBLIC).build())
                    .associatePublicIpAddress(true) // reaches ECR and SSM without a NAT gateway; no inbound path except the ALB
                    .instanceType(new InstanceType(instanceType)).machineImage(MachineImage.latestAmazonLinux2023())
                    .securityGroup(appSg).role(role).requireImdsv2(true)
                    .blockDevices(List.of(BlockDevice.builder().deviceName("/dev/xvda")
                            .volume(BlockDeviceVolume.ebs(8, EbsDeviceProps.builder().encrypted(true).build())).build()))
                    .build();
            String image = repo.getRepositoryUri() + ":" + imageTag;
            host.addUserData(
                    "dnf install -y docker",
                    "systemctl enable --now docker",
                    "aws ecr get-login-password --region " + getRegion() + " | docker login --username AWS --password-stdin " + repo.getRepositoryUri().split("/")[0],
                    "docker run -d --restart unless-stopped --name distlimiter -p 8080:8080 "
                            + "-e DISTLIMITER_STORE_HOST=" + redis.getAttrRedisEndpointAddress() + " "
                            + "-e DISTLIMITER_LIMIT=" + ctx("limit", "100") + " "
                            + "-e DISTLIMITER_WINDOW=" + ctx("window", "1s") + " "
                            + "-e DISTLIMITER_FAIL_POLICY=" + ctx("failPolicy", "FAIL_OPEN") + " "
                            + "-e DISTLIMITER_STORE_TIMEOUT=200ms -e DISTLIMITER_SLOW_CALL=100ms " + image);
            targets.add(new InstanceTarget(host, 8080));
        }

        ApplicationTargetGroup group = ApplicationTargetGroup.Builder.create(this, "Targets").vpc(vpc).port(8080)
                .protocol(ApplicationProtocol.HTTP).targets(targets)
                .healthCheck(HealthCheck.builder().path("/health").interval(Duration.seconds(15)).build()).build();
        ApplicationListener listener = alb.addListener("Http", BaseApplicationListenerProps.builder().port(80).open(false)
                .protocol(ApplicationProtocol.HTTP).defaultTargetGroups(List.of(group)).build());
        // The metrics endpoint is for scrapers inside the VPC; do not publish it through the public load balancer.
        listener.addAction("HideMetrics", AddApplicationActionProps.builder().priority(1)
                .conditions(List.of(ListenerCondition.pathPatterns(List.of("/metrics"))))
                .action(ListenerAction.fixedResponse(404, FixedResponseOptions.builder().contentType("text/plain").messageBody("not found").build()))
                .build());

        String budget = ctx("budgetUsd", null), email = ctx("budgetEmail", null);
        if (budget != null && email != null) {
            CfnBudget.Builder.create(this, "Budget").budget(CfnBudget.BudgetDataProperty.builder().budgetType("COST")
                            .timeUnit("MONTHLY").budgetLimit(CfnBudget.SpendProperty.builder().amount(Double.parseDouble(budget)).unit("USD").build()).build())
                    .notificationsWithSubscribers(List.of(CfnBudget.NotificationWithSubscribersProperty.builder()
                            .notification(CfnBudget.NotificationProperty.builder().notificationType("ACTUAL")
                                    .comparisonOperator("GREATER_THAN").threshold(80).thresholdType("PERCENTAGE").build())
                            .subscribers(List.of(CfnBudget.SubscriberProperty.builder().subscriptionType("EMAIL").address(email).build()))
                            .build())).build();
        }

        Tags.of(this).add("project", "distlimiter");
        CfnOutput.Builder.create(this, "LoadBalancerDns").value(alb.getLoadBalancerDnsName()).build();
        CfnOutput.Builder.create(this, "EcrRepository").value(repo.getRepositoryUri()).build();
        CfnOutput.Builder.create(this, "RedisEndpoint").value(redis.getAttrRedisEndpointAddress()).build();
    }

    private String ctx(String key, String fallback) {
        Object v = getNode().tryGetContext(key);
        return v == null ? fallback : v.toString();
    }
}
