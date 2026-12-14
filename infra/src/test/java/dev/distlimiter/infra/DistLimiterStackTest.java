package dev.distlimiter.infra;

import org.junit.jupiter.api.Test;
import software.amazon.awscdk.App;
import software.amazon.awscdk.AppProps;
import software.amazon.awscdk.assertions.Match;
import software.amazon.awscdk.assertions.Template;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Asserts on the synthesized CloudFormation. Nothing is deployed and no credentials are used. */
class DistLimiterStackTest {

    private static Template synth(Map<String, Object> context) {
        App app = new App(AppProps.builder().context(context).build());
        return Template.fromStack(new DistLimiterStack(app, "T", null));
    }

    private static Template defaults() { return synth(Map.of("allowedCidr", "203.0.113.7/32")); }

    @Test
    void refusesToSynthesizeWithoutAnAllowedCidr() {
        assertThrows(IllegalArgumentException.class, () -> synth(Map.of()));
    }

    @Test
    void redisIsReachableOnlyFromTheAppSecurityGroup() {
        defaults().hasResourceProperties("AWS::EC2::SecurityGroupIngress", Map.of("FromPort", 6379, "ToPort", 6379,
                "SourceSecurityGroupId", Match.anyValue()));
    }

    @Test
    void worldOpenIngressDoesNotExist() {
        Template t = defaults();
        // the configured CIDR is used for port 80 ...
        t.hasResourceProperties("AWS::EC2::SecurityGroup", Map.of("SecurityGroupIngress", Match.arrayEquals(java.util.List.of(
                Match.objectLike(Map.of("CidrIp", "203.0.113.7/32", "FromPort", 80))))));
        // ... and nothing else is open to the world on ingress (the load balancer's default "open" rule is disabled)
        String json = t.toJSON().toString();
        assertTrue(!json.contains("Allow from anyone"), "default world-open listener rule present");
        t.hasResourceProperties("AWS::EC2::SecurityGroup", Map.of("SecurityGroupIngress", Match.arrayWith(java.util.List.of(
                Match.objectLike(Map.of("CidrIp", "203.0.113.7/32", "FromPort", 80))))));
    }

    @Test
    void noSshAndNoPublicIngressOnTheInstances() {
        Template t = defaults();
        t.resourceCountIs("AWS::EC2::SecurityGroupIngress", 2);
        String json = t.toJSON().toString();
        assertTrue(!json.contains("\"FromPort\":22"), "no SSH");
    }

    @Test
    void instancesRequireImdsV2AndEncryptedDisks() {
        Template t = defaults();
        t.hasResourceProperties("AWS::EC2::LaunchTemplate", Map.of("LaunchTemplateData", Match.objectLike(Map.of(
                "MetadataOptions", Match.objectLike(Map.of("HttpTokens", "required"))))));
        t.hasResourceProperties("AWS::EC2::Instance", Map.of("BlockDeviceMappings", Match.arrayWith(java.util.List.of(
                Match.objectLike(Map.of("Ebs", Match.objectLike(Map.of("Encrypted", true))))))));
    }

    @Test
    void metricsEndpointIsNotServedThroughTheLoadBalancer() {
        defaults().hasResourceProperties("AWS::ElasticLoadBalancingV2::ListenerRule", Map.of(
                "Priority", 1,
                "Actions", Match.arrayWith(java.util.List.of(Match.objectLike(Map.of("Type", "fixed-response"))))));
    }

    @Test
    void noNatGateway() {
        defaults().resourceCountIs("AWS::EC2::NatGateway", 0);
    }
}
