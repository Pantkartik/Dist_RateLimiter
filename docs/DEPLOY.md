# Deploying to AWS (optional, costs money)

Nothing in this repository has been deployed. The stack is defined as code in `infra/` and was only **synthesized and
unit-tested** (`gradle :infra:test`, `make synth`); neither needs AWS credentials or creates a resource. A deploy
needs your credentials and bills your account, so it is a deliberate step you take.

## What it creates

| Piece | Choice | Why |
|---|---|---|
| Network | VPC, 2 AZs, public + isolated subnets, **no NAT gateway** | A NAT gateway is the largest fixed cost; the hosts get public IPs and are reachable only through the load balancer |
| Entry | Application Load Balancer, HTTP :80 from `allowedCidr` only | The default "open to the world" listener rule is disabled and a test asserts it stays that way |
| Service | `instances` x EC2 (`t3.micro`, AL2023, IMDSv2 required, encrypted 8 GB disk) running the container | Smallest option that exercises the real multi-instance path |
| Store | One single-node ElastiCache Redis (`cache.t3.micro`) in isolated subnets, reachable only from the service security group | The Lua token bucket needs one Redis; see ADR 0005 for why there is no persistence |
| Image | ECR repository (`DESTROY` + empty on delete) | `cdk destroy` leaves nothing behind |
| Access | SSM Session Manager role, no SSH, no key pair | |
| `/metrics` | Answered with 404 at the load balancer | Metrics are for scrapers inside the VPC |
| Budget | Optional AWS Budget alert (`budgetUsd`, `budgetEmail`) | A warning, not a limit: it does not stop spending |

## Known limits (not hidden)

- **HTTP only.** No TLS certificate or domain is configured, so keys in headers cross the internet in clear text. Use it
  with a throwaway key, or add an ACM certificate and an HTTPS listener first.
- Redis has no TLS or auth inside the isolated subnet, and a single node is a single point of failure: that is the case the
  fail policies (`FAIL_OPEN`, `FAIL_CLOSED`, `LOCAL_FALLBACK`) exist for.
- EC2 user data installs Docker and runs one container with no health supervision beyond `--restart unless-stopped`.
- Prices are not in this repo. Look them up yourself (below).

## Steps

Prerequisites (macOS: `brew install awscli openjdk@21 gradle node`): an AWS account you are allowed to spend on, the AWS CLI configured, Node.js (the CDK CLI and jsii), Docker,
Java 21.

```bash
# 1. Build the service image (needs Docker, which the development sandbox did not have)
gradle :app:installDist
# EC2 t3 hosts are x86_64: on an Apple Silicon Mac you must build for that platform
docker build --platform linux/amd64 -t distlimiter .

# 2. Look at what would be created, before spending anything
make synth                       # writes infra/cdk.out/DistLimiter.template.json

# 3. Deploy (this starts billing). Replace the CIDR with your own public IP.
cd infra                         # contains cdk.json, which tells the CDK how to run the Java app
npx aws-cdk@2 bootstrap -c allowedCidr=<your-ip>/32          # once per account/region
npx aws-cdk@2 deploy -c allowedCidr=<your-ip>/32 -c budgetUsd=10 -c budgetEmail=<you@example.com>

# 4. Push the image. Braces matter in zsh: "$REPO:latest" is read as "$REPO:l" + "atest".
export AWS_DEFAULT_REGION=<region>
REPO=$(aws cloudformation describe-stacks --stack-name DistLimiter --query "Stacks[0].Outputs[?OutputKey=='EcrRepository'].OutputValue" --output text)
REDIS=$(aws cloudformation describe-stacks --stack-name DistLimiter --query "Stacks[0].Outputs[?OutputKey=='RedisEndpoint'].OutputValue" --output text)
aws ecr get-login-password | docker login --username AWS --password-stdin "${REPO%%/*}"
docker tag distlimiter "${REPO}:latest" && docker push "${REPO}:latest"

# 5. Start the container on the host through SSM. EC2 user data runs only at first boot, which was before the image
#    existed, so a reboot does NOT start it.
IID=$(aws ec2 describe-instances --filters Name=tag:project,Values=distlimiter Name=instance-state-name,Values=running --query "Reservations[0].Instances[0].InstanceId" --output text)
aws ssm send-command --instance-ids "$IID" --document-name AWS-RunShellScript --query "Command.CommandId" --output text --parameters "commands=[\"aws ecr get-login-password --region <region> | docker login --username AWS --password-stdin ${REPO%%/*}\",\"docker rm -f distlimiter || true\",\"docker run -d --restart unless-stopped --name distlimiter -p 8080:8080 -e DISTLIMITER_STORE_HOST=${REDIS} -e DISTLIMITER_LIMIT=100 -e DISTLIMITER_WINDOW=1s -e DISTLIMITER_FAIL_POLICY=FAIL_OPEN -e DISTLIMITER_STORE_TIMEOUT=200ms -e DISTLIMITER_SLOW_CALL=100ms ${REPO}:latest\"]"
aws ssm get-command-invocation --command-id <id printed above> --instance-id "$IID" --query "[Status,StandardErrorContent]" --output text   # want: Success

# 6. Try it. /health is excluded from limiting; any other path is limited per X-API-Key.
LB=$(aws cloudformation describe-stacks --stack-name DistLimiter --query "Stacks[0].Outputs[?OutputKey=='LoadBalancerDns'].OutputValue" --output text)
curl -i "http://${LB}/health"
seq 1 1000 | xargs -P 50 -I{} curl -s -o /dev/null -w "%{http_code}\n" -H 'X-API-Key: demo' "http://${LB}/hello" | sort | uniq -c

# 7. Remove everything. Do this when you are done: the ALB, the host and the Redis node bill by the hour.
npx aws-cdk@2 destroy -c allowedCidr=<your-ip>/32
```

Check that nothing is left (each should show nothing or a not-found error): `aws cloudformation describe-stacks --stack-name DistLimiter`,
`aws elbv2 describe-load-balancers`, `aws elasticache describe-cache-clusters`, `aws ecr describe-repositories` and
`aws ec2 describe-instances --filters Name=instance-state-name,Values=running`. The one-time bootstrap stack `CDKToolkit` stays
(a small S3 bucket); delete it in CloudFormation if you will not use the CDK again.

The measured results of the one real run so far are in `docs/BENCHMARKS.md`; it was a functional check from a laptop, not a
latency benchmark.

## Cost per million decisions (M15)

1. Fill `infra/prices.json` from the official AWS pricing pages (EC2, ElastiCache, Elastic Load Balancing) for your region.
   Every value ships as `null` and `scripts/cost.py` refuses to compute while any is missing.
2. Measure a sustained throughput against the deployed stack with the open-loop load generator.
3. `make cost RPS=<measured decisions/s>` prints the hourly cost and the cost per million decisions.

Reading the number: a stack this small is dominated by fixed hourly cost, so the figure mostly says how busy you kept it,
not how efficient the limiter is. Data transfer and storage are not included. After `destroy`, check Cost Explorer a day later
for anything that was not in the model.
