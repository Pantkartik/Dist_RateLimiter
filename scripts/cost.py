#!/usr/bin/env python3
"""M15: cost per million rate-limit decisions for the stack in infra/.

    cost_per_million = hourly_cost_usd / (decisions_per_hour / 1e6)

hourly_cost = hosts * ec2 + elasticache + ALB fixed + LCU price * assumed LCUs.
decisions_per_hour must come from a throughput you measured on the deployed stack (--rps), not from a local
run. Prices come from infra/prices.json, which ships with nulls: this script refuses to guess.
"""
import argparse, json, sys

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rps", type=float, required=True, help="sustained decisions per second measured on the deployed stack")
    ap.add_argument("--prices", default="infra/prices.json")
    a = ap.parse_args()
    p = json.load(open(a.prices))
    need = [("usd_per_hour.ec2_instance", p["usd_per_hour"]["ec2_instance"]),
            ("usd_per_hour.elasticache_node", p["usd_per_hour"]["elasticache_node"]),
            ("usd_per_hour.application_load_balancer_fixed", p["usd_per_hour"]["application_load_balancer_fixed"]),
            ("usd_per_lcu_hour", p["usd_per_lcu_hour"]), ("assumed_lcu_per_hour", p["assumed_lcu_per_hour"])]
    missing = [k for k, v in need if v is None]
    if missing:
        sys.exit("refusing to compute: fill these in " + a.prices + " from the official AWS pricing pages: " + ", ".join(missing))
    if a.rps <= 0:
        sys.exit("--rps must be positive")
    u = p["usd_per_hour"]
    hourly = p["hosts"] * u["ec2_instance"] + u["elasticache_node"] + u["application_load_balancer_fixed"] \
        + p["usd_per_lcu_hour"] * p["assumed_lcu_per_hour"]
    per_million = hourly / (a.rps * 3600 / 1e6)
    print(f"hourly cost ${hourly:.4f}; at {a.rps:g} decisions/s that is ${per_million:.4f} per million decisions")
    print("data transfer, EBS, ECR storage and the request path outside the ALB are not included")

if __name__ == "__main__":
    main()
