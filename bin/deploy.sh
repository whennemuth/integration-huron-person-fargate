#!/bin/bash

# Deploy CDK stacks
# Usage: ./bin/deploy.sh [all|fargate|dashboard]   (default: all)
# Writes each deployed stack's template to cdk.out/synth.output.<fargate|dashboard>.yaml

set -e

# Colors for output
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

target="${1:-all}"
case "$target" in
  all|fargate|dashboard) ;;
  *) echo "Usage: $0 [all|fargate|dashboard]" >&2; exit 1 ;;
esac

echo -e "${GREEN}=== Deploying CDK Stack(s): $target ===${NC}"
echo ""

# Change to project root
cd "$(dirname "$0")/.."

# Build TypeScript
echo -e "${GREEN}Step 1: Building TypeScript...${NC}"
npm run dashboard:build:templates
echo -e "${GREEN}Compiling TypeScript (tsc) - prints nothing until it finishes, about a minute...${NC}"
npx tsc

fargate_stack="$(npm run -s get-stack-name)"
dashboard_stack="$(npm run -s dashboard:get-stack-name)"
if [ "$target" = "dashboard" ] && [ -z "$dashboard_stack" ] ; then
  echo "The context has no DASHBOARD section - there is no dashboard stack to deploy." >&2
  exit 1
fi

# Synthesize once; the template dumps and the deploy below reuse the cloud assembly in cdk.out
echo -e "${GREEN}Step 2: Synthesizing...${NC}"
case "$target" in
  all)       cdk synth -q ;;
  fargate)   cdk synth -q "$fargate_stack" ;;
  dashboard) cdk synth -q "$dashboard_stack" ;;
esac

if [ "$target" != "dashboard" ] ; then
  cdk synth --app cdk.out -e "$fargate_stack" > cdk.out/synth.output.fargate.yaml
  echo "Template: cdk.out/synth.output.fargate.yaml"
fi
if [ "$target" != "fargate" ] && [ -n "$dashboard_stack" ] ; then
  cdk synth --app cdk.out -e "$dashboard_stack" > cdk.out/synth.output.dashboard.yaml
  echo "Template: cdk.out/synth.output.dashboard.yaml"
fi

# A named stack brings its dependencies along: the pipeline the shared network stack, the dashboard its us-east-1
# edge-lambda stack. The pipeline goes first (the dashboard reads its resources).
# The dashboard deploys with rollback on: CDK refuses a change that replaces a resource (a hostname change replaces
# the A record and its ownership parameter) under --no-rollback unless confirmed at a terminal, so a scripted or
# background deploy would stop with TtyNotAttached; and a failed dashboard update is better restored than left half
# applied. The pipeline keeps --no-rollback.
deploy_fargate() { cdk deploy --app cdk.out "$fargate_stack" --no-rollback --require-approval never ; }
deploy_dashboard() { cdk deploy --app cdk.out "$dashboard_stack" --require-approval never ; }
echo -e "${GREEN}Step 3: Deploying...${NC}"
case "$target" in
  all)
    deploy_fargate
    if [ -n "$dashboard_stack" ] ; then
      deploy_dashboard
    fi
    ;;
  fargate)   deploy_fargate ;;
  dashboard) deploy_dashboard ;;
esac

# A deploy that changes an edge function logs "DELETE_FAILED (skipped)" for the versions it replaced (still
# replicated by CloudFront) and leaves them behind. Delete what earlier deploys left; never fails the deploy.
if [ "$target" != "fargate" ] && [ -n "$dashboard_stack" ] ; then
  echo -e "${GREEN}Step 4: Pruning old Lambda@Edge versions...${NC}"
  npm run -s dashboard:prune-edge-versions || echo -e "${YELLOW}Pruning old Lambda@Edge versions failed; the deploy is unaffected.${NC}"
fi

echo ""
echo -e "${GREEN}=== Deployment Complete! ===${NC}"
echo ""
echo -e "${YELLOW}Stack outputs:${NC}"

echo ""
echo -e "${YELLOW}Next steps:${NC}"
echo "1. Build and push Docker image: npm run docker-publish"
echo "2. Start a run: the schedule, the dashboard's Bulk sync, npm run start-full-sync (or another start-* script), src/runner/Runner.ts, or a JSON file dropped in the input bucket"
echo "3. Monitor CloudWatch logs: /ecs/huron-person-chunker-<landscape>, /ecs/huron-person-processor-<landscape>, /ecs/huron-person-post-processor-<landscape>"
echo "4. Check SQS queue depth for processing progress"
