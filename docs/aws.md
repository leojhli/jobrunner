# Running on AWS

> The Terraform here passes `validate` and its tests against a fake AWS. It has not been applied to a real account yet.

**Cost:** roughly $0.20 an hour, or about $5 a day, in us-east-1: $0.10 for the EKS control plane, the rest for two small spot nodes, a small database, addresses and disks. This is an estimate, so check current prices. The budget emails you but does not stop anything.

1. Install the AWS CLI, Terraform, Docker and kubectl, and sign in to AWS as an administrator of a test account. Do not use the root user.
2. Copy `deploy/terraform/example.tfvars` to `deploy/terraform/terraform.tfvars`, then fill in your IP address and email.
3. Run `scripts/aws-up.sh`. Terraform shows its plan and waits for a yes. Creating the cluster takes 15 to 20 minutes.
4. Reach the API through `kubectl port-forward`, as the script explains. Nothing is open to the internet.
5. Record your demo, then run `scripts/aws-down.sh`. Afterwards, check the EKS, EC2 and RDS pages for leftovers.

Terraform's state file contains the database password. It stays on your machine and git ignores it. Do not delete it while anything is running, or `aws-down.sh` will not know what to remove.
