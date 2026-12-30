# Runs with a fake AWS: no account needed and nothing is created.
mock_provider "aws" {
  mock_data "aws_availability_zones" {
    defaults = { names = ["us-east-1a", "us-east-1b", "us-east-1c"] }
  }
}

variables {
  admin_cidrs  = ["203.0.113.7/32"]
  budget_email = "test@example.com"
}

run "safe_defaults" {
  command = plan

  assert {
    condition     = !aws_db_instance.main.publicly_accessible && aws_db_instance.main.storage_encrypted
    error_message = "The database must be private and encrypted."
  }
  assert {
    condition     = aws_eks_cluster.main.vpc_config[0].public_access_cidrs == toset(var.admin_cidrs)
    error_message = "Only admin_cidrs may reach the Kubernetes API."
  }
  assert {
    condition     = aws_launch_template.node.metadata_options[0].http_put_response_hop_limit == 1
    error_message = "Pods must not be able to reach node credentials."
  }
  assert {
    condition     = jsondecode(aws_eks_addon.cni.configuration_values).enableNetworkPolicy == "true"
    error_message = "NetworkPolicies must be enforced."
  }
  assert {
    condition     = length(aws_budgets_budget.main.notification) == 3
    error_message = "The billing alert is missing."
  }
}

run "rejects_open_kubernetes_api" {
  command = plan
  variables {
    admin_cidrs = ["0.0.0.0/0"]
  }
  expect_failures = [var.admin_cidrs]
}
