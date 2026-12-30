output "region" { value = var.region }
output "cluster_name" { value = aws_eks_cluster.main.name }
output "repository_url" { value = aws_ecr_repository.main.repository_url }

output "database_url" {
  sensitive = true
  # Always encrypted. The server's certificate is not checked, which is
  # acceptable here only because the traffic never leaves this VPC.
  value = "postgres://jobrunner:${random_password.database.result}@${aws_db_instance.main.address}:5432/jobrunner?sslmode=require"
}
