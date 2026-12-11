output "cluster_name" {
  value = aws_eks_cluster.this.name
}

output "region" {
  value = var.region
}

output "zones" {
  description = "Zone ID -> zone name in this account"
  value       = { for id, z in data.aws_availability_zone.az : id => z.name }
}

output "ecr" {
  value = { for k, r in aws_ecr_repository.this : k => r.repository_url }
}

output "results_bucket" {
  value = aws_s3_bucket.results.bucket
}

output "restate_snapshot_bucket" {
  value = aws_s3_bucket.restate_snapshots.bucket
}

output "addon_versions" {
  value = merge(
    { for k, a in aws_eks_addon.pre_node : k => a.addon_version },
    {
      coredns            = aws_eks_addon.coredns.addon_version
      metrics-server     = aws_eks_addon.metrics_server.addon_version
      aws-ebs-csi-driver = aws_eks_addon.ebs_csi.addon_version
    },
  )
}

output "node_groups" {
  description = "Node group -> instance type, zones and AMI release"
  value = { for k, ng in aws_eks_node_group.this : k => {
    instance_type = ng.instance_types[0]
    zones         = local.node_groups[k].subnet_azs
    release       = ng.release_version
  } }
}
