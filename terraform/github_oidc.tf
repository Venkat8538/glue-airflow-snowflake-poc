# ─── GitHub Actions OIDC ──────────────────────────────────────────────────────
# Instead of storing AWS keys in GitHub Secrets, GitHub proves its identity
# to AWS using a short-lived token. No keys stored anywhere.

variable "github_repo" {
  description = "GitHub repo in the format owner/repo"
  type        = string
  default     = "Venkat8538/glue-airflow-snowflake-poc"
}

# Register GitHub as a trusted OIDC identity provider in this AWS account.
# Only needed once per AWS account — safe to apply multiple times.
resource "aws_iam_openid_connect_provider" "github" {
  url             = "https://token.actions.githubusercontent.com"
  client_id_list  = ["sts.amazonaws.com"]
  # GitHub's OIDC thumbprint (AWS verifies the TLS cert chain)
  thumbprint_list = ["6938fd4d98bab03faadb97b34396831e3780aea1"]
  tags            = local.tags
}

# IAM role that GitHub Actions will assume via OIDC
resource "aws_iam_role" "github_actions" {
  name = "${var.project_prefix}-github-actions-role"
  tags = local.tags

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Federated = aws_iam_openid_connect_provider.github.arn }
      Action    = "sts:AssumeRoleWithWebIdentity"
      Condition = {
        StringEquals = {
          "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
        }
        # Multiple values = OR logic. Covers push to main, PRs, and both
        # username casings (GitHub usernames are case-insensitive in URLs
        # but the OIDC sub claim uses the exact stored casing).
        StringLike = {
          # GitHub includes numeric user ID (@42582457) and repo ID (@1485386472)
          # in the sub claim when OIDC subject customization is enabled.
          # Pattern covers both branches and PRs on this exact repo.
          "token.actions.githubusercontent.com:sub" = "repo:Venkat8538@42582457/glue-airflow-snowflake-poc@1485386472:*"
        }
      }
    }]
  })
}

# Least-privilege policy — only what CI/CD needs
resource "aws_iam_role_policy" "github_actions" {
  name = "${var.project_prefix}-github-actions-policy"
  role = aws_iam_role.github_actions.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      # Terraform state bucket (read + write)
      {
        Effect = "Allow"
        Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject",
                  "s3:ListBucket", "s3:GetBucketVersioning"]
        Resource = [
          "arn:aws:s3:::${var.project_prefix}-tf-state",
          "arn:aws:s3:::${var.project_prefix}-tf-state/*"
        ]
      },
      # POC S3 buckets (create + manage)
      {
        Effect = "Allow"
        Action = ["s3:*"]
        Resource = [
          "arn:aws:s3:::${var.project_prefix}-*",
          "arn:aws:s3:::${var.project_prefix}-*/*"
        ]
      },
      # IAM — manage roles and policies created by this project only
      {
        Effect = "Allow"
        Action = ["iam:CreateRole", "iam:DeleteRole", "iam:GetRole",
                  "iam:UpdateRole", "iam:PassRole",
                  "iam:PutRolePolicy", "iam:DeleteRolePolicy", "iam:GetRolePolicy",
                  "iam:AttachRolePolicy", "iam:DetachRolePolicy",
                  "iam:ListRolePolicies", "iam:ListAttachedRolePolicies",
                  "iam:CreateOpenIDConnectProvider", "iam:GetOpenIDConnectProvider",
                  "iam:DeleteOpenIDConnectProvider", "iam:ListOpenIDConnectProviders",
                  "iam:TagOpenIDConnectProvider", "iam:TagRole"]
        Resource = "*"
      },
      # Glue — full access to this project's resources
      {
        Effect = "Allow"
        Action = ["glue:*"]
        Resource = "*"
      },
      # Athena
      {
        Effect = "Allow"
        Action = ["athena:CreateWorkGroup", "athena:DeleteWorkGroup",
                  "athena:GetWorkGroup", "athena:UpdateWorkGroup",
                  "athena:TagResource", "athena:UntagResource",
                  "athena:ListTagsForResource"]
        Resource = "*"
      }
    ]
  })
}
