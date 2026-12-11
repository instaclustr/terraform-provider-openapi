# tier is removed from the configuration, so Terraform plans to revert it to its default (standard)
resource "openapi_cdn_v1" "my_cdn" {
  label = "b"
}
