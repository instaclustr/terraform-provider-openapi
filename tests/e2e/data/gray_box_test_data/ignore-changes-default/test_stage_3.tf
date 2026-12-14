# tier is omitted and also listed in ignore_changes; it has a default value (FR-014: not supported as an ignored attribute)
resource "openapi_cdn_v1" "my_cdn" {
  label = "c"

  lifecycle {
    ignore_changes = [tier]
  }
}
