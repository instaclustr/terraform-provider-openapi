# tiered_storage and tag_management_enabled are computed by the API, omitted from the configuration and named in ignore_changes
resource "openapi_cdn_v1" "my_cdn" {
  label = "b"

  lifecycle {
    ignore_changes = [tiered_storage, tag_management_enabled]
  }
}
