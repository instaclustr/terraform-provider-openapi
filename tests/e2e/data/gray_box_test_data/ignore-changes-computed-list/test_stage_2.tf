# tiered_storage, two_factor_delete and data_centre[0].tag_management_enabled are computed by the API, omitted and named in ignore_changes
resource "openapi_cdn_v1" "my_cdn" {
  label = "b"
  data_centre {
    name = "dc1"
  }
  lifecycle {
    ignore_changes = [tiered_storage, two_factor_delete, data_centre[0].tag_management_enabled]
  }
}
