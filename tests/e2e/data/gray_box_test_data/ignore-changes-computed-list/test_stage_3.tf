# the same attributes omitted, without any ignore_changes
resource "openapi_cdn_v1" "my_cdn" {
  label = "c"
  data_centre {
    name = "dc1"
  }
}
