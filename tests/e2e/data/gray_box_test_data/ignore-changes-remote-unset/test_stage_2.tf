# description is added to the configuration and listed in ignore_changes; the API holds no value for it
resource "openapi_cdn_v1" "my_cdn" {
  label       = "b"
  description = "foo"

  lifecycle {
    ignore_changes = [description]
  }
}
