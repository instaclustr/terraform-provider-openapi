# the settings object is added to the configuration and listed in ignore_changes; the API holds no object
resource "openapi_cdn_v1" "my_cdn" {
  label = "c"
  settings {
    size = "big"
    mode = "x"
  }

  lifecycle {
    ignore_changes = [settings]
  }
}
