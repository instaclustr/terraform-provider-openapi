resource "openapi_cdn_v1" "my_cdn" {
  label = "a"
  tag {
    key   = "age"
    value = "old"
  }
  tag {
    key   = "color"
    value = "purpose"
  }
}
