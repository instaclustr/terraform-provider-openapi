# nothing is ignored; the API added a computed tag_id to every tag, which is no difference
resource "openapi_cdn_v1" "my_cdn" {
  label = "b"
  tag {
    key   = "age"
    value = "old"
  }
  tag {
    key   = "color"
    value = "purpose"
  }
}
