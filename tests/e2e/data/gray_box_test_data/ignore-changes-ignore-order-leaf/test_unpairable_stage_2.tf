# both the key and the value of the last tag are ignored, so it shares no attribute with a prior tag and cannot be paired
resource "openapi_cdn_v1" "my_cdn" {
  label = "b"
  tag {
    key   = "color"
    value = "purpose"
  }
  tag {
    key   = "renamed"
    value = "newValue"
  }
  lifecycle {
    ignore_changes = [tag[1].key, tag[1].value]
  }
}
