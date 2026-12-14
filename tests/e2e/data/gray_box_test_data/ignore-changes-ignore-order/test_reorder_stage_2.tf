# label is ignored (its value differs from the API), node_size changes and the tags are only reordered
resource "openapi_cdn_v1" "my_cdn" {
  label = "ignoredLabel"
  data_centre {
    name      = "dc1"
    node_size = "large"
    tag {
      key   = "color"
      value = "purpose"
    }
    tag {
      key   = "age"
      value = "old"
    }
  }
  lifecycle {
    ignore_changes = [label]
  }
}
