resource "openapi_cdn_v1" "my_cdn" {
  label = "a"
  data_centre {
    name      = "dc1"
    node_size = "small"
    tag {
      key   = "age"
      value = "old"
    }
    tag {
      key   = "color"
      value = "purpose"
    }
  }
}
