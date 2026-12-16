# node_size of the data_centre itself is ignored (it cannot be matched with a prior item), the tag value change is legitimate
resource "openapi_cdn_v1" "my_cdn" {
  label = "b"
  data_centre {
    name      = "dc1"
    node_size = "huge"
    tag {
      key   = "age"
      value = "newTag"
    }
    tag {
      key   = "color"
      value = "purpose"
    }
  }
  lifecycle {
    ignore_changes = [data_centre[0].node_size]
  }
}
