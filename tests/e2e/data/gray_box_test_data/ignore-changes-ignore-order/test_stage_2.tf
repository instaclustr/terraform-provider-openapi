# data_centre[0].tag[0].value is ignored while label and data_centre[0].node_size are updated; data_centre and tag are order-insensitive lists
resource "openapi_cdn_v1" "my_cdn" {
  label = "b"
  data_centre {
    name      = "dc1"
    node_size = "large"
    tag {
      key   = "age"
      value = "fromHCL"
    }
    tag {
      key   = "color"
      value = "purpose"
    }
  }
  lifecycle {
    ignore_changes = [data_centre[0].tag[0].value]
  }
}
