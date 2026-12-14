# the whole second data centre is ignored while label and data_centre[0].node_size are updated
resource "openapi_cdn_v1" "my_cdn" {
  label = "b"
  data_centre {
    name      = "dc1"
    node_size = "large"
    tag {
      key   = "age"
      value = "old"
    }
  }
  data_centre {
    name      = "dc2"
    node_size = "fromHCL"
    tag {
      key   = "x"
      value = "fromHCL"
    }
  }
  lifecycle {
    ignore_changes = [data_centre[1]]
  }
}
