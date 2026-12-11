# both data centres are ignored as whole items and every attribute differs from the state: nothing to update
resource "openapi_cdn_v1" "my_cdn" {
  label = "b"
  data_centre {
    name      = "dc1"
    node_size = "fromHCL1"
    tag {
      key   = "age"
      value = "fromHCL1"
    }
  }
  data_centre {
    name      = "dc2"
    node_size = "fromHCL2"
    tag {
      key   = "x"
      value = "fromHCL2"
    }
  }
  lifecycle {
    ignore_changes = [data_centre[0], data_centre[1]]
  }
}
