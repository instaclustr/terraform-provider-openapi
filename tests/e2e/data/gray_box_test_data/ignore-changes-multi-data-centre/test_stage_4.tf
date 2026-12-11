# node_size is ignored on both data centres (FR-013) while the tag of the first one and the label change
resource "openapi_cdn_v1" "my_cdn" {
  label = "c"
  data_centre {
    name      = "dc1"
    node_size = "fromHCL1"
    tag {
      key   = "age"
      value = "new"
    }
  }
  data_centre {
    name      = "dc2"
    node_size = "fromHCL2"
    tag {
      key   = "x"
      value = "console"
    }
  }
  lifecycle {
    ignore_changes = [data_centre[0].node_size, data_centre[1].node_size]
  }
}
