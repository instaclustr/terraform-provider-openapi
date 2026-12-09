# the ignored second data centre is renamed and resized in the configuration, so it shares no attribute with a prior item
resource "openapi_cdn_v1" "my_cdn" {
  label = "a"
  data_centre {
    name      = "dc1"
    node_size = "large"
    tag {
      key   = "age"
      value = "old"
    }
  }
  data_centre {
    name      = "renamed"
    node_size = "fromHCL"
    tag {
      key   = "x"
      value = "1"
    }
  }
  lifecycle {
    ignore_changes = [data_centre[1]]
  }
}
