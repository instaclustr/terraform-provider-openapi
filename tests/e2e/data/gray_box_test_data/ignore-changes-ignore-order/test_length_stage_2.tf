# the whole tag list is ignored; the configuration adds a third tag, so the lengths differ
resource "openapi_cdn_v1" "my_cdn" {
  label = "b"
  data_centre {
    name      = "dc1"
    node_size = "small"
    tag {
      key   = "age"
      value = "fromHCL"
    }
    tag {
      key   = "color"
      value = "purpose"
    }
    tag {
      key   = "team"
      value = "x"
    }
  }
  lifecycle {
    ignore_changes = [data_centre[0].tag]
  }
}
