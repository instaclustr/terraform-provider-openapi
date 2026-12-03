# tag[1].value (age) is ignored; the color tag is also changed and must still be sent.
# The ignored tag comes last: after a console change the provider keeps a modified item at the end of the list in the state.
resource "openapi_cdn_v1" "my_cdn" {
  label = "b"
  tag {
    key   = "color"
    value = "changedInHCL"
  }
  tag {
    key   = "age"
    value = "fromHCL"
  }
  lifecycle {
    ignore_changes = [tag[1].value]
  }
}
