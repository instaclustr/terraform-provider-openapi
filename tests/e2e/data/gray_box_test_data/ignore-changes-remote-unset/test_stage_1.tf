# the resource is created without description and without settings, so the API holds neither
resource "openapi_cdn_v1" "my_cdn" {
  label = "a"
}
