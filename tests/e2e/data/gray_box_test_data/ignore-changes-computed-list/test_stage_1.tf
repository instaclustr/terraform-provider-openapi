# the real shape of the Kafka cluster: a data_centre block (one item) and the computed lists omitted
resource "openapi_cdn_v1" "my_cdn" {
  label = "a"
  data_centre {
    name = "dc1"
  }
}
