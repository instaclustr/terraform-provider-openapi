package openapi

import (
	"errors"
	"fmt"
	"github.com/dikhan/terraform-provider-openapi/v3/openapi/openapierr"
	"github.com/go-openapi/spec"
	"github.com/hashicorp/go-cty/cty"
	"github.com/hashicorp/terraform-plugin-sdk/v2/terraform"
	"github.com/stretchr/testify/assert"
	"io/ioutil"
	"log"
	"net/http"
	"strings"
	"testing"
	"time"

	"context"

	"encoding/json"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	. "github.com/smartystreets/goconvey/convey"
)

func TestCreateSchemaResourceTimeout(t *testing.T) {
	Convey("Given a resource factory initialised with a spec resource that has some timeouts", t, func() {
		duration, _ := time.ParseDuration("30m")
		expectedTimeouts := &specTimeouts{
			Get:    &duration,
			Post:   &duration,
			Put:    &duration,
			Delete: &duration,
		}
		r := newResourceFactory(&specStubResource{
			timeouts: expectedTimeouts,
		})
		Convey("When createSchemaResourceTimeout is called", func() {
			timeouts, err := r.createSchemaResourceTimeout()
			Convey("Then timeouts should match the expected ones and the error returned should be nil", func() {
				So(err, ShouldBeNil)
				So(timeouts.Read, ShouldEqual, expectedTimeouts.Get)
				So(timeouts.Create, ShouldEqual, expectedTimeouts.Post)
				So(timeouts.Delete, ShouldEqual, expectedTimeouts.Delete)
				So(timeouts.Update, ShouldEqual, expectedTimeouts.Put)
			})
		})
	})
}

func TestCreateTerraformResource(t *testing.T) {
	Convey("Given a resource factory initialised with a spec resource that has an id and string property and supports all CRUD operations", t, func() {
		r, resourceData := testCreateResourceFactory(t, idProperty, stringProperty)
		Convey("When createTerraformResource is called", func() {
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					idProperty.Name:     idProperty.Default,
					stringProperty.Name: stringProperty.Default,
				},
			}
			schemaResource, err := r.createTerraformResource()
			Convey("Then schemaResource returned should be configured as expected and the error returned should be nil", func() {
				So(err, ShouldBeNil)
				So(schemaResource.Schema, ShouldNotBeEmpty)
				So(schemaResource.CreateContext(context.Background(), resourceData, client), ShouldBeNil)
				So(schemaResource.ReadContext(context.Background(), resourceData, client), ShouldBeNil)
				So(schemaResource.UpdateContext(context.Background(), resourceData, client), ShouldBeNil)
				So(schemaResource.DeleteContext(context.Background(), resourceData, client), ShouldBeNil)
			})
		})
	})
	Convey("Given a resource factory initialised with a spec resource that returns an error when retreiving the schema", t, func() {
		expectedError := "some error retrieving resource schema"
		r := resourceFactory{
			openAPIResource: &specStubResource{
				funcGetResourceSchema: func() (*SpecSchemaDefinition, error) {
					return nil, fmt.Errorf(expectedError)
				},
			},
		}
		Convey("When createTerraformResource is called", func() {
			resource, err := r.createTerraformResource()
			Convey("Then resource should be nil and the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, expectedError)
				So(resource, ShouldBeNil)
			})
		})
	})
	Convey("Given a resource factory initialised with a spec resource that returns an error for some reason", t, func() {
		expectedError := "some error retrieving the timeouts"
		r := resourceFactory{
			openAPIResource: &specStubResource{
				funcGetResourceSchema: func() (*SpecSchemaDefinition, error) {
					return &SpecSchemaDefinition{}, nil
				},
				funcGetTimeouts: func() (*specTimeouts, error) {
					return nil, fmt.Errorf(expectedError)
				},
			},
		}
		Convey("When createTerraformResource is called", func() {
			resource, err := r.createTerraformResource()
			Convey("Then resource should be nil and the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, expectedError)
				So(resource, ShouldBeNil)
			})
		})
	})
}

func TestCreateTerraformResourceSchema(t *testing.T) {
	Convey("Given a resource factory", t, func() {
		r, _ := testCreateResourceFactory(t, idProperty, stringProperty)
		Convey("When createResourceSchema is called", func() {
			schema, err := r.createTerraformResourceSchema()
			Convey("Then schema returned should be configured as expected and the error returned should be nil", func() {
				So(err, ShouldBeNil)
				// And the schema returned should not contain the ID property as schema already has a reserved ID field to store the unique identifier
				So(schema, ShouldNotContainKey, idProperty.Name)
				So(schema, ShouldContainKey, stringProperty.Name)
			})
		})
	})
}

func TestCreate(t *testing.T) {
	Convey("Given a resource factory", t, func() {
		var telemetryHandlerResourceNameReceived string
		var telemetryHandlerTFOperationReceived TelemetryResourceOperation
		r, resourceData := testCreateResourceFactory(t, idProperty, stringProperty)
		Convey("When create is called with resource data and a client", func() {
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					idProperty.Name:     "someID",
					stringProperty.Name: "someExtraValueThatProvesResponseDataIsPersisted",
				},
				telemetryHandler: &telemetryHandlerStub{
					submitResourceExecutionMetricsFunc: func(resourceName string, tfOperation TelemetryResourceOperation) {
						telemetryHandlerResourceNameReceived = resourceName
						telemetryHandlerTFOperationReceived = tfOperation
					},
				},
			}
			err := r.create(resourceData, client)
			Convey("Then resourceData should be configured as expected, the error returned should be nil amd the telemetry endpoint have been called", func() {
				So(err, ShouldBeNil)
				// resourceData should be populated with the values returned by the API including the ID
				So(resourceData.Id(), ShouldEqual, client.responsePayload[idProperty.Name])
				So(resourceData.Get(stringProperty.Name), ShouldEqual, client.responsePayload[stringProperty.Name])
				So(telemetryHandlerResourceNameReceived, ShouldEqual, "resourceName")
				// the expected telemetry provider should have been called
				So(telemetryHandlerTFOperationReceived, ShouldEqual, TelemetryResourceOperationCreate)
			})
		})
		Convey("When create is called with resource data and a client configured to return an error when POST is called", func() {
			createError := fmt.Errorf("some error when deleting")
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					idProperty.Name: idProperty.Default,
				},
				error: createError,
			}
			err := r.create(resourceData, client)
			Convey("Then the error returned should be the expected one", func() {
				So(err, ShouldEqual, createError)
			})
		})

		Convey("When update is called with resource data and a client returns a non expected http code", func() {
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{},
				returnHTTPCode:  http.StatusInternalServerError,
			}
			err := r.create(resourceData, client)
			Convey("Then the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "[resource='resourceName'] POST /v1/resource failed: [resource='resourceName'] HTTP Response Status Code 500 not matching expected one [200 201 202] ()")
			})
		})

		Convey("When update is called with resource data and a client returns a response that does not have an id property", func() {
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{},
			}
			err := r.create(resourceData, client)
			Convey("Then the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "response object returned from the API is missing mandatory identifier property 'id'")
			})
		})
	})

	Convey("Given an empty resource factory with an empty OpenAPI resource", t, func() {
		r := resourceFactory{}
		Convey("When create is called with empty data and a empty client", func() {
			client := &clientOpenAPIStub{}
			err := r.create(nil, client)
			Convey("Then the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "missing openAPI resource configuration")
			})
		})
	})

	Convey("Given a resource factory that has an asynchronous create operation (post) but the polling operation fails for some reason", t, func() {
		expectedReturnCode := 202
		testSchema := newTestSchema(idProperty, stringProperty)
		resourceData := testSchema.getResourceData(t)
		specResource := newSpecStubResourceWithOperations("resourceName", "/v1/resource", false, testSchema.getSchemaDefinition(), &specResourceOperation{responses: specResponses{expectedReturnCode: &specResponse{isPollingEnabled: true}}}, &specResourceOperation{}, &specResourceOperation{}, &specResourceOperation{})
		r := resourceFactory{
			openAPIResource: specResource,
			defaultTimeout:  time.Duration(0 * time.Second),
		}
		Convey("When create is called with resource data and a client", func() {
			client := &clientOpenAPIStub{
				returnHTTPCode: expectedReturnCode,
				responsePayload: map[string]interface{}{
					idProperty.Name:     "someID",
					stringProperty.Name: "someExtraValueThatProvesResponseDataIsPersisted",
				},
			}
			err := r.create(resourceData, client)
			Convey("Then the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "polling mechanism failed after POST /v1/resource call with response status code (202): error waiting for resource to reach a completion status ([]) [valid pending statuses ([])]: error on retrieving resource 'resourceName' (someID) when waiting: [resource='resourceName'] HTTP Response Status Code 202 not matching expected one [200] ()")
			})
		})
	})

	Convey("Given a resource factory where getResourcePath returns an error", t, func() {
		r := resourceFactory{
			openAPIResource: &specStubResource{
				funcGetResourcePath: func(parentIDs []string) (s string, e error) {
					return "", errors.New("getResourcePath() failed")
				}},
		}
		Convey("When create is called with resource data and an empty clientOpenAPI", func() {
			err := r.create(&schema.ResourceData{}, &clientOpenAPIStub{})
			Convey("Then the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "getResourcePath() failed")
			})
		})
	})
}

func TestReadWithOptions(t *testing.T) {
	Convey("Given a resource factory and an OpenAPI client that returns a responsePayload", t, func() {
		var telemetryHandlerResourceNameReceived string
		var telemetryHandlerTFOperationReceived TelemetryResourceOperation
		r, resourceData := testCreateResourceFactory(t, idProperty, stringProperty)
		client := &clientOpenAPIStub{
			responsePayload: map[string]interface{}{
				stringProperty.Name: "someOtherStringValue",
			},
			telemetryHandler: &telemetryHandlerStub{
				submitResourceExecutionMetricsFunc: func(resourceName string, tfOperation TelemetryResourceOperation) {
					telemetryHandlerResourceNameReceived = resourceName
					telemetryHandlerTFOperationReceived = tfOperation
				},
			},
		}
		Convey("When readWithOptions is called with handleNotFound set to false", func() {
			err := r.readWithOptions(resourceData, client, false)
			Convey("Then resourceData should equal the responsePayload and the expected telemetry provider should be called ", func() {
				So(err, ShouldBeNil)
				So(resourceData.Get(stringProperty.Name), ShouldEqual, client.responsePayload[stringProperty.Name])
				So(telemetryHandlerResourceNameReceived, ShouldEqual, "resourceName")
				So(telemetryHandlerTFOperationReceived, ShouldEqual, TelemetryResourceOperationRead)
			})
		})
	})

	Convey("Given a resource factory configured with a subresource and an OpenAPI client that returns a responsePayload", t, func() {
		someOtherProperty := newStringSchemaDefinitionPropertyWithDefaults("some_string_prop", "", true, false, "some value")
		parentProperty := newStringSchemaDefinitionPropertyWithDefaults("cdns_v1_id", "", true, false, "parentPropertyID")
		// Pretending the data has already been populated with the parent property
		testSchema := newTestSchema(idProperty, someOtherProperty, parentProperty)
		resourceData := testSchema.getResourceData(t)
		r := newResourceFactory(&SpecV2Resource{
			Path: "/v1/cdns/{id}/firewall",
			SchemaDefinition: spec.Schema{
				SchemaProps: spec.SchemaProps{
					Properties: map[string]spec.Schema{
						"some_string_prop": {
							SchemaProps: spec.SchemaProps{
								Type: []string{"string"},
							},
						},
					},
				},
			},
		})
		client := &clientOpenAPIStub{
			responsePayload: map[string]interface{}{
				someOtherProperty.Name: "someOtherStringValue",
			},
		}
		Convey("When readWithOptions is called with handleNotFound set to false", func() {
			err := r.readWithOptions(resourceData, client, false)
			Convey("Then resourceData should equal the responsePayload", func() {
				So(err, ShouldBeNil)
				So(resourceData.Get(stringProperty.Name), ShouldEqual, client.responsePayload[stringProperty.Name])
			})
		})
	})

	Convey("Given a resource factory with an empty OpenAPI resource and an empty OpenAPI client", t, func() {
		r := resourceFactory{}
		client := &clientOpenAPIStub{}
		Convey("When readWithOptions is called with nil data, an empty clientOpenAPI, and handleNotFound set to false", func() {
			err := r.readWithOptions(nil, client, false)
			Convey("Then the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "missing openAPI resource configuration")
			})
		})
	})

	Convey("Given a resource factory where getResourcePath returns an error", t, func() {
		r := resourceFactory{
			openAPIResource: &specStubResource{
				funcGetResourcePath: func(parentIDs []string) (s string, e error) {
					return "", errors.New("getResourcePath() failed")
				}},
		}
		Convey("When readWithOptions is called with nil data, an empty clientOpenAPI, and handleNotFound set to false", func() {
			err := r.readWithOptions(&schema.ResourceData{}, &clientOpenAPIStub{}, false)
			Convey("Then the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "getResourcePath() failed")
			})
		})
	})

	Convey("Given a resource factory with a clientOpenAPI where GET returns an NotFound error", t, func() {
		r, resourceData := testCreateResourceFactory(t, idProperty, stringProperty)
		c := &clientOpenAPIStub{
			error: &openapierr.NotFoundError{
				OriginalError: errors.New(openapierr.NotFound),
			},
		}
		Convey("When readWithOptions is called with handleNotFound set to true", func() {
			err := r.readWithOptions(resourceData, c, true)
			Convey("Then the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "[resource='resourceName'] GET /v1/resource/ failed: NotFound")
			})
		})
		Convey("When readWithOptions is called with handleNotFound set to false", func() {
			err := r.readWithOptions(resourceData, c, false)
			Convey("Then the error returned should be nil", func() {
				So(err, ShouldBeNil)
			})
		})
	})

	Convey("Given a resource factory with a clientOpenAPI where GET returns an error (that isn't NotFound)", t, func() {
		r, resourceData := testCreateResourceFactory(t, idProperty, stringProperty)
		c := &clientOpenAPIStub{
			error: errors.New("some generic error"),
		}
		Convey("When readWithOptions is called with handleNotFound set to true", func() {
			err := r.readWithOptions(resourceData, c, true)
			Convey("Then the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "[resource='resourceName'] GET /v1/resource/ failed: some generic error")
			})
		})
		Convey("When readWithOptions is called with handleNotFound set to false", func() {
			err := r.readWithOptions(resourceData, c, false)
			Convey("Then the error returned should be nil", func() {
				So(err.Error(), ShouldEqual, "[resource='resourceName'] GET /v1/resource/ failed: some generic error")
			})
		})
	})
}

func TestGetParentID(t *testing.T) {
	Convey("Given a root path /users, a root path item, schema definitions", t, func() {
		expectedParentID := "32"
		resourceParentName := "cdns_v1"
		expectedParentPropertyName := fmt.Sprintf("%s_id", resourceParentName)
		expectedResourceInstanceID := "159"
		IDValue := fmt.Sprintf("%s/%s", expectedParentID, expectedResourceInstanceID)
		IDProperty := newStringSchemaDefinitionProperty("id", "", true, true, false, false, false, true, false, false, IDValue)
		expectedParentProperty := newStringSchemaDefinitionProperty(expectedParentPropertyName, "", true, true, false, false, false, true, false, false, expectedParentID)
		r, resourceData := testCreateSubResourceFactory(t, "/v1/cdns/{id}/firewall", []string{resourceParentName}, "cdns_v1", IDProperty, expectedParentProperty)
		Convey("When the getParentIDs method is called", func() {
			parentIDs, err := r.getParentIDs(resourceData)
			Convey(fmt.Sprintf("Then the parentIDs returned should contain 1 element '%s' and there should be no error", expectedParentID), func() {
				So(err, ShouldBeNil)
				So(len(parentIDs), ShouldEqual, 1)
				So(parentIDs[0], ShouldEqual, expectedParentID)
			})
		})
	})

	Convey("Given a resourceFactory with a missing openAPIResource", t, func() {
		d := &schema.ResourceData{}
		r := resourceFactory{openAPIResource: nil}
		Convey("When the getParentIDs method is called", func() {
			parentIDs, err := r.getParentIDs(d)
			Convey("Then the parent ids returned should be empty and the error should match the expected one", func() {
				So(parentIDs, ShouldBeEmpty)
				So(err.Error(), ShouldEqual, "can't get parent ids from a resourceFactory with no openAPIResource")
			})
		})
	})

	Convey("Given a resourceFactory with openAPIResource that is missing the parent property", t, func() {
		d := &schema.ResourceData{}
		expectedParentProperty := &SpecSchemaDefinitionProperty{Name: "cdns_v1_id", Required: true, Type: TypeString, Default: "32"}
		testSchema := &testSchemaDefinition{expectedParentProperty}
		specResource := &specStubResource{
			name:                   "firewall",
			path:                   "/v1/cdns/{id}/firewall",
			schemaDefinition:       testSchema.getSchemaDefinition(),
			parentResourceNames:    []string{"cdns_v1"},
			fullParentResourceName: "cdns_v1",
		}
		r := newResourceFactory(specResource)
		Convey("When the getParentIDs method is called", func() {
			parentIDs, err := r.getParentIDs(d)
			Convey("Then the parent ids returned should be empty and the error should match the expected one", func() {
				So(parentIDs, ShouldBeEmpty)
				So(err.Error(), ShouldEqual, "could not find ID value in the state file for subresource parent property 'cdns_v1_id'")
			})
		})
	})
}

func TestReadRemote(t *testing.T) {

	Convey("Given a resource factory", t, func() {
		r := newResourceFactory(&specStubResource{name: "resourceName"})
		Convey("When readRemote is called with resource data and a client that returns ", func() {
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					idProperty.Name:     "someID",
					stringProperty.Name: "someOtherStringValue",
				},
			}
			response, err := r.readRemote("", client)
			Convey("Then the error returned should be nil", func() {
				So(err, ShouldBeNil)
			})
			Convey("And the map returned should be contain the properties in the response payload", func() {
				So(response, ShouldContainKey, idProperty.Name)
				So(response, ShouldContainKey, stringProperty.Name)
			})
			Convey("And the values of the keys should match the values that came in the response", func() {
				So(response[idProperty.Name], ShouldEqual, client.responsePayload[idProperty.Name])
				So(response[stringProperty.Name], ShouldEqual, client.responsePayload[stringProperty.Name])
			})
		})

		Convey("When readRemote is called with resource data and a client returns a non expected http code", func() {
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{},
				returnHTTPCode:  http.StatusInternalServerError,
			}
			_, err := r.readRemote("", client)
			Convey("Then the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "[resource='resourceName'] HTTP Response Status Code 500 not matching expected one [200] ()")
			})
		})

		Convey("When readRemote is called with an instance id, a providerClient and a parent ID", func() {
			expectedID := "someID"
			expectedParentID := "someParentID"
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					idProperty.Name:     "someID",
					stringProperty.Name: "someOtherStringValue",
				},
			}
			response, err := r.readRemote(expectedID, client, expectedParentID)
			Convey("Then the response should be the expected one, the provider client should have been called with the right argument values, the values of the keys should match the values that came in the response and the error returned should be nil", func() {
				So(err, ShouldBeNil)
				So(client.idReceived, ShouldEqual, expectedID)
				So(len(client.parentIDsReceived), ShouldEqual, 1)
				So(client.parentIDsReceived[0], ShouldEqual, expectedParentID)
				So(response[idProperty.Name], ShouldEqual, client.responsePayload[idProperty.Name])
				So(response[stringProperty.Name], ShouldEqual, client.responsePayload[stringProperty.Name])
			})
		})
	})
}

func TestUpdate(t *testing.T) {
	Convey("Given a resource factory containing some properties including an immutable property", t, func() {
		var telemetryHandlerResourceNameReceived string
		var telemetryHandlerTFOperationReceived TelemetryResourceOperation
		r, resourceData := testCreateResourceFactoryWithID(t, idProperty, stringProperty, immutableProperty)
		Convey("When update is called with resource data and a client", func() {
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					idProperty.Name:        "id",
					stringProperty.Name:    "someExtraValueThatProvesResponseDataIsPersisted",
					immutableProperty.Name: immutableProperty.Default,
				},
				telemetryHandler: &telemetryHandlerStub{
					submitResourceExecutionMetricsFunc: func(resourceName string, tfOperation TelemetryResourceOperation) {
						telemetryHandlerResourceNameReceived = resourceName
						telemetryHandlerTFOperationReceived = tfOperation
					},
				},
			}
			err := r.update(resourceData, client)
			Convey("Then resourceData should be populated with the values returned by the API, the error returned should be nil, and the expected telemetry provider should have been called", func() {
				So(err, ShouldBeNil)
				So(resourceData.Id(), ShouldEqual, idProperty.Default)
				So(resourceData.Get(stringProperty.Name), ShouldEqual, client.responsePayload[stringProperty.Name])
				So(resourceData.Get(immutableProperty.Name), ShouldEqual, client.responsePayload[immutableProperty.Name])
				So(telemetryHandlerResourceNameReceived, ShouldEqual, "resourceName")
				So(telemetryHandlerTFOperationReceived, ShouldEqual, TelemetryResourceOperationUpdate)
			})
		})

		Convey("When update is called with resource data and a client and the API returns 204 (No Content) response to indicate successful completion of the request", func() {
			client := &clientOpenAPIStub{
				// This is the payload returned by the GET operation when checking whether any immutable property has been updated. This happens before even calling the PUT operation.
				responsePayload: map[string]interface{}{
					idProperty.Name:        idProperty.Default,
					stringProperty.Name:    stringProperty.Default,
					immutableProperty.Name: immutableProperty.Default,
				},
				funcPut: func() (*http.Response, error) {
					return &http.Response{StatusCode: http.StatusNoContent}, nil
				},
				telemetryHandler: &telemetryHandlerStub{
					submitResourceExecutionMetricsFunc: func(resourceName string, tfOperation TelemetryResourceOperation) {
						telemetryHandlerResourceNameReceived = resourceName
						telemetryHandlerTFOperationReceived = tfOperation
					},
				},
			}
			operations := r.openAPIResource.getResourceOperations()
			*operations.Put = specResourceOperation{
				responses: specResponses{
					http.StatusNoContent: &specResponse{},
				},
			}
			err := r.update(resourceData, client)
			Convey("Then resourceData should be modified in accordance with the state of the enclosed representation, the error returned should be nil, and the expected telemetry provider should have been called", func() {
				So(err, ShouldBeNil)
				So(resourceData.Id(), ShouldEqual, idProperty.Default)
				So(resourceData.Get(stringProperty.Name), ShouldEqual, stringProperty.Default)
				So(resourceData.Get(immutableProperty.Name), ShouldEqual, immutableProperty.Default)
				So(telemetryHandlerResourceNameReceived, ShouldEqual, "resourceName")
				So(telemetryHandlerTFOperationReceived, ShouldEqual, TelemetryResourceOperationUpdate)
			})
		})

		Convey("When update is configured with response 204 and it's called with resource data and a client but the API call returns an error", func() {
			client := &clientOpenAPIStub{
				// This is the payload returned by the GET operation when checking whether any immutable property has been updated. This happens before even calling the PUT operation.
				responsePayload: map[string]interface{}{
					idProperty.Name:        idProperty.Default,
					stringProperty.Name:    stringProperty.Default,
					immutableProperty.Name: immutableProperty.Default,
				},
				funcPut: func() (*http.Response, error) {
					return &http.Response{StatusCode: http.StatusNoContent}, errors.New("some error while calling PUT")
				},
				telemetryHandler: &telemetryHandlerStub{
					submitResourceExecutionMetricsFunc: func(resourceName string, tfOperation TelemetryResourceOperation) {
						telemetryHandlerResourceNameReceived = resourceName
						telemetryHandlerTFOperationReceived = tfOperation
					},
				},
			}
			operations := r.openAPIResource.getResourceOperations()
			*operations.Put = specResourceOperation{
				responses: specResponses{
					http.StatusNoContent: &specResponse{},
				},
			}
			err := r.update(resourceData, client)
			Convey("Then the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "some error while calling PUT")
			})
		})

		Convey("When update is configured with response 204 and it's called with resource data and a client but the API returns an HTTP response status code that is not 204", func() {
			client := &clientOpenAPIStub{
				// This is the payload returned by the GET operation when checking whether any immutable property has been updated. This happens before even calling the PUT operation.
				responsePayload: map[string]interface{}{
					idProperty.Name:        idProperty.Default,
					stringProperty.Name:    stringProperty.Default,
					immutableProperty.Name: immutableProperty.Default,
				},
				funcPut: func() (*http.Response, error) {
					return &http.Response{StatusCode: http.StatusInternalServerError}, nil
				},
				telemetryHandler: &telemetryHandlerStub{
					submitResourceExecutionMetricsFunc: func(resourceName string, tfOperation TelemetryResourceOperation) {
						telemetryHandlerResourceNameReceived = resourceName
						telemetryHandlerTFOperationReceived = tfOperation
					},
				},
			}
			operations := r.openAPIResource.getResourceOperations()
			*operations.Put = specResourceOperation{
				responses: specResponses{
					http.StatusNoContent: &specResponse{},
				},
			}
			err := r.update(resourceData, client)
			Convey("Then the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "[resource='resourceName'] UPDATE /v1/resource/id failed: [resource='resourceName'] HTTP Response Status Code 500 not matching expected one [204] ()")
			})
		})

		Convey("When update is called with a resource data containing updated values and the immutable check fails due to an immutable property being updated", func() {
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					idProperty.Name:        "id",
					stringProperty.Name:    "stringOriginalValue",
					immutableProperty.Name: "immutableOriginalValue",
				},
			}
			err := r.update(resourceData, client)
			Convey("Then the error returned should be the expected one and resourceData values should be the values got from the response payload (original values)", func() {
				So(err, ShouldNotBeNil)
				So(err.Error(), ShouldEqual, "validation for immutable properties failed: user attempted to update an immutable property ('string_immutable_property'): [user input: updatedImmutableValue; actual: immutableOriginalValue]. Update operation was aborted; no updates were performed")
				So(resourceData.Id(), ShouldEqual, idProperty.Default)
				So(resourceData.Get(stringProperty.Name), ShouldEqual, client.responsePayload[stringProperty.Name])
				So(resourceData.Get(immutableProperty.Name), ShouldEqual, client.responsePayload[immutableProperty.Name])
			})
		})
		Convey("When update is called with resource data and a client configured to return an error when update is called", func() {
			updateError := fmt.Errorf("some error when deleting")
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					idProperty.Name: idProperty.Default,
				},
				error: updateError,
			}
			err := r.update(resourceData, client)
			Convey("Then the error returned should be the error returned by the client update operation", func() {
				So(err, ShouldEqual, updateError)
			})
		})
	})

	Convey("Given a resource factory containing some properties", t, func() {
		r, resourceData := testCreateResourceFactoryWithID(t, idProperty, stringProperty)
		Convey("When update is called with resource data and a client returns a non expected http code when reading remote", func() {
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					idProperty.Name:     "id",
					stringProperty.Name: "someExtraValueThatProvesResponseDataIsPersisted",
				},
				funcPut: func() (*http.Response, error) {
					return &http.Response{
						StatusCode: http.StatusInternalServerError,
						Body:       ioutil.NopCloser(strings.NewReader("")),
					}, nil
				},
			}
			err := r.update(resourceData, client)
			Convey("And the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "[resource='resourceName'] UPDATE /v1/resource/id failed: [resource='resourceName'] HTTP Response Status Code 500 not matching expected one [200 202] ()")
			})
		})
		Convey("When update is called with resource data and a client returns a non expected error", func() {
			expectedError := "some error returned by the PUT operation"
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					idProperty.Name:     "id",
					stringProperty.Name: "someValue",
				},
				funcPut: func() (*http.Response, error) {
					return nil, fmt.Errorf(expectedError)
				},
			}
			err := r.update(resourceData, client)
			Convey("And the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, expectedError)
			})
		})
	})

	Convey("Given a resource factory with no update operation configured", t, func() {
		specResource := newSpecStubResource("resourceName", "/v1/resource", false, nil)
		r := newResourceFactory(specResource)
		Convey("When update is called with resource data and a client", func() {
			client := &clientOpenAPIStub{}
			err := r.update(&schema.ResourceData{}, client)
			Convey("Then the expectedValue returned should be true", func() {
				So(err, ShouldNotBeNil)
			})
			Convey("And resourceData should be populated with the values returned by the API including the ID", func() {
				So(err.Error(), ShouldEqual, "[resource='resourceName'] resource does not support PUT operation, check the swagger file exposed on '/v1/resource'")
			})
		})
	})

	Convey("Given a resource factory with an empty OpenAPI resource", t, func() {
		r := resourceFactory{}
		Convey("When create is called with empty data and a empty client", func() {
			client := &clientOpenAPIStub{}
			err := r.update(nil, client)
			Convey("Then the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "missing openAPI resource configuration")
			})
		})
	})

	Convey("Given a resource factory that has an asynchronous create operation (put) but the polling operation fails due to the status field missing", t, func() {
		expectedReturnCode := 202
		testSchema := newTestSchema(idProperty, stringProperty)
		resourceData := testSchema.getResourceData(t)
		specResource := newSpecStubResourceWithOperations("resourceName", "/v1/resource", false, testSchema.getSchemaDefinition(), &specResourceOperation{}, &specResourceOperation{responses: specResponses{expectedReturnCode: &specResponse{isPollingEnabled: true}}}, &specResourceOperation{}, &specResourceOperation{})
		r := resourceFactory{
			openAPIResource: specResource,
			defaultTimeout:  time.Duration(0 * time.Second),
		}
		Convey("When create is called with resource data and a client", func() {
			client := &clientOpenAPIStub{
				funcPut: func() (*http.Response, error) {
					return &http.Response{
						StatusCode: expectedReturnCode,
						Body:       ioutil.NopCloser(strings.NewReader("")),
					}, nil
				},
				responsePayload: map[string]interface{}{
					idProperty.Name:     "id",
					stringProperty.Name: "someValue",
				},
			}
			err := r.update(resourceData, client)
			Convey("Then the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "polling mechanism failed after PUT /v1/resource call with response status code (202): error waiting for resource to reach a completion status ([]) [valid pending statuses ([])]: error occurred while retrieving status identifier value from payload for resource 'resourceName' (): could not find any status property. Please make sure the resource schema definition has either one property named 'status' or one property is marked with IsStatusIdentifier set to true")
			})
		})
	})

	Convey("Given a resource factory where getResourcePath returns an error", t, func() {
		r := resourceFactory{
			openAPIResource: &specStubResource{
				funcGetResourcePath: func(parentIDs []string) (s string, e error) {
					return "", errors.New("getResourcePath() failed")
				}},
		}
		Convey("When update is called with resource data and an empty clientOpenAPI", func() {
			err := r.update(&schema.ResourceData{}, &clientOpenAPIStub{})
			Convey("Then the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "getResourcePath() failed")
			})
		})
	})
}

func TestDelete(t *testing.T) {
	Convey("Given a resource factory", t, func() {
		var telemetryHandlerResourceNameReceived string
		var telemetryHandlerTFOperationReceived TelemetryResourceOperation
		r, resourceData := testCreateResourceFactoryWithID(t, idProperty)
		Convey("When delete is called with resource data and a client", func() {
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					idProperty.Name: idProperty.Default,
				},
				telemetryHandler: &telemetryHandlerStub{
					submitResourceExecutionMetricsFunc: func(resourceName string, tfOperation TelemetryResourceOperation) {
						telemetryHandlerResourceNameReceived = resourceName
						telemetryHandlerTFOperationReceived = tfOperation
					},
				},
			}
			err := r.delete(resourceData, client)
			Convey("Then the expectedValue returned should be true, expected telemetry provider should have been called and error returned should be nil", func() {
				So(err, ShouldBeNil)
				So(client.responsePayload, ShouldNotContainKey, idProperty.Name)
				So(telemetryHandlerResourceNameReceived, ShouldEqual, "resourceName")
				So(telemetryHandlerTFOperationReceived, ShouldEqual, TelemetryResourceOperationDelete)
			})
		})
		Convey("When delete is called with resource data and a client configured to return an error when delete is called", func() {
			deleteError := fmt.Errorf("some error when deleting")
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					idProperty.Name: idProperty.Default,
				},
				error: deleteError,
			}
			err := r.delete(resourceData, client)
			Convey("Then the error returned should be the error returned by the client delete operation", func() {
				So(err, ShouldEqual, deleteError)
			})
		})

		Convey("When update is called with resource data and a client returns a non expected http code", func() {
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{},
				returnHTTPCode:  http.StatusInternalServerError,
			}
			err := r.delete(resourceData, client)
			Convey("Then the error returned should be", func() {
				So(err.Error(), ShouldEqual, "[resource='resourceName'] DELETE /v1/resource/id failed: [resource='resourceName'] HTTP Response Status Code 500 not matching expected one [204 200 202] ()")
			})
		})

		Convey("When update is called with resource data and a client returns a 404 status code; hence the resource effectively no longer exists", func() {
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{},
				returnHTTPCode:  http.StatusNotFound,
			}
			err := r.delete(resourceData, client)
			Convey("Then the error returned should NOT be nil", func() {
				So(err, ShouldBeNil)
			})
		})
	})

	Convey("Given a resource factory with no delete operation configured", t, func() {
		specResource := newSpecStubResource("resourceName", "/v1/resource", false, nil)
		r := newResourceFactory(specResource)
		Convey("When delete is called with resource data and a client", func() {
			client := &clientOpenAPIStub{}
			err := r.delete(&schema.ResourceData{}, client)
			Convey("Then the error returned should be", func() {
				So(err.Error(), ShouldEqual, "[resource='resourceName'] resource does not support DELETE operation, check the swagger file exposed on '/v1/resource'")
			})
		})
	})

	Convey("Given a resource factory with an empty OpenAPI resource", t, func() {
		r := resourceFactory{}
		Convey("When delete is called with empty data and a empty client", func() {
			client := &clientOpenAPIStub{}
			err := r.delete(nil, client)
			Convey("Then the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "missing openAPI resource configuration")
			})
		})
	})

	Convey("Given a resource factory that has an asynchronous create operation (delete) but the polling operation fails for some reason", t, func() {
		expectedReturnCode := 202
		testSchema := newTestSchema(idProperty, stringProperty)
		resourceData := testSchema.getResourceData(t)
		specResource := newSpecStubResourceWithOperations("resourceName", "/v1/resource", false, testSchema.getSchemaDefinition(), &specResourceOperation{}, &specResourceOperation{}, &specResourceOperation{}, &specResourceOperation{responses: specResponses{expectedReturnCode: &specResponse{isPollingEnabled: true}}})
		r := resourceFactory{
			openAPIResource: specResource,
			defaultTimeout:  time.Duration(0 * time.Second),
		}
		Convey("When create is called with resource data and a client", func() {
			client := &clientOpenAPIStub{
				returnHTTPCode: expectedReturnCode,
				responsePayload: map[string]interface{}{
					idProperty.Name:     "someID",
					stringProperty.Name: "someExtraValueThatProvesResponseDataIsPersisted",
				},
			}
			err := r.delete(resourceData, client)
			Convey("Then the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "polling mechanism failed after DELETE /v1/resource call with response status code (202): error waiting for resource to reach a completion status ([destroyed]) [valid pending statuses ([])]: error on retrieving resource 'resourceName' () when waiting: [resource='resourceName'] HTTP Response Status Code 202 not matching expected one [200] ()")
			})
		})
	})

	Convey("Given a resource factory where getResourcePath returns an error", t, func() {
		r := resourceFactory{
			openAPIResource: &specStubResource{
				funcGetResourcePath: func(parentIDs []string) (s string, e error) {
					return "", errors.New("getResourcePath() failed")
				}},
		}
		Convey("When delete is called with resource data and an empty clientOpenAPI", func() {
			err := r.delete(&schema.ResourceData{}, &clientOpenAPIStub{})
			Convey("Then the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "getResourcePath() failed")
			})
		})
	})
}

func TestImporter(t *testing.T) {
	Convey("Given a resource factory configured with a root resource (and the already populated id property value provided by the user)", t, func() {
		var telemetryHandlerResourceNameReceived []string
		var telemetryHandlerTFOperationReceived []TelemetryResourceOperation
		importedIDProperty := idProperty
		r, resourceData := testCreateResourceFactoryWithID(t, importedIDProperty, stringProperty)
		Convey("When importer is called", func() {
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					stringProperty.Name: "someOtherStringValue",
				},
				telemetryHandler: &telemetryHandlerStub{
					submitResourceExecutionMetricsFunc: func(resourceName string, tfOperation TelemetryResourceOperation) {
						telemetryHandlerResourceNameReceived = append(telemetryHandlerResourceNameReceived, resourceName)
						telemetryHandlerTFOperationReceived = append(telemetryHandlerTFOperationReceived, tfOperation)
					},
				},
			}
			resourceImporter := r.importer()
			Convey("Then the resource importer returned should Not be nil", func() {
				So(resourceImporter, ShouldNotBeNil)
			})
			Convey("And when the resourceImporter State method is invoked with data resource and the provider client", func() {
				data, err := resourceImporter.State(resourceData, client)
				Convey("Then the data returned should contained the expected configuration, the telemetry provider should have been called and the err returned should be nil", func() {
					So(err, ShouldBeNil)
					So(len(data), ShouldEqual, 1)
					So(data[0].Id(), ShouldEqual, idProperty.Default)
					So(data[0].Get(importedIDProperty.Name), ShouldEqual, importedIDProperty.Default)
					So(data[0].Get(stringProperty.Name), ShouldEqual, client.responsePayload[stringProperty.Name])
					So(telemetryHandlerResourceNameReceived[0], ShouldEqual, "resourceName")
					So(telemetryHandlerTFOperationReceived[0], ShouldEqual, TelemetryResourceOperationImport)
					So(telemetryHandlerResourceNameReceived[1], ShouldEqual, "resourceName")
					So(telemetryHandlerTFOperationReceived[1], ShouldEqual, TelemetryResourceOperationRead)
				})
			})
		})
	})

	Convey("Given a resource factory", t, func() {
		importedIDProperty := idProperty
		r, resourceData := testCreateResourceFactoryWithID(t, importedIDProperty, stringProperty)
		Convey("When importer is called but the API returns 404", func() {
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					stringProperty.Name: "someOtherStringValue",
				},
				returnHTTPCode: http.StatusNotFound,
			}
			resourceImporter := r.importer()
			Convey("Then the resource importer returned should Not be nil", func() {
				So(resourceImporter, ShouldNotBeNil)
			})
			Convey("And when the resourceImporter State method is invoked with data resource and the provider client", func() {
				data, err := resourceImporter.State(resourceData, client)
				Convey("Then the err returned should mention that the resource does not exists and the data should be nil", func() {
					So(data, ShouldBeNil)
					So(err.Error(), ShouldEqual, "[resource='resourceName'] GET /v1/resource/id failed: HTTP Response Status Code 404 - Not Found. Could not find resource instance: ")
				})
			})
		})
	})

	Convey("Given a resource factory configured with a sub-resource (and the already populated id property value provided by the user with the correct format)", t, func() {
		expectedParentID := "32"
		expectedResourceInstanceID := "159"
		resourceParentName := "cdns_v1"
		expectedParentPropertyName := fmt.Sprintf("%s_id", resourceParentName)

		importedIDValue := fmt.Sprintf("%s/%s", expectedParentID, expectedResourceInstanceID)
		importedIDProperty := newStringSchemaDefinitionProperty("id", "", true, true, false, false, false, true, false, false, importedIDValue)
		expectedParentProperty := newStringSchemaDefinitionProperty(expectedParentPropertyName, "", true, true, false, false, false, true, false, false, "")
		r, resourceData := testCreateSubResourceFactory(t, "/v1/cdns/{id}/firewall", []string{resourceParentName}, "cdns_v1", importedIDProperty, stringProperty, expectedParentProperty)

		Convey("When importer is called", func() {
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					stringProperty.Name: "someOtherStringValue",
				},
			}
			resourceImporter := r.importer()
			Convey("Then the resource importer returned should Not be nil", func() {
				So(resourceImporter, ShouldNotBeNil)
			})
			Convey("And when the resourceImporter State method is invoked with the provider client and resource data for one item", func() {
				data, err := resourceImporter.State(resourceData, client)
				Convey("Then the data list returned should be configured as expected and the error returned should be nil", func() {
					So(err, ShouldBeNil)
					So(len(data), ShouldEqual, 1)
					So(data[0].Get(expectedParentPropertyName), ShouldEqual, expectedParentID)
					So(data[0].Id(), ShouldEqual, expectedResourceInstanceID)
					So(data[0].Get(stringProperty.Name), ShouldEqual, client.responsePayload[stringProperty.Name])
				})
			})
		})
	})

	Convey("Given a resource factory configured with a sub-resource (and the already populated id property value provided by the user with incorrect format)", t, func() {
		resourceParentName := "cdns_v1"
		expectedParentPropertyName := fmt.Sprintf("%s_id", resourceParentName)

		importedIDValue := "someStringThatDoesNotMatchTheExpectedSubResourceIDFormat"
		importedIDProperty := newStringSchemaDefinitionProperty("id", "", true, true, false, false, false, true, false, false, importedIDValue)
		expectedParentProperty := newStringSchemaDefinitionProperty(expectedParentPropertyName, "", true, true, false, false, false, true, false, false, "")
		r, resourceData := testCreateSubResourceFactory(t, "/v1/cdns/{id}/firewall", []string{resourceParentName}, "cdns_v1", importedIDProperty, stringProperty, expectedParentProperty)

		Convey("When importer is called", func() {
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					stringProperty.Name: "someOtherStringValue",
				},
			}
			resourceImporter := r.importer()
			Convey("Then the resource importer returned should Not be nil", func() {
				So(resourceImporter, ShouldNotBeNil)
			})
			Convey("And when the resourceImporter State method is invoked with data resource and the provider client", func() {
				_, err := resourceImporter.State(resourceData, client)
				Convey("Then the err returned should be the expected one", func() {
					So(err.Error(), ShouldEqual, "can not import a subresource without providing all the parent IDs (1) and the instance ID")
				})
			})
		})
	})

	Convey("Given a resource factory configured with a sub-resource (and the already populated id property value contains more IDs than the resource number of parent properties)", t, func() {
		resourceParentName := "cdns_v1"
		expectedParentPropertyName := fmt.Sprintf("%s_id", resourceParentName)

		importedIDValue := "/extraID/1234/23564"
		importedIDProperty := newStringSchemaDefinitionProperty("id", "", true, true, false, false, false, true, false, false, importedIDValue)
		expectedParentProperty := newStringSchemaDefinitionProperty(expectedParentPropertyName, "", true, true, false, false, false, true, false, false, "")
		r, resourceData := testCreateSubResourceFactory(t, "/v1/cdns/{id}/firewall", []string{resourceParentName}, "cdns_v1", importedIDProperty, stringProperty, expectedParentProperty)

		Convey("When importer is called", func() {
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					stringProperty.Name: "someOtherStringValue",
				},
			}
			resourceImporter := r.importer()
			Convey("Then the resource importer returned should Not be nil", func() {
				So(resourceImporter, ShouldNotBeNil)
			})
			Convey("And when the resourceImporter State method is invoked with data resource and the provider client", func() {
				_, err := resourceImporter.State(resourceData, client)
				Convey("Then the err returned should be the expected one", func() {
					So(err.Error(), ShouldEqual, "the number of parent IDs provided 3 is greater than the expected number of parent IDs 1")
				})
			})
		})
	})

	Convey("Given a resource factory configured with a sub-resource (and the already populated id property value contains less IDs than the resource number of parent properties)", t, func() {
		resourceParentParentName := "cdns_v1"
		resourceParentName := "cdns_v1_firewalls_v1"
		importedIDValue := "1234/5647" // missing one of the parent ids
		importedIDProperty := newStringSchemaDefinitionProperty("id", "", true, true, false, false, false, true, false, false, importedIDValue)
		expectedParentProperty := newStringSchemaDefinitionProperty("cdns_v1_firewalls_v1", "", true, true, false, false, false, true, false, false, "")
		r, resourceData := testCreateSubResourceFactory(t, "/v1/cdns/{id}/firewalls/{id}/rules", []string{resourceParentParentName, resourceParentName}, "cdns_v1_firewalls_v1", importedIDProperty, stringProperty, expectedParentProperty)

		Convey("When importer is called", func() {
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					stringProperty.Name: "someOtherStringValue",
				},
			}
			resourceImporter := r.importer()
			Convey("Then the resource importer returned should Not be nil", func() {
				So(resourceImporter, ShouldNotBeNil)
			})
			Convey("And when the resourceImporter State method is invoked with data resource and the provider client", func() {
				_, err := resourceImporter.State(resourceData, client)
				Convey("Then the err returned should be the expected one", func() {
					So(err.Error(), ShouldEqual, "can not import a subresource without all the parent ids, expected 2 and got 1 parent IDs")
				})
			})
		})
	})

	Convey("Given a resource factory configured with a sub-resource missing the parent resource property in the schema", t, func() {
		importedIDValue := "1234/5678"
		importedIDProperty := newStringSchemaDefinitionProperty("id", "", true, true, false, false, false, true, false, false, importedIDValue)
		r, resourceData := testCreateSubResourceFactory(t, "/v1/cdns/{id}/firewall", []string{"cdns_v1"}, "cdns_v1", importedIDProperty, stringProperty)
		Convey("When importer is called", func() {
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					stringProperty.Name: "someOtherStringValue",
				},
			}
			resourceImporter := r.importer()
			Convey("Then the resource importer returned should not be nil and when the resourceImporter State method is invoked with data resource and the provider client", func() {
				So(resourceImporter, ShouldNotBeNil)
				_, err := resourceImporter.State(resourceData, client)
				So(err.Error(), ShouldEqual, `Invalid address to set: []string{"cdns_v1_id"}`)
			})
		})
	})

	Convey("Given a resource factory with an empty OpenAPI resource", t, func() {
		r := resourceFactory{}
		Convey("When import is called", func() {
			resourceImporter := r.importer()
			Convey("Then resourceImporter not be nil", func() {
				So(resourceImporter, ShouldNotBeNil)
				Convey("And when the resourceImporter State method is invoked with data resource and the provider client", func() {
					data, err := resourceImporter.State(&schema.ResourceData{}, &clientOpenAPIStub{})
					Convey("Then the error returned should be the expected one and data should be nil", func() {
						So(err.Error(), ShouldEqual, "missing openAPI resource configuration")
						So(data, ShouldBeNil)
					})
				})
			})
		})
	})

	Convey("Given a resource factory where getResourcePath returns an error", t, func() {
		r := resourceFactory{
			openAPIResource: &specStubResource{
				funcGetResourcePath: func(parentIDs []string) (s string, e error) {
					return "", errors.New("getResourcePath() failed")
				}},
		}
		Convey("When import is called", func() {
			resourceImporter := r.importer()
			Convey("Then resourceImporter not be nil and when the resourceImporter State method is invoked with data resource and the provider client", func() {
				So(resourceImporter, ShouldNotBeNil)
				resourceData := &schema.ResourceData{}
				data, err := resourceImporter.State(resourceData, &clientOpenAPIStub{})
				So(err.Error(), ShouldEqual, "getResourcePath() failed")
				So(data, ShouldBeNil)
			})
		})
	})
}

func TestHandlePollingIfConfigured(t *testing.T) {
	Convey("Given a resource factory configured with a resource which has a schema definition containing a status property", t, func() {
		r, resourceData := testCreateResourceFactoryWithID(t, idProperty, stringProperty, statusProperty)
		Convey("When handlePollingIfConfigured is called with an operation that has a response defined for the API response status code passed in and polling is enabled AND the API returns a status that matches the target", func() {
			targetState := "deployed"
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					idProperty.Name:     idProperty.Default,
					stringProperty.Name: stringProperty.Default,
					statusProperty.Name: targetState,
				},
				returnHTTPCode: http.StatusOK,
			}
			responsePayload := map[string]interface{}{}
			responseStatusCode := http.StatusAccepted
			operation := &specResourceOperation{
				responses: map[int]*specResponse{
					responseStatusCode: {
						isPollingEnabled:    true,
						pollPendingStatuses: []string{"pending"},
						pollTargetStatuses:  []string{targetState},
					},
				},
			}
			err := r.handlePollingIfConfigured(&responsePayload, resourceData, client, operation, responseStatusCode, schema.TimeoutCreate)
			Convey("Then he remote data should be the payload returned by the API and the err returned should be nil", func() {
				So(err, ShouldBeNil)
				So(responsePayload[idProperty.Name], ShouldEqual, client.responsePayload[idProperty.Name])
				So(responsePayload[stringProperty.Name], ShouldEqual, client.responsePayload[stringProperty.Name])
				So(responsePayload[statusProperty.Name], ShouldEqual, client.responsePayload[statusProperty.Name])
			})
		})

		Convey("When handlePollingIfConfigured is called with an operation that has a response defined for the API response status code passed in and polling is enabled AND the responsePayload is nil (meaning we are handling a DELETE operation)", func() {
			targetState := "deployed"
			client := &clientOpenAPIStub{
				returnHTTPCode: http.StatusNotFound,
			}
			responsePayload := map[string]interface{}{}

			responseStatusCode := http.StatusAccepted
			operation := &specResourceOperation{
				responses: map[int]*specResponse{
					responseStatusCode: {
						isPollingEnabled:    true,
						pollPendingStatuses: []string{"pending"},
						pollTargetStatuses:  []string{targetState},
					},
				},
			}
			err := r.handlePollingIfConfigured(nil, resourceData, client, operation, responseStatusCode, schema.TimeoutCreate)
			Convey("Then the remote data should be the payload returned by the API and the err returned should be nil", func() {
				So(err, ShouldBeNil)
				So(responsePayload[idProperty.Name], ShouldEqual, client.responsePayload[idProperty.Name])
				So(responsePayload[stringProperty.Name], ShouldEqual, client.responsePayload[stringProperty.Name])
				So(responsePayload[statusProperty.Name], ShouldEqual, client.responsePayload[statusProperty.Name])
			})
		})

		Convey("When handlePollingIfConfigured is called with a response status code that DOES NOT any of the operation's response definitions", func() {
			client := &clientOpenAPIStub{}
			responseStatusCode := http.StatusAccepted
			operation := &specResourceOperation{
				responses: map[int]*specResponse{},
			}
			err := r.handlePollingIfConfigured(nil, resourceData, client, operation, responseStatusCode, schema.TimeoutCreate)
			Convey("Then the err  should be nil", func() {
				So(err, ShouldBeNil)
			})
		})

		Convey("When handlePollingIfConfigured is called with a response status code that DOES math one of the operation responses BUT polling is not enabled for that response", func() {
			client := &clientOpenAPIStub{}
			responseStatusCode := http.StatusAccepted
			operation := &specResourceOperation{
				responses: map[int]*specResponse{
					responseStatusCode: {
						isPollingEnabled:    false,
						pollPendingStatuses: []string{"pending"},
						pollTargetStatuses:  []string{"deployed"},
					},
				},
			}
			err := r.handlePollingIfConfigured(nil, resourceData, client, operation, responseStatusCode, schema.TimeoutCreate)
			Convey("Then the err returned should be nil", func() {
				So(err, ShouldBeNil)
			})
		})
	})

	Convey("Given a resource factory that has an asynchronous create operation (post) but the polling operation fails for some reason", t, func() {
		expectedReturnCode := http.StatusAccepted
		r, resourceData := testCreateResourceFactoryWithID(t, idProperty, stringProperty, statusProperty)
		Convey("When create is called with resource data and a client", func() {
			operation := &specResourceOperation{
				responses: map[int]*specResponse{
					expectedReturnCode: {
						isPollingEnabled:    true,
						pollPendingStatuses: []string{"pending"},
						pollTargetStatuses:  []string{"deployed"},
					},
				},
			}
			client := &clientOpenAPIStub{
				returnHTTPCode: expectedReturnCode,
				responsePayload: map[string]interface{}{
					idProperty.Name:     "someID",
					stringProperty.Name: "someExtraValueThatProvesResponseDataIsPersisted",
				},
				error: fmt.Errorf("some error"),
			}
			err := r.handlePollingIfConfigured(nil, resourceData, client, operation, expectedReturnCode, schema.TimeoutCreate)
			Convey("Then the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "error waiting for resource to reach a completion status ([destroyed]) [valid pending statuses ([pending])]: error on retrieving resource 'resourceName' (id) when waiting: some error")
			})
		})
	})

}

func TestResourceStateRefreshFunc(t *testing.T) {
	Convey("Given a resource factory configured with a resource which has a schema definition containing a status property", t, func() {
		r, resourceData := testCreateResourceFactoryWithID(t, idProperty, stringProperty, statusProperty)
		Convey("When resourceStateRefreshFunc is called with an update resource data and an open api client and the returned function (stateRefreshFunc) is invoked", func() {
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					idProperty.Name:     idProperty.Default,
					stringProperty.Name: stringProperty.Default,
					statusProperty.Name: statusProperty.Default,
				},
			}
			stateRefreshFunc := r.resourceStateRefreshFunc(resourceData, client)
			remoteData, newStatus, err := stateRefreshFunc()
			Convey("Then the new status should match the one returned by the API and the remote data should be the payload returned by the API and the err returned should be nil", func() {
				So(err, ShouldBeNil)
				So(newStatus, ShouldEqual, client.responsePayload[statusProperty.Name])
				So(remoteData.(map[string]interface{})[idProperty.Name], ShouldEqual, client.responsePayload[idProperty.Name])
				So(remoteData.(map[string]interface{})[stringProperty.Name], ShouldEqual, client.responsePayload[stringProperty.Name])
				So(remoteData.(map[string]interface{})[statusProperty.Name], ShouldEqual, client.responsePayload[statusProperty.Name])
			})
		})
		Convey("When resourceStateRefreshFunc is called with an update resource data and an open api client that returns 404 not found", func() {
			client := &clientOpenAPIStub{
				returnHTTPCode: http.StatusNotFound,
			}
			stateRefreshFunc := r.resourceStateRefreshFunc(resourceData, client)
			_, newStatus, err := stateRefreshFunc()
			Convey("Then the the new status should be the internal hardcoded status 'destroyed' as a response with 404 status code is not expected to have a body and err returned should be nil", func() {
				So(err, ShouldBeNil)
				So(newStatus, ShouldEqual, defaultDestroyStatus)
			})
		})

		Convey("When resourceStateRefreshFunc is called with an update resource data and an open api client that returns an error", func() {
			expectedError := "some error"
			client := &clientOpenAPIStub{
				error: errors.New(expectedError),
			}
			stateRefreshFunc := r.resourceStateRefreshFunc(resourceData, client)
			remoteData, newStatus, err := stateRefreshFunc()
			Convey("Then the remoteData should be empty, the new status should be empty and the err returned should not be the expected one", func() {
				So(err, ShouldNotBeNil)
				So(err.Error(), ShouldEqual, fmt.Sprintf("error on retrieving resource 'resourceName' (id) when waiting: %s", expectedError))
				So(remoteData, ShouldBeNil)
				So(newStatus, ShouldBeEmpty)
			})
		})
	})

	Convey("Given a resource factory configured with a resource which has a schema definition missing a status property", t, func() {
		r, resourceData := testCreateResourceFactoryWithID(t, idProperty, stringProperty)
		Convey("When resourceStateRefreshFunc is called with an update resource data and an open api client that returns an error", func() {
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					idProperty.Name:     idProperty.Default,
					stringProperty.Name: stringProperty.Default,
				},
			}
			stateRefreshFunc := r.resourceStateRefreshFunc(resourceData, client)
			remoteData, newStatus, err := stateRefreshFunc()
			Convey("Then the remoteData should be empty, the new status should be empty and the err returned should not be the expected one", func() {
				So(err.Error(), ShouldEqual, "error occurred while retrieving status identifier value from payload for resource 'resourceName' (id): could not find any status property. Please make sure the resource schema definition has either one property named 'status' or one property is marked with IsStatusIdentifier set to true")
				So(remoteData, ShouldBeNil)
				So(newStatus, ShouldBeEmpty)
			})
		})
	})

	Convey("Given a resource factory configured with a resource which has a schema definition with a status property but the responsePayload is missing the status property", t, func() {
		r, resourceData := testCreateResourceFactoryWithID(t, idProperty, stringProperty, statusProperty)
		Convey("When resourceStateRefreshFunc is called with an update resource data and an open api client that returns an error", func() {
			client := &clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					idProperty.Name:     idProperty.Default,
					stringProperty.Name: stringProperty.Default,
				},
			}
			stateRefreshFunc := r.resourceStateRefreshFunc(resourceData, client)
			remoteData, newStatus, err := stateRefreshFunc()
			Convey("Then the remoteData should be empty, the new status should be empty and the err returned should not be the expected one", func() {
				So(err.Error(), ShouldEqual, "error occurred while retrieving status identifier value from payload for resource 'resourceName' (id): payload does not match resouce schema, could not find the status field: [status]")
				So(remoteData, ShouldBeNil)
				So(newStatus, ShouldBeEmpty)
			})
		})
	})
}

func TestCheckImmutableFields(t *testing.T) {

	propName := "property_name"

	testCases := []struct {
		name           string
		inputProps     []*SpecSchemaDefinitionProperty
		inputClient    clientOpenAPIStub
		expectedResult interface{}
		assertions     func(*schema.ResourceData)
		expectedError  error
	}{
		{
			name: "mutable string property is updated",
			inputProps: []*SpecSchemaDefinitionProperty{
				{
					Name:      propName,
					Type:      TypeString,
					Immutable: false,
					Default:   "newValue",
				}, // this pretends the property value in the state file has been updated
			},
			inputClient: clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					propName: "originalPropertyValue",
				},
			},
			expectedResult: "newValue",
			expectedError:  nil,
		},
		{
			name: "immutable string property is updated",
			inputProps: []*SpecSchemaDefinitionProperty{
				{
					Name:      propName,
					Type:      TypeString,
					Immutable: true,
					Default:   "updatedImmutableValue",
				}, // this pretends the property value in the state file has been updated
			},
			inputClient: clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					propName: "originalImmutablePropertyValue",
				},
			},
			expectedResult: "originalImmutablePropertyValue",
			expectedError:  fmt.Errorf("validation for immutable properties failed: user attempted to update an immutable property ('%s'): [user input: updatedImmutableValue; actual: originalImmutablePropertyValue]. Update operation was aborted; no updates were performed", propName),
		},
		{
			name: "immutable int property is updated",
			inputProps: []*SpecSchemaDefinitionProperty{
				{
					Name:      propName,
					Type:      TypeInt,
					Immutable: true,
					Default:   4,
				}, // this pretends the property value in the state file has been updated
			},
			inputClient: clientOpenAPIStub{
				responsePayload: getMapFromJSON(t, fmt.Sprintf(`{"%s": 6}`, propName)),
			},
			expectedResult: 6,
			expectedError:  fmt.Errorf("validation for immutable properties failed: user attempted to update an immutable integer property ('%s'): [user input: 4; actual: 6]. Update operation was aborted; no updates were performed", propName),
		},
		{
			name: "immutable int property has not changed",
			inputProps: []*SpecSchemaDefinitionProperty{
				{
					Name:      propName,
					Type:      TypeInt,
					Immutable: true,
					Default:   4,
				}, // this pretends the property value in the state file has NOT been updated
			},
			inputClient: clientOpenAPIStub{
				responsePayload: getMapFromJSON(t, fmt.Sprintf(`{"%s": 4}`, propName)),
			},
			expectedResult: 4,
			assertions: func(resourceData *schema.ResourceData) {
				assert.Equal(t, 4, resourceData.Get(propName))
			},
			expectedError: nil,
		},
		{
			name: "immutable float property is updated",
			inputProps: []*SpecSchemaDefinitionProperty{
				{
					Name:      propName,
					Type:      TypeFloat,
					Immutable: true,
					Default:   4.5,
				},
			},
			inputClient: clientOpenAPIStub{
				responsePayload: getMapFromJSON(t, fmt.Sprintf(`{"%s": 3.8}`, propName)),
			},
			expectedResult: 3.8,
			expectedError:  errors.New("validation for immutable properties failed: user attempted to update an immutable float property ('property_name'): [user input: %!s(float64=4.5); actual: %!s(float64=3.8)]. Update operation was aborted; no updates were performed"),
		},
		{
			name: "immutable float property has not changed",
			inputProps: []*SpecSchemaDefinitionProperty{
				{
					Name:      propName,
					Type:      TypeFloat,
					Immutable: true,
					Default:   4.5,
				},
			},
			inputClient: clientOpenAPIStub{
				responsePayload: getMapFromJSON(t, fmt.Sprintf(`{"%s": 4.5}`, propName)),
			},
			expectedResult: 4.5,
			expectedError:  nil,
		},
		{
			name: "immutable bool property is updated",
			inputProps: []*SpecSchemaDefinitionProperty{
				{
					Name:      propName,
					Type:      TypeBool,
					Immutable: true,
					Default:   true,
				},
			},
			inputClient: clientOpenAPIStub{
				responsePayload: getMapFromJSON(t, fmt.Sprintf(`{"%s": false}`, propName)),
			},
			expectedResult: false,
			expectedError:  errors.New("validation for immutable properties failed: user attempted to update an immutable property ('property_name'): [user input: %!s(bool=true); actual: %!s(bool=false)]. Update operation was aborted; no updates were performed"),
		},
		{
			name: "immutable list property is updated",
			inputProps: []*SpecSchemaDefinitionProperty{
				{
					Name:           propName,
					Type:           TypeList,
					ArrayItemsType: TypeString,
					Immutable:      true,
					Default:        []interface{}{"value1Updated", "value2Updated"},
				},
			},
			inputClient: clientOpenAPIStub{
				responsePayload: getMapFromJSON(t, fmt.Sprintf(`{"%s": ["value1","value2"]}`, propName)),
			},
			expectedResult: []interface{}{"value1", "value2"},
			expectedError:  errors.New("validation for immutable properties failed: user attempted to update an immutable list property ('property_name') element: [user input: [value1Updated value2Updated]; actual: [value1 value2]]. Update operation was aborted; no updates were performed"),
		},
		{
			name: "mutable list property is updated",
			inputProps: []*SpecSchemaDefinitionProperty{
				{
					Name:           propName,
					Type:           TypeList,
					ArrayItemsType: TypeString,
					Immutable:      false,
					Default:        []interface{}{"value1Updated", "value2Updated", "newValue"},
				},
			},
			inputClient: clientOpenAPIStub{
				responsePayload: getMapFromJSON(t, fmt.Sprintf(`{"%s": ["value1","value2"]}`, propName)),
			},
			expectedResult: []interface{}{"value1Updated", "value2Updated", "newValue"},
			expectedError:  nil,
		},
		{
			name: "immutable list size is updated",
			inputProps: []*SpecSchemaDefinitionProperty{
				{
					Name:           propName,
					Type:           TypeList,
					ArrayItemsType: TypeString,
					Immutable:      true,
					Default:        []interface{}{"value1Updated", "value2Updated", "value3Updated"},
				},
			},
			inputClient: clientOpenAPIStub{
				responsePayload: getMapFromJSON(t, fmt.Sprintf(`{"%s": ["value1","value2"]}`, propName)),
			},
			expectedResult: []interface{}{"value1", "value2"},
			expectedError:  errors.New("validation for immutable properties failed: user attempted to update an immutable list property ('property_name') size: [user input list size: 3; actual list size: 2]. Update operation was aborted; no updates were performed"),
		},
		{
			name: "immutable object property is updated",
			inputProps: []*SpecSchemaDefinitionProperty{
				{
					Name:      propName,
					Type:      TypeObject,
					Immutable: true,
					SpecSchemaDefinition: &SpecSchemaDefinition{
						Properties: SpecSchemaDefinitionProperties{
							readOnlyProperty,
							newIntSchemaDefinitionPropertyWithDefaults("origin_port", "", true, false, 80),
							newStringSchemaDefinitionPropertyWithDefaults("protocol", "", true, false, "http"),
						},
					},
					Default: []interface{}{
						map[string]interface{}{
							readOnlyProperty.Name: readOnlyProperty.Default,
							"origin_port":         80,
							"protocol":            "http",
						},
					},
				},
			},
			expectedResult: []interface{}{map[string]interface{}{"origin_port": 443, "protocol": "https", "read_only_property": "some_value"}},
			inputClient: clientOpenAPIStub{
				responsePayload: getMapFromJSON(t, fmt.Sprintf(`{"%s": {"read_only_property":"some_value","origin_port":443,"protocol":"https"}}`, propName)),
			},
			expectedError: errors.New("validation for immutable properties failed: user attempted to update an immutable object ('property_name') property ('origin_port'): [user input: map[origin_port:%!s(int=80) protocol:http]; actual: map[origin_port:%!s(float64=443) protocol:https read_only_property:some_value]]. Update operation was aborted; no updates were performed"),
		},
		{
			name: "mutable object properties are updated",
			inputProps: []*SpecSchemaDefinitionProperty{
				{
					Name:      propName,
					Type:      TypeObject,
					Immutable: false,
					SpecSchemaDefinition: &SpecSchemaDefinition{
						Properties: SpecSchemaDefinitionProperties{
							readOnlyProperty,
							newIntSchemaDefinitionPropertyWithDefaults("origin_port", "", true, false, 80),
							newStringSchemaDefinitionPropertyWithDefaults("protocol", "", true, false, "http"),
						},
					},
					Default: []interface{}{
						map[string]interface{}{
							readOnlyProperty.Name: readOnlyProperty.Default,
							"origin_port":         80,
							"protocol":            "http",
						},
					},
				},
			},
			inputClient: clientOpenAPIStub{
				responsePayload: getMapFromJSON(t, fmt.Sprintf(`{"%s": {"read_only_property":"some_value","origin_port":443,"protocol":"https"}}`, propName)),
			},
			expectedResult: []interface{}{map[string]interface{}{"origin_port": 80, "protocol": "http", "read_only_property": "some_value"}},
			expectedError:  nil,
		},
		{
			name: "immutable property inside a mutable object is updated",
			inputProps: []*SpecSchemaDefinitionProperty{
				{
					Name:      propName,
					Type:      TypeObject,
					Immutable: false, // the object in this case is mutable; however some props are immutable
					SpecSchemaDefinition: &SpecSchemaDefinition{
						Properties: SpecSchemaDefinitionProperties{
							immutableProperty,
							newIntSchemaDefinitionPropertyWithDefaults("origin_port", "", true, false, 80),
							newStringSchemaDefinitionPropertyWithDefaults("protocol", "", true, false, "http"),
						},
					},
					Default: []interface{}{
						map[string]interface{}{
							immutableProperty.Name: immutableProperty.Default,
							"origin_port":          80,
							"protocol":             "http",
						},
					},
				},
			},
			inputClient: clientOpenAPIStub{
				responsePayload: getMapFromJSON(t, fmt.Sprintf(`{"%s": {"string_immutable_property":"some_value","origin_port":443,"protocol":"https"}}`, propName)),
			},
			expectedResult: []interface{}{map[string]interface{}{"origin_port": 443, "protocol": "https", "string_immutable_property": "some_value"}},
			expectedError:  errors.New("validation for immutable properties failed: user attempted to update an immutable object ('property_name') property ('string_immutable_property'): [user input: map[origin_port:%!s(int=80) protocol:http string_immutable_property:updatedImmutableValue]; actual: map[origin_port:%!s(float64=443) protocol:https string_immutable_property:some_value]]. Update operation was aborted; no updates were performed"),
		},
		{
			name: "immutable object with nested object property is updated",
			inputProps: []*SpecSchemaDefinitionProperty{
				{
					Name:      propName,
					Type:      TypeObject,
					Immutable: true,
					SpecSchemaDefinition: &SpecSchemaDefinition{
						Properties: SpecSchemaDefinitionProperties{
							newObjectSchemaDefinitionPropertyWithDefaults("object_property", "", true, false, false, map[string]interface{}{
								"some_prop": "someValue",
							}, &SpecSchemaDefinition{
								Properties: SpecSchemaDefinitionProperties{
									newStringSchemaDefinitionProperty("some_prop", "", true, false, false, false, false, true, false, false, "someValue"),
								},
							}),
						},
					},
					Default: []interface{}{
						map[string]interface{}{
							"object_property": []interface{}{
								map[string]interface{}{
									"some_prop": "someUpdatedValue",
								},
							},
						},
					},
				},
			},
			inputClient: clientOpenAPIStub{
				responsePayload: getMapFromJSON(t, fmt.Sprintf(`{"%s": {"object_property": {"some_prop":"someValue"}}}`, propName)),
			},
			expectedResult: []interface{}{map[string]interface{}{"object_property": []interface{}{map[string]interface{}{"some_prop": "someValue"}}}},
			expectedError:  errors.New("validation for immutable properties failed: user attempted to update an immutable object ('property_name') property ('object_property'): [user input: map[object_property:map[some_prop:someUpdatedValue]]; actual: map[object_property:map[some_prop:someValue]]]. Update operation was aborted; no updates were performed"),
		},
		{
			name: "immutable list of objects is updated",
			inputProps: []*SpecSchemaDefinitionProperty{
				{
					Name:           propName,
					Type:           TypeList,
					ArrayItemsType: TypeObject,
					Immutable:      true,
					SpecSchemaDefinition: &SpecSchemaDefinition{
						Properties: SpecSchemaDefinitionProperties{
							newIntSchemaDefinitionPropertyWithDefaults("origin_port", "", true, false, 80),
							newStringSchemaDefinitionPropertyWithDefaults("protocol", "", true, false, "http"),
						},
					},
					Default: []interface{}{
						map[string]interface{}{
							"origin_port": 80,
							"protocol":    "http",
						},
					},
				},
			},
			inputClient: clientOpenAPIStub{
				responsePayload: getMapFromJSON(t, fmt.Sprintf(`{"%s": [{"origin_port":443, "protocol":"https"}]}`, propName)),
			},
			expectedResult: []interface{}{map[string]interface{}{"origin_port": 443, "protocol": "https"}},
			expectedError:  errors.New("validation for immutable properties failed: user attempted to update an immutable list of objects ('property_name'): [user input: [map[origin_port:%!s(int=80) protocol:http]]; actual: [map[origin_port:%!s(float64=443) protocol:https]]]. Update operation was aborted; no updates were performed"),
		},
		{
			name: "mutable list of objects where some properties are immutable and values are not updated",
			inputProps: []*SpecSchemaDefinitionProperty{
				{
					Name:           propName,
					Type:           TypeList,
					ArrayItemsType: TypeObject,
					Immutable:      false,
					SpecSchemaDefinition: &SpecSchemaDefinition{
						Properties: SpecSchemaDefinitionProperties{
							&SpecSchemaDefinitionProperty{
								Name:      "origin_port",
								Type:      TypeInt,
								Required:  true,
								ReadOnly:  false,
								Immutable: true,
								Default:   80,
							},
							&SpecSchemaDefinitionProperty{
								Name:      "protocol",
								Type:      TypeString,
								Required:  true,
								ReadOnly:  false,
								Immutable: true,
								Default:   "http",
							},
							&SpecSchemaDefinitionProperty{
								Name:      "float_prop",
								Type:      TypeFloat,
								Required:  true,
								ReadOnly:  false,
								Immutable: true,
								Default:   99.99,
							},
							&SpecSchemaDefinitionProperty{
								Name:      "enabled",
								Type:      TypeBool,
								Required:  true,
								ReadOnly:  false,
								Immutable: true,
								Default:   true,
							},
						},
					},
					Default: []interface{}{
						map[string]interface{}{
							"origin_port": 80,
							"protocol":    "http",
							"float_prop":  99.99,
							"enabled":     true,
						},
					},
				},
			},
			inputClient: clientOpenAPIStub{
				responsePayload: getMapFromJSON(t, fmt.Sprintf(`{"%s": [{"origin_port":80, "protocol":"http", "float_prop":99.99,"enabled":true}]}`, propName)),
			},
			expectedResult: []interface{}{map[string]interface{}{"origin_port": 80, "protocol": "http", "float_prop": 99.99, "enabled": true}},
			expectedError:  nil,
		},
		{
			name:       "client returns an error",
			inputProps: []*SpecSchemaDefinitionProperty{},
			inputClient: clientOpenAPIStub{
				error: errors.New("some error"),
			},
			expectedResult: nil,
			expectedError:  errors.New("some error"),
		},
		{
			name: "immutable property is updated",
			inputProps: []*SpecSchemaDefinitionProperty{
				{
					Name:      "immutable_prop",
					Type:      TypeString,
					Immutable: true,
					Default:   "updatedImmutableValue",
				},
			},
			inputClient: clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					"immutable_prop": "originalImmutablePropertyValue",
					"unknown_prop":   "some value",
				},
			},
			expectedResult: nil,
			expectedError:  errors.New("validation for immutable properties failed: user attempted to update an immutable property ('immutable_prop'): [user input: updatedImmutableValue; actual: originalImmutablePropertyValue]. Update operation was aborted; no updates were performed"),
		},
		{
			name: "write-only properties are not validated for immutability",
			inputProps: []*SpecSchemaDefinitionProperty{
				{
					Name:      "write_only_immutable_prop",
					Type:      TypeString,
					Immutable: true,
					WriteOnly: true,
				},
			},
			inputClient: clientOpenAPIStub{
				responsePayload: map[string]interface{}{
					"write_only_immutable_prop": "some value that will be ignored",
					"unknown_prop":              "some value",
				},
			},
			expectedResult: nil,
			expectedError:  nil,
		},
	}

	Convey("Given a resource factory", t, func() {
		for _, tc := range testCases {
			r, resourceData := testCreateResourceFactory(t, tc.inputProps...)
			Convey(fmt.Sprintf("When checkImmutableFields method is called: %s", tc.name), func() {
				err := r.checkImmutableFields(resourceData, &tc.inputClient)
				Convey("Then the result returned should be the expected one", func() {
					So(err, ShouldResemble, tc.expectedError)
					So(resourceData.Get(propName), ShouldResemble, tc.expectedResult)
				})
			})
		}
	})

}

func getMapFromJSON(t *testing.T, input string) map[string]interface{} {
	var m map[string]interface{}
	err := json.Unmarshal([]byte(input), &m)
	if err != nil {
		log.Fatal(err)
	}
	return m
}

func TestCreatePayloadFromLocalStateData(t *testing.T) {
	idProperty := newStringSchemaDefinitionProperty("id", "", false, true, false, false, false, true, false, false, "id")
	testCases := []struct {
		name            string
		inputProps      []*SpecSchemaDefinitionProperty
		expectedPayload map[string]interface{}
	}{
		{
			name: "id and computed properties are not part of the payload",
			inputProps: []*SpecSchemaDefinitionProperty{
				idProperty,
				computedProperty,
			},
			expectedPayload: map[string]interface{}{},
		},
		{
			name: "id and property marked as preferred identifier is not part of the payload",
			inputProps: []*SpecSchemaDefinitionProperty{
				idProperty,
				newStringSchemaDefinitionProperty("someOtherID", "", false, true, false, false, false, true, true, false, "someOtherIDValue"),
			},
			expectedPayload: map[string]interface{}{},
		},
		{
			name: "parent properties are not part of the payload",
			inputProps: []*SpecSchemaDefinitionProperty{
				newParentStringSchemaDefinitionPropertyWithDefaults("parentProperty", "", true, false, "http"),
				stringProperty,
			},
			expectedPayload: map[string]interface{}{
				stringProperty.GetTerraformCompliantPropertyName(): stringProperty.Default,
			},
		},
		{
			// - Representation of resourceData configuration containing an object
			// {
			//	 string_property = "updatedValue"
			//	 object_property = {
			//		origin_port = 80
			//		protocol = "http"
			//	 }
			// }
			name: "properties within objects that are computed should not be in the payload",
			inputProps: []*SpecSchemaDefinitionProperty{
				stringProperty,
				newObjectSchemaDefinitionPropertyWithDefaults("object_property", "", true, false, false, []interface{}{
					map[string]interface{}{
						"origin_port": 80,
						"protocol":    "http",
						computedProperty.GetTerraformCompliantPropertyName(): computedProperty.Default,
					},
				}, &SpecSchemaDefinition{
					Properties: SpecSchemaDefinitionProperties{
						newIntSchemaDefinitionPropertyWithDefaults("origin_port", "", true, false, 80),
						newStringSchemaDefinitionPropertyWithDefaults("protocol", "", true, false, "http"),
						computedProperty,
					},
				}),
			},
			expectedPayload: map[string]interface{}{
				stringProperty.GetTerraformCompliantPropertyName(): stringProperty.Default,
				"object_property": map[string]interface{}{
					"origin_port": 80, // this is how ints are stored internally in terraform state
					"protocol":    "http",
				},
			},
		},
		{
			// - Representation of resourceData configuration containing an object which has a property named id
			// {
			//	 object_property = {
			//		id = "someID"
			//	 }
			// }
			name: "properties within objects that are named id and are not readOnly should be included in the payload",
			inputProps: []*SpecSchemaDefinitionProperty{
				newObjectSchemaDefinitionPropertyWithDefaults("object_property", "", true, false, false, []interface{}{
					map[string]interface{}{
						"id": "someID",
					},
				}, &SpecSchemaDefinition{
					Properties: SpecSchemaDefinitionProperties{
						newStringSchemaDefinitionProperty("id", "", false, false, false, false, false, true, false, false, "someID"),
					},
				}),
			},
			expectedPayload: map[string]interface{}{
				"object_property": map[string]interface{}{
					"id": "someID",
				},
			},
		},
		{
			// - Representation of resourceData configuration containing a complex object (object with other objects)
			// {
			//   string_property = "updatedValue"
			//   property_object_with_nested_object = [ <-- complex objects are represented in the terraform schema as TypeList with maxElem = 1
			//     {
			//       computed_property = "id"
			//       object_property = {
			//		   some_prop = "someValue"
			//		 }
			//     }
			//   ]
			// }
			name: "nested objects should be added to the payload",
			inputProps: []*SpecSchemaDefinitionProperty{
				stringProperty,
				newObjectSchemaDefinitionPropertyWithDefaults("property_object_with_nested_object", "", true, false, false, []interface{}{
					map[string]interface{}{
						"object_property": []interface{}{
							map[string]interface{}{
								"some_prop": "someValue",
							},
						},
					},
				}, &SpecSchemaDefinition{
					Properties: SpecSchemaDefinitionProperties{
						newObjectSchemaDefinitionPropertyWithDefaults("object_property", "", true, false, false, []interface{}{
							map[string]interface{}{
								"some_prop": "someValue",
							},
						}, &SpecSchemaDefinition{
							Properties: SpecSchemaDefinitionProperties{
								newStringSchemaDefinitionProperty("some_prop", "", true, false, false, false, false, true, false, false, "someValue"),
							},
						}),
					},
				}),
			},
			expectedPayload: map[string]interface{}{
				stringProperty.GetTerraformCompliantPropertyName(): stringProperty.Default,
				"property_object_with_nested_object": map[string]interface{}{
					"object_property": map[string]interface{}{
						"some_prop": "someValue",
					},
				},
			},
		},
		{
			// - Representation of resourceData configuration containing an array of objects
			// slice_object_property = [
			//   {
			//	   origin_port = 80
			//     protocol = "http"
			//   }
			// ]
			name: "array properties containing objects and are not readOnly should be included in the payload",
			inputProps: []*SpecSchemaDefinitionProperty{
				newListSchemaDefinitionPropertyWithDefaults("slice_object_property", "", true, false, false, []interface{}{
					map[string]interface{}{
						"origin_port": 80,
						"protocol":    "http",
					},
				}, TypeObject, &SpecSchemaDefinition{
					Properties: SpecSchemaDefinitionProperties{
						newIntSchemaDefinitionPropertyWithDefaults("origin_port", "", true, false, 80),
						newStringSchemaDefinitionPropertyWithDefaults("protocol", "", true, false, "http"),
					},
				}),
			},
			expectedPayload: map[string]interface{}{
				"slice_object_property": []interface{}{
					map[string]interface{}{
						"origin_port": 80,
						"protocol":    "http",
					},
				},
			},
		},
		{
			name: "properties with zero values should be included in the payload",
			inputProps: []*SpecSchemaDefinitionProperty{
				intZeroValueProperty,
				numberZeroValueProperty,
				boolZeroValueProperty,
				sliceZeroValueProperty,
			},
			expectedPayload: map[string]interface{}{
				"bool_property":   false,
				"int_property":    0,
				"number_property": float64(0),
				"slice_property":  []interface{}{interface{}(nil)},
			},
		},
	}

	Convey("Given a resource factory", t, func() {
		for _, tc := range testCases {
			r, resourceData := testCreateResourceFactory(t, tc.inputProps...)
			Convey(fmt.Sprintf("When createPayloadFromLocalStateData method is called: %s", tc.name), func() {
				payload := r.createPayloadFromLocalStateData(resourceData)
				Convey("Then the result returned should be the expected one", func() {
					Println(tc.name)
					So(payload, ShouldResemble, tc.expectedPayload)
				})
			})
		}
	})

}

func TestPopulatePayload(t *testing.T) {

	Convey("Given a resource factory", t, func() {
		resourceFactory := resourceFactory{}
		Convey("When populatePayload is called with a nil property it panics", func() {
			err := resourceFactory.populatePayload(map[string]interface{}{}, nil, struct{}{})
			Convey("Then the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, `populatePayload must receive a non nil property`)
			})
		})
	})

	Convey("Given a resource factory", t, func() {
		resourceFactory := resourceFactory{}
		Convey("When populatePayload is called with a nil datavalue", func() {
			err := resourceFactory.populatePayload(map[string]interface{}{}, &SpecSchemaDefinitionProperty{Name: "buu"}, nil)
			Convey("Then the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, `property 'buu' has a nil state dataValue`)
			})
		})
	})

	Convey("Given a resource factory", t, func() {
		resourceFactory := resourceFactory{}
		Convey("When it is called with  non-nil property and value for dataValue which cannot be cast to []interface{} it panics", func() {
			So(func() {
				resourceFactory.populatePayload(map[string]interface{}{}, &SpecSchemaDefinitionProperty{}, []bool{})
			}, ShouldPanic)
		})
	})

	Convey("Given a resource factory", t, func() {
		resourceFactory := resourceFactory{}
		Convey("When it is called with an empty slice for dataValue", func() {
			err := resourceFactory.populatePayload(map[string]interface{}{}, &SpecSchemaDefinitionProperty{}, []interface{}{})
			Convey("Then it should not return an error", func() {
				So(err, ShouldBeNil)
			})
		})
	})

	Convey("Given a resource factory initialized with a spec resource with a schema definition containing a string property", t, func() {
		// Use case - string property (terraform configuration pseudo representation below):
		// string_property = "some value"
		r, resourceData := testCreateResourceFactory(t, stringProperty)
		Convey("When populatePayload is called with an empty map, the string property in the resource schema and it's corresponding terraform resourceData state data value", func() {
			payload := map[string]interface{}{}
			dataValue, _ := resourceData.GetOkExists(stringProperty.GetTerraformCompliantPropertyName())
			err := r.populatePayload(payload, stringProperty, dataValue)
			Convey("Then then payload returned should have the data value from the state file and the error should be nil", func() {
				So(err, ShouldBeNil)
				So(payload, ShouldNotBeEmpty)
				So(payload, ShouldContainKey, stringProperty.Name)
				So(payload[stringProperty.Name], ShouldEqual, stringProperty.Default)
			})
		})
	})

	Convey("Given a resource factory initialized with a spec resource with a schema definition containing a string property that is readOnly", t, func() {
		// Use case - readonly properties are not treated as inputs
		r, resourceData := testCreateResourceFactory(t, readOnlyProperty)
		Convey("When populatePayload is called with an empty map, the string property in the resource schema and it's corresponding terraform resourceData state data value", func() {
			payload := map[string]interface{}{}
			dataValue, _ := resourceData.GetOk(readOnlyProperty.GetTerraformCompliantPropertyName())
			err := r.populatePayload(payload, stringProperty, dataValue)
			Convey("Then then payload returned should not have changed and the error should be nil", func() {
				So(err, ShouldBeNil)
				So(payload, ShouldEqual, payload)
			})
		})
	})

	Convey("Given a resource factory initialized with a schema definition containing an int property", t, func() {
		// Use case - int property (terraform configuration pseudo representation below):
		// int_property = 1234
		r, resourceData := testCreateResourceFactory(t, intProperty)
		Convey("When populatePayload is called with an empty map, the int property in the resource schema  and it's corresponding terraform resourceData state data value", func() {
			payload := map[string]interface{}{}
			dataValue, _ := resourceData.GetOkExists(intProperty.GetTerraformCompliantPropertyName())
			err := r.populatePayload(payload, intProperty, dataValue)
			Convey("Then then payload returned should have the data value from the state file the error should be nil", func() {
				So(err, ShouldBeNil)
				So(payload, ShouldNotBeEmpty)
				So(payload, ShouldContainKey, intProperty.Name)
				So(payload[intProperty.Name], ShouldEqual, intProperty.Default)
			})
		})
	})

	Convey("Given a resource factory initialized with a schema definition containing a number property", t, func() {
		// Use case - number property (terraform configuration pseudo representation below):
		// number_property = 1.1234
		r, resourceData := testCreateResourceFactory(t, numberProperty)
		Convey("When populatePayload is called with an empty map, the number property in the resource schema and it's corresponding terraform resourceData state data value", func() {
			payload := map[string]interface{}{}
			dataValue, _ := resourceData.GetOkExists(numberProperty.GetTerraformCompliantPropertyName())
			err := r.populatePayload(payload, numberProperty, dataValue)
			Convey("Then then payload returned should have the data value from the state file and the error should be nil", func() {
				So(err, ShouldBeNil)
				So(payload, ShouldNotBeEmpty)
				So(payload, ShouldContainKey, numberProperty.Name)
				So(payload[numberProperty.Name], ShouldEqual, numberProperty.Default)
			})
		})
	})

	Convey("Given a resource factory initialized with a schema definition containing a bool property", t, func() {
		// Use case - bool property (terraform configuration pseudo representation below):
		// bool_property = true
		r, resourceData := testCreateResourceFactory(t, boolProperty)
		Convey("When populatePayload is called with an empty map, the bool property in the resource schema and it's corresponding terraform resourceData state data value", func() {
			payload := map[string]interface{}{}
			dataValue, _ := resourceData.GetOkExists(boolProperty.GetTerraformCompliantPropertyName())
			err := r.populatePayload(payload, boolProperty, dataValue)
			Convey("Then then payload returned should have the data value from the state file and the error should be nil", func() {
				So(err, ShouldBeNil)
				So(payload, ShouldNotBeEmpty)
				So(payload, ShouldContainKey, boolProperty.Name)
				So(payload[boolProperty.Name], ShouldEqual, boolProperty.Default)
			})
		})
	})

	Convey("Given a resource factory initialized with a schema definition containing an object property", t, func() {
		// Use case - object property (terraform configuration pseudo representation below):
		// object_property {
		//	 origin_port = 80
		//	 protocol = "http"
		// }
		objectSchemaDefinition := &SpecSchemaDefinition{
			Properties: SpecSchemaDefinitionProperties{
				newIntSchemaDefinitionPropertyWithDefaults("origin_port", "", true, false, 80),
				newStringSchemaDefinitionPropertyWithDefaults("protocol", "", true, false, "http"),
			},
		}
		objectDefault := []interface{}{
			map[string]interface{}{
				"origin_port": 80,
				"protocol":    "http",
			},
		}
		objectProperty := newObjectSchemaDefinitionPropertyWithDefaults("object_property", "", true, false, false, objectDefault, objectSchemaDefinition)
		r, resourceData := testCreateResourceFactory(t, objectProperty)
		Convey("When populatePayload is called with an empty map, the object property in the resource schema and it's state data value", func() {
			payload := map[string]interface{}{}
			dataValue, _ := resourceData.GetOk(objectProperty.GetTerraformCompliantPropertyName())
			err := r.populatePayload(payload, objectProperty, dataValue)
			Convey("Then then payload returned should have the data value from the state file and the error should be nil", func() {
				So(err, ShouldBeNil)
				So(payload, ShouldNotBeEmpty)
				So(payload, ShouldContainKey, objectProperty.Name)
				So(payload[objectProperty.Name].(map[string]interface{})[objectProperty.SpecSchemaDefinition.Properties[0].Name], ShouldEqual, objectProperty.SpecSchemaDefinition.Properties[0].Default.(int))
				So(payload[objectProperty.Name].(map[string]interface{})[objectProperty.SpecSchemaDefinition.Properties[1].Name], ShouldEqual, objectProperty.SpecSchemaDefinition.Properties[1].Default)
			})
		})
	})

	Convey("Given a resource factory initialized with a schema definition containing an array ob objects property", t, func() {
		// Use case - object property (terraform configuration pseudo representation below):
		// slice_object_property [
		//{
		//	 origin_port = 80
		//	 protocol = "http"
		// }
		// ]
		objectSchemaDefinition := &SpecSchemaDefinition{
			Properties: SpecSchemaDefinitionProperties{
				newIntSchemaDefinitionPropertyWithDefaults("origin_port", "", true, false, 80),
				newStringSchemaDefinitionPropertyWithDefaults("protocol", "", true, false, "http"),
			},
		}
		objectDefault := []interface{}{
			map[string]interface{}{
				"origin_port": 80,
				"protocol":    "http",
			},
		}
		arrayObjectDefault := []interface{}{
			objectDefault,
		}
		sliceObjectProperty := newListSchemaDefinitionPropertyWithDefaults("slice_object_property", "", true, false, false, arrayObjectDefault, TypeObject, objectSchemaDefinition)
		r, resourceData := testCreateResourceFactory(t, sliceObjectProperty)
		Convey("When populatePayload is called with an empty map, the array of objects property in the resource schema and it's state data value", func() {
			payload := map[string]interface{}{}
			dataValue, _ := resourceData.GetOk(sliceObjectProperty.GetTerraformCompliantPropertyName())
			err := r.populatePayload(payload, sliceObjectProperty, dataValue)
			Convey("Then then payload returned should have the data value from the state file properly formatter with the right types and the error should be nil", func() {
				So(err, ShouldBeNil)
				So(payload, ShouldNotBeEmpty)
				So(payload, ShouldContainKey, sliceObjectProperty.Name)
				// For some reason the data values in the terraform state file are all strings
				So(payload[sliceObjectProperty.Name].([]interface{})[0].(map[string]interface{})[sliceObjectProperty.SpecSchemaDefinition.Properties[0].Name], ShouldEqual, sliceObjectProperty.SpecSchemaDefinition.Properties[0].Default.(int))
				So(payload[sliceObjectProperty.Name].([]interface{})[0].(map[string]interface{})[sliceObjectProperty.SpecSchemaDefinition.Properties[1].Name], ShouldEqual, sliceObjectProperty.SpecSchemaDefinition.Properties[1].Default)

			})
		})
	})

	Convey("Given a resource factory initialized with a schema definition containing a slice of strings property", t, func() {
		// Use case - slice of srings (terraform configuration pseudo representation below):
		// slice_property = ["some_value"]
		r, resourceData := testCreateResourceFactory(t, slicePrimitiveProperty)
		Convey("When populatePayload is called with an empty map, the slice of strings property in the resource schema and it's state data value", func() {
			payload := map[string]interface{}{}
			dataValue, _ := resourceData.GetOkExists(slicePrimitiveProperty.GetTerraformCompliantPropertyName())
			err := r.populatePayload(payload, slicePrimitiveProperty, dataValue)
			Convey("Then then payload returned should have the data value from the state file and the error should be nil", func() {
				So(err, ShouldBeNil)
				So(payload, ShouldNotBeEmpty)
				So(payload, ShouldContainKey, slicePrimitiveProperty.Name)
				So(payload[slicePrimitiveProperty.Name].([]interface{})[0], ShouldEqual, slicePrimitiveProperty.Default.([]interface{})[0])
			})
		})
	})

	Convey("Given a resource factory initialized with a spec resource with a property schema definition containing one nested struct", t, func() {
		// Use case - object with nested objects (terraform configuration pseudo representation below):
		// property_with_nested_object {
		//	id = "id",
		//	nested_object {
		//		origin_port = 80
		//		protocol = "http"
		//	}
		//}
		nestedObjectSchemaDefinition := &SpecSchemaDefinition{
			Properties: SpecSchemaDefinitionProperties{
				newIntSchemaDefinitionPropertyWithDefaults("origin_port", "", true, false, 80),
				newStringSchemaDefinitionPropertyWithDefaults("protocol", "", true, false, "http"),
			},
		}
		nestedObjectDefault := []interface{}{
			map[string]interface{}{
				"origin_port": nestedObjectSchemaDefinition.Properties[0].Default,
				"protocol":    nestedObjectSchemaDefinition.Properties[1].Default,
			},
		}
		nestedObject := newObjectSchemaDefinitionPropertyWithDefaults("nested_object", "", true, false, false, nestedObjectDefault, nestedObjectSchemaDefinition)
		propertyWithNestedObjectSchemaDefinition := &SpecSchemaDefinition{
			Properties: SpecSchemaDefinitionProperties{
				idProperty,
				nestedObject,
			},
		}
		// Tag(NestedStructsWorkaround)
		// Note: This is the workaround needed to support properties with nested structs. The current Terraform sdk version
		// does not support this now, hence the suggestion from the Terraform maintainer was to use a list of map[string]interface{}
		// with the list containing just one element. The below represents the internal representation of the terraform state
		// for an object property that contains other objects
		propertyWithNestedObjectDefault := []interface{}{
			map[string]interface{}{
				"id":            propertyWithNestedObjectSchemaDefinition.Properties[0].Default,
				"nested_object": propertyWithNestedObjectSchemaDefinition.Properties[1].Default,
			},
		}
		expectedPropertyWithNestedObjectName := "property_with_nested_object"
		propertyWithNestedObject := newObjectSchemaDefinitionPropertyWithDefaults(expectedPropertyWithNestedObjectName, "", true, false, false, propertyWithNestedObjectDefault, propertyWithNestedObjectSchemaDefinition)
		r, resourceData := testCreateResourceFactory(t, propertyWithNestedObject)

		Convey("When populatePayload is called a slice with >1 dataValue, it complains", func() {
			err := r.populatePayload(map[string]interface{}{}, propertyWithNestedObject, []interface{}{"foo", "bar", "baz"})
			So(err.Error(), ShouldEqual, "something is really wrong here...an object property with nested objects should have exactly one elem in the terraform state list")
		})
		Convey("When populatePayload is called a slice with <1 dataValue, it complains", func() {
			err := r.populatePayload(map[string]interface{}{}, propertyWithNestedObject, []interface{}{})
			So(err.Error(), ShouldEqual, "something is really wrong here...an object property with nested objects should have exactly one elem in the terraform state list")
		})

		Convey("When populatePayload is called with an empty map, the property with nested object in the resource schema and it's corresponding terraform resourceData state data value", func() {
			payload := map[string]interface{}{}
			dataValue, _ := resourceData.GetOkExists(propertyWithNestedObject.GetTerraformCompliantPropertyName())
			err := r.populatePayload(payload, propertyWithNestedObject, dataValue)
			Convey("Then the the map returned should contain the 'property_with_nested_object' property configured as expected and error should be nil", func() {
				So(err, ShouldBeNil)
				So(payload, ShouldNotBeEmpty)
				So(payload, ShouldContainKey, expectedPropertyWithNestedObjectName)
				topLevel := payload[expectedPropertyWithNestedObjectName].(map[string]interface{})
				So(topLevel, ShouldContainKey, idProperty.Name)
				So(topLevel[idProperty.Name], ShouldEqual, propertyWithNestedObjectSchemaDefinition.Properties[0].Default)
				So(topLevel, ShouldContainKey, nestedObject.Name)
				nestedLevel := topLevel[nestedObject.Name].(map[string]interface{})
				So(nestedLevel["origin_port"], ShouldEqual, propertyWithNestedObjectSchemaDefinition.Properties[1].Default.([]interface{})[0].(map[string]interface{})["origin_port"])
				So(nestedLevel["protocol"], ShouldEqual, propertyWithNestedObjectSchemaDefinition.Properties[1].Default.([]interface{})[0].(map[string]interface{})["protocol"])
			})
		})
	})

	// OpenAPI Terraform provider migration to Terraform SDK 2.0: This test is no longer working due to Terraform SDK 2.0 no longer accepting in the state unknown property names that are not part of the schema
	//Convey("Given a resource factory initialized with a spec resource with a property schema definition containing one nested struct but having terraform property names that are not valid within the resource definition", t, func() {
	//	// Use case -  crappy path while getting properties paylod for properties which do not exists in nested objects
	//	nestedObjectSchemaDefinition := &SpecSchemaDefinition{
	//		Properties: SpecSchemaDefinitionProperties{
	//			newStringSchemaDefinitionPropertyWithDefaults("protocol", "", true, false, "http"),
	//		},
	//	}
	//	nestedObjectNoTFCompliantName := []interface{}{
	//		map[string]interface{}{
	//			"badprotocoldoesntexist": nestedObjectSchemaDefinition.Properties[0].Default,
	//		},
	//	}
	//	nestedObjectNotTFCompliant := newObjectSchemaDefinitionPropertyWithDefaults("nested_object_not_compliant", "", true, false, false, nestedObjectNoTFCompliantName, nestedObjectSchemaDefinition)
	//	propertyWithNestedObjectSchemaDefinition := &SpecSchemaDefinition{
	//		Properties: SpecSchemaDefinitionProperties{
	//			idProperty,
	//			nestedObjectNotTFCompliant,
	//		},
	//	}
	//	propertyWithNestedObjectDefault := []interface{}{
	//		map[string]interface{}{
	//			"id":                          propertyWithNestedObjectSchemaDefinition.Properties[0].Default,
	//			"nested_object_not_compliant": propertyWithNestedObjectSchemaDefinition.Properties[1].Default,
	//		},
	//	}
	//	expectedPropertyWithNestedObjectName := "property_with_nested_object"
	//	propertyWithNestedObject := newObjectSchemaDefinitionPropertyWithDefaults(expectedPropertyWithNestedObjectName, "", true, false, false, propertyWithNestedObjectDefault, propertyWithNestedObjectSchemaDefinition)
	//	r, resourceData := testCreateResourceFactory(t, propertyWithNestedObject)
	//	Convey("When populatePayload is called with an empty map, the property with nested object in the resource schema and it's corresponding terraform resourceData state data value", func() {
	//		payload := map[string]interface{}{}
	//		dataValue, _ := resourceData.GetOk(propertyWithNestedObject.GetTerraformCompliantPropertyName())
	//		err := r.populatePayload(payload, propertyWithNestedObject, dataValue)
	//		fmt.Println(payload)
	//		Convey("Then the map returned should be empty and the error should be the expected one", func() {
	//			So(err.Error(), ShouldEqual, "property with terraform name 'badprotocoldoesntexist' not existing in resource schema definition")
	//			So(payload, ShouldBeEmpty)
	//		})
	//	})
	//})

	Convey("Given a resource factory initialized with a spec resource with a property schema definition containing a slice of objects with an invalid slice name definition", t, func() {
		// Use case -  crappy path while getting properties paylod for properties which do not exists in slices
		objectSchemaDefinition := &SpecSchemaDefinition{}
		arrayObjectDefault := []interface{}{
			map[string]interface{}{
				"protocol": "http",
			},
		}
		sliceObjectProperty := newListSchemaDefinitionPropertyWithDefaults("slice_object_property_doesn_not_exists", "", true, false, false, arrayObjectDefault, TypeObject, objectSchemaDefinition)
		r, resourceData := testCreateResourceFactory(t, sliceObjectProperty)
		Convey("When populatePayload is called with an empty map, the property slice of objects in the resource schema are not found", func() {
			payload := map[string]interface{}{}
			dataValue, _ := resourceData.GetOkExists(sliceObjectProperty.GetTerraformCompliantPropertyName())
			err := r.populatePayload(payload, sliceObjectProperty, dataValue)
			Convey("Then the map returned should be empty and the error should be the expected one", func() {
				So(err.Error(), ShouldEqual, "property 'slice_object_property_doesn_not_exists' has a nil state dataValue")
				So(payload, ShouldBeEmpty)
			})
		})
	})

	Convey("Given a resource factory initialized with a spec resource with a property schema definition containing an unknown ", t, func() {
		property := &SpecSchemaDefinitionProperty{
			Name: "unknown",
			Type: "unknown",
		}
		r := resourceFactory{}
		Convey("When populatePayload is called with an empty map, the property slice of objects in the resource schema are not found", func() {
			dataPointer := &struct{}{}
			err := r.populatePayload(nil, property, dataPointer)
			Convey("Then the error returned should contain that the type is not supported", func() {
				So(err.Error(), ShouldEqual, "'unknown' type not supported")
			})
		})
	})

	Convey("Given a resource factory initialized with a spec resource with a readOnly property schema definition", t, func() {
		property := &SpecSchemaDefinitionProperty{
			Name:     "computed_prop",
			Type:     TypeString,
			ReadOnly: true,
		}
		r := resourceFactory{}
		Convey("When populatePayload is called with an empty map, the readOnly property and some dataValue", func() {
			err := r.populatePayload(map[string]interface{}{}, property, &struct{}{})
			Convey("Then the error returned should be nil", func() {
				So(err, ShouldBeNil)
			})
		})
	})

	Convey("Given a resource factory", t, func() {
		r := resourceFactory{}
		Convey("When populatePayload is called with a property with a dataValue that contains properties not defined in the SpecSchemaDefinitionProperty", func() {
			property := &SpecSchemaDefinitionProperty{
				Name:                 "object_prop",
				Type:                 TypeObject,
				SpecSchemaDefinition: &SpecSchemaDefinition{
					// unknown_prop is not defined in the objects schema definition
				},
			}
			dataValue := map[string]interface{}{
				"unknown_prop": "something",
			}
			err := r.populatePayload(map[string]interface{}{}, property, dataValue)
			Convey("Then the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "property with terraform name 'unknown_prop' not existing in resource schema definition")
			})
		})
	})

	Convey("Given a resource factory", t, func() {
		r := resourceFactory{}
		Convey("When populatePayload is called with a property with a dataValue that contains a value for an object but the object's sub-property properties are not defined in the 'prop' SpecSchemaDefinitionProperty", func() {
			property := &SpecSchemaDefinitionProperty{
				Name: "object_prop",
				Type: TypeObject,
				SpecSchemaDefinition: &SpecSchemaDefinition{
					Properties: SpecSchemaDefinitionProperties{
						&SpecSchemaDefinitionProperty{
							Name:                 "prop",
							Type:                 TypeObject,
							SpecSchemaDefinition: &SpecSchemaDefinition{},
						},
					},
				},
			}
			dataValue := map[string]interface{}{
				"prop": map[string]interface{}{
					"unknown_prop": "something",
				},
			}
			err := r.populatePayload(map[string]interface{}{}, property, dataValue)
			Convey("Then the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "property with terraform name 'unknown_prop' not existing in resource schema definition")
			})
		})
	})

	Convey("Given a resource factory", t, func() {
		r := resourceFactory{}
		Convey("When populatePayload is called with a dataValue list and the schema property is an object but the dataValue (representing an object) contains props that are not defined in the SpecSchemaDefinitionProperty", func() {
			property := &SpecSchemaDefinitionProperty{
				Name:                 "object_prop",
				Type:                 TypeObject,
				SpecSchemaDefinition: &SpecSchemaDefinition{
					// unknown_prop is not defined in the objects schema definition
				},
			}
			dataValue := []interface{}{
				map[string]interface{}{
					"unknown_prop": "something",
				},
			}
			err := r.populatePayload(map[string]interface{}{}, property, dataValue)
			Convey("Then the error returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "property with terraform name 'unknown_prop' not existing in resource schema definition")
			})
		})
	})
}

func TestGetStatusValueFromPayload(t *testing.T) {
	Convey("Given a swagger schema definition that has an status property that is not an object", t, func() {
		specResource := newSpecStubResource(
			"resourceName",
			"/v1/resource",
			false,
			&SpecSchemaDefinition{
				Properties: SpecSchemaDefinitionProperties{
					&SpecSchemaDefinitionProperty{
						Name:     statusDefaultPropertyName,
						Type:     TypeString,
						ReadOnly: true,
					},
				},
			})
		r := resourceFactory{
			openAPIResource: specResource,
		}
		Convey("When getStatusValueFromPayload method is called with a payload that also has a 'status' field in the root level", func() {
			expectedStatusValue := "someValue"
			payload := map[string]interface{}{
				statusDefaultPropertyName: expectedStatusValue,
			}
			statusField, err := r.getStatusValueFromPayload(payload)
			Convey("Then value returned should contain the name of the property 'status' and the error returned should be nil", func() {
				So(err, ShouldBeNil)
				So(statusField, ShouldEqual, expectedStatusValue)
			})
		})

		Convey("When getStatusValueFromPayload method is called with a payload that does not have status field", func() {
			payload := map[string]interface{}{
				"someOtherPropertyName": "arggg",
			}
			_, err := r.getStatusValueFromPayload(payload)
			Convey("Then the error message should be", func() {
				So(err.Error(), ShouldEqual, "payload does not match resouce schema, could not find the status field: [status]")
			})
		})

		Convey("When getStatusValueFromPayload method is called with a payload that has a status field but the value is not supported", func() {
			payload := map[string]interface{}{
				statusDefaultPropertyName: 12, // this value is not supported, only strings and maps (for nested properties within an object) are supported
			}
			_, err := r.getStatusValueFromPayload(payload)
			Convey("Then the error message should be", func() {
				So(err.Error(), ShouldEqual, "status property value '[status]' does not have a supported type [string/map]")
			})
		})

		Convey("When getStatusValueFromPayload method is called with a payload with a 'status' field but does not match the spec in the SpecSchemaDefinition (which is a string status in the root level, not an object)", func() {
			expectedStatusValue := map[string]interface{}{}
			payload := map[string]interface{}{
				statusDefaultPropertyName: expectedStatusValue,
			}
			statusField, err := r.getStatusValueFromPayload(payload)
			Convey("Then value returned should contain the name of the property 'status' and the error returned should be nil", func() {
				So(err.Error(), ShouldEqual, "could not find status value [[status]] in the payload provided")
				So(statusField, ShouldBeEmpty)
			})
		})
	})

	Convey("Given a swagger schema definition that has an status property that IS an object", t, func() {
		expectedStatusProperty := "some-other-property-holding-status"
		specResource := newSpecStubResource(
			"resourceName",
			"/v1/resource",
			false,
			&SpecSchemaDefinition{
				Properties: SpecSchemaDefinitionProperties{
					&SpecSchemaDefinitionProperty{
						Name:     "id",
						Type:     TypeString,
						ReadOnly: true,
					},
					&SpecSchemaDefinitionProperty{
						Name:     statusDefaultPropertyName,
						Type:     TypeObject,
						ReadOnly: true,
						SpecSchemaDefinition: &SpecSchemaDefinition{
							Properties: SpecSchemaDefinitionProperties{
								&SpecSchemaDefinitionProperty{
									Name:               expectedStatusProperty,
									Type:               TypeString,
									ReadOnly:           true,
									IsStatusIdentifier: true,
								},
							},
						},
					},
				},
			})
		r := resourceFactory{
			openAPIResource: specResource,
		}
		Convey("When getStatusValueFromPayload method is called with a payload that has an status object property inside which there's an status property", func() {
			expectedStatusValue := "someStatusValue"
			payload := map[string]interface{}{
				statusDefaultPropertyName: map[string]interface{}{
					expectedStatusProperty: expectedStatusValue,
				},
			}
			statusField, err := r.getStatusValueFromPayload(payload)
			Convey("Then the value returned should contain the name of the property 'status' and the error returned should be nil", func() {
				So(err, ShouldBeNil)
				So(statusField, ShouldEqual, expectedStatusValue)
			})
		})
	})

	Convey("Given an empty resource schema", t, func() {
		expectedError := "some error"
		specResource := &specStubResource{
			funcGetResourceSchema: func() (*SpecSchemaDefinition, error) {
				return nil, fmt.Errorf("some error")
			},
		}
		r := resourceFactory{
			openAPIResource: specResource,
		}
		Convey("When getStatusValueFromPayload method is called", func() {
			statusField, err := r.getStatusValueFromPayload(nil)
			Convey("Then value returned should be empty and the error should be the expected one", func() {
				So(err.Error(), ShouldEqual, expectedError)
				So(statusField, ShouldEqual, "")
			})
		})
	})

	Convey("Given an resource with no status field", t, func() {
		specResource := &specStubResource{
			funcGetResourceSchema: func() (*SpecSchemaDefinition, error) {
				return &SpecSchemaDefinition{
					// Spec is missing the status field
				}, nil
			},
		}
		r := resourceFactory{
			openAPIResource: specResource,
		}
		Convey("When getStatusValueFromPayload method is called", func() {
			statusField, err := r.getStatusValueFromPayload(nil)
			Convey("Then value returned should be empty and the error should be the expected one", func() {
				So(err.Error(), ShouldEqual, "could not find any status property. Please make sure the resource schema definition has either one property named 'status' or one property is marked with IsStatusIdentifier set to true")
				So(statusField, ShouldEqual, "")
			})
		})
	})

}

func TestGetResourceDataOKExists(t *testing.T) {
	Convey("Given a resource factory initialized with a spec resource with some schema definition and resource data", t, func() {
		r, resourceData := testCreateResourceFactory(t, stringProperty, stringWithPreferredNameProperty)
		Convey("When getResourceDataOKExists is called with a schema definition property name that exists in terraform resource data object", func() {
			value, exists := r.getResourceDataOKExists(*stringProperty, resourceData)
			Convey("Then the bool returned should be true", func() {
				So(exists, ShouldBeTrue)
			})
			Convey("And then expectedValue should equal", func() {
				So(value, ShouldEqual, stringProperty.Default)
			})
		})

		Convey("When getResourceDataOKExists is called with a schema definition property name that has a preferred name and that exists in terraform resource data object", func() {
			value, exists := r.getResourceDataOKExists(*stringWithPreferredNameProperty, resourceData)
			Convey("Then the bool returned should be true and the returned value should be the expected one", func() {
				So(exists, ShouldBeTrue)
				So(value, ShouldEqual, stringWithPreferredNameProperty.Default)
			})
		})

		Convey("When getResourceDataOKExists is called with a schema definition property name that DOES NOT exists in terraform resource data object", func() {
			_, exists := r.getResourceDataOKExists(SpecSchemaDefinitionProperty{Name: "nonExistingProperty"}, resourceData)
			Convey("Then the bool returned should be true", func() {
				So(exists, ShouldBeFalse)
			})
		})
	})

	Convey("Given a resource factory initialized with a spec resource with some schema definition and resource data", t, func() {
		var stringPropertyWithNonCompliantName = newStringSchemaDefinitionPropertyWithDefaults("stringProperty", "", true, false, "updatedValue")
		r, resourceData := testCreateResourceFactory(t, stringPropertyWithNonCompliantName)
		Convey("When getResourceDataOKExists is called with a schema definition property name that exists in terraform resource data object", func() {
			value, exists := r.getResourceDataOKExists(*stringPropertyWithNonCompliantName, resourceData)
			Convey("Then the bool returned should be true and the returned value should be the expected one", func() {
				So(exists, ShouldBeTrue)
				So(value, ShouldEqual, stringPropertyWithNonCompliantName.Default)
			})
		})
	})
}

// testCreateResourceFactoryWithID configures the resourceData with the Id field. This is used for tests that rely on the
// resource state to be fully created. For instance, update or delete operations.
func testCreateResourceFactoryWithID(t *testing.T, idSchemaDefinitionProperty *SpecSchemaDefinitionProperty, schemaDefinitionProperties ...*SpecSchemaDefinitionProperty) (resourceFactory, *schema.ResourceData) {
	schemaDefinitionProperties = append(schemaDefinitionProperties, idSchemaDefinitionProperty)
	resourceFactory, resourceData := testCreateResourceFactory(t, schemaDefinitionProperties...)
	resourceData.SetId(idSchemaDefinitionProperty.Default.(string))
	return resourceFactory, resourceData
}

// testCreateResourceFactory configures the resourceData with some properties.
func testCreateResourceFactory(t *testing.T, schemaDefinitionProperties ...*SpecSchemaDefinitionProperty) (resourceFactory, *schema.ResourceData) {
	testSchema := newTestSchema(schemaDefinitionProperties...)
	resourceData := testSchema.getResourceData(t)
	specResource := newSpecStubResourceWithOperations("resourceName", "/v1/resource", false, testSchema.getSchemaDefinition(), &specResourceOperation{}, &specResourceOperation{}, &specResourceOperation{}, &specResourceOperation{})
	return newResourceFactory(specResource), resourceData
}

func testCreateSubResourceFactory(t *testing.T, path string, parentResourceNames []string, fullParentResourceName string, idSchemaDefinitionProperty *SpecSchemaDefinitionProperty, schemaDefinitionProperties ...*SpecSchemaDefinitionProperty) (resourceFactory, *schema.ResourceData) {
	testSchema := newTestSchema(schemaDefinitionProperties...)
	resourceData := testSchema.getResourceData(t)
	resourceData.SetId(idSchemaDefinitionProperty.Default.(string))
	specResource := newSpecStubResourceWithOperations("subResourceName", path, false, testSchema.getSchemaDefinition(), &specResourceOperation{}, &specResourceOperation{}, &specResourceOperation{}, &specResourceOperation{})
	specResource.parentResourceNames = parentResourceNames
	specResource.fullParentResourceName = fullParentResourceName
	return newResourceFactory(specResource), resourceData
}

// TestUpdateIgnoredAttributes covers INS-45117: attributes in lifecycle ignore_changes must be sent with the value the
// API currently holds, never the value in the configuration, while the other attributes are updated normally.
func TestUpdateIgnoredAttributes(t *testing.T) {
	readOnlyIDProperty := newStringSchemaDefinitionProperty("id", "", false, true, false, false, false, false, true, false, "id")
	optionalProperty := newStringSchemaDefinitionPropertyWithDefaults("optional_property", "", false, false, nil)
	r, _ := testCreateResourceFactoryWithID(t, readOnlyIDProperty, ignoreStringProperty, ignoreIntProperty, optionalProperty)
	prior := map[string]string{"id": "id", "string_property": "priorValue", "int_property": "10"}

	newClient := func(remote map[string]interface{}) *clientOpenAPIStub {
		remote["id"] = "id"
		return &clientOpenAPIStub{responsePayload: remote}
	}
	putPayload := func(t *testing.T, c *clientOpenAPIStub) map[string]interface{} {
		payload, ok := c.putPayloadReceived.(map[string]interface{})
		if !assert.True(t, ok, "expected the PUT payload to be a map but got %v", c.putPayloadReceived) {
			t.FailNow()
		}
		return payload
	}

	t.Run("ignored attribute is sent with the API value and the changed attribute with the new value (also required attributes)", func(t *testing.T) {
		client := newClient(map[string]interface{}{"string_property": "priorValue", "int_property": float64(10)})
		config := map[string]interface{}{"string_property": "newValueFromHCL", "int_property": 11}
		plan := map[string]interface{}{"string_property": "priorValue", "int_property": 11}
		assert.NoError(t, applyUpdateWithRaw(t, r, "id", prior, config, plan, client))
		payload := putPayload(t, client)
		assert.Equal(t, "priorValue", payload["string_property"])
		assert.Equal(t, 11, payload["int_property"])
		assert.Equal(t, 1, client.getCalls, "the remote object must be read exactly once, before the PUT")
		assert.Equal(t, 1, client.putCalls)
	})
	t.Run("console change is preserved even when the state is stale, as with -refresh=false (FR-010)", func(t *testing.T) {
		// state and plan still hold priorValue but the API now holds consoleValue
		client := newClient(map[string]interface{}{"string_property": "consoleValue", "int_property": float64(10)})
		config := map[string]interface{}{"string_property": "newValueFromHCL", "int_property": 11}
		plan := map[string]interface{}{"string_property": "priorValue", "int_property": 11}
		assert.NoError(t, applyUpdateWithRaw(t, r, "id", prior, config, plan, client))
		assert.Equal(t, "consoleValue", putPayload(t, client)["string_property"])
	})
	t.Run("ignored attribute omitted from the configuration is sent with the API value, not an empty value (FR-011)", func(t *testing.T) {
		client := newClient(map[string]interface{}{"string_property": "priorValue", "int_property": float64(10), "optional_property": "consoleValue"})
		config := map[string]interface{}{"string_property": "priorValue", "int_property": 11}
		plan := map[string]interface{}{"string_property": "priorValue", "int_property": 11, "optional_property": "priorOptional"}
		assert.NoError(t, applyUpdateWithRaw(t, r, "id", map[string]string{"id": "id", "string_property": "priorValue", "int_property": "10", "optional_property": "priorOptional"}, config, plan, client))
		assert.Equal(t, "consoleValue", putPayload(t, client)["optional_property"])
	})
}

// TestUpdateIgnoredAttributesNestedComputedRegression: a computed attribute inside the items of a list, which the config
// leaves null while the plan carries the computed value, is NOT an ignored attribute (the case fixed by commit
// 7471de73). The payload must be identical to the one built when the plan equals the config.
func TestUpdateIgnoredAttributesNestedComputedRegression(t *testing.T) {
	readOnlyIDProperty := newStringSchemaDefinitionProperty("id", "", false, true, false, false, false, false, true, false, "id")
	r, _ := testCreateResourceFactoryWithID(t, readOnlyIDProperty, ignoreStringProperty, ignoreListOfObjectsProperty)
	prior := map[string]string{"id": "id", "string_property": "a", "items.#": "1", "items.0.field": "a", "items.0.computed_field": "computedByAPI"}
	ty := testImpliedType(t, readOnlyIDProperty, ignoreStringProperty, ignoreListOfObjectsProperty)
	itemType := ty.AttributeType("items").ElementType()
	config := testObjectValue(ty, map[string]cty.Value{
		"string_property": cty.StringVal("a"),
		"items":           cty.ListVal([]cty.Value{testObjectValue(itemType, map[string]cty.Value{"field": cty.StringVal("a")})}),
	})
	planWithComputed := testObjectValue(ty, map[string]cty.Value{
		"string_property": cty.StringVal("a"),
		"items":           cty.ListVal([]cty.Value{testObjectValue(itemType, map[string]cty.Value{"field": cty.StringVal("a"), "computed_field": cty.StringVal("computedByAPI")})}),
	})
	remote := func() map[string]interface{} {
		return map[string]interface{}{"id": "id", "string_property": "a", "items": []interface{}{map[string]interface{}{"field": "a", "computed_field": "computedByAPI"}}}
	}
	payloadFor := func(t *testing.T, plan cty.Value) interface{} {
		client := &clientOpenAPIStub{responsePayload: remote()}
		res, err := r.createTerraformResource()
		assert.NoError(t, err)
		data := res.Data(&terraform.InstanceState{ID: "id", Attributes: prior, RawConfig: config, RawPlan: plan})
		assert.NoError(t, r.update(data, client))
		return client.putPayloadReceived
	}

	withComputed := payloadFor(t, planWithComputed)
	withoutComputed := payloadFor(t, config)
	assert.Equal(t, withoutComputed, withComputed, "the computed attribute must not be treated as ignored")
}

// TestUpdateWithoutIgnoredAttributesKeepsPayload (FR-007): when the plan equals the configuration for every property, which
// is always the case when ignore_changes is not used, the payload sent is exactly what the config based payload builder
// produces, i.e. what the provider sent before INS-45117
func TestUpdateWithoutIgnoredAttributesKeepsPayload(t *testing.T) {
	readOnlyIDProperty := newStringSchemaDefinitionProperty("id", "", false, true, false, false, false, false, true, false, "id")
	str := cty.StringVal
	flatProperties := []*SpecSchemaDefinitionProperty{readOnlyIDProperty, ignoreStringProperty, ignoreIntProperty, ignoreOptionalProperty, ignoreListOfObjectsProperty, ignoreListOfStringsProperty}
	objectProperties := []*SpecSchemaDefinitionProperty{readOnlyIDProperty, ignoreStringProperty, ignoreIntProperty, ignoreObjectProperty}
	flatType := testImpliedType(t, flatProperties...)
	objectType := testImpliedType(t, objectProperties...)
	itemType := flatType.AttributeType("items").ElementType()
	settingsType := objectType.AttributeType("settings").ElementType()

	fixtures := []struct {
		name       string
		properties []*SpecSchemaDefinitionProperty
		attributes map[string]string // the prior state, the immutable fields check reads it
		config     cty.Value
	}{
		{"only required properties", flatProperties, map[string]string{"id": "id"},
			testObjectValue(flatType, map[string]cty.Value{"string_property": str("a"), "int_property": cty.NumberIntVal(1)})},
		{"optional property set", flatProperties, map[string]string{"id": "id"},
			testObjectValue(flatType, map[string]cty.Value{"string_property": str("a"), "int_property": cty.NumberIntVal(1), "optional_property": str("o")})},
		{"nested object", objectProperties, map[string]string{"id": "id", "settings.#": "1", "settings.0.field": "f", "settings.0.other": "o"},
			testObjectValue(objectType, map[string]cty.Value{"string_property": str("a"), "int_property": cty.NumberIntVal(1),
				"settings": cty.ListVal([]cty.Value{testObjectValue(settingsType, map[string]cty.Value{"field": str("f"), "other": str("o")})})})},
		{"lists", flatProperties, map[string]string{"id": "id"},
			testObjectValue(flatType, map[string]cty.Value{"string_property": str("a"), "int_property": cty.NumberIntVal(1),
				"items": cty.ListVal([]cty.Value{testObjectValue(itemType, map[string]cty.Value{"field": str("f")}), testObjectValue(itemType, map[string]cty.Value{"field": str("g")})}),
				"tags":  cty.ListVal([]cty.Value{str("x"), str("y")})})},
	}
	for _, fixture := range fixtures {
		fixture := fixture
		t.Run(fixture.name, func(t *testing.T) {
			r, _ := testCreateResourceFactoryWithID(t, readOnlyIDProperty, fixture.properties[1:]...)
			res, err := r.createTerraformResource()
			assert.NoError(t, err)
			data := res.Data(&terraform.InstanceState{ID: "id", Attributes: fixture.attributes, RawConfig: fixture.config, RawPlan: fixture.config})
			expected := r.createPayloadFromTerraformConfig(data) // the builder used before INS-45117
			client := &clientOpenAPIStub{responsePayload: map[string]interface{}{"id": "id"}}
			assert.NoError(t, r.update(data, client))
			assert.Equal(t, expected, client.putPayloadReceived)
			assert.Equal(t, 1, client.putCalls)
		})
	}
}

// TestUpdateIgnoredImmutableAttribute: an immutable attribute that is ignored does not abort the update and is sent with the
// API value (even when the state is stale), while a non ignored immutable attribute still aborts it
func TestUpdateIgnoredImmutableAttribute(t *testing.T) {
	readOnlyIDProperty := newStringSchemaDefinitionProperty("id", "", false, true, false, false, false, false, true, false, "id")
	r, _ := testCreateResourceFactoryWithID(t, readOnlyIDProperty, immutableProperty, ignoreIntProperty)
	immutableName := immutableProperty.Name

	t.Run("ignored immutable attribute whose config differs from the API: no abort, the API value is sent", func(t *testing.T) {
		client := &clientOpenAPIStub{responsePayload: map[string]interface{}{"id": "id", immutableName: "priorValue", "int_property": float64(10)}}
		attributes := map[string]string{"id": "id", immutableName: "priorValue", "int_property": "10"}
		config := map[string]interface{}{immutableName: "newValueFromHCL", "int_property": 11}
		plan := map[string]interface{}{immutableName: "priorValue", "int_property": 11}
		assert.NoError(t, applyUpdateWithRaw(t, r, "id", attributes, config, plan, client))
		payload, ok := client.putPayloadReceived.(map[string]interface{})
		if !assert.True(t, ok, "expected a PUT payload but got %v", client.putPayloadReceived) {
			return
		}
		assert.Equal(t, "priorValue", payload[immutableName])
		assert.Equal(t, 11, payload["int_property"])
	})
	t.Run("ignored immutable attribute with a stale state (-refresh=false): no abort, the current API value is sent", func(t *testing.T) {
		client := &clientOpenAPIStub{responsePayload: map[string]interface{}{"id": "id", immutableName: "consoleValue", "int_property": float64(10)}}
		attributes := map[string]string{"id": "id", immutableName: "priorValue", "int_property": "10"}
		config := map[string]interface{}{immutableName: "newValueFromHCL", "int_property": 11}
		plan := map[string]interface{}{immutableName: "priorValue", "int_property": 11}
		assert.NoError(t, applyUpdateWithRaw(t, r, "id", attributes, config, plan, client))
		payload, ok := client.putPayloadReceived.(map[string]interface{})
		if !assert.True(t, ok, "expected a PUT payload but got %v", client.putPayloadReceived) {
			return
		}
		assert.Equal(t, "consoleValue", payload[immutableName])
	})
	t.Run("a non ignored immutable attribute that changes still aborts the update before the PUT", func(t *testing.T) {
		client := &clientOpenAPIStub{responsePayload: map[string]interface{}{"id": "id", immutableName: "oldValue", "int_property": float64(10)}}
		attributes := map[string]string{"id": "id", immutableName: "newValueFromHCL", "int_property": "11"}
		config := map[string]interface{}{immutableName: "newValueFromHCL", "int_property": 11}
		err := applyUpdateWithRaw(t, r, "id", attributes, config, config, client)
		if assert.Error(t, err) {
			assert.Contains(t, err.Error(), "validation for immutable properties failed")
			assert.Contains(t, err.Error(), immutableName)
		}
		assert.Equal(t, 0, client.putCalls, "no PUT must be sent when an immutable attribute changes")
	})
}

// TestUpdateErrorsUnrelatedToIgnoredAttributesAreSurfaced (FR-009): errors from the API are returned as they are, also when
// the update contains ignored attributes
func TestUpdateErrorsUnrelatedToIgnoredAttributesAreSurfaced(t *testing.T) {
	readOnlyIDProperty := newStringSchemaDefinitionProperty("id", "", false, true, false, false, false, false, true, false, "id")
	r, _ := testCreateResourceFactoryWithID(t, readOnlyIDProperty, ignoreStringProperty, ignoreIntProperty)
	attributes := map[string]string{"id": "id", "string_property": "priorValue", "int_property": "10"}
	config := map[string]interface{}{"string_property": "newValueFromHCL", "int_property": 11}
	plan := map[string]interface{}{"string_property": "priorValue", "int_property": 11}
	remote := func() map[string]interface{} {
		return map[string]interface{}{"id": "id", "string_property": "priorValue", "int_property": float64(10)}
	}

	t.Run("the error returned by the client is returned unchanged", func(t *testing.T) {
		client := &clientOpenAPIStub{responsePayload: remote(), funcPut: func() (*http.Response, error) {
			return nil, errors.New("connection reset by peer")
		}}
		err := applyUpdateWithRaw(t, r, "id", attributes, config, plan, client)
		assert.EqualError(t, err, "connection reset by peer")
	})
	t.Run("a rejection from the API keeps the status code and the API message", func(t *testing.T) {
		client := &clientOpenAPIStub{responsePayload: remote(), funcPut: func() (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusBadRequest, Body: ioutil.NopCloser(strings.NewReader("node count must be a multiple of 3"))}, nil
		}}
		err := applyUpdateWithRaw(t, r, "id", attributes, config, plan, client)
		if assert.Error(t, err) {
			assert.Contains(t, err.Error(), "400")
			assert.Contains(t, err.Error(), "node count must be a multiple of 3")
		}
	})
}

// TestUpdateIgnoredAttributesInOrderInsensitiveLists (FR-005, US2/AC2, FR-004): an ignored attribute of an item of an order
// insensitive list (data_centre[0].tag[0].value, the Kafka case) keeps the API's current list, while a changed sibling of
// the outer item (node_size) is still sent, even when the API returns the outer items in another order.
func TestUpdateIgnoredAttributesInOrderInsensitiveLists(t *testing.T) {
	readOnlyIDProperty := newStringSchemaDefinitionProperty("id", "", false, true, false, false, false, false, true, false, "id")
	r, _ := testCreateResourceFactoryWithID(t, readOnlyIDProperty, ignoreStringProperty, ignoreOuterUnorderedProperty)
	prior := map[string]string{"id": "id", "string_property": "a"}
	tag := func(key, value string) map[string]interface{} {
		return map[string]interface{}{"key": key, "value": value}
	}
	putPayload := func(t *testing.T, c *clientOpenAPIStub) map[string]interface{} {
		payload, ok := c.putPayloadReceived.(map[string]interface{})
		if !assert.True(t, ok, "expected the PUT payload to be a map but got %v", c.putPayloadReceived) {
			t.FailNow()
		}
		return payload
	}
	item := func(t *testing.T, payload map[string]interface{}, index int) map[string]interface{} {
		return payload["data_centre"].([]interface{})[index].(map[string]interface{})
	}

	config := map[string]interface{}{"string_property": "a", "data_centre": []interface{}{
		map[string]interface{}{"name": "dc1", "node_size": "large", "tag": []interface{}{tag("age", "fromHCL"), tag("color", "purpose")}},
		map[string]interface{}{"name": "dc2", "node_size": "small", "tag": []interface{}{tag("x", "1")}},
	}}
	// ignore_changes kept the prior tag value of dc1 in the plan, node_size large is the legitimate change
	plan := map[string]interface{}{"string_property": "a", "data_centre": []interface{}{
		map[string]interface{}{"name": "dc1", "node_size": "large", "tag": []interface{}{tag("age", "prior"), tag("color", "purpose")}},
		map[string]interface{}{"name": "dc2", "node_size": "small", "tag": []interface{}{tag("x", "1")}},
	}}

	t.Run("the changed sibling is sent and the ignored tag list keeps the API value, with the API returning the outer items in another order", func(t *testing.T) {
		client := &clientOpenAPIStub{responsePayload: map[string]interface{}{"id": "id", "string_property": "a", "data_centre": []interface{}{
			map[string]interface{}{"name": "dc2", "nodeSize": "small", "tag": []interface{}{tag("x", "1")}},
			map[string]interface{}{"name": "dc1", "nodeSize": "xlarge", "tag": []interface{}{tag("age", "console"), tag("color", "purpose")}},
		}}}
		assert.NoError(t, applyUpdateWithRaw(t, r, "id", prior, config, plan, client))
		payload := putPayload(t, client)
		assert.Equal(t, []interface{}{tag("age", "console"), tag("color", "purpose")}, item(t, payload, 0)["tag"], "the tag list of dc1 comes from the matching remote item")
		assert.Equal(t, []interface{}{tag("x", "1")}, item(t, payload, 1)["tag"], "dc2 is untouched")
		assert.Equal(t, 1, client.getCalls)
		assert.Equal(t, 1, client.putCalls)
	})
	t.Run("only the ignored tag value keeps the API value: the other tag change and node_size are sent (FR-005, FR-004)", func(t *testing.T) {
		itemConfig := map[string]interface{}{"string_property": "a", "data_centre": []interface{}{
			map[string]interface{}{"name": "dc1", "node_size": "large", "tag": []interface{}{tag("age", "fromHCL"), tag("color", "changed")}},
		}}
		itemPlan := map[string]interface{}{"string_property": "a", "data_centre": []interface{}{
			map[string]interface{}{"name": "dc1", "node_size": "large", "tag": []interface{}{tag("age", "prior"), tag("color", "changed")}},
		}}
		client := &clientOpenAPIStub{responsePayload: map[string]interface{}{"id": "id", "string_property": "a", "data_centre": []interface{}{
			map[string]interface{}{"name": "dc1", "nodeSize": "small", "tag": []interface{}{tag("color", "purpose"), tag("age", "console")}},
		}}}
		assert.NoError(t, applyUpdateWithRaw(t, r, "id", prior, itemConfig, itemPlan, client))
		payload := putPayload(t, client)
		assert.Equal(t, "large", item(t, payload, 0)["nodeSize"])
		assert.Equal(t, []interface{}{tag("age", "console"), tag("color", "changed")}, item(t, payload, 0)["tag"])
	})
	t.Run("a reorder alone sends the configured lists untouched", func(t *testing.T) {
		reordered := map[string]interface{}{"string_property": "a", "data_centre": []interface{}{
			plan["data_centre"].([]interface{})[1], plan["data_centre"].([]interface{})[0],
		}}
		client := &clientOpenAPIStub{responsePayload: map[string]interface{}{"id": "id", "string_property": "a", "data_centre": []interface{}{
			map[string]interface{}{"name": "dc1", "nodeSize": "large", "tag": []interface{}{tag("age", "console")}},
		}}}
		assert.NoError(t, applyUpdateWithRaw(t, r, "id", prior, reordered, plan, client))
		assert.Equal(t, []interface{}{tag("x", "1")}, item(t, putPayload(t, client), 0)["tag"])
	})
}

// TestUpdateIgnoredAttributesMultipleDataCentres covers INS-45117 FR-012 and FR-013 through update().
func TestUpdateIgnoredAttributesMultipleDataCentres(t *testing.T) {
	readOnlyIDProperty := newStringSchemaDefinitionProperty("id", "", false, true, false, false, false, false, true, false, "id")
	r, _ := testCreateResourceFactoryWithID(t, readOnlyIDProperty, ignoreStringProperty, ignoreOuterUnorderedProperty)
	prior := map[string]string{"id": "id", "string_property": "a"}
	tag := func(key, value string) map[string]interface{} {
		return map[string]interface{}{"key": key, "value": value}
	}
	dc := func(name, nodeSize string, tags ...map[string]interface{}) map[string]interface{} {
		list := []interface{}{}
		for _, tg := range tags {
			list = append(list, tg)
		}
		return map[string]interface{}{"name": name, "node_size": nodeSize, "tag": list}
	}
	remoteDC := func(name, nodeSize string, tags ...map[string]interface{}) map[string]interface{} {
		list := []interface{}{}
		for _, tg := range tags {
			list = append(list, tg)
		}
		return map[string]interface{}{"name": name, "nodeSize": nodeSize, "tag": list}
	}
	resource := func(items ...map[string]interface{}) map[string]interface{} {
		list := []interface{}{}
		for _, i := range items {
			list = append(list, i)
		}
		return map[string]interface{}{"string_property": "a", "data_centre": list}
	}
	remote := func(items ...map[string]interface{}) map[string]interface{} {
		list := []interface{}{}
		for _, i := range items {
			list = append(list, i)
		}
		return map[string]interface{}{"id": "id", "string_property": "a", "data_centre": list}
	}
	putItems := func(t *testing.T, c *clientOpenAPIStub) []interface{} {
		payload, ok := c.putPayloadReceived.(map[string]interface{})
		if !assert.True(t, ok, "expected the PUT payload to be a map but got %v", c.putPayloadReceived) {
			t.FailNow()
		}
		return payload["data_centre"].([]interface{})
	}
	asMap := func(i interface{}) map[string]interface{} { return i.(map[string]interface{}) }

	t.Run("dc2 is ignored and drifted, dc1 changes: dc1 sends the new size and dc2 the API size (FR-012)", func(t *testing.T) {
		config := resource(dc("dc1", "newSize", tag("a", "1")), dc("dc2", "fromHCL", tag("b", "2")))
		plan := resource(dc("dc1", "oldSize", tag("a", "1")), dc("dc2", "prior", tag("b", "2")))
		client := &clientOpenAPIStub{responsePayload: remote(remoteDC("dc1", "oldSize", tag("a", "1")), remoteDC("dc2", "console", tag("b", "2")))}
		plan["data_centre"].([]interface{})[0].(map[string]interface{})["node_size"] = "newSize" // dc1 is not ignored: the plan holds the new value
		assert.NoError(t, applyUpdateWithRaw(t, r, "id", prior, config, plan, client))
		items := putItems(t, client)
		assert.Equal(t, "newSize", asMap(items[0])["nodeSize"])
		assert.Equal(t, "console", asMap(items[1])["nodeSize"])
		assert.Equal(t, 1, client.putCalls)
	})
	t.Run("both node_size are ignored: each keeps its own API value and a tag change on dc1 is still sent (FR-013)", func(t *testing.T) {
		config := resource(dc("dc1", "fromHCL1", tag("a", "changed")), dc("dc2", "fromHCL2", tag("b", "2")))
		plan := resource(dc("dc1", "prior1", tag("a", "changed")), dc("dc2", "prior2", tag("b", "2")))
		client := &clientOpenAPIStub{responsePayload: remote(remoteDC("dc2", "console2", tag("b", "2")), remoteDC("dc1", "console1", tag("a", "old")))}
		assert.NoError(t, applyUpdateWithRaw(t, r, "id", prior, config, plan, client))
		items := putItems(t, client)
		assert.Equal(t, "console1", asMap(items[0])["nodeSize"])
		assert.Equal(t, []interface{}{tag("a", "changed")}, asMap(items[0])["tag"])
		assert.Equal(t, "console2", asMap(items[1])["nodeSize"])
	})
	t.Run("dc2 cannot be paired: the API's whole data_centre list is sent (fallback, FR-013)", func(t *testing.T) {
		config := resource(dc("dc1", "fromHCL1", tag("a", "1")), dc("renamed", "fromHCL2", tag("b", "2")))
		plan := resource(dc("dc1", "prior1", tag("a", "1")), dc("dc2", "prior2", tag("b", "2")))
		client := &clientOpenAPIStub{responsePayload: remote(remoteDC("dc1", "console1", tag("a", "1")), remoteDC("dc2", "console2", tag("b", "2")))}
		assert.NoError(t, applyUpdateWithRaw(t, r, "id", prior, config, plan, client))
		items := putItems(t, client)
		assert.Len(t, items, 2)
		assert.Equal(t, "dc2", asMap(items[1])["name"])
		assert.Equal(t, "console2", asMap(items[1])["nodeSize"])
	})
}

// TestUpdateOmittedAttributeWithDefault covers INS-45117 FR-014: an attribute that has a default value and is removed from
// the configuration is sent with the planned default, not with the value the API currently holds.
func TestUpdateOmittedAttributeWithDefault(t *testing.T) {
	readOnlyIDProperty := newStringSchemaDefinitionProperty("id", "", false, true, false, false, false, false, true, false, "id")
	r, _ := testCreateResourceFactoryWithID(t, readOnlyIDProperty, ignoreStringProperty, ignoreDefaultTierProperty, ignoreOptionalProperty)
	prior := map[string]string{"id": "id", "string_property": "a", "tier": "premium", "optional_property": "o"}
	putPayload := func(t *testing.T, c *clientOpenAPIStub) map[string]interface{} {
		payload, ok := c.putPayloadReceived.(map[string]interface{})
		if !assert.True(t, ok, "expected the PUT payload to be a map but got %v", c.putPayloadReceived) {
			t.FailNow()
		}
		return payload
	}

	t.Run("tier removed from the configuration while the API holds another value: the default is sent, the label change too (FR-014)", func(t *testing.T) {
		client := &clientOpenAPIStub{responsePayload: map[string]interface{}{"id": "id", "string_property": "a", "tier": "gold", "optional_property": "o"}}
		config := map[string]interface{}{"string_property": "b", "optional_property": "o"}
		plan := map[string]interface{}{"string_property": "b", "tier": "standard", "optional_property": "o"}
		assert.NoError(t, applyUpdateWithRaw(t, r, "id", prior, config, plan, client))
		payload := putPayload(t, client)
		assert.Equal(t, "standard", payload["tier"], "the user's removal is not undone with the API value")
		assert.Equal(t, "b", payload["string_property"])
		assert.Equal(t, 1, client.getCalls)
		assert.Equal(t, 1, client.putCalls)
	})
	t.Run("control: an attribute without a default omitted from the configuration still keeps the API value (FR-011)", func(t *testing.T) {
		client := &clientOpenAPIStub{responsePayload: map[string]interface{}{"id": "id", "string_property": "a", "tier": "premium", "optional_property": "console"}}
		config := map[string]interface{}{"string_property": "b", "tier": "premium"}
		plan := map[string]interface{}{"string_property": "b", "tier": "premium", "optional_property": "o"}
		assert.NoError(t, applyUpdateWithRaw(t, r, "id", prior, config, plan, client))
		assert.Equal(t, "console", putPayload(t, client)["optional_property"])
		assert.Equal(t, 1, client.getCalls)
		assert.Equal(t, 1, client.putCalls)
	})
}

// TestCreatePayloadFromTerraformConfigDefaultedAttributes covers INS-45117 FR-014: an attribute that has a default value and
// is null in the configuration is sent with the value the plan shows (the default), at the top level and inside list items.
// Everything else in the payload is built exactly as before.
func TestCreatePayloadFromTerraformConfigDefaultedAttributes(t *testing.T) {
	readOnlyIDProperty := newStringSchemaDefinitionProperty("id", "", false, true, false, false, false, false, true, false, "id")
	r, _ := testCreateResourceFactoryWithID(t, readOnlyIDProperty, ignoreStringProperty, ignoreDefaultTierProperty, ignoreOptionalProperty, ignoreDefaultedItemsProperty)
	attributes := map[string]string{"id": "id", "string_property": "a"}
	plan := func(extra map[string]interface{}) map[string]interface{} {
		result := map[string]interface{}{"string_property": "a"}
		for k, v := range extra {
			result[k] = v
		}
		return result
	}
	payload := func(config, plan map[string]interface{}) map[string]interface{} {
		return r.createPayloadFromTerraformConfig(newResourceDataWithRaw(t, r, "id", attributes, config, plan))
	}
	item := func(name string, level interface{}) map[string]interface{} {
		result := map[string]interface{}{"name": name}
		if level != nil {
			result["level"] = level
		}
		return result
	}

	t.Run("top level attribute with a default, null in the configuration: the default from the plan is sent", func(t *testing.T) {
		result := payload(map[string]interface{}{"string_property": "a"}, plan(map[string]interface{}{"tier": "standard"}))
		assert.Equal(t, "standard", result["tier"])
	})
	t.Run("attribute with a default inside the items of a list, null in the configuration: the default from the plan is sent", func(t *testing.T) {
		config := map[string]interface{}{"string_property": "a", "plans": []interface{}{item("p1", nil), item("p2", "premium")}}
		result := payload(config, plan(map[string]interface{}{"plans": []interface{}{item("p1", "basic"), item("p2", "premium")}}))
		plans := result["plans"].([]interface{})
		assert.Equal(t, "basic", plans[0].(map[string]interface{})["level"])
		assert.Equal(t, "premium", plans[1].(map[string]interface{})["level"], "a configured value is kept")
	})
	t.Run("configured value is kept as written", func(t *testing.T) {
		result := payload(map[string]interface{}{"string_property": "a", "tier": "premium"}, plan(map[string]interface{}{"tier": "premium"}))
		assert.Equal(t, "premium", result["tier"])
	})
	t.Run("attribute without a default, null in the configuration: the payload is built as before (zero value)", func(t *testing.T) {
		result := payload(map[string]interface{}{"string_property": "a"}, plan(map[string]interface{}{"optional_property": "fromPlan"}))
		assert.Equal(t, "", result["optional_property"])
	})
	t.Run("attribute with a default, null in the configuration and no value in the plan: the payload is built as before", func(t *testing.T) {
		result := payload(map[string]interface{}{"string_property": "a"}, plan(nil))
		assert.Equal(t, "", result["tier"])
	})
	t.Run("the create payload is not touched: it comes from the state and already carries the default", func(t *testing.T) {
		data := newResourceDataWithRaw(t, r, "id", map[string]string{"id": "id", "string_property": "a", "tier": "standard"}, map[string]interface{}{"string_property": "a"}, plan(nil))
		assert.Equal(t, "standard", r.createPayloadFromLocalStateData(data)["tier"])
	})
}

// TestUpdateOmittedComputedAttributes covers INS-45117 FR-015 through update(): an attribute computed by the API that is
// missing from the configuration is sent with the value the API currently holds, never with an empty or zero value.
func TestUpdateOmittedComputedAttributes(t *testing.T) {
	readOnlyIDProperty := newStringSchemaDefinitionProperty("id", "", false, true, false, false, false, false, true, false, "id")
	r, _ := testCreateResourceFactoryWithID(t, readOnlyIDProperty, ignoreStringProperty, omittedTieredStorageProperty, omittedTagManagementProperty)
	prior := map[string]string{"id": "id", "string_property": "a", "tiered_storage": "true", "tag_management_enabled": "true"}
	putPayload := func(t *testing.T, c *clientOpenAPIStub) map[string]interface{} {
		payload, ok := c.putPayloadReceived.(map[string]interface{})
		if !assert.True(t, ok, "expected the PUT payload to be a map but got %v", c.putPayloadReceived) {
			t.FailNow()
		}
		return payload
	}
	newClient := func(remote map[string]interface{}) *clientOpenAPIStub {
		remote["id"] = "id"
		return &clientOpenAPIStub{responsePayload: remote}
	}

	t.Run("both attributes omitted, the plan holds the prior values: the API values are sent, not false (the DoorDash case)", func(t *testing.T) {
		client := newClient(map[string]interface{}{"string_property": "a", "tieredStorage": true, "tagManagementEnabled": true})
		config := map[string]interface{}{"string_property": "b"}
		plan := map[string]interface{}{"string_property": "b", "tiered_storage": true, "tag_management_enabled": true}
		assert.NoError(t, applyUpdateWithRaw(t, r, "id", prior, config, plan, client))
		payload := putPayload(t, client)
		assert.Equal(t, true, payload["tieredStorage"])
		assert.Equal(t, true, payload["tagManagementEnabled"])
		assert.Equal(t, "b", payload["string_property"], "the changed attribute is still sent")
		assert.Equal(t, 1, client.getCalls)
		assert.Equal(t, 1, client.putCalls)
	})
	t.Run("stale state, as with -refresh=false: the value the API holds now is sent (FR-010)", func(t *testing.T) {
		client := newClient(map[string]interface{}{"string_property": "a", "tieredStorage": true, "tagManagementEnabled": true})
		config := map[string]interface{}{"string_property": "b"}
		plan := map[string]interface{}{"string_property": "b", "tiered_storage": false, "tag_management_enabled": false}
		assert.NoError(t, applyUpdateWithRaw(t, r, "id", prior, config, plan, client))
		payload := putPayload(t, client)
		assert.Equal(t, true, payload["tieredStorage"])
		assert.Equal(t, true, payload["tagManagementEnabled"])
	})
	t.Run("an attribute set explicitly to false in the configuration is sent as configured", func(t *testing.T) {
		client := newClient(map[string]interface{}{"string_property": "a", "tieredStorage": true, "tagManagementEnabled": true})
		config := map[string]interface{}{"string_property": "b", "tiered_storage": false}
		plan := map[string]interface{}{"string_property": "b", "tiered_storage": false, "tag_management_enabled": true}
		assert.NoError(t, applyUpdateWithRaw(t, r, "id", prior, config, plan, client))
		payload := putPayload(t, client)
		assert.Equal(t, false, payload["tieredStorage"])
		assert.Equal(t, true, payload["tagManagementEnabled"])
	})
	t.Run("the API returns no value for the attribute: the plan value is sent, not a zero value", func(t *testing.T) {
		client := newClient(map[string]interface{}{"string_property": "a"})
		config := map[string]interface{}{"string_property": "b"}
		plan := map[string]interface{}{"string_property": "b", "tiered_storage": true, "tag_management_enabled": true}
		assert.NoError(t, applyUpdateWithRaw(t, r, "id", prior, config, plan, client))
		payload := putPayload(t, client)
		assert.Equal(t, true, payload["tieredStorage"])
		assert.Equal(t, true, payload["tagManagementEnabled"])
	})
}

// TestUpdateIgnoredAttributesNotHeldByTheAPI covers INS-45117 FR-016 through update(): an ignored attribute that the API does
// not currently hold is left out of the request, the configured value is never sent.
func TestUpdateIgnoredAttributesNotHeldByTheAPI(t *testing.T) {
	readOnlyIDProperty := newStringSchemaDefinitionProperty("id", "", false, true, false, false, false, false, true, false, "id")
	r, _ := testCreateResourceFactoryWithID(t, readOnlyIDProperty, ignoreStringProperty, ignoreOptionalProperty)
	prior := map[string]string{"id": "id", "string_property": "a"}
	putPayload := func(t *testing.T, c *clientOpenAPIStub) map[string]interface{} {
		payload, ok := c.putPayloadReceived.(map[string]interface{})
		if !assert.True(t, ok, "expected the PUT payload to be a map but got %v", c.putPayloadReceived) {
			t.FailNow()
		}
		return payload
	}
	newClient := func(remote map[string]interface{}) *clientOpenAPIStub {
		remote["id"] = "id"
		return &clientOpenAPIStub{responsePayload: remote}
	}

	t.Run("the API holds no value (null): the configured value is not sent, the changed attribute is (FR-016)", func(t *testing.T) {
		client := newClient(map[string]interface{}{"string_property": "a", "optional_property": nil})
		config := map[string]interface{}{"string_property": "b", "optional_property": "foo"}
		plan := map[string]interface{}{"string_property": "b"} // Terraform kept the prior null for the ignored attribute
		assert.NoError(t, applyUpdateWithRaw(t, r, "id", prior, config, plan, client))
		payload := putPayload(t, client)
		assert.NotContains(t, payload, "optional_property", "neither the configured value nor an empty value is sent")
		assert.Equal(t, "b", payload["string_property"])
		assert.Equal(t, 1, client.getCalls)
		assert.Equal(t, 1, client.putCalls)
	})
	t.Run("the API object has no such key: the configured value is not sent", func(t *testing.T) {
		client := newClient(map[string]interface{}{"string_property": "a"})
		config := map[string]interface{}{"string_property": "b", "optional_property": "foo"}
		plan := map[string]interface{}{"string_property": "b"}
		assert.NoError(t, applyUpdateWithRaw(t, r, "id", prior, config, plan, client))
		assert.NotContains(t, putPayload(t, client), "optional_property")
	})
	t.Run("the API holds an empty string: it is a value and is sent, not the configured value", func(t *testing.T) {
		client := newClient(map[string]interface{}{"string_property": "a", "optional_property": ""})
		config := map[string]interface{}{"string_property": "b", "optional_property": "foo"}
		plan := map[string]interface{}{"string_property": "b", "optional_property": ""}
		assert.NoError(t, applyUpdateWithRaw(t, r, "id", prior, config, plan, client))
		assert.Equal(t, "", putPayload(t, client)["optional_property"])
	})
	t.Run("stale state and the API now holds a value: the API value is sent (FR-010)", func(t *testing.T) {
		client := newClient(map[string]interface{}{"string_property": "a", "optional_property": "console"})
		config := map[string]interface{}{"string_property": "b", "optional_property": "foo"}
		plan := map[string]interface{}{"string_property": "b"}
		assert.NoError(t, applyUpdateWithRaw(t, r, "id", prior, config, plan, client))
		assert.Equal(t, "console", putPayload(t, client)["optional_property"])
	})
}

// TestUpdateOmittedComputedLists covers INS-45117 FR-017 and the single-item rule of FR-015 through update(): an omitted
// computed list is sent with the API's current list, or left out when the API holds none, never as []; the computed attribute
// inside the single item of data_centre (maxItems 1) is sent with the API's value.
func TestUpdateOmittedComputedLists(t *testing.T) {
	readOnlyIDProperty := newStringSchemaDefinitionProperty("id", "", false, true, false, false, false, false, true, false, "id")
	r, _ := testCreateResourceFactoryWithID(t, readOnlyIDProperty, ignoreStringProperty, computedListTwoFactorDeleteProperty, computedListTieredStorageProperty, computedListSingleItemDataCentreProperty)
	prior := map[string]string{
		"id": "id", "string_property": "a",
		"data_centre.#": "1", "data_centre.0.name": "dc1", "data_centre.0.tag_management_enabled": "true", "data_centre.0.aws_settings.#": "0",
		"two_factor_delete.#": "1", "two_factor_delete.0.confirmation_email": "a@b.c",
		"tiered_storage.#": "1", "tiered_storage.0.bucket": "b1",
	}
	twoFactor := []interface{}{map[string]interface{}{"confirmationEmail": "a@b.c"}}
	tiered := []interface{}{map[string]interface{}{"bucket": "b1"}}
	remoteWith := func() map[string]interface{} {
		return map[string]interface{}{"id": "id", "string_property": "a",
			"dataCentres":     []interface{}{map[string]interface{}{"name": "dc1", "tagManagementEnabled": true}},
			"twoFactorDelete": twoFactor, "tieredStorage": tiered}
	}
	configOmitting := map[string]interface{}{"string_property": "b", "data_centre": []interface{}{map[string]interface{}{"name": "dc1"}}}
	planKeepingPrior := map[string]interface{}{"string_property": "b",
		"data_centre":       []interface{}{map[string]interface{}{"name": "dc1", "tag_management_enabled": true}},
		"two_factor_delete": []interface{}{map[string]interface{}{"confirmation_email": "a@b.c"}},
		"tiered_storage":    []interface{}{map[string]interface{}{"bucket": "b1"}}}
	putPayload := func(t *testing.T, c *clientOpenAPIStub) map[string]interface{} {
		payload, ok := c.putPayloadReceived.(map[string]interface{})
		if !assert.True(t, ok, "expected the PUT payload to be a map but got %v", c.putPayloadReceived) {
			t.FailNow()
		}
		return payload
	}

	t.Run("lists omitted and held by the API: the API lists and the item attribute are sent, not [] and not false (the DoorDash case)", func(t *testing.T) {
		client := &clientOpenAPIStub{responsePayload: remoteWith()}
		assert.NoError(t, applyUpdateWithRaw(t, r, "id", prior, configOmitting, planKeepingPrior, client))
		payload := putPayload(t, client)
		assert.Equal(t, twoFactor, payload["twoFactorDelete"])
		assert.Equal(t, tiered, payload["tieredStorage"])
		item := payload["dataCentres"].([]interface{})[0].(map[string]interface{})
		assert.Equal(t, true, item["tagManagementEnabled"])
		assert.Equal(t, "dc1", item["name"])
		assert.Equal(t, "b", payload["string_property"], "the changed attribute is still sent")
		assert.Equal(t, 1, client.getCalls)
		assert.Equal(t, 1, client.putCalls)
	})
	t.Run("the API holds no list (absent, null or empty): the keys are left out, never []", func(t *testing.T) {
		for name, holds := range map[string]interface{}{"absent": "absent", "null": nil, "empty": []interface{}{}} {
			remote := remoteWith()
			if holds == "absent" {
				delete(remote, "twoFactorDelete")
				delete(remote, "tieredStorage")
			} else {
				remote["twoFactorDelete"], remote["tieredStorage"] = holds, holds
			}
			client := &clientOpenAPIStub{responsePayload: remote}
			assert.NoError(t, applyUpdateWithRaw(t, r, "id", prior, configOmitting, planKeepingPrior, client), name)
			payload := putPayload(t, client)
			assert.NotContains(t, payload, "twoFactorDelete", name)
			assert.NotContains(t, payload, "tieredStorage", name)
		}
	})
	t.Run("a list written in the configuration is sent as written", func(t *testing.T) {
		config := map[string]interface{}{"string_property": "b", "data_centre": []interface{}{map[string]interface{}{"name": "dc1"}},
			"two_factor_delete": []interface{}{map[string]interface{}{"confirmation_email": "new@b.c"}}}
		plan := map[string]interface{}{"string_property": "b",
			"data_centre":       []interface{}{map[string]interface{}{"name": "dc1", "tag_management_enabled": true}},
			"two_factor_delete": []interface{}{map[string]interface{}{"confirmation_email": "new@b.c"}},
			"tiered_storage":    []interface{}{map[string]interface{}{"bucket": "b1"}}}
		client := &clientOpenAPIStub{responsePayload: remoteWith()}
		assert.NoError(t, applyUpdateWithRaw(t, r, "id", prior, config, plan, client))
		payload := putPayload(t, client)
		assert.Equal(t, []interface{}{map[string]interface{}{"confirmationEmail": "new@b.c"}}, payload["twoFactorDelete"])
		assert.Equal(t, tiered, payload["tieredStorage"], "the other omitted list still takes the API list")
	})
	t.Run("stale state, as with -refresh=false: the list the API holds now is sent (FR-010)", func(t *testing.T) {
		plan := map[string]interface{}{"string_property": "b",
			"data_centre":       []interface{}{map[string]interface{}{"name": "dc1", "tag_management_enabled": false}},
			"two_factor_delete": []interface{}{map[string]interface{}{"confirmation_email": "old@b.c"}},
			"tiered_storage":    []interface{}{map[string]interface{}{"bucket": "old"}}}
		client := &clientOpenAPIStub{responsePayload: remoteWith()}
		assert.NoError(t, applyUpdateWithRaw(t, r, "id", prior, configOmitting, plan, client))
		payload := putPayload(t, client)
		assert.Equal(t, twoFactor, payload["twoFactorDelete"])
		assert.Equal(t, true, payload["dataCentres"].([]interface{})[0].(map[string]interface{})["tagManagementEnabled"])
	})
}

// TestUpdateOmittedComputedListInsideSingleItem covers INS-45117 FR-017 inside the single item of a list with maxItems 1 (the
// real data_centre of the Kafka cluster): an omitted computed list inside the item (aws_settings) is sent with the API's list
// when the API item holds it, and left out of the item when it does not, never as [].
func TestUpdateOmittedComputedListInsideSingleItem(t *testing.T) {
	readOnlyIDProperty := newStringSchemaDefinitionProperty("id", "", false, true, false, false, false, false, true, false, "id")
	r, _ := testCreateResourceFactoryWithID(t, readOnlyIDProperty, ignoreStringProperty, computedListSingleItemDataCentreProperty)
	prior := map[string]string{
		"id": "id", "string_property": "a",
		"data_centre.#": "1", "data_centre.0.name": "dc1", "data_centre.0.tag_management_enabled": "true",
		"data_centre.0.aws_settings.#": "1", "data_centre.0.aws_settings.0.vpc_id": "vpc-1",
	}
	awsFromAPI := []interface{}{map[string]interface{}{"vpcId": "vpc-1"}}
	config := map[string]interface{}{"string_property": "b", "data_centre": []interface{}{map[string]interface{}{"name": "dc1"}}}
	plan := map[string]interface{}{"string_property": "b", "data_centre": []interface{}{map[string]interface{}{
		"name": "dc1", "tag_management_enabled": true, "aws_settings": []interface{}{map[string]interface{}{"vpc_id": "vpc-1"}}}}}
	updateWith := func(t *testing.T, apiItem map[string]interface{}, configToUse, planToUse map[string]interface{}) map[string]interface{} {
		client := &clientOpenAPIStub{responsePayload: map[string]interface{}{"id": "id", "string_property": "a", "dataCentres": []interface{}{apiItem}}}
		assert.NoError(t, applyUpdateWithRaw(t, r, "id", prior, configToUse, planToUse, client))
		payload, ok := client.putPayloadReceived.(map[string]interface{})
		if !assert.True(t, ok, "expected the PUT payload to be a map but got %v", client.putPayloadReceived) {
			t.FailNow()
		}
		assert.Equal(t, 1, client.getCalls)
		assert.Equal(t, 1, client.putCalls)
		return payload["dataCentres"].([]interface{})[0].(map[string]interface{})
	}

	t.Run("the API item holds the list: it is sent inside the item, together with the scalar", func(t *testing.T) {
		item := updateWith(t, map[string]interface{}{"name": "dc1", "tagManagementEnabled": true, "awsSettings": awsFromAPI}, config, plan)
		assert.Equal(t, awsFromAPI, item["awsSettings"])
		assert.Equal(t, true, item["tagManagementEnabled"])
		assert.Equal(t, "dc1", item["name"])
	})
	t.Run("the API item holds no list (absent, null or empty): the key is left out of the item, never []", func(t *testing.T) {
		for name, holds := range map[string]interface{}{"absent": "absent", "null": nil, "empty": []interface{}{}} {
			apiItem := map[string]interface{}{"name": "dc1", "tagManagementEnabled": true}
			if holds != "absent" {
				apiItem["awsSettings"] = holds
			}
			item := updateWith(t, apiItem, config, plan)
			assert.NotContains(t, item, "awsSettings", name)
			assert.Equal(t, true, item["tagManagementEnabled"], name)
		}
	})
	t.Run("a list written in the configuration inside the item is sent as written", func(t *testing.T) {
		configWithList := map[string]interface{}{"string_property": "b", "data_centre": []interface{}{map[string]interface{}{
			"name": "dc1", "aws_settings": []interface{}{map[string]interface{}{"vpc_id": "vpc-9"}}}}}
		planWithList := map[string]interface{}{"string_property": "b", "data_centre": []interface{}{map[string]interface{}{
			"name": "dc1", "tag_management_enabled": true, "aws_settings": []interface{}{map[string]interface{}{"vpc_id": "vpc-9"}}}}}
		item := updateWith(t, map[string]interface{}{"name": "dc1", "tagManagementEnabled": true, "awsSettings": awsFromAPI}, configWithList, planWithList)
		assert.Equal(t, []interface{}{map[string]interface{}{"vpcId": "vpc-9"}}, item["awsSettings"])
	})
}
