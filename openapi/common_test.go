package openapi

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/dikhan/terraform-provider-openapi/v3/openapi/openapierr"
	"io/ioutil"
	"log"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-openapi/spec"
	"github.com/hashicorp/go-cty/cty"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	. "github.com/smartystreets/goconvey/convey"
	"github.com/stretchr/testify/assert"
)

func TestCRUDWithContext(t *testing.T) {
	Convey("Given a create function (which returns successfully), a create timeout and a resource name", t, func() {
		stubCreateFunction := func(data *schema.ResourceData, i interface{}) error {
			return nil // this means the function returned successfully
		}
		createTimeout := 1 * time.Second
		resourceName := "cdn_v1"
		Convey("When crudWithContext is called", func() {
			contextAwareFunc := crudWithContext(stubCreateFunction, schema.TimeoutCreate, resourceName)
			Convey("Then the returned function which is context aware should not timeout and return an empty diagnosis", func() {
				ctx := context.Background()
				ctx, cancel := context.WithTimeout(ctx, createTimeout)
				defer cancel()
				diagnosis := contextAwareFunc(ctx, &schema.ResourceData{}, nil)
				So(diagnosis, ShouldBeEmpty)
			})
		})
	})
	Convey("Given a create function (which returns an error), a create timeout and a resource name", t, func() {
		expectedError := "some error"
		stubCreateFunction := func(data *schema.ResourceData, i interface{}) error {
			return errors.New(expectedError)
		}
		createTimeout := 1 * time.Second
		resourceName := "cdn_v1"
		Convey("When crudWithContext is called", func() {
			contextAwareFunc := crudWithContext(stubCreateFunction, schema.TimeoutCreate, resourceName)
			Convey("Then the returned function which is context aware should not timeout and return the error from the create function", func() {
				ctx := context.Background()
				ctx, cancel := context.WithTimeout(ctx, createTimeout)
				defer cancel()
				diagnosis := contextAwareFunc(ctx, &schema.ResourceData{}, nil)
				So(diagnosis, ShouldNotBeEmpty)
				So(diagnosis[0].Summary, ShouldEqual, expectedError)
			})
		})
	})
	Convey("Given a create function (configured to timeout on purpose), a create timeout and a resource name", t, func() {
		stubCreateFunction := func(data *schema.ResourceData, i interface{}) error {
			time.Sleep(2 * time.Second)
			return nil
		}
		createTimeout := 1 * time.Second
		resourceName := "cdn_v1"
		Convey("When crudWithContext is called", func() {
			contextAwareFunc := crudWithContext(stubCreateFunction, schema.TimeoutCreate, resourceName)
			Convey("Then the returned function which is context aware should time out since the create operation takes longer than the context timeout", func() {
				ctx := context.Background()
				ctx, cancel := context.WithTimeout(ctx, createTimeout)
				defer cancel()
				diagnosis := contextAwareFunc(ctx, &schema.ResourceData{}, nil)
				So(diagnosis, ShouldNotBeEmpty)
				So(diagnosis[0].Summary, ShouldEqual, "context deadline exceeded: 'cdn_v1' create timeout is 20m0s") // the 20m0s is the default timeout if the openAPIResource is not configured with specific timeouts
			})
		})
	})
}

type faultyReader struct {
	err error
}

func (f faultyReader) Read(p []byte) (n int, err error) {
	return 0, f.err
}

func (f faultyReader) Close() error {
	return f.err
}

func TestCheckHTTPStatusCode(t *testing.T) {
	testCases := []struct {
		name             string
		inputResponse    *http.Response
		inputStatusCodes []int
		expectedError    error
	}{
		{
			name: "response containing a status codes that matches one of the expected response status codes",
			inputResponse: &http.Response{
				StatusCode: http.StatusOK,
			},
			inputStatusCodes: []int{http.StatusOK},
			expectedError:    nil,
		},
		{
			name: "reading the body response returns an error",
			inputResponse: &http.Response{
				Body:       &faultyReader{errors.New("error reading the body")},
				StatusCode: http.StatusInternalServerError,
			},
			inputStatusCodes: []int{http.StatusOK},
			expectedError:    errors.New("[resource='resourceName'] HTTP Response Status Code 500 - Error 'error reading the body' occurred while reading the response body"),
		},
		{
			name: "response that IS NOT expected",
			inputResponse: &http.Response{
				Body:       ioutil.NopCloser(strings.NewReader("some backend error")),
				StatusCode: http.StatusInternalServerError,
			},
			inputStatusCodes: []int{http.StatusOK},
			expectedError:    errors.New("[resource='resourceName'] HTTP Response Status Code 500 not matching expected one [200] (some backend error)"),
		},
		{
			name: "response known with code 401 Unauthorized",
			inputResponse: &http.Response{
				Body:       ioutil.NopCloser(strings.NewReader("unauthorized")),
				StatusCode: http.StatusUnauthorized,
			},
			inputStatusCodes: []int{http.StatusOK},
			expectedError:    errors.New("[resource='resourceName'] HTTP Response Status Code 401 - Unauthorized: API access is denied due to invalid credentials (unauthorized)"),
		},
		{
			name: "response known with code 404 Not Found",
			inputResponse: &http.Response{
				Body:       ioutil.NopCloser(strings.NewReader("item not found")),
				StatusCode: http.StatusNotFound,
			},
			inputStatusCodes: []int{http.StatusOK},
			expectedError:    &openapierr.NotFoundError{OriginalError: errors.New("HTTP Response Status Code 404 - Not Found. Could not find resource instance: item not found")},
		},
	}
	Convey("Given a specStubResource", t, func() {
		openAPIResource := &specStubResource{name: "resourceName"}
		for _, tc := range testCases {
			Convey(fmt.Sprintf("When checkHTTPStatusCode is called: %s", tc.name), func() {
				err := checkHTTPStatusCode(openAPIResource, tc.inputResponse, tc.inputStatusCodes)
				Convey("Then the error returned should be the expected one", func() {
					So(err, ShouldResemble, tc.expectedError)
				})
			})
		}
	})
}

func TestResponseContainsExpectedStatus(t *testing.T) {
	testCases := []struct {
		name                     string
		inputResponseStatusCodes []int
		inputResponseCode        int
		expectedResult           bool
	}{
		{
			name:                     "response code that exists in the given list of input status codes",
			inputResponseStatusCodes: []int{http.StatusCreated, http.StatusAccepted},
			inputResponseCode:        http.StatusCreated,
			expectedResult:           true,
		},
		{
			name:                     "response code that DOES NOT exists in the given list of input status codes",
			inputResponseStatusCodes: []int{http.StatusCreated, http.StatusAccepted},
			inputResponseCode:        http.StatusUnauthorized,
			expectedResult:           false,
		},
	}
	for _, tc := range testCases {
		Convey(fmt.Sprintf("When responseContainsExpectedStatus is called: %s", tc.name), t, func() {
			exists := responseContainsExpectedStatus(tc.inputResponseStatusCodes, tc.inputResponseCode)
			Convey("Then the result returned should be the expected one", func() {
				So(exists, ShouldEqual, tc.expectedResult)
			})
		})
	}
}

func TestGetParentIDsAndResourcePath(t *testing.T) {
	Convey("Given an nil openapi resource (internal getParentIDs call fails for some reason)", t, func() {
		Convey("When getParentIDsAndResourcePath is called", func() {
			parentIDs, resourcePath, err := getParentIDsAndResourcePath(nil, nil)
			Convey("Then the result returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "can't get parent ids from an empty SpecResource")
				So(parentIDs, ShouldBeEmpty)
				So(resourcePath, ShouldBeEmpty)
			})
		})
	})

	Convey("Given an empty openapi resource (internal getResourcePath() call fails for some reason)", t, func() {
		someFirewallProperty := newStringSchemaDefinitionPropertyWithDefaults("some_string_prop", "", true, false, "some value")
		parentProperty := newStringSchemaDefinitionPropertyWithDefaults("cdns_v1_id", "", true, false, "parentPropertyID")
		testSchema := newTestSchema(someFirewallProperty, parentProperty)
		resourceData := testSchema.getResourceData(t)

		openAPIResource := &specStubResource{
			funcGetResourcePath: func(parentIDs []string) (s string, e error) {
				return "", errors.New("getResourcePath() failed")
			}}

		Convey("When getParentIDsAndResourcePath is called", func() {
			parentIDs, resourcePath, err := getParentIDsAndResourcePath(openAPIResource, resourceData)
			Convey("Then the result returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "getResourcePath() failed")
				So(parentIDs, ShouldBeEmpty)
				So(resourcePath, ShouldBeEmpty)
			})
		})
	})

	Convey("Given a resource configured with a subresource", t, func() {
		someFirewallProperty := newStringSchemaDefinitionPropertyWithDefaults("some_string_prop", "", true, false, "some value")
		parentProperty := newStringSchemaDefinitionPropertyWithDefaults("cdns_v1_id", "", true, false, "parentPropertyID")

		// Pretending the data has already been populated with the parent property
		testSchema := newTestSchema(someFirewallProperty, parentProperty)
		resourceData := testSchema.getResourceData(t)

		openAPIResource := &SpecV2Resource{
			Path: "/v1/cdns/{id}/firewall",
			SchemaDefinition: spec.Schema{
				SchemaProps: spec.SchemaProps{
					Required: []string{"some_string_prop"},
					Properties: map[string]spec.Schema{
						"some_string_prop": {
							SchemaProps: spec.SchemaProps{
								Required: []string{},
							},
						},
					},
				},
			},
		}

		Convey("When getParentIDsAndResourcePath is called", func() {
			parentIDs, resourcePath, err := getParentIDsAndResourcePath(openAPIResource, resourceData)
			Convey("Then the result returned should be the expected one", func() {
				So(err, ShouldBeNil)
				So(len(parentIDs), ShouldEqual, 1)
				So(parentIDs[0], ShouldEqual, "parentPropertyID")
				So(resourcePath, ShouldEqual, "/v1/cdns/parentPropertyID/firewall")
			})
		})
	})
}

func Test_getParentIDs(t *testing.T) {
	Convey("Given a nil openAPIResource", t, func() {
		Convey("When getParentIDs is called with a nil SpecResource", func() {
			ss, e := getParentIDs(nil, nil)
			Convey("Then the result returned should be the expected one", func() {
				So(e.Error(), ShouldEqual, "can't get parent ids from an empty SpecResource")
				So(ss, ShouldBeEmpty)
			})
		})
	})

	Convey("Given a SpecResource (with no parent info)", t, func() {
		s := &SpecV2Resource{}
		Convey("When getParentIDs is called with an empty ResourceData", func() {
			ss, err := getParentIDs(s, &schema.ResourceData{})
			Convey("Then the result returned should be the expected one", func() {
				So(err, ShouldBeNil)
				So(ss, ShouldBeEmpty)
			})
		})
		Convey("When getParentIDs is called with a nil ResourceData", func() {
			ss, err := getParentIDs(s, nil)
			Convey("Then the result returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "can't get parent ids from a nil ResourceData")
				So(ss, ShouldBeEmpty)
			})
		})
	})

	Convey("Given a spec resource with parent info", t, func() {
		s := &specStubResource{
			name:                   "firewall",
			path:                   "/v1/cdns/{id}/firewall",
			schemaDefinition:       &SpecSchemaDefinition{},
			parentResourceNames:    []string{"cdns_v1"},
			fullParentResourceName: "cdns_v1",
		}
		Convey("When getParentIDs is called with an empty ResourceData", func() {
			ss, err := getParentIDs(s, &schema.ResourceData{})
			Convey("Then the result returned should be the expected one", func() {
				So(err.Error(), ShouldEqual, "could not find ID value in the state file for subresource parent property 'cdns_v1_id'")
				So(ss, ShouldBeEmpty)
			})
		})
	})

	Convey("Given a spec resource with a some schema including the parent properties", t, func() {
		someFirewallProperty := newStringSchemaDefinitionPropertyWithDefaults("some_string_prop", "", true, false, "some value")
		parentProperty := newStringSchemaDefinitionPropertyWithDefaults("cdns_v1_id", "", true, false, "parentPropertyID")

		// Pretending the data has already been populated with the parent property
		testSchema := newTestSchema(someFirewallProperty, parentProperty)
		resourceData := testSchema.getResourceData(t)

		s := &SpecV2Resource{
			Path: "/v1/cdns/{id}/firewall",
			SchemaDefinition: spec.Schema{
				SchemaProps: spec.SchemaProps{
					Required: []string{"some_string_prop"},
					Properties: map[string]spec.Schema{
						"some_string_prop": {
							SchemaProps: spec.SchemaProps{
								Required: []string{},
							},
						},
					},
				},
			},
		}
		Convey("When getParentIDs is called with non-empty ResourceData", func() {
			parentIDs, err := getParentIDs(s, resourceData)
			Convey("Then the result returned should be the expected one", func() {
				So(err, ShouldBeNil)
				So(parentIDs[0], ShouldEqual, "parentPropertyID")
			})
		})
	})
}

func TestUpdateStateWithPayloadData(t *testing.T) {
	Convey("Given a resource factory", t, func() {
		objectSchemaDefinition := &SpecSchemaDefinition{
			Properties: SpecSchemaDefinitionProperties{
				newIntSchemaDefinitionPropertyWithDefaults("origin_port", "", true, false, 80),
				newStringSchemaDefinitionPropertyWithDefaults("protocol", "", true, false, "http"),
			},
		}
		objectStateValue := map[string]interface{}{
			"origin_port": objectSchemaDefinition.Properties[0].Default,
			"protocol":    objectSchemaDefinition.Properties[1].Default,
		}
		objectProperty := newObjectSchemaDefinitionPropertyWithDefaults("object_property", "", true, false, false, objectStateValue, objectSchemaDefinition)
		arrayObjectStateValue := []interface{}{
			map[string]interface{}{
				"origin_port": 80,
				"protocol":    "http",
			},
		}
		listOfObjectsProperty := newListSchemaDefinitionPropertyWithDefaults("slice_object_property", "", true, false, false, arrayObjectStateValue, TypeObject, objectSchemaDefinition)

		propertyWithNestedObjectSchemaDefinition := &SpecSchemaDefinition{
			Properties: SpecSchemaDefinitionProperties{
				idProperty,
				objectProperty,
			},
		}
		objectWithNestedObjectStateValue := map[string]interface{}{
			"id":            propertyWithNestedObjectSchemaDefinition.Properties[0].Default,
			"nested_object": propertyWithNestedObjectSchemaDefinition.Properties[1].Default,
		}

		propertyWithNestedObject := newObjectSchemaDefinitionPropertyWithDefaults("property_with_nested_object", "", true, false, false, objectWithNestedObjectStateValue, propertyWithNestedObjectSchemaDefinition)
		r, resourceData := testCreateResourceFactory(t, stringWithPreferredNameProperty, intProperty, numberProperty, boolProperty, slicePrimitiveProperty, objectProperty, listOfObjectsProperty, propertyWithNestedObject)
		Convey("When updateStateWithPayloadData is called with a map containing all property types supported (string, int, number, bool, slice of primitives, objects, list of objects and property with nested objects)", func() {
			remoteData := map[string]interface{}{
				stringWithPreferredNameProperty.Name: "someUpdatedStringValue",
				intProperty.Name:                     15,
				numberProperty.Name:                  26.45,
				boolProperty.Name:                    true,
				slicePrimitiveProperty.Name:          []interface{}{"value1"},
				objectProperty.Name: map[string]interface{}{
					"origin_port": 80,
					"protocol":    "http",
				},
				listOfObjectsProperty.Name: []interface{}{
					map[string]interface{}{
						"origin_port": 80,
						"protocol":    "http",
					},
				},
				propertyWithNestedObject.Name: map[string]interface{}{
					idProperty.Name: propertyWithNestedObjectSchemaDefinition.Properties[0].Default,
					objectProperty.Name: map[string]interface{}{
						"origin_port": 80,
						"protocol":    "http",
					},
				},
			}
			err := updateStateWithPayloadData(r.openAPIResource, remoteData, resourceData)
			Convey("Then the expectedValue should equal to the expectedValue coming from remote, the key expectedValue should be the preferred as defined in the property, the error should be nil", func() {
				So(err, ShouldBeNil)
				// keys stores in the resource data struct are always snake case
				So(resourceData.Get(stringWithPreferredNameProperty.GetTerraformCompliantPropertyName()), ShouldEqual, remoteData[stringWithPreferredNameProperty.Name])
				So(resourceData.Get(intProperty.GetTerraformCompliantPropertyName()), ShouldEqual, remoteData[intProperty.Name])
				So(resourceData.Get(numberProperty.GetTerraformCompliantPropertyName()), ShouldEqual, remoteData[numberProperty.Name])
				So(resourceData.Get(boolProperty.GetTerraformCompliantPropertyName()), ShouldEqual, remoteData[boolProperty.Name])
				So(len(resourceData.Get(slicePrimitiveProperty.GetTerraformCompliantPropertyName()).([]interface{})), ShouldEqual, 1)
				So(resourceData.Get(slicePrimitiveProperty.GetTerraformCompliantPropertyName()).([]interface{})[0], ShouldEqual, remoteData[slicePrimitiveProperty.Name].([]interface{})[0])
				So(len(resourceData.Get(objectProperty.GetTerraformCompliantPropertyName()).([]interface{})), ShouldEqual, 1)
				So(resourceData.Get(objectProperty.GetTerraformCompliantPropertyName()).([]interface{})[0].(map[string]interface{}), ShouldContainKey, "origin_port")
				So(resourceData.Get(objectProperty.GetTerraformCompliantPropertyName()).([]interface{})[0].(map[string]interface{}), ShouldContainKey, "protocol")
				So(resourceData.Get(objectProperty.GetTerraformCompliantPropertyName()).([]interface{})[0].(map[string]interface{})["origin_port"], ShouldEqual, remoteData[objectProperty.Name].(map[string]interface{})["origin_port"].(int))
				So(resourceData.Get(objectProperty.GetTerraformCompliantPropertyName()).([]interface{})[0].(map[string]interface{})["protocol"], ShouldEqual, remoteData[objectProperty.Name].(map[string]interface{})["protocol"])

				So(len(resourceData.Get(listOfObjectsProperty.GetTerraformCompliantPropertyName()).([]interface{})), ShouldEqual, 1)
				So(resourceData.Get(listOfObjectsProperty.GetTerraformCompliantPropertyName()).([]interface{})[0].(map[string]interface{}), ShouldContainKey, "origin_port")
				So(resourceData.Get(listOfObjectsProperty.GetTerraformCompliantPropertyName()).([]interface{})[0].(map[string]interface{}), ShouldContainKey, "protocol")
				So(resourceData.Get(listOfObjectsProperty.GetTerraformCompliantPropertyName()).([]interface{})[0].(map[string]interface{})["origin_port"], ShouldEqual, remoteData[listOfObjectsProperty.Name].([]interface{})[0].(map[string]interface{})["origin_port"].(int))
				So(resourceData.Get(listOfObjectsProperty.GetTerraformCompliantPropertyName()).([]interface{})[0].(map[string]interface{})["protocol"], ShouldEqual, remoteData[listOfObjectsProperty.Name].([]interface{})[0].(map[string]interface{})["protocol"])

				So(len(resourceData.Get(propertyWithNestedObject.GetTerraformCompliantPropertyName()).([]interface{})), ShouldEqual, 1)
				So(resourceData.Get(propertyWithNestedObject.GetTerraformCompliantPropertyName()).([]interface{})[0].(map[string]interface{}), ShouldContainKey, idProperty.Name)
				So(resourceData.Get(propertyWithNestedObject.GetTerraformCompliantPropertyName()).([]interface{})[0].(map[string]interface{}), ShouldContainKey, objectProperty.Name)
				So(resourceData.Get(propertyWithNestedObject.GetTerraformCompliantPropertyName()).([]interface{})[0].(map[string]interface{})[objectProperty.Name].([]interface{})[0].(map[string]interface{}), ShouldContainKey, "origin_port")
				So(resourceData.Get(propertyWithNestedObject.GetTerraformCompliantPropertyName()).([]interface{})[0].(map[string]interface{})[objectProperty.Name].([]interface{})[0].(map[string]interface{}), ShouldContainKey, "protocol")
				So(resourceData.Get(propertyWithNestedObject.GetTerraformCompliantPropertyName()).([]interface{})[0].(map[string]interface{})[objectProperty.Name].([]interface{})[0].(map[string]interface{})["origin_port"], ShouldEqual, remoteData[propertyWithNestedObject.Name].(map[string]interface{})[objectProperty.Name].(map[string]interface{})["origin_port"].(int))
				So(resourceData.Get(propertyWithNestedObject.GetTerraformCompliantPropertyName()).([]interface{})[0].(map[string]interface{})[objectProperty.Name].([]interface{})[0].(map[string]interface{})["protocol"], ShouldEqual, remoteData[propertyWithNestedObject.Name].(map[string]interface{})[objectProperty.Name].(map[string]interface{})["protocol"])
			})
		})
	})

	Convey("Given a resource factory containing a schema with property lists that have the IgnoreItemsOrder set to true", t, func() {
		objectSchemaDefinition := &SpecSchemaDefinition{
			Properties: SpecSchemaDefinitionProperties{
				newIntSchemaDefinitionPropertyWithDefaults("origin_port", "", true, false, 80),
				newStringSchemaDefinitionPropertyWithDefaults("protocol", "", true, false, "http"),
			},
		}
		arrayObjectStateValue := []interface{}{
			map[string]interface{}{
				"origin_port": 80,
				"protocol":    "http",
			},
			map[string]interface{}{
				"origin_port": 443,
				"protocol":    "https",
			},
		}
		listOfObjectsProperty := newListSchemaDefinitionPropertyWithDefaults("slice_object_property", "", true, false, false, arrayObjectStateValue, TypeObject, objectSchemaDefinition)
		listOfObjectsProperty.IgnoreItemsOrder = true

		listOfStrings := newListSchemaDefinitionPropertyWithDefaults("slice_property", "", true, false, false, []interface{}{"value1", "value2"}, TypeString, nil)
		listOfStrings.IgnoreItemsOrder = true

		r, resourceData := testCreateResourceFactory(t, listOfStrings, listOfObjectsProperty)
		Convey("When updateStateWithPayloadData is called", func() {
			remoteData := map[string]interface{}{
				listOfStrings.Name: []interface{}{"value2", "value1"},
				listOfObjectsProperty.Name: []interface{}{
					map[string]interface{}{
						"origin_port": 443,
						"protocol":    "https",
					},
					map[string]interface{}{
						"origin_port": 80,
						"protocol":    "http",
					},
				},
			}
			err := updateStateWithPayloadData(r.openAPIResource, remoteData, resourceData)
			Convey("Then the expectedValue should maintain the order of the local input (not the order of the remote lists) and error should be nil", func() {
				So(err, ShouldBeNil)
				// keys stores in the resource data struct are always snake case
				So(len(resourceData.Get(listOfStrings.GetTerraformCompliantPropertyName()).([]interface{})), ShouldEqual, 2)
				So(resourceData.Get(listOfStrings.GetTerraformCompliantPropertyName()).([]interface{})[0], ShouldEqual, listOfStrings.Default.([]interface{})[0])
				So(resourceData.Get(listOfStrings.GetTerraformCompliantPropertyName()).([]interface{})[1], ShouldEqual, listOfStrings.Default.([]interface{})[1])

				So(len(resourceData.Get(listOfObjectsProperty.GetTerraformCompliantPropertyName()).([]interface{})), ShouldEqual, 2)
				So(resourceData.Get(listOfObjectsProperty.GetTerraformCompliantPropertyName()).([]interface{})[0].(map[string]interface{}), ShouldContainKey, "origin_port")
				So(resourceData.Get(listOfObjectsProperty.GetTerraformCompliantPropertyName()).([]interface{})[0].(map[string]interface{}), ShouldContainKey, "protocol")
				So(resourceData.Get(listOfObjectsProperty.GetTerraformCompliantPropertyName()).([]interface{})[0].(map[string]interface{})["origin_port"], ShouldEqual, arrayObjectStateValue[0].(map[string]interface{})["origin_port"].(int))
				So(resourceData.Get(listOfObjectsProperty.GetTerraformCompliantPropertyName()).([]interface{})[0].(map[string]interface{})["protocol"], ShouldEqual, arrayObjectStateValue[0].(map[string]interface{})["protocol"])

				So(resourceData.Get(listOfObjectsProperty.GetTerraformCompliantPropertyName()).([]interface{})[1].(map[string]interface{}), ShouldContainKey, "origin_port")
				So(resourceData.Get(listOfObjectsProperty.GetTerraformCompliantPropertyName()).([]interface{})[1].(map[string]interface{}), ShouldContainKey, "protocol")
				So(resourceData.Get(listOfObjectsProperty.GetTerraformCompliantPropertyName()).([]interface{})[1].(map[string]interface{})["origin_port"], ShouldEqual, arrayObjectStateValue[1].(map[string]interface{})["origin_port"].(int))
				So(resourceData.Get(listOfObjectsProperty.GetTerraformCompliantPropertyName()).([]interface{})[1].(map[string]interface{})["protocol"], ShouldEqual, arrayObjectStateValue[1].(map[string]interface{})["protocol"])
			})
		})
	})

	Convey("Given a resource factory", t, func() {
		r, resourceData := testCreateResourceFactory(t, stringWithPreferredNameProperty)
		Convey("When is called with a map remoteData containing more properties than then ones specified in the schema (this means the API is returning more info than the one specified in the swagger file)", func() {
			remoteData := map[string]interface{}{
				stringWithPreferredNameProperty.Name:                "someUpdatedStringValue",
				"some_other_property_not_documented_in_openapi_doc": 15,
			}
			err := updateStateWithPayloadData(r.openAPIResource, remoteData, resourceData)
			Convey("Then the resource state data only contains the properties and values for the documented properties and error should be nil", func() {
				So(err, ShouldBeNil)
				So(resourceData.Get(stringWithPreferredNameProperty.GetTerraformCompliantPropertyName()), ShouldEqual, remoteData[stringWithPreferredNameProperty.Name])
				So(resourceData.Get("some_other_property_not_documented_in_openapi_doc"), ShouldBeNil)
			})
		})
	})
}

func TestDataSourceUpdateStateWithPayloadData(t *testing.T) {
	Convey("Given a resource factory containing a schema with property lists that have the IgnoreItemsOrder set to true", t, func() {
		objectSchemaDefinition := &SpecSchemaDefinition{
			Properties: SpecSchemaDefinitionProperties{
				newIntSchemaDefinitionPropertyWithDefaults("origin_port", "", true, false, 80),
				newStringSchemaDefinitionPropertyWithDefaults("protocol", "", true, false, "http"),
			},
		}
		arrayObjectStateValue := []interface{}{}
		listOfObjectsProperty := newListSchemaDefinitionPropertyWithDefaults("slice_object_property", "", true, false, false, arrayObjectStateValue, TypeObject, objectSchemaDefinition)
		listOfObjectsProperty.IgnoreItemsOrder = true

		listOfStrings := newListSchemaDefinitionPropertyWithDefaults("slice_property", "", true, false, false, []interface{}{"value1", "value2"}, TypeString, nil)
		listOfStrings.IgnoreItemsOrder = true

		r, resourceData := testCreateResourceFactory(t, listOfStrings, listOfObjectsProperty)
		Convey("When dataSourceUpdateStateWithPayloadData is called", func() {
			remoteData := map[string]interface{}{
				listOfStrings.Name: []interface{}{"value2", "value1"},
				listOfObjectsProperty.Name: []interface{}{
					map[string]interface{}{
						"origin_port": 443,
						"protocol":    "https",
					},
					map[string]interface{}{
						"origin_port": 80,
						"protocol":    "http",
					},
				},
			}
			err := dataSourceUpdateStateWithPayloadData(r.openAPIResource, remoteData, resourceData)
			Convey("Then the error should be nil and the expectedValue should equal to the expectedValue coming from remote", func() {
				So(err, ShouldBeNil)
				// keys stores in the resource data struct are always snake case
				So(len(resourceData.Get(listOfStrings.GetTerraformCompliantPropertyName()).([]interface{})), ShouldEqual, 2)
				So(resourceData.Get(listOfStrings.GetTerraformCompliantPropertyName()).([]interface{})[0], ShouldEqual, remoteData[listOfStrings.Name].([]interface{})[0])
				So(resourceData.Get(listOfStrings.GetTerraformCompliantPropertyName()).([]interface{})[1], ShouldEqual, remoteData[listOfStrings.Name].([]interface{})[1])

				So(len(resourceData.Get(listOfObjectsProperty.GetTerraformCompliantPropertyName()).([]interface{})), ShouldEqual, 2)
				So(resourceData.Get(listOfObjectsProperty.GetTerraformCompliantPropertyName()).([]interface{})[0].(map[string]interface{}), ShouldContainKey, "origin_port")
				So(resourceData.Get(listOfObjectsProperty.GetTerraformCompliantPropertyName()).([]interface{})[0].(map[string]interface{}), ShouldContainKey, "protocol")
				So(resourceData.Get(listOfObjectsProperty.GetTerraformCompliantPropertyName()).([]interface{})[0].(map[string]interface{})["origin_port"], ShouldEqual, remoteData[listOfObjectsProperty.Name].([]interface{})[0].(map[string]interface{})["origin_port"].(int))
				So(resourceData.Get(listOfObjectsProperty.GetTerraformCompliantPropertyName()).([]interface{})[0].(map[string]interface{})["protocol"], ShouldEqual, remoteData[listOfObjectsProperty.Name].([]interface{})[0].(map[string]interface{})["protocol"])

				So(resourceData.Get(listOfObjectsProperty.GetTerraformCompliantPropertyName()).([]interface{})[1].(map[string]interface{}), ShouldContainKey, "origin_port")
				So(resourceData.Get(listOfObjectsProperty.GetTerraformCompliantPropertyName()).([]interface{})[1].(map[string]interface{}), ShouldContainKey, "protocol")
				So(resourceData.Get(listOfObjectsProperty.GetTerraformCompliantPropertyName()).([]interface{})[1].(map[string]interface{})["origin_port"], ShouldEqual, remoteData[listOfObjectsProperty.Name].([]interface{})[1].(map[string]interface{})["origin_port"].(int))
				So(resourceData.Get(listOfObjectsProperty.GetTerraformCompliantPropertyName()).([]interface{})[1].(map[string]interface{})["protocol"], ShouldEqual, remoteData[listOfObjectsProperty.Name].([]interface{})[1].(map[string]interface{})["protocol"])
			})
		})
	})

	Convey("Given a resource factory", t, func() {
		r, resourceData := testCreateResourceFactory(t, stringWithPreferredNameProperty)
		Convey("When is called with a map remoteData containing more properties than then ones specified in the schema (this means the API is returning more info than the one specified in the swagger file)", func() {
			remoteData := map[string]interface{}{
				stringWithPreferredNameProperty.Name:                "someUpdatedStringValue",
				"some_other_property_not_documented_in_openapi_doc": 15,
			}
			err := updateStateWithPayloadData(r.openAPIResource, remoteData, resourceData)
			Convey("Then the error should be nil and the resource state data only contains the properties and values for the documented properties", func() {
				So(err, ShouldBeNil)
				So(resourceData.Get(stringWithPreferredNameProperty.GetTerraformCompliantPropertyName()), ShouldEqual, remoteData[stringWithPreferredNameProperty.Name])
				So(resourceData.Get("some_other_property_not_documented_in_openapi_doc"), ShouldBeNil)
			})
		})
	})
}

func TestUpdateStateWithPayloadDataAndOptions(t *testing.T) {
	Convey("Given a resource factory containing a schema with property lists that have the IgnoreItemsOrder set to true", t, func() {
		specResource := &specStubResource{
			error: fmt.Errorf("some error"),
		}
		Convey("When updateStateWithPayloadDataAndOptions is called", func() {
			err := updateStateWithPayloadDataAndOptions(specResource, nil, nil, true)
			Convey("Then the err returned should match the expected one", func() {
				So(err, ShouldEqual, specResource.error)
			})
		})
	})
	Convey("Given a resource factory containing just a property ID", t, func() {
		specResource := &specStubResource{
			schemaDefinition: &SpecSchemaDefinition{
				Properties: SpecSchemaDefinitionProperties{idProperty},
			},
		}
		Convey("When updateStateWithPayloadDataAndOptions is called", func() {
			remoteData := map[string]interface{}{
				idProperty.Name: "someID",
			}
			var resourceLocalData *schema.ResourceData
			err := updateStateWithPayloadDataAndOptions(specResource, remoteData, resourceLocalData, true)
			Convey("Then the error returned should be nil and the resource local data should be intact since the id property is ignored when updating the resource data file behind the scenes", func() {
				So(err, ShouldBeNil)
				So(resourceLocalData, ShouldEqual, nil)
			})
		})
	})
	Convey("Given a resource factory containing a property with certain type", t, func() {
		r, resourceData := testCreateResourceFactory(t, &SpecSchemaDefinitionProperty{
			Name:                 "wrong_property",
			Type:                 TypeObject,
			SpecSchemaDefinition: &SpecSchemaDefinition{},
		})
		Convey("When updateStateWithPayloadDataAndOptions is called with a remote data containing the property but the value does not match the property type", func() {
			remoteData := map[string]interface{}{
				"wrong_property": "someValueNotMatchingTheType",
			}
			err := updateStateWithPayloadDataAndOptions(r.openAPIResource, remoteData, resourceData, true)
			Convey("Then the err returned should match the expected one", func() {
				So(err.Error(), ShouldEqual, "invalid value 'someValueNotMatchingTheType' for property 'wrong_property' of type 'object'")
			})
		})
	})
	Convey("Given a resource factory containing a property with a type that the remote value does not match", t, func() {
		r := &specStubResource{
			schemaDefinition: &SpecSchemaDefinition{
				Properties: SpecSchemaDefinitionProperties{
					&SpecSchemaDefinitionProperty{
						Name:           "not_well_configured_property",
						Type:           TypeList,
						ArrayItemsType: schemaDefinitionPropertyType("unknown"),
					},
				},
			},
		}
		Convey("When updateStateWithPayloadDataAndOptions", func() {
			remoteData := map[string]interface{}{
				"not_well_configured_property": []interface{}{"something"},
			}
			_, resourceData := testCreateResourceFactory(t)
			err := updateStateWithPayloadDataAndOptions(r, remoteData, resourceData, true)
			Convey("Then the err returned should match the expected one", func() {
				So(err.Error(), ShouldEqual, "property 'not_well_configured_property' is supposed to be an array objects")
			})
		})
	})
}

func TestConvertPayloadToLocalStateDataValue(t *testing.T) {

	Convey("Given a resource factory", t, func() {

		Convey("When convertPayloadToLocalStateDataValue is called with ", func() {
			property := newStringSchemaDefinitionPropertyWithDefaults("string_property", "", false, false, nil)
			dataValue := "someValue"
			resultValue, err := convertPayloadToLocalStateDataValue(property, dataValue, nil)
			Convey("Then the error should be nil and the result value should be the expected value with the right type string", func() {
				So(err, ShouldBeNil)
				So(resultValue, ShouldEqual, dataValue)
			})
		})

		Convey("When convertPayloadToLocalStateDataValue is called with a bool property and a bool value", func() {
			property := newBoolSchemaDefinitionPropertyWithDefaults("bool_property", "", false, false, nil)
			dataValue := true
			resultValue, err := convertPayloadToLocalStateDataValue(property, dataValue, nil)
			Convey("Then the error should be nil and the result value should be the expected value with the right type boolean", func() {
				So(err, ShouldBeNil)
				So(resultValue, ShouldEqual, dataValue)
			})
		})

		Convey("When convertPayloadToLocalStateDataValue is called with an int property and a int value", func() {
			property := newIntSchemaDefinitionPropertyWithDefaults("int_property", "", false, false, nil)
			dataValue := 10
			resultValue, err := convertPayloadToLocalStateDataValue(property, dataValue, nil)
			Convey("Then the error should be nil and the result value should be the expected value with the right type int", func() {
				So(err, ShouldBeNil)
				So(resultValue, ShouldEqual, dataValue)
			})
		})
		Convey("When convertPayloadToLocalStateDataValue is called with an float property and a float value", func() {
			property := newNumberSchemaDefinitionPropertyWithDefaults("float_property", "", false, false, nil)
			dataValue := 45.23
			resultValue, err := convertPayloadToLocalStateDataValue(property, dataValue, nil)
			Convey("Then error should be nil and the result value should be the expected value formatted string with the right type float", func() {
				So(err, ShouldBeNil)
				So(resultValue, ShouldEqual, dataValue)
			})
		})
		Convey("When convertPayloadToLocalStateDataValue is called with an float property and a float value but the swagger property is an integer", func() {
			property := newIntSchemaDefinitionPropertyWithDefaults("int_property", "", false, false, nil)
			dataValue := 45
			resultValue, err := convertPayloadToLocalStateDataValue(property, dataValue, nil)
			Convey("Then the error should be nil and the result value should be the expected value formatted string with the right type integer", func() {
				So(err, ShouldBeNil)
				So(resultValue, ShouldEqual, dataValue)
				So(resultValue, ShouldHaveSameTypeAs, int(dataValue))
			})
		})
		Convey("When convertPayloadToLocalStateDataValue is called with a list property and with items object", func() {
			objectSchemaDefinition := &SpecSchemaDefinition{
				Properties: SpecSchemaDefinitionProperties{
					newIntSchemaDefinitionPropertyWithDefaults("example_int", "", true, false, nil),
					newStringSchemaDefinitionPropertyWithDefaults("example_string", "", true, false, nil),
					newBoolSchemaDefinitionPropertyWithDefaults("example_bool", "", true, false, nil),
					newNumberSchemaDefinitionPropertyWithDefaults("example_float", "", true, false, nil),
				},
			}
			objectDefault := map[string]interface{}{
				"example_int":    80,
				"example_string": "http",
				"example_bool":   true,
				"example_float":  10.45,
			}
			property := newListSchemaDefinitionPropertyWithDefaults("slice_object_property", "", true, false, false, nil, TypeObject, objectSchemaDefinition)
			dataValue := []interface{}{objectDefault}
			resultValue, err := convertPayloadToLocalStateDataValue(property, dataValue, nil)
			Convey("Then the error should be nil and the result value should be the list containing the object items with the expected types (int, string, bool and float)", func() {
				So(err, ShouldBeNil)
				So(resultValue.([]interface{})[0].(map[string]interface{}), ShouldContainKey, "example_int")
				So(resultValue.([]interface{})[0].(map[string]interface{})["example_int"].(int), ShouldEqual, objectDefault["example_int"])
				So(resultValue.([]interface{})[0].(map[string]interface{}), ShouldContainKey, "example_string")
				So(resultValue.([]interface{})[0].(map[string]interface{})["example_string"].(string), ShouldEqual, objectDefault["example_string"])
				So(resultValue.([]interface{})[0].(map[string]interface{}), ShouldContainKey, "example_bool")
				So(resultValue.([]interface{})[0].(map[string]interface{})["example_bool"].(bool), ShouldEqual, objectDefault["example_bool"])
				So(resultValue.([]interface{})[0].(map[string]interface{}), ShouldContainKey, "example_float")
				So(resultValue.([]interface{})[0].(map[string]interface{})["example_float"].(float64), ShouldEqual, objectDefault["example_float"])
			})
		})
		Convey("When convertPayloadToLocalStateDataValue is called with a list property and an array with items string value", func() {
			property := newListSchemaDefinitionPropertyWithDefaults("slice_object_property", "", true, false, false, nil, TypeString, nil)
			dataValue := []interface{}{"value1"}
			resultValue, err := convertPayloadToLocalStateDataValue(property, dataValue, nil)
			Convey("Then the error should be nil and the result value should be the expected value with the right type array", func() {
				So(err, ShouldBeNil)
				So(resultValue.([]interface{}), ShouldContain, dataValue[0])
			})
		})

		Convey("When convertPayloadToLocalStateDataValue is called with simple object property and an empty map as value", func() {
			property := &SpecSchemaDefinitionProperty{
				Name:                 "some_object",
				Type:                 TypeObject,
				Required:             true,
				SpecSchemaDefinition: &SpecSchemaDefinition{},
			}
			resultValue, err := convertPayloadToLocalStateDataValue(property, map[string]interface{}{}, nil)
			Convey("Then the error should be nil and the result value should be the expected value with the right type array", func() {
				So(err, ShouldBeNil)
				So(resultValue.([]interface{}), ShouldNotBeEmpty) // By default objects' internal terraform schema is Type List with Max 1 elem *Resource
				So(resultValue.([]interface{})[0].(map[string]interface{}), ShouldBeEmpty)
			})
		})

		// Edge case
		Convey("When convertPayloadToLocalStateDataValue is called with a slice of map interfaces", func() {
			property := newListSchemaDefinitionPropertyWithDefaults("slice_object_property", "", true, false, false, nil, TypeString, nil)
			_, err := convertPayloadToLocalStateDataValue(property, []map[string]interface{}{}, nil)
			Convey("Then the error should be nil", func() {
				So(err, ShouldBeNil)
			})
		})

		Convey("When convertPayloadToLocalStateDataValue is called with a property list that the array items are of unknown type", func() {
			property := &SpecSchemaDefinitionProperty{
				Name:           "not_well_configured_property",
				Type:           TypeList,
				ArrayItemsType: schemaDefinitionPropertyType("unknown"),
			}
			_, err := convertPayloadToLocalStateDataValue(property, []interface{}{}, nil)
			Convey("Then the error should match the expected one", func() {
				So(err.Error(), ShouldEqual, "property 'not_well_configured_property' is supposed to be an array objects")
			})
		})

		Convey("When convertPayloadToLocalStateDataValue is called with a simple object", func() {
			// Simple objects are considered objects that all the properties are of the same type and are not computed
			objectSchemaDefinition := &SpecSchemaDefinition{
				Properties: SpecSchemaDefinitionProperties{
					newStringSchemaDefinitionPropertyWithDefaults("example_string", "", true, false, nil),
					newStringSchemaDefinitionPropertyWithDefaults("example_string_2", "", true, false, nil),
				},
			}
			dataValue := map[string]interface{}{
				"example_string":   "http",
				"example_string_2": "something",
			}
			property := newObjectSchemaDefinitionPropertyWithDefaults("object_property", "", true, false, false, nil, objectSchemaDefinition)
			resultValue, err := convertPayloadToLocalStateDataValue(property, dataValue, nil)
			Convey("Then the error should be nil and the result value should be the list containing the object items all being string type (as terraform only supports maps of strings, hence values need to be stored as strings)", func() {
				So(err, ShouldBeNil)
				So(resultValue.([]interface{})[0].(map[string]interface{})["example_string"].(string), ShouldEqual, "http")
				So(resultValue.([]interface{})[0].(map[string]interface{})["example_string_2"].(string), ShouldEqual, "something")
			})
		})

		// Simple objects are considered objects that contain properties that are of different types and configuration (e,g: mix of required/optional/computed properties)
		Convey("When convertPayloadToLocalStateDataValue is called with a complex object", func() {
			objectSchemaDefinition := &SpecSchemaDefinition{
				Properties: SpecSchemaDefinitionProperties{
					newIntSchemaDefinitionPropertyWithDefaults("example_int", "", true, false, nil),
					newStringSchemaDefinitionPropertyWithDefaults("example_string", "", true, false, nil),
					newBoolSchemaDefinitionPropertyWithDefaults("example_bool", "", true, true, nil),
					newNumberSchemaDefinitionPropertyWithDefaults("example_float", "", true, false, nil),
				},
			}
			dataValue := map[string]interface{}{
				"example_int":    80,
				"example_string": "http",
				"example_bool":   true,
				"example_float":  10.45,
			}
			property := newObjectSchemaDefinitionPropertyWithDefaults("object_property", "", true, false, false, nil, objectSchemaDefinition)
			resultValue, err := convertPayloadToLocalStateDataValue(property, dataValue, nil)
			Convey("Then the error should be nil and the result value should be the list containing the object items all being string type (as terraform only supports maps of strings, hence values need to be stored as strings)", func() {
				So(err, ShouldBeNil)
				So(resultValue.([]interface{})[0], ShouldContainKey, "example_int")
				So(resultValue.([]interface{})[0].(map[string]interface{})["example_int"], ShouldEqual, 80)
				So(resultValue.([]interface{})[0].(map[string]interface{}), ShouldContainKey, "example_string")
				So(resultValue.([]interface{})[0].(map[string]interface{})["example_string"], ShouldEqual, "http")
				So(resultValue.([]interface{})[0].(map[string]interface{}), ShouldContainKey, "example_bool")
				So(resultValue.([]interface{})[0].(map[string]interface{})["example_bool"], ShouldEqual, true)
				So(resultValue.([]interface{})[0].(map[string]interface{}), ShouldContainKey, "example_float")
				So(resultValue.([]interface{})[0].(map[string]interface{})["example_float"], ShouldEqual, 10.45)
			})
		})

		Convey("When convertPayloadToLocalStateDataValue is called with an object containing objects", func() {
			nestedObjectSchemaDefinition := &SpecSchemaDefinition{
				Properties: SpecSchemaDefinitionProperties{
					newIntSchemaDefinitionPropertyWithDefaults("origin_port", "", true, false, 80),
					newStringSchemaDefinitionPropertyWithDefaults("protocol", "", true, false, "http"),
				},
			}
			nestedObjectDefault := map[string]interface{}{
				"origin_port": nestedObjectSchemaDefinition.Properties[0].Default,
				"protocol":    nestedObjectSchemaDefinition.Properties[1].Default,
			}
			nestedObject := newObjectSchemaDefinitionPropertyWithDefaults("nested_object", "", true, false, false, nestedObjectDefault, nestedObjectSchemaDefinition)
			propertyWithNestedObjectSchemaDefinition := &SpecSchemaDefinition{
				Properties: SpecSchemaDefinitionProperties{
					idProperty,
					nestedObject,
				},
			}
			// The below represents the JSON representation of the response payload received by the API
			dataValue := map[string]interface{}{
				"id":            propertyWithNestedObjectSchemaDefinition.Properties[0].Default,
				"nested_object": propertyWithNestedObjectSchemaDefinition.Properties[1].Default,
			}

			expectedPropertyWithNestedObjectName := "property_with_nested_object"
			propertyWithNestedObject := newObjectSchemaDefinitionPropertyWithDefaults(expectedPropertyWithNestedObjectName, "", true, false, false, dataValue, propertyWithNestedObjectSchemaDefinition)
			resultValue, err := convertPayloadToLocalStateDataValue(propertyWithNestedObject, dataValue, nil)
			Convey("Then the result returned should be the expected one", func() {
				So(err, ShouldBeNil)

				// The result value should be the list containing just one element (as per the nested struct workaround)
				// Tag(NestedStructsWorkaround)
				// Note: This is the workaround needed to support properties with nested structs. The current Terraform sdk version
				// does not support this now, hence the suggestion from the Terraform maintainer was to use a list of map[string]interface{}
				// with the list containing just one element. The below represents the internal representation of the terraform state
				// for an object property that contains other objects
				So(resultValue.([]interface{}), ShouldNotBeEmpty)
				So(len(resultValue.([]interface{})), ShouldEqual, 1)

				// AND the object should have the expected properties including the nested object
				So(resultValue.([]interface{})[0], ShouldContainKey, propertyWithNestedObjectSchemaDefinition.Properties[0].Name)
				So(resultValue.([]interface{})[0], ShouldContainKey, propertyWithNestedObjectSchemaDefinition.Properties[1].Name)

				// AND the object property with nested object should have the expected configuration
				nestedObject := propertyWithNestedObjectSchemaDefinition.Properties[1]
				So(resultValue.([]interface{})[0].(map[string]interface{})[nestedObject.Name].([]interface{})[0].(map[string]interface{}), ShouldContainKey, nestedObjectSchemaDefinition.Properties[0].Name)
				So(resultValue.([]interface{})[0].(map[string]interface{})[nestedObject.Name].([]interface{})[0].(map[string]interface{})[nestedObjectSchemaDefinition.Properties[0].Name], ShouldEqual, nestedObjectSchemaDefinition.Properties[0].Default.(int))
				So(resultValue.([]interface{})[0].(map[string]interface{})[nestedObject.Name].([]interface{})[0].(map[string]interface{}), ShouldContainKey, nestedObjectSchemaDefinition.Properties[1].Name)
				So(resultValue.([]interface{})[0].(map[string]interface{})[nestedObject.Name].([]interface{})[0].(map[string]interface{})[nestedObjectSchemaDefinition.Properties[1].Name], ShouldEqual, nestedObjectSchemaDefinition.Properties[1].Default)
			})
		})

		Convey("When convertPayloadToLocalStateDataValue is called with complex objects with write-only properties", func() {
			nestedArrayItemSchemaDefinition := &SpecSchemaDefinition{
				Properties: SpecSchemaDefinitionProperties{
					newIntSchemaDefinitionPropertyWithDefaults("nested_list_property", "", true, false, 456),
					setSchemaDefinitionPropertyWriteOnly(newIntSchemaDefinitionPropertyWithDefaults("nested_list_property_password", "", true, false, nil)),
				},
			}

			nestedObjectSchemaDefinition := &SpecSchemaDefinition{
				Properties: SpecSchemaDefinitionProperties{
					setSchemaDefinitionPropertyWriteOnly(newIntSchemaDefinitionPropertyWithDefaults("origin_port", "", true, false, 80)),
					newStringSchemaDefinitionPropertyWithDefaults("protocol", "", true, false, "http"),
					setSchemaDefinitionPropertyWriteOnly(newStringSchemaDefinitionPropertyWithDefaults("password", "", true, false, nil)),
					setSchemaDefinitionPropertyWriteOnly(newListSchemaDefinitionPropertyWithDefaults("password_array", "", true, false, false, nil, TypeString, nil)),
					newListSchemaDefinitionPropertyWithDefaults("nested_list", "", true, false, false, nil, TypeObject, nestedArrayItemSchemaDefinition),
				},
			}
			nestedObject := newObjectSchemaDefinitionPropertyWithDefaults("nested_object", "", true, false, false, nil, nestedObjectSchemaDefinition)
			propertyWithNestedObjectSchemaDefinition := &SpecSchemaDefinition{
				Properties: SpecSchemaDefinitionProperties{
					idProperty,
					nestedObject,
				},
			}
			// The below represents the JSON representation of the response payload received by the API
			dataValue := map[string]interface{}{
				"id": propertyWithNestedObjectSchemaDefinition.Properties[0].Default,
				"nested_object": map[string]interface{}{
					"origin_port": 12345,
					"protocol":    "tcp",
					"nested_list": []interface{}{
						map[string]interface{}{
							"nested_list_property":          123,
							"nested_list_property_password": "some changed value",
						},
					},
				},
			}

			expectedPropertyWithNestedObjectName := "property_with_nested_object"
			propertyWithNestedObject := newObjectSchemaDefinitionPropertyWithDefaults(expectedPropertyWithNestedObjectName, "", true, false, false, dataValue, propertyWithNestedObjectSchemaDefinition)

			Convey("When the local state is empty", func() {
				resultValue, err := convertPayloadToLocalStateDataValue(propertyWithNestedObject, dataValue, nil)

				Convey("Then the result returned should be the expected one", func() {
					So(err, ShouldBeNil)

					nestedObject := resultValue.([]interface{})[0].(map[string]interface{})["nested_object"].([]interface{})[0].(map[string]interface{})
					So(nestedObject["origin_port"], ShouldBeNil)
					So(nestedObject["protocol"], ShouldEqual, "tcp")
					So(nestedObject["password"], ShouldBeNil)
					So(nestedObject["password_array"], ShouldBeNil)

					firstNestedListItem := nestedObject["nested_list"].([]interface{})[0].(map[string]interface{})
					So(firstNestedListItem["nested_list_property"], ShouldEqual, 123)
					So(firstNestedListItem["nested_list_property_password"], ShouldBeNil)
				})
			})

			Convey("When the local state is populated", func() {
				localStateValue := map[string]interface{}{
					"id": propertyWithNestedObjectSchemaDefinition.Properties[0].Default,
					"nested_object": map[string]interface{}{
						"origin_port":    1111,
						"protocol":       "tcp",
						"password":       "secret",
						"password_array": []interface{}{"secret1", "secret2"},
						"nested_list": []interface{}{
							map[string]interface{}{
								"nested_list_property":          555,
								"nested_list_property_password": "local secret value",
							},
						},
					},
				}
				resultValue, err := convertPayloadToLocalStateDataValue(propertyWithNestedObject, dataValue, localStateValue)

				Convey("Then the result returned should be the expected one", func() {
					So(err, ShouldBeNil)

					nestedObject := resultValue.([]interface{})[0].(map[string]interface{})["nested_object"].([]interface{})[0].(map[string]interface{})
					So(nestedObject["origin_port"], ShouldEqual, 1111)
					So(nestedObject["protocol"], ShouldEqual, "tcp")
					So(nestedObject["password"], ShouldEqual, "secret")
					So(len(nestedObject["password_array"].([]interface{})), ShouldEqual, 2)

					passwordArray := nestedObject["password_array"].([]interface{})
					So(passwordArray[0], ShouldEqual, "secret1")
					So(passwordArray[1], ShouldEqual, "secret2")

					So(len(nestedObject["nested_list"].([]interface{})), ShouldEqual, 1)
					nestedListItem := nestedObject["nested_list"].([]interface{})[0].(map[string]interface{})
					So(nestedListItem["nested_list_property"], ShouldEqual, 123)
					So(nestedListItem["nested_list_property_password"], ShouldEqual, "local secret value")
				})
			})
		})
	})
}

func TestSetResourceDataProperty(t *testing.T) {
	Convey("Given a resource data (state) loaded with couple propeprties", t, func() {
		_, resourceData := testCreateResourceFactory(t, stringProperty, stringWithPreferredNameProperty)
		Convey("When setResourceDataProperty is called with a schema definition property that exists in terraform resource data object and with a new expectedValue", func() {
			expectedValue := "newValue"
			err := setResourceDataProperty(*stringProperty, expectedValue, resourceData)
			Convey("Then the result returned should be the expected one", func() {
				So(err, ShouldBeNil)
				// keys stores in the resource data struct are always snake case
				So(resourceData.Get(stringProperty.Name), ShouldEqual, expectedValue)
			})
		})
		Convey("When setResourceDataProperty is called with a schema definition property preferred name that exists in terraform resource data object and with a new expectedValue", func() {
			expectedValue := "theNewValue"
			err := setResourceDataProperty(*stringWithPreferredNameProperty, expectedValue, resourceData)
			Convey("Then the result returned should be the expected one", func() {
				So(err, ShouldBeNil)
				// keys stores in the resource data struct are always snake case
				// note the state is queried using the preferred name
				So(resourceData.Get(stringWithPreferredNameProperty.PreferredName), ShouldEqual, expectedValue)
			})
		})
		Convey("When setResourceDataProperty is called with a schema definition property name does NOT exist", func() {
			err := setResourceDataProperty(SpecSchemaDefinitionProperty{Name: "nonExistingKey"}, "", resourceData)
			Convey("Then the result returned should be the expected one", func() {
				So(err, ShouldNotBeNil)
				// keys stores in the resource data struct are always snake case
				So(err.Error(), ShouldEqual, `Invalid address to set: []string{"non_existing_key"}`)
			})
		})
	})
}

func TestSetStateID(t *testing.T) {
	Convey("Given a resource factory configured with a schema definition that as an id property", t, func() {
		r, resourceData := testCreateResourceFactory(t, idProperty)
		Convey("When setStateID is called with the resourceData and responsePayload", func() {
			responsePayload := map[string]interface{}{
				idProperty.Name: "idValue",
			}
			err := setStateID(r.openAPIResource, resourceData, responsePayload)
			Convey("Then resourceData should be populated with the values returned by the API including the ID", func() {
				So(err, ShouldBeNil)
				So(resourceData.Id(), ShouldEqual, responsePayload[idProperty.Name])
			})
		})

		Convey("When setStateID is called with a resourceData that contains an id property but the responsePayload does not have it", func() {
			responsePayload := map[string]interface{}{
				"someOtherProperty": "idValue",
			}
			err := setStateID(r.openAPIResource, resourceData, responsePayload)
			Convey("Then resourceData should be populated with the values returned by the API including the ID", func() {
				So(err, ShouldNotBeNil)
				So(err.Error(), ShouldEqual, "response object returned from the API is missing mandatory identifier property 'id'")
			})
		})
	})

	Convey("Given a resource factory configured with a schema definition that DOES not have an id property but one of the properties is tagged as id", t, func() {
		r, resourceData := testCreateResourceFactory(t, someIdentifierProperty)
		Convey("When setStateID is called with the resourceData and responsePayload", func() {
			responsePayload := map[string]interface{}{
				someIdentifierProperty.Name: "idValue",
			}
			err := setStateID(r.openAPIResource, resourceData, responsePayload)
			Convey("Then resourceData should be populated with the values returned by the API including the ID", func() {
				So(err, ShouldBeNil)
				So(resourceData.Id(), ShouldEqual, responsePayload[someIdentifierProperty.Name])
			})
		})
	})

	Convey("Given a resource factory configured with a schema definition that DOES not have an id property nor a property that should be used as the identifier", t, func() {
		r, resourceData := testCreateResourceFactory(t)
		Convey("When setStateID is called with the resourceData and responsePayload", func() {
			responsePayload := map[string]interface{}{
				"someOtherProperty": "idValue",
			}
			err := setStateID(r.openAPIResource, resourceData, responsePayload)
			Convey("Then resourceData should be populated with the values returned by the API including the ID", func() {
				So(err, ShouldNotBeNil)
				So(err.Error(), ShouldEqual, "could not find any identifier property in the resource schema definition")
			})
		})
	})
}

func TestProcessIgnoreOrderIfEnabled(t *testing.T) {
	testCases := []struct {
		name               string
		property           SpecSchemaDefinitionProperty
		inputPropertyValue interface{}
		remoteValue        interface{}
		expectedOutput     interface{}
	}{
		// String use cases
		{
			name: "required input list (of strings) matches the value returned by the API where order of input values match",
			property: SpecSchemaDefinitionProperty{
				Name:             "list_prop",
				Type:             TypeList,
				ArrayItemsType:   TypeString,
				IgnoreItemsOrder: true,
			},
			inputPropertyValue: []interface{}{"inputVal1", "inputVal2", "inputVal3"},
			remoteValue:        []interface{}{"inputVal1", "inputVal2", "inputVal3"},
			expectedOutput:     []interface{}{"inputVal1", "inputVal2", "inputVal3"},
		},
		{
			name: "required input list (of strings) matches the value returned by the API where order of input values doesn't match",
			property: SpecSchemaDefinitionProperty{
				Name:             "list_prop",
				Type:             TypeList,
				ArrayItemsType:   TypeString,
				IgnoreItemsOrder: true,
			},
			inputPropertyValue: []interface{}{"inputVal3", "inputVal1", "inputVal2"},
			remoteValue:        []interface{}{"inputVal2", "inputVal3", "inputVal1"},
			expectedOutput:     []interface{}{"inputVal3", "inputVal1", "inputVal2"},
		},
		{
			name: "required input list (of strings) has a value that isn't returned by the API (input order maintained)",
			property: SpecSchemaDefinitionProperty{
				Name:             "list_prop",
				Type:             TypeList,
				ArrayItemsType:   TypeString,
				IgnoreItemsOrder: true,
			},
			inputPropertyValue: []interface{}{"inputVal1", "inputVal2", "inputVal3"},
			remoteValue:        []interface{}{"inputVal2", "inputVal1"},
			expectedOutput:     []interface{}{"inputVal1", "inputVal2"},
		},
		{
			name: "required input list (of strings) is missing a value returned by the API (input order maintained)",
			property: SpecSchemaDefinitionProperty{
				Name:             "list_prop",
				Type:             TypeList,
				ArrayItemsType:   TypeString,
				IgnoreItemsOrder: true,
			},
			inputPropertyValue: []interface{}{"inputVal1", "inputVal2"},
			remoteValue:        []interface{}{"inputVal3", "inputVal2", "inputVal1"},
			expectedOutput:     []interface{}{"inputVal1", "inputVal2", "inputVal3"},
		},

		// Integer use cases
		{
			name: "required input list (of ints) matches the value returned by the API where order of input values doesn't match",
			property: SpecSchemaDefinitionProperty{
				Name:             "list_prop",
				Type:             TypeList,
				ArrayItemsType:   TypeInt,
				IgnoreItemsOrder: true,
			},
			inputPropertyValue: []interface{}{3, 1, 2},
			remoteValue:        []interface{}{2, 3, 1},
			expectedOutput:     []interface{}{3, 1, 2},
		},
		{
			name: "required input list (of ints) has a value that isn't returned by the API (input order maintained)",
			property: SpecSchemaDefinitionProperty{
				Name:             "list_prop",
				Type:             TypeList,
				ArrayItemsType:   TypeInt,
				IgnoreItemsOrder: true,
			},
			inputPropertyValue: []interface{}{1, 2, 3},
			remoteValue:        []interface{}{2, 1},
			expectedOutput:     []interface{}{1, 2},
		},
		{
			name: "required input list (of ints) is missing a value returned by the API (input order maintained)",
			property: SpecSchemaDefinitionProperty{
				Name:             "list_prop",
				Type:             TypeList,
				ArrayItemsType:   TypeInt,
				IgnoreItemsOrder: true,
			},
			inputPropertyValue: []interface{}{1, 2},
			remoteValue:        []interface{}{3, 2, 1},
			expectedOutput:     []interface{}{1, 2, 3},
		},

		// Float use cases
		{
			name: "required input list (of floats) matches the value returned by the API where order of input values doesn't match",
			property: SpecSchemaDefinitionProperty{
				Name:             "list_prop",
				Type:             TypeList,
				ArrayItemsType:   TypeFloat,
				IgnoreItemsOrder: true,
			},
			inputPropertyValue: []interface{}{3.0, 1.0, 2.0},
			remoteValue:        []interface{}{2.0, 3.0, 1.0},
			expectedOutput:     []interface{}{3.0, 1.0, 2.0},
		},
		{
			name: "required input list (of floats) has a value that isn't returned by the API (input order maintained)",
			property: SpecSchemaDefinitionProperty{
				Name:             "list_prop",
				Type:             TypeList,
				ArrayItemsType:   TypeFloat,
				IgnoreItemsOrder: true,
			},
			inputPropertyValue: []interface{}{1.0, 2.0, 3.0},
			remoteValue:        []interface{}{2.0, 1.0},
			expectedOutput:     []interface{}{1.0, 2.0},
		},
		{
			name: "required input list (of floats) is missing a value returned by the API (input order maintained)",
			property: SpecSchemaDefinitionProperty{
				Name:             "list_prop",
				Type:             TypeList,
				ArrayItemsType:   TypeFloat,
				IgnoreItemsOrder: true,
			},
			inputPropertyValue: []interface{}{1.0, 2.0},
			remoteValue:        []interface{}{3.0, 2.0, 1.0},
			expectedOutput:     []interface{}{1.0, 2.0, 3.0},
		},

		// List of objects use cases
		{
			name: "required input list (objects) matches the value returned by the API where order of input values doesn't match",
			property: SpecSchemaDefinitionProperty{
				Name:             "list_prop",
				IgnoreItemsOrder: true,
				Type:             TypeList,
				ArrayItemsType:   TypeObject,
				SpecSchemaDefinition: &SpecSchemaDefinition{
					Properties: SpecSchemaDefinitionProperties{
						&SpecSchemaDefinitionProperty{
							Name: "group",
							Type: TypeString,
						},
						&SpecSchemaDefinitionProperty{
							Name:           "roles",
							Type:           TypeList,
							ArrayItemsType: TypeString,
						},
					},
				},
			},
			inputPropertyValue: []interface{}{
				map[string]interface{}{
					"group": "someGroup",
					"roles": []interface{}{"role1", "role2"},
				},
				map[string]interface{}{
					"group": "someOtherGroup",
					"roles": []interface{}{"role3", "role4"},
				},
			},
			remoteValue: []interface{}{
				map[string]interface{}{
					"group": "someOtherGroup",
					"roles": []interface{}{"role3", "role4"},
				},
				map[string]interface{}{
					"group": "someGroup",
					"roles": []interface{}{"role1", "role2"},
				},
			},
			expectedOutput: []interface{}{
				map[string]interface{}{
					"group": "someGroup",
					"roles": []interface{}{"role1", "role2"},
				},
				map[string]interface{}{
					"group": "someOtherGroup",
					"roles": []interface{}{"role3", "role4"},
				},
			},
		},
		{
			name: "required input list (objects) has a value that isn't returned by the API (input order maintained)",
			property: SpecSchemaDefinitionProperty{
				Name:             "list_prop",
				IgnoreItemsOrder: true,
				Type:             TypeList,
				ArrayItemsType:   TypeObject,
				SpecSchemaDefinition: &SpecSchemaDefinition{
					Properties: SpecSchemaDefinitionProperties{
						&SpecSchemaDefinitionProperty{
							Name: "group",
							Type: TypeString,
						},
						&SpecSchemaDefinitionProperty{
							Name:           "roles",
							Type:           TypeList,
							ArrayItemsType: TypeString,
						},
					},
				},
			},
			inputPropertyValue: []interface{}{
				map[string]interface{}{
					"group": "someGroup",
					"roles": []interface{}{"role1", "role2"},
				},
				map[string]interface{}{
					"group": "someOtherGroup",
					"roles": []interface{}{"role3", "role4"},
				},
			},
			remoteValue: []interface{}{
				map[string]interface{}{
					"group": "someGroup",
					"roles": []interface{}{"role1", "role2"},
				},
			},
			expectedOutput: []interface{}{
				map[string]interface{}{
					"group": "someGroup",
					"roles": []interface{}{"role1", "role2"},
				},
			},
		},
		{
			name: "required input list (objects) doesn't have a value returned by the API",
			property: SpecSchemaDefinitionProperty{
				Name:             "list_prop",
				IgnoreItemsOrder: true,
				Type:             TypeList,
				ArrayItemsType:   TypeObject,
				SpecSchemaDefinition: &SpecSchemaDefinition{
					Properties: SpecSchemaDefinitionProperties{
						&SpecSchemaDefinitionProperty{
							Name: "group",
							Type: TypeString,
						},
						&SpecSchemaDefinitionProperty{
							Name:           "roles",
							Type:           TypeList,
							ArrayItemsType: TypeString,
						},
					},
				},
			},
			inputPropertyValue: []interface{}{
				map[string]interface{}{
					"group": "someGroup",
					"roles": []interface{}{"role1", "role2"},
				},
			},
			remoteValue: []interface{}{
				map[string]interface{}{
					"group": "someGroup",
					"roles": []interface{}{"role1", "role2"},
				},
				map[string]interface{}{
					"group": "unexpectedGroup",
					"roles": []interface{}{"role3", "role4"},
				},
			},
			expectedOutput: []interface{}{
				map[string]interface{}{
					"group": "someGroup",
					"roles": []interface{}{"role1", "role2"},
				},
				map[string]interface{}{
					"group": "unexpectedGroup",
					"roles": []interface{}{"role3", "role4"},
				},
			},
		},
		{
			name: "inputPropertyValue is nil",
			property: SpecSchemaDefinitionProperty{
				Name:             "list_prop",
				Type:             TypeList,
				ArrayItemsType:   TypeString,
				IgnoreItemsOrder: true,
			},
			inputPropertyValue: nil,
			remoteValue:        []interface{}{},
			expectedOutput:     []interface{}{},
		},
		{
			name: "remoteValue is nil",
			property: SpecSchemaDefinitionProperty{
				Name:             "list_prop",
				Type:             TypeList,
				ArrayItemsType:   TypeString,
				IgnoreItemsOrder: true,
			},
			inputPropertyValue: []interface{}{},
			remoteValue:        nil,
			expectedOutput:     nil,
		},
		{
			name: "IgnoreItemsOrder is set to false",
			property: SpecSchemaDefinitionProperty{
				Name:             "list_prop",
				Type:             TypeList,
				ArrayItemsType:   TypeString,
				IgnoreItemsOrder: false,
			},
			inputPropertyValue: []interface{}{"inputVal1"},
			remoteValue:        []interface{}{"inputVal1", "inputVal2"},
			expectedOutput:     []interface{}{"inputVal1", "inputVal2"},
		},
		{
			name: "list of bools property definition and the corresponding input/remote lists",
			property: SpecSchemaDefinitionProperty{
				Name:             "list_prop",
				Type:             TypeList,
				ArrayItemsType:   TypeBool,
				IgnoreItemsOrder: true,
				Required:         true,
			},
			inputPropertyValue: []interface{}{true},
			remoteValue:        []interface{}{false},
			expectedOutput:     []interface{}{false},
		},
	}

	for _, tc := range testCases {
		output := processIgnoreOrderIfEnabled(tc.property, tc.inputPropertyValue, tc.remoteValue)
		assert.Equal(t, tc.expectedOutput, output, tc.name)
	}
}

// properties used by the ignore_changes (INS-45117) tests
var ignoreStringProperty = newStringSchemaDefinitionPropertyWithDefaults("string_property", "", true, false, nil)
var ignoreIntProperty = newIntSchemaDefinitionPropertyWithDefaults("int_property", "", true, false, nil)
var ignoreOptionalProperty = newStringSchemaDefinitionPropertyWithDefaults("optional_property", "", false, false, nil)
var ignoreOptionalComputedProperty = newStringSchemaDefinitionProperty("optional_computed_property", "", false, false, true, false, false, false, false, false, nil)

func TestFindIgnoredAttributePaths(t *testing.T) {
	properties := []*SpecSchemaDefinitionProperty{ignoreStringProperty, ignoreIntProperty, ignoreOptionalProperty, ignoreOptionalComputedProperty}
	ty := testImpliedType(t, properties...)
	resourceSchema := newTestSchema(properties...).getSchemaDefinition()
	str := func(s string) cty.Value { return cty.StringVal(s) }

	testCases := []struct {
		name     string
		config   cty.Value
		plan     cty.Value
		expected []ignoredAttribute
	}{
		{
			name:     "top level primitive ignored: plan kept the prior value while the config has a new one",
			config:   testObjectValue(ty, map[string]cty.Value{"string_property": str("new"), "int_property": cty.NumberIntVal(1)}),
			plan:     testObjectValue(ty, map[string]cty.Value{"string_property": str("prior"), "int_property": cty.NumberIntVal(1)}),
			expected: []ignoredAttribute{{Path: []string{"string_property"}, PlanValue: "prior"}},
		},
		{
			name:     "sibling changed is not ignored, only the attribute where plan differs from config",
			config:   testObjectValue(ty, map[string]cty.Value{"string_property": str("new"), "int_property": cty.NumberIntVal(2)}),
			plan:     testObjectValue(ty, map[string]cty.Value{"string_property": str("prior"), "int_property": cty.NumberIntVal(2)}),
			expected: []ignoredAttribute{{Path: []string{"string_property"}, PlanValue: "prior"}},
		},
		{
			name:     "no differences between config and plan",
			config:   testObjectValue(ty, map[string]cty.Value{"string_property": str("same"), "int_property": cty.NumberIntVal(1)}),
			plan:     testObjectValue(ty, map[string]cty.Value{"string_property": str("same"), "int_property": cty.NumberIntVal(1)}),
			expected: nil,
		},
		{
			name:     "numbers written as integer and float with the same value are equal",
			config:   testObjectValue(ty, map[string]cty.Value{"string_property": str("a"), "int_property": cty.NumberIntVal(10)}),
			plan:     testObjectValue(ty, map[string]cty.Value{"string_property": str("a"), "int_property": cty.NumberFloatVal(10)}),
			expected: nil,
		},
		{
			name:     "null config, plan set and attribute not computed: ignored attribute omitted from the HCL (FR-011)",
			config:   testObjectValue(ty, map[string]cty.Value{"string_property": str("a"), "int_property": cty.NumberIntVal(1)}),
			plan:     testObjectValue(ty, map[string]cty.Value{"string_property": str("a"), "int_property": cty.NumberIntVal(1), "optional_property": str("prior")}),
			expected: []ignoredAttribute{{Path: []string{"optional_property"}, PlanValue: "prior"}},
		},
		{
			name:     "null config, plan set and attribute optional computed: normal computed behaviour, not ignored",
			config:   testObjectValue(ty, map[string]cty.Value{"string_property": str("a"), "int_property": cty.NumberIntVal(1)}),
			plan:     testObjectValue(ty, map[string]cty.Value{"string_property": str("a"), "int_property": cty.NumberIntVal(1), "optional_computed_property": str("computedByAPI")}),
			expected: nil,
		},
		{
			name:     "unknown plan value is not ignored",
			config:   testObjectValue(ty, map[string]cty.Value{"string_property": str("new"), "int_property": cty.NumberIntVal(1)}),
			plan:     testObjectValue(ty, map[string]cty.Value{"string_property": cty.UnknownVal(cty.String), "int_property": cty.NumberIntVal(1)}),
			expected: nil,
		},
		{
			name:     "null plan value with a configured value is ignored: Terraform kept a prior null (FR-016)",
			config:   testObjectValue(ty, map[string]cty.Value{"string_property": str("new"), "int_property": cty.NumberIntVal(1)}),
			plan:     testObjectValue(ty, map[string]cty.Value{"int_property": cty.NumberIntVal(1)}),
			expected: []ignoredAttribute{{Path: []string{"string_property"}, PlanValue: nil}},
		},
		{
			name:     "null raw config and raw plan (read operations, tests) yield nothing",
			config:   cty.NullVal(ty),
			plan:     cty.NullVal(ty),
			expected: nil,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, findIgnoredAttributePaths(tc.config, tc.plan, resourceSchema))
		})
	}
}

func TestOverlayRemoteValues(t *testing.T) {
	nodeSizeProperty := newStringSchemaDefinitionPropertyWithDefaults("nodeSize", "", false, false, nil) // API name nodeSize, terraform name node_size
	resourceSchema := newTestSchema(ignoreStringProperty, ignoreIntProperty, nodeSizeProperty).getSchemaDefinition()

	t.Run("remote value replaces the payload value of the ignored attribute and nothing else", func(t *testing.T) {
		payload := map[string]interface{}{"string_property": "fromConfig", "int_property": 11}
		remote := map[string]interface{}{"string_property": "fromAPI", "int_property": float64(10)}
		overlayRemoteValues(payload, remote, resourceSchema, []ignoredAttribute{{Path: []string{"string_property"}, PlanValue: "prior"}})
		assert.Equal(t, map[string]interface{}{"string_property": "fromAPI", "int_property": 11}, payload)
	})
	t.Run("terraform attribute names are translated to API property names", func(t *testing.T) {
		payload := map[string]interface{}{"nodeSize": "small"}
		remote := map[string]interface{}{"nodeSize": "xlarge"}
		overlayRemoteValues(payload, remote, resourceSchema, []ignoredAttribute{{Path: []string{"node_size"}, PlanValue: "prior"}})
		assert.Equal(t, map[string]interface{}{"nodeSize": "xlarge"}, payload)
	})
	t.Run("missing remote value: the attribute is left out of the payload (FR-016)", func(t *testing.T) {
		payload := map[string]interface{}{"string_property": "fromConfig"}
		overlayRemoteValues(payload, map[string]interface{}{}, resourceSchema, []ignoredAttribute{{Path: []string{"string_property"}, PlanValue: "prior"}})
		assert.Equal(t, map[string]interface{}{}, payload)
	})
	t.Run("null remote value: the attribute is left out of the payload (FR-016)", func(t *testing.T) {
		payload := map[string]interface{}{"string_property": "fromConfig"}
		overlayRemoteValues(payload, map[string]interface{}{"string_property": nil}, resourceSchema, []ignoredAttribute{{Path: []string{"string_property"}, PlanValue: nil}})
		assert.Equal(t, map[string]interface{}{}, payload)
	})
	t.Run("remote value that is an empty string, false or 0 is a value and is sent (FR-016)", func(t *testing.T) {
		payload := map[string]interface{}{"string_property": "fromConfig", "int_property": 5}
		overlayRemoteValues(payload, map[string]interface{}{"string_property": "", "int_property": float64(0)}, resourceSchema, []ignoredAttribute{{Path: []string{"string_property"}}, {Path: []string{"int_property"}}})
		assert.Equal(t, map[string]interface{}{"string_property": "", "int_property": float64(0)}, payload)
	})
	t.Run("sensitive or write only property that the API never returns keeps the plan value (FR-016)", func(t *testing.T) {
		sensitive := newStringSchemaDefinitionProperty("secret_property", "", false, false, false, false, true, false, false, false, nil)
		writeOnly := newStringSchemaDefinitionPropertyWithDefaults("write_only_property", "", false, false, nil)
		writeOnly.WriteOnly = true
		schemaWithSecrets := newTestSchema(ignoreStringProperty, sensitive, writeOnly).getSchemaDefinition()
		payload := map[string]interface{}{"secret_property": "fromConfig", "write_only_property": "fromConfig"}
		overlayRemoteValues(payload, map[string]interface{}{}, schemaWithSecrets, []ignoredAttribute{{Path: []string{"secret_property"}, PlanValue: "priorSecret"}, {Path: []string{"write_only_property"}, PlanValue: "priorWriteOnly"}})
		assert.Equal(t, map[string]interface{}{"secret_property": "priorSecret", "write_only_property": "priorWriteOnly"}, payload)
	})
	t.Run("an attribute missing from the payload is added with the remote value", func(t *testing.T) {
		payload := map[string]interface{}{}
		overlayRemoteValues(payload, map[string]interface{}{"string_property": "fromAPI"}, resourceSchema, []ignoredAttribute{{Path: []string{"string_property"}}})
		assert.Equal(t, map[string]interface{}{"string_property": "fromAPI"}, payload)
	})
	t.Run("no ignored attributes leaves the payload untouched", func(t *testing.T) {
		payload := map[string]interface{}{"string_property": "fromConfig"}
		overlayRemoteValues(payload, map[string]interface{}{"string_property": "fromAPI"}, resourceSchema, nil)
		assert.Equal(t, map[string]interface{}{"string_property": "fromConfig"}, payload)
	})
}

// nested properties used by the ignore_changes (INS-45117) tests of objects and lists
var ignoreNestedSchema = &SpecSchemaDefinition{Properties: SpecSchemaDefinitionProperties{
	newStringSchemaDefinitionPropertyWithDefaults("field", "", false, false, nil),
	newStringSchemaDefinitionPropertyWithDefaults("other", "", false, false, nil),
	newStringSchemaDefinitionProperty("computed_field", "", false, false, true, false, false, false, false, false, nil),
}}
var ignoreObjectProperty = newObjectSchemaDefinitionPropertyWithDefaults("settings", "", false, false, false, nil, ignoreNestedSchema)
var ignoreListOfObjectsProperty = newListSchemaDefinitionPropertyWithDefaults("items", "", false, false, false, nil, TypeObject, ignoreNestedSchema)
var ignoreListOfStringsProperty = newListSchemaDefinitionPropertyWithDefaults("tags", "", false, false, false, nil, TypeString, nil)
var ignoreUnorderedStringsProperty = func() *SpecSchemaDefinitionProperty {
	p := newListSchemaDefinitionPropertyWithDefaults("unordered_tags", "", false, false, false, nil, TypeString, nil)
	p.IgnoreItemsOrder = true
	return p
}()
var ignoreUnorderedObjectsProperty = func() *SpecSchemaDefinitionProperty {
	p := newListSchemaDefinitionPropertyWithDefaults("unordered_items", "", false, false, false, nil, TypeObject, ignoreNestedSchema)
	p.IgnoreItemsOrder = true
	return p
}()

func TestFindIgnoredAttributePathsNestedAndLists(t *testing.T) {
	properties := []*SpecSchemaDefinitionProperty{ignoreStringProperty, ignoreObjectProperty, ignoreListOfObjectsProperty, ignoreListOfStringsProperty, ignoreUnorderedStringsProperty, ignoreUnorderedObjectsProperty}
	ty := testImpliedType(t, properties...)
	resourceSchema := newTestSchema(properties...).getSchemaDefinition()
	str := cty.StringVal
	objType := func(name string) cty.Type { return ty.AttributeType(name).ElementType() }
	obj := func(name string, values map[string]cty.Value) cty.Value {
		return testObjectValue(objType(name), values)
	}
	list := func(name string, elems ...cty.Value) cty.Value {
		if len(elems) == 0 {
			return cty.ListValEmpty(objType(name))
		}
		return cty.ListVal(elems)
	}
	strList := func(values ...string) cty.Value {
		elems := []cty.Value{}
		for _, v := range values {
			elems = append(elems, str(v))
		}
		if len(elems) == 0 {
			return cty.ListValEmpty(cty.String)
		}
		return cty.ListVal(elems)
	}
	base := func(values map[string]cty.Value) cty.Value {
		values["string_property"] = str("a")
		return testObjectValue(ty, values)
	}

	testCases := []struct {
		name     string
		config   cty.Value
		plan     cty.Value
		expected []ignoredAttribute
	}{
		{
			name:     "nested object: ignored attribute inside the object, sibling in the same object also changed",
			config:   base(map[string]cty.Value{"settings": list("settings", obj("settings", map[string]cty.Value{"field": str("new"), "other": str("newOther")}))}),
			plan:     base(map[string]cty.Value{"settings": list("settings", obj("settings", map[string]cty.Value{"field": str("prior"), "other": str("newOther")}))}),
			expected: []ignoredAttribute{{Path: []string{"settings", "0", "field"}, PlanValue: "prior"}},
		},
		{
			name:     "nested object: nothing ignored when config and plan agree",
			config:   base(map[string]cty.Value{"settings": list("settings", obj("settings", map[string]cty.Value{"field": str("x")}))}),
			plan:     base(map[string]cty.Value{"settings": list("settings", obj("settings", map[string]cty.Value{"field": str("x")}))}),
			expected: nil,
		},
		{
			name:     "nested object omitted from the HCL but kept by the plan: the whole object is ignored",
			config:   base(map[string]cty.Value{"settings": list("settings")}),
			plan:     base(map[string]cty.Value{"settings": list("settings", obj("settings", map[string]cty.Value{"field": str("prior")}))}),
			expected: []ignoredAttribute{{Path: []string{"settings"}}},
		},
		{
			name: "list of objects with the same length: only the ignored attribute of the ignored item",
			config: base(map[string]cty.Value{"items": list("items",
				obj("items", map[string]cty.Value{"field": str("a")}),
				obj("items", map[string]cty.Value{"field": str("new")}))}),
			plan: base(map[string]cty.Value{"items": list("items",
				obj("items", map[string]cty.Value{"field": str("a")}),
				obj("items", map[string]cty.Value{"field": str("prior")}))}),
			expected: []ignoredAttribute{{Path: []string{"items", "1", "field"}, PlanValue: "prior"}},
		},
		{
			name: "list of objects with different lengths: the whole list is ignored",
			config: base(map[string]cty.Value{"items": list("items",
				obj("items", map[string]cty.Value{"field": str("a")}),
				obj("items", map[string]cty.Value{"field": str("b")}))}),
			plan:     base(map[string]cty.Value{"items": list("items", obj("items", map[string]cty.Value{"field": str("a")}))}),
			expected: []ignoredAttribute{{Path: []string{"items"}}},
		},
		{
			name:     "list of objects: computed attribute of an item that the config leaves null is not ignored (regression, commit 7471de73)",
			config:   base(map[string]cty.Value{"items": list("items", obj("items", map[string]cty.Value{"field": str("a")}))}),
			plan:     base(map[string]cty.Value{"items": list("items", obj("items", map[string]cty.Value{"field": str("a"), "computed_field": str("computedByAPI")}))}),
			expected: nil,
		},
		{
			name:     "list of primitives that differs: the whole list is ignored with the planned list as fallback",
			config:   base(map[string]cty.Value{"tags": strList("a", "b")}),
			plan:     base(map[string]cty.Value{"tags": strList("a")}),
			expected: []ignoredAttribute{{Path: []string{"tags"}, PlanValue: []interface{}{"a"}}},
		},
		{
			name:     "ignore order list of primitives with the same items in another order is not ignored",
			config:   base(map[string]cty.Value{"unordered_tags": strList("b", "a")}),
			plan:     base(map[string]cty.Value{"unordered_tags": strList("a", "b")}),
			expected: nil,
		},
		{
			name:     "ignore order list of primitives with different items: the whole list is ignored",
			config:   base(map[string]cty.Value{"unordered_tags": strList("b", "c")}),
			plan:     base(map[string]cty.Value{"unordered_tags": strList("a", "b")}),
			expected: []ignoredAttribute{{Path: []string{"unordered_tags"}, PlanValue: []interface{}{"a", "b"}}},
		},
		{
			name: "ignore order list of objects with the same length and no attribute shared with a prior item: the whole list is the fallback (FR-005)",
			config: base(map[string]cty.Value{"unordered_items": list("unordered_items",
				obj("unordered_items", map[string]cty.Value{"field": str("b")}))}),
			plan: base(map[string]cty.Value{"unordered_items": list("unordered_items",
				obj("unordered_items", map[string]cty.Value{"field": str("a")}))}),
			expected: []ignoredAttribute{{Path: []string{"unordered_items"}}},
		},
		{
			name: "ignore order list of objects with the same items in another order is not ignored",
			config: base(map[string]cty.Value{"unordered_items": list("unordered_items",
				obj("unordered_items", map[string]cty.Value{"field": str("a")}),
				obj("unordered_items", map[string]cty.Value{"field": str("b")}))}),
			plan: base(map[string]cty.Value{"unordered_items": list("unordered_items",
				obj("unordered_items", map[string]cty.Value{"field": str("b")}),
				obj("unordered_items", map[string]cty.Value{"field": str("a")}))}),
			expected: nil,
		},
		{
			name: "ignore order list of objects whose items only differ in a computed attribute is not ignored (regression, commit 7471de73)",
			config: base(map[string]cty.Value{"unordered_items": list("unordered_items",
				obj("unordered_items", map[string]cty.Value{"field": str("a")}),
				obj("unordered_items", map[string]cty.Value{"field": str("b")}))}),
			plan: base(map[string]cty.Value{"unordered_items": list("unordered_items",
				obj("unordered_items", map[string]cty.Value{"field": str("b"), "computed_field": str("x")}),
				obj("unordered_items", map[string]cty.Value{"field": str("a"), "computed_field": str("y")}))}),
			expected: nil,
		},
		{
			name: "ignore order list of objects: only the ignored attribute of the paired item is reported, the other items and attributes are not (FR-005)",
			config: base(map[string]cty.Value{"unordered_items": list("unordered_items",
				obj("unordered_items", map[string]cty.Value{"field": str("a"), "other": str("o1")}),
				obj("unordered_items", map[string]cty.Value{"field": str("new"), "other": str("o2")}))}),
			plan: base(map[string]cty.Value{"unordered_items": list("unordered_items",
				obj("unordered_items", map[string]cty.Value{"field": str("a"), "other": str("o1")}),
				obj("unordered_items", map[string]cty.Value{"field": str("prior"), "other": str("o2")}))}),
			expected: []ignoredAttribute{{Path: []string{"unordered_items", "1", "field"}, PlanValue: "prior"}},
		},
		{
			name: "ignore order list of objects: the paired items are found whatever their order, the path uses the configuration index",
			config: base(map[string]cty.Value{"unordered_items": list("unordered_items",
				obj("unordered_items", map[string]cty.Value{"field": str("new"), "other": str("o2")}),
				obj("unordered_items", map[string]cty.Value{"field": str("a"), "other": str("o1")}))}),
			plan: base(map[string]cty.Value{"unordered_items": list("unordered_items",
				obj("unordered_items", map[string]cty.Value{"field": str("a"), "other": str("o1")}),
				obj("unordered_items", map[string]cty.Value{"field": str("prior"), "other": str("o2")}))}),
			expected: []ignoredAttribute{{Path: []string{"unordered_items", "0", "field"}, PlanValue: "prior"}},
		},
		{
			name: "ignore order list of objects: two prior items tie for the ignored item, so the whole list is the fallback",
			config: base(map[string]cty.Value{"unordered_items": list("unordered_items",
				obj("unordered_items", map[string]cty.Value{"field": str("new"), "other": str("o")}),
				obj("unordered_items", map[string]cty.Value{"field": str("a"), "other": str("zz")}))}),
			plan: base(map[string]cty.Value{"unordered_items": list("unordered_items",
				obj("unordered_items", map[string]cty.Value{"field": str("x"), "other": str("o")}),
				obj("unordered_items", map[string]cty.Value{"field": str("y"), "other": str("o")}))}),
			expected: []ignoredAttribute{{Path: []string{"unordered_items"}}},
		},
		{
			name: "ignore order list of objects with different lengths: the whole list is ignored",
			config: base(map[string]cty.Value{"unordered_items": list("unordered_items",
				obj("unordered_items", map[string]cty.Value{"field": str("a")}),
				obj("unordered_items", map[string]cty.Value{"field": str("b")}))}),
			plan: base(map[string]cty.Value{"unordered_items": list("unordered_items",
				obj("unordered_items", map[string]cty.Value{"field": str("a")}))}),
			expected: []ignoredAttribute{{Path: []string{"unordered_items"}}},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, findIgnoredAttributePaths(tc.config, tc.plan, resourceSchema))
		})
	}
}

func TestOverlayRemoteValuesNestedAndLists(t *testing.T) {
	resourceSchema := newTestSchema(ignoreStringProperty, ignoreObjectProperty, ignoreListOfObjectsProperty, ignoreListOfStringsProperty).getSchemaDefinition()

	t.Run("nested object: only the ignored attribute is replaced, the terraform list index is not part of the payload", func(t *testing.T) {
		payload := map[string]interface{}{"settings": map[string]interface{}{"field": "fromConfig", "other": "fromConfig"}}
		remote := map[string]interface{}{"settings": map[string]interface{}{"field": "fromAPI", "other": "fromAPI"}}
		overlayRemoteValues(payload, remote, resourceSchema, []ignoredAttribute{{Path: []string{"settings", "0", "field"}, PlanValue: "prior"}})
		assert.Equal(t, map[string]interface{}{"settings": map[string]interface{}{"field": "fromAPI", "other": "fromConfig"}}, payload)
	})
	t.Run("nested object: missing remote object, nothing is known about it so the plan value is used", func(t *testing.T) {
		payload := map[string]interface{}{"settings": map[string]interface{}{"field": "fromConfig"}}
		overlayRemoteValues(payload, map[string]interface{}{}, resourceSchema, []ignoredAttribute{{Path: []string{"settings", "0", "field"}, PlanValue: "prior"}})
		assert.Equal(t, map[string]interface{}{"settings": map[string]interface{}{"field": "prior"}}, payload)
	})
	t.Run("nested object: the remote object exists and lacks the attribute, it is left out of the nested payload (FR-016)", func(t *testing.T) {
		payload := map[string]interface{}{"settings": map[string]interface{}{"field": "fromConfig", "other": "o"}}
		overlayRemoteValues(payload, map[string]interface{}{"settings": map[string]interface{}{"other": "o"}}, resourceSchema, []ignoredAttribute{{Path: []string{"settings", "0", "field"}}})
		assert.Equal(t, map[string]interface{}{"settings": map[string]interface{}{"other": "o"}}, payload)
	})
	t.Run("whole nested object ignored and the API holds none: the object is left out of the payload (FR-016)", func(t *testing.T) {
		payload := map[string]interface{}{"settings": map[string]interface{}{"field": "fromConfig"}, "string_property": "a"}
		overlayRemoteValues(payload, map[string]interface{}{"settings": nil}, resourceSchema, []ignoredAttribute{{Path: []string{"settings"}}})
		assert.Equal(t, map[string]interface{}{"string_property": "a"}, payload)
	})
	t.Run("list of objects: the attribute of the item at the index is replaced", func(t *testing.T) {
		payload := map[string]interface{}{"items": []interface{}{
			map[string]interface{}{"field": "a"},
			map[string]interface{}{"field": "fromConfig"},
		}}
		remote := map[string]interface{}{"items": []interface{}{
			map[string]interface{}{"field": "a"},
			map[string]interface{}{"field": "fromAPI"},
		}}
		overlayRemoteValues(payload, remote, resourceSchema, []ignoredAttribute{{Path: []string{"items", "1", "field"}, PlanValue: "prior"}})
		assert.Equal(t, "fromAPI", payload["items"].([]interface{})[1].(map[string]interface{})["field"])
		assert.Equal(t, "a", payload["items"].([]interface{})[0].(map[string]interface{})["field"])
	})
	t.Run("list of objects: remote list shorter than the index, nothing is known about the item so the plan value is used", func(t *testing.T) {
		payload := map[string]interface{}{"items": []interface{}{map[string]interface{}{"field": "fromConfig"}}}
		remote := map[string]interface{}{"items": []interface{}{}}
		overlayRemoteValues(payload, remote, resourceSchema, []ignoredAttribute{{Path: []string{"items", "0", "field"}, PlanValue: "prior"}})
		assert.Equal(t, "prior", payload["items"].([]interface{})[0].(map[string]interface{})["field"])
	})
	t.Run("whole list: replaced by the remote list even when the sizes differ", func(t *testing.T) {
		payload := map[string]interface{}{"items": []interface{}{map[string]interface{}{"field": "x"}, map[string]interface{}{"field": "y"}}}
		remote := map[string]interface{}{"items": []interface{}{map[string]interface{}{"field": "a"}}}
		overlayRemoteValues(payload, remote, resourceSchema, []ignoredAttribute{{Path: []string{"items"}}})
		assert.Equal(t, remote["items"], payload["items"])
	})
	t.Run("whole list of primitives: remote missing, the list is left out of the payload (FR-016)", func(t *testing.T) {
		payload := map[string]interface{}{"tags": []interface{}{"a", "b"}}
		overlayRemoteValues(payload, map[string]interface{}{}, resourceSchema, []ignoredAttribute{{Path: []string{"tags"}, PlanValue: []interface{}{"a"}}})
		assert.NotContains(t, payload, "tags")
	})
}

// nested order-insensitive lists used by the INS-45117 tests of FR-005 (the Kafka data_centre/tag case)
var ignoreInnerSchema = &SpecSchemaDefinition{Properties: SpecSchemaDefinitionProperties{
	newStringSchemaDefinitionPropertyWithDefaults("key", "", false, false, nil),
	newStringSchemaDefinitionPropertyWithDefaults("value", "", false, false, nil),
}}
var ignoreOuterUnorderedProperty = func() *SpecSchemaDefinitionProperty {
	inner := newListSchemaDefinitionPropertyWithDefaults("tag", "", false, false, false, nil, TypeObject, ignoreInnerSchema)
	inner.IgnoreItemsOrder = true
	outerSchema := &SpecSchemaDefinition{Properties: SpecSchemaDefinitionProperties{
		newStringSchemaDefinitionPropertyWithDefaults("name", "", false, false, nil),
		newStringSchemaDefinitionPropertyWithDefaults("nodeSize", "", false, false, nil),
		inner,
	}}
	p := newListSchemaDefinitionPropertyWithDefaults("data_centre", "", false, false, false, nil, TypeObject, outerSchema)
	p.IgnoreItemsOrder = true
	return p
}()

func TestFindIgnoredAttributePathsNestedOrderInsensitiveLists(t *testing.T) {
	properties := []*SpecSchemaDefinitionProperty{ignoreStringProperty, ignoreOuterUnorderedProperty}
	ty := testImpliedType(t, properties...)
	resourceSchema := newTestSchema(properties...).getSchemaDefinition()
	str := cty.StringVal
	outerType := ty.AttributeType("data_centre").ElementType()
	tagType := outerType.AttributeType("tag").ElementType()
	tag := func(key, value string) cty.Value {
		return testObjectValue(tagType, map[string]cty.Value{"key": str(key), "value": str(value)})
	}
	tags := func(items ...cty.Value) cty.Value { return cty.ListVal(items) }
	dc := func(name, nodeSize string, tagList cty.Value) cty.Value {
		return testObjectValue(outerType, map[string]cty.Value{"name": str(name), "node_size": str(nodeSize), "tag": tagList})
	}
	base := func(items ...cty.Value) cty.Value {
		return testObjectValue(ty, map[string]cty.Value{"string_property": str("a"), "data_centre": cty.ListVal(items)})
	}

	testCases := []struct {
		name     string
		config   cty.Value
		plan     cty.Value
		expected []ignoredAttribute
	}{
		{
			name:     "ignored tag value: only that attribute of that tag is ignored, the other tag and the outer item are not",
			config:   base(dc("dc1", "large", tags(tag("age", "new"), tag("color", "purpose")))),
			plan:     base(dc("dc1", "large", tags(tag("age", "old"), tag("color", "purpose")))),
			expected: []ignoredAttribute{{Path: []string{"data_centre", "0", "tag", "0", "value"}, PlanValue: "old"}},
		},
		{
			name:     "the changed sibling of the outer item is not reported (config and plan agree on node_size)",
			config:   base(dc("dc1", "large", tags(tag("age", "same")))),
			plan:     base(dc("dc1", "large", tags(tag("age", "same")))),
			expected: nil,
		},
		{
			name:     "outer items in another order with equal tags are not ignored",
			config:   base(dc("dc1", "large", tags(tag("a", "1"))), dc("dc2", "small", tags(tag("b", "2")))),
			plan:     base(dc("dc2", "small", tags(tag("b", "2"))), dc("dc1", "large", tags(tag("a", "1")))),
			expected: nil,
		},
		{
			name:     "outer items in another order: the ignored tag attribute is addressed with the configuration indexes",
			config:   base(dc("dc1", "large", tags(tag("a", "new"))), dc("dc2", "small", tags(tag("b", "2")))),
			plan:     base(dc("dc2", "small", tags(tag("b", "2"))), dc("dc1", "large", tags(tag("a", "old")))),
			expected: []ignoredAttribute{{Path: []string{"data_centre", "0", "tag", "0", "value"}, PlanValue: "old"}},
		},
		{
			name:     "ignored scalar attribute of the outer item: the item is paired by its other attributes and only that attribute is ignored",
			config:   base(dc("dc1", "large", tags(tag("a", "1")))),
			plan:     base(dc("dc1", "small", tags(tag("a", "1")))),
			expected: []ignoredAttribute{{Path: []string{"data_centre", "0", "node_size"}, PlanValue: "small"}},
		},
		{
			name:     "outer item sharing no attribute with a prior item: the whole outer list is the fallback",
			config:   base(dc("dc1", "large", tags(tag("a", "1")))),
			plan:     base(dc("other", "small", tags(tag("a", "1")))),
			expected: []ignoredAttribute{{Path: []string{"data_centre"}}},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, findIgnoredAttributePaths(tc.config, tc.plan, resourceSchema))
		})
	}
}

func TestOverlayRemoteValuesItemLevelInOrderInsensitiveLists(t *testing.T) {
	resourceSchema := newTestSchema(ignoreStringProperty, ignoreUnorderedObjectsProperty, ignoreOuterUnorderedProperty).getSchemaDefinition()

	t.Run("leaf list: only the ignored attribute of the item is replaced, the remote item is matched by its other attributes", func(t *testing.T) {
		payload := map[string]interface{}{"unordered_items": []interface{}{
			map[string]interface{}{"field": "a", "other": "o1"},
			map[string]interface{}{"field": "fromConfig", "other": "o2"},
		}}
		remote := map[string]interface{}{"unordered_items": []interface{}{
			map[string]interface{}{"field": "console", "other": "o2"},
			map[string]interface{}{"field": "a", "other": "o1"},
		}}
		overlayRemoteValues(payload, remote, resourceSchema, []ignoredAttribute{{Path: []string{"unordered_items", "1", "field"}, PlanValue: "prior"}})
		items := payload["unordered_items"].([]interface{})
		assert.Equal(t, "console", items[1].(map[string]interface{})["field"])
		assert.Equal(t, map[string]interface{}{"field": "a", "other": "o1"}, items[0])
	})
	t.Run("nested lists: the tag attribute is replaced inside the matching outer item only", func(t *testing.T) {
		payload := map[string]interface{}{"data_centre": []interface{}{
			map[string]interface{}{"name": "dc1", "nodeSize": "large", "tag": []interface{}{
				map[string]interface{}{"key": "age", "value": "fromConfig"}, map[string]interface{}{"key": "color", "value": "changed"}}},
		}}
		remote := map[string]interface{}{"data_centre": []interface{}{
			map[string]interface{}{"name": "dc1", "nodeSize": "small", "tag": []interface{}{
				map[string]interface{}{"key": "color", "value": "purpose"}, map[string]interface{}{"key": "age", "value": "console"}}},
		}}
		overlayRemoteValues(payload, remote, resourceSchema, []ignoredAttribute{{Path: []string{"data_centre", "0", "tag", "0", "value"}, PlanValue: "old"}})
		item := payload["data_centre"].([]interface{})[0].(map[string]interface{})
		assert.Equal(t, "large", item["nodeSize"], "the changed sibling keeps its configured value")
		assert.Equal(t, []interface{}{
			map[string]interface{}{"key": "age", "value": "console"},
			map[string]interface{}{"key": "color", "value": "changed"},
		}, item["tag"], "the ignored value comes from the matching remote tag, the other tag keeps the configured value")
	})
}

func TestOverlayRemoteValuesNestedOrderInsensitiveLists(t *testing.T) {
	resourceSchema := newTestSchema(ignoreStringProperty, ignoreOuterUnorderedProperty).getSchemaDefinition()
	tagList := func(items ...string) []interface{} {
		result := []interface{}{}
		for _, i := range items {
			result = append(result, map[string]interface{}{"key": i, "value": "remote-" + i})
		}
		return result
	}

	t.Run("the inner list is replaced by the remote list, the sibling of the outer item keeps the configured value", func(t *testing.T) {
		payload := map[string]interface{}{"data_centre": []interface{}{
			map[string]interface{}{"name": "dc1", "nodeSize": "large", "tag": []interface{}{map[string]interface{}{"key": "age", "value": "config"}}},
		}}
		remote := map[string]interface{}{"data_centre": []interface{}{
			map[string]interface{}{"name": "dc1", "nodeSize": "large", "tag": tagList("age")},
		}}
		overlayRemoteValues(payload, remote, resourceSchema, []ignoredAttribute{{Path: []string{"data_centre", "0", "tag"}}})
		item := payload["data_centre"].([]interface{})[0].(map[string]interface{})
		assert.Equal(t, tagList("age"), item["tag"])
		assert.Equal(t, "large", item["nodeSize"])
	})
	t.Run("the remote outer item is matched by its attributes, not by its index", func(t *testing.T) {
		payload := map[string]interface{}{"data_centre": []interface{}{
			map[string]interface{}{"name": "dc1", "nodeSize": "large", "tag": []interface{}{map[string]interface{}{"key": "a", "value": "config"}}},
			map[string]interface{}{"name": "dc2", "nodeSize": "small", "tag": []interface{}{}},
		}}
		remote := map[string]interface{}{"data_centre": []interface{}{
			map[string]interface{}{"name": "dc2", "nodeSize": "small", "tag": tagList("other")},
			map[string]interface{}{"name": "dc1", "nodeSize": "large", "tag": tagList("a")},
		}}
		overlayRemoteValues(payload, remote, resourceSchema, []ignoredAttribute{{Path: []string{"data_centre", "0", "tag"}}})
		assert.Equal(t, tagList("a"), payload["data_centre"].([]interface{})[0].(map[string]interface{})["tag"])
		assert.Equal(t, []interface{}{}, payload["data_centre"].([]interface{})[1].(map[string]interface{})["tag"])
	})
	t.Run("no remote outer item matches: the payload is left as configured", func(t *testing.T) {
		payload := map[string]interface{}{"data_centre": []interface{}{
			map[string]interface{}{"name": "dc1", "nodeSize": "large", "tag": []interface{}{map[string]interface{}{"key": "a", "value": "config"}}},
		}}
		remote := map[string]interface{}{"data_centre": []interface{}{
			map[string]interface{}{"name": "unknown", "nodeSize": "huge", "tag": tagList("a")},
		}}
		overlayRemoteValues(payload, remote, resourceSchema, []ignoredAttribute{{Path: []string{"data_centre", "0", "tag"}}})
		assert.Equal(t, []interface{}{map[string]interface{}{"key": "a", "value": "config"}}, payload["data_centre"].([]interface{})[0].(map[string]interface{})["tag"])
	})
}

func TestFindIgnoredAttributePathsLogsAWarningWhenTheWholeListIsIgnored(t *testing.T) {
	properties := []*SpecSchemaDefinitionProperty{ignoreStringProperty, ignoreUnorderedObjectsProperty}
	ty := testImpliedType(t, properties...)
	resourceSchema := newTestSchema(properties...).getSchemaDefinition()
	itemType := ty.AttributeType("unordered_items").ElementType()
	item := func(field string) cty.Value {
		return testObjectValue(itemType, map[string]cty.Value{"field": cty.StringVal(field)})
	}
	base := func(items ...cty.Value) cty.Value {
		return testObjectValue(ty, map[string]cty.Value{"string_property": cty.StringVal("a"), "unordered_items": cty.ListVal(items)})
	}
	var logged bytes.Buffer
	log.SetOutput(&logged)
	defer log.SetOutput(os.Stderr)

	ignored := findIgnoredAttributePaths(base(item("secretNew")), base(item("secretPrior")), resourceSchema)
	assert.Equal(t, []ignoredAttribute{{Path: []string{"unordered_items"}}}, ignored)
	assert.Contains(t, logged.String(), "[WARN]")
	assert.Contains(t, logged.String(), "unordered_items", "the warning names the list")
	assert.NotContains(t, logged.String(), "secretNew", "values are never logged")
	assert.NotContains(t, logged.String(), "secretPrior", "values are never logged")
}

// TestFindIgnoredAttributePathsMultipleDataCentres covers INS-45117 FR-012 and FR-013: several items of an
// order-insensitive list, ignored independently by their configured index.
func TestFindIgnoredAttributePathsMultipleDataCentres(t *testing.T) {
	properties := []*SpecSchemaDefinitionProperty{ignoreStringProperty, ignoreOuterUnorderedProperty}
	ty := testImpliedType(t, properties...)
	resourceSchema := newTestSchema(properties...).getSchemaDefinition()
	str := cty.StringVal
	outerType := ty.AttributeType("data_centre").ElementType()
	tagType := outerType.AttributeType("tag").ElementType()
	tag := func(key, value string) cty.Value {
		return testObjectValue(tagType, map[string]cty.Value{"key": str(key), "value": str(value)})
	}
	tags := func(items ...cty.Value) cty.Value { return cty.ListVal(items) }
	dc := func(name, nodeSize string, tagList cty.Value) cty.Value {
		return testObjectValue(outerType, map[string]cty.Value{"name": str(name), "node_size": str(nodeSize), "tag": tagList})
	}
	base := func(items ...cty.Value) cty.Value {
		return testObjectValue(ty, map[string]cty.Value{"string_property": str("a"), "data_centre": cty.ListVal(items)})
	}

	testCases := []struct {
		name     string
		config   cty.Value
		plan     cty.Value
		expected []ignoredAttribute
	}{
		{
			name:     "only the second data centre has an ignored attribute: only index 1 is reported",
			config:   base(dc("dc1", "large", tags(tag("a", "1"))), dc("dc2", "fromHCL", tags(tag("b", "2")))),
			plan:     base(dc("dc1", "large", tags(tag("a", "1"))), dc("dc2", "prior", tags(tag("b", "2")))),
			expected: []ignoredAttribute{{Path: []string{"data_centre", "1", "node_size"}, PlanValue: "prior"}},
		},
		{
			name:   "the same attribute is ignored on both data centres: each index is its own path (FR-013)",
			config: base(dc("dc1", "fromHCL1", tags(tag("a", "1"))), dc("dc2", "fromHCL2", tags(tag("b", "2")))),
			plan:   base(dc("dc1", "prior1", tags(tag("a", "1"))), dc("dc2", "prior2", tags(tag("b", "2")))),
			expected: []ignoredAttribute{
				{Path: []string{"data_centre", "0", "node_size"}, PlanValue: "prior1"},
				{Path: []string{"data_centre", "1", "node_size"}, PlanValue: "prior2"},
			},
		},
		{
			name:   "a whole data centre is ignored: every attribute that differs, nested tag included, is reported, the other data centre is not (FR-012)",
			config: base(dc("dc1", "changed", tags(tag("a", "1"))), dc("dc2", "fromHCL", tags(tag("b", "fromHCL")))),
			plan:   base(dc("dc1", "prior1", tags(tag("a", "1"))), dc("dc2", "prior2", tags(tag("b", "prior")))),
			expected: []ignoredAttribute{
				{Path: []string{"data_centre", "0", "node_size"}, PlanValue: "prior1"},
				{Path: []string{"data_centre", "1", "node_size"}, PlanValue: "prior2"},
				{Path: []string{"data_centre", "1", "tag", "0", "value"}, PlanValue: "prior"},
			},
		},
		{
			name:     "the plan lists the data centres in another order: the path uses the configuration index",
			config:   base(dc("dc2", "fromHCL", tags(tag("b", "2"))), dc("dc1", "large", tags(tag("a", "1")))),
			plan:     base(dc("dc1", "large", tags(tag("a", "1"))), dc("dc2", "prior", tags(tag("b", "2")))),
			expected: []ignoredAttribute{{Path: []string{"data_centre", "0", "node_size"}, PlanValue: "prior"}},
		},
		{
			name:     "an ignored data centre shares no attribute with a prior one: one whole-list fallback, not one per index (FR-013)",
			config:   base(dc("dc1", "fromHCL1", tags(tag("a", "1"))), dc("renamed", "fromHCL2", tags(tag("b", "2")))),
			plan:     base(dc("dc1", "prior1", tags(tag("a", "1"))), dc("dc2", "prior2", tags(tag("b", "2")))),
			expected: []ignoredAttribute{{Path: []string{"data_centre"}}},
		},
		{
			name:     "three data centres, only the middle one is ignored",
			config:   base(dc("dc1", "changed", tags(tag("a", "1"))), dc("dc2", "fromHCL", tags(tag("b", "2"))), dc("dc3", "changed3", tags(tag("c", "3")))),
			plan:     base(dc("dc1", "changed", tags(tag("a", "1"))), dc("dc2", "prior", tags(tag("b", "2"))), dc("dc3", "changed3", tags(tag("c", "3")))),
			expected: []ignoredAttribute{{Path: []string{"data_centre", "1", "node_size"}, PlanValue: "prior"}},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.ElementsMatch(t, tc.expected, findIgnoredAttributePaths(tc.config, tc.plan, resourceSchema))
		})
	}
}

func TestOverlayRemoteValuesMultipleDataCentres(t *testing.T) {
	resourceSchema := newTestSchema(ignoreStringProperty, ignoreOuterUnorderedProperty).getSchemaDefinition()
	tag := func(key, value string) map[string]interface{} {
		return map[string]interface{}{"key": key, "value": value}
	}
	payloadWith := func() map[string]interface{} {
		return map[string]interface{}{"data_centre": []interface{}{
			map[string]interface{}{"name": "dc1", "nodeSize": "fromHCL1", "tag": []interface{}{tag("a", "fromHCL")}},
			map[string]interface{}{"name": "dc2", "nodeSize": "fromHCL2", "tag": []interface{}{tag("b", "2")}},
		}}
	}
	// the API returns the data centres in the opposite order
	remote := map[string]interface{}{"data_centre": []interface{}{
		map[string]interface{}{"name": "dc2", "nodeSize": "api2", "tag": []interface{}{tag("b", "2")}},
		map[string]interface{}{"name": "dc1", "nodeSize": "api1", "tag": []interface{}{tag("a", "api")}},
	}}
	item := func(payload map[string]interface{}, index int) map[string]interface{} {
		return payload["data_centre"].([]interface{})[index].(map[string]interface{})
	}

	t.Run("an ignored path on the second data centre leaves the first untouched, whatever the order of the API list", func(t *testing.T) {
		payload := payloadWith()
		overlayRemoteValues(payload, remote, resourceSchema, []ignoredAttribute{{Path: []string{"data_centre", "1", "node_size"}, PlanValue: "prior"}})
		assert.Equal(t, "fromHCL1", item(payload, 0)["nodeSize"])
		assert.Equal(t, "api2", item(payload, 1)["nodeSize"])
	})
	t.Run("two ignored paths on the same list are both applied, each from its own remote item (FR-013)", func(t *testing.T) {
		payload := payloadWith()
		overlayRemoteValues(payload, remote, resourceSchema, []ignoredAttribute{
			{Path: []string{"data_centre", "0", "node_size"}, PlanValue: "prior1"},
			{Path: []string{"data_centre", "1", "node_size"}, PlanValue: "prior2"},
		})
		assert.Equal(t, "api1", item(payload, 0)["nodeSize"])
		assert.Equal(t, "api2", item(payload, 1)["nodeSize"])
	})
	t.Run("a whole data centre and an attribute of another one (FR-012)", func(t *testing.T) {
		payload := payloadWith()
		overlayRemoteValues(payload, remote, resourceSchema, []ignoredAttribute{
			{Path: []string{"data_centre", "0", "node_size"}, PlanValue: "prior1"},
			{Path: []string{"data_centre", "0", "tag", "0", "value"}, PlanValue: "prior"},
			{Path: []string{"data_centre", "1", "node_size"}, PlanValue: "prior2"},
		})
		assert.Equal(t, "api1", item(payload, 0)["nodeSize"])
		assert.Equal(t, []interface{}{tag("a", "api")}, item(payload, 0)["tag"])
		assert.Equal(t, "api2", item(payload, 1)["nodeSize"])
	})
}

// properties with a default value used by the INS-45117 FR-014 tests
var ignoreDefaultTierProperty = newStringSchemaDefinitionPropertyWithDefaults("tier", "", false, false, "standard")
var ignoreOptionalComputedWithDefaultProperty = newStringSchemaDefinitionProperty("computed_default", "", false, false, true, false, false, false, false, false, "auto")
var ignoreDefaultedItemsProperty = newListSchemaDefinitionPropertyWithDefaults("plans", "", false, false, false, nil, TypeObject, &SpecSchemaDefinition{Properties: SpecSchemaDefinitionProperties{
	newStringSchemaDefinitionPropertyWithDefaults("name", "", false, false, nil),
	newStringSchemaDefinitionPropertyWithDefaults("level", "", false, false, "basic"),
}})

// TestFindIgnoredAttributePathsPropertyWithDefault covers INS-45117 FR-014: an attribute that has a default value and is
// missing from the configuration is a revert to the default (Terraform plans the default), never an ignored attribute.
func TestFindIgnoredAttributePathsPropertyWithDefault(t *testing.T) {
	properties := []*SpecSchemaDefinitionProperty{ignoreStringProperty, ignoreOptionalProperty, ignoreDefaultTierProperty, ignoreOptionalComputedWithDefaultProperty, ignoreDefaultedItemsProperty}
	ty := testImpliedType(t, properties...)
	resourceSchema := newTestSchema(properties...).getSchemaDefinition()
	str := cty.StringVal
	itemType := ty.AttributeType("plans").ElementType()
	plans := func(name, level cty.Value) cty.Value {
		return cty.ListVal([]cty.Value{testObjectValue(itemType, map[string]cty.Value{"name": name, "level": level})})
	}
	nullString := cty.NullVal(cty.String)

	testCases := []struct {
		name     string
		config   map[string]cty.Value
		plan     map[string]cty.Value
		expected []ignoredAttribute
	}{
		{
			name:     "default removed from the configuration, the plan shows the default: not ignored",
			config:   map[string]cty.Value{"string_property": str("a")},
			plan:     map[string]cty.Value{"string_property": str("a"), "tier": str("standard")},
			expected: nil,
		},
		{
			name:     "default removed from the configuration, the plan shows another value: still not ignored (never, Option B)",
			config:   map[string]cty.Value{"string_property": str("a")},
			plan:     map[string]cty.Value{"string_property": str("a"), "tier": str("gold")},
			expected: nil,
		},
		{
			name:     "attribute without a default omitted from the configuration is still ignored (FR-011 unchanged)",
			config:   map[string]cty.Value{"string_property": str("a")},
			plan:     map[string]cty.Value{"string_property": str("a"), "optional_property": str("gold")},
			expected: []ignoredAttribute{{Path: []string{"optional_property"}, PlanValue: "gold"}},
		},
		{
			name:     "attribute with a default and a configured value that differs from the plan is still ignored (ordinary ignore_changes)",
			config:   map[string]cty.Value{"string_property": str("a"), "tier": str("premium")},
			plan:     map[string]cty.Value{"string_property": str("a"), "tier": str("gold")},
			expected: []ignoredAttribute{{Path: []string{"tier"}, PlanValue: "gold"}},
		},
		{
			name:     "optional computed attribute with a default, omitted from the configuration: not ignored",
			config:   map[string]cty.Value{"string_property": str("a")},
			plan:     map[string]cty.Value{"string_property": str("a"), "computed_default": str("auto")},
			expected: nil,
		},
		{
			name:     "defaulted attribute inside the items of a list, omitted from the configuration: not ignored",
			config:   map[string]cty.Value{"string_property": str("a"), "plans": plans(str("p1"), nullString)},
			plan:     map[string]cty.Value{"string_property": str("a"), "plans": plans(str("p1"), str("basic"))},
			expected: nil,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, findIgnoredAttributePaths(testObjectValue(ty, tc.config), testObjectValue(ty, tc.plan), resourceSchema))
		})
	}
}

// optional computed properties (x-terraform-computed, no default) used by the INS-45117 FR-015 tests
var omittedTieredStorageProperty = newBoolSchemaDefinitionProperty("tieredStorage", "", false, false, true, false, false, false, false, false, nil)
var omittedTagManagementProperty = newBoolSchemaDefinitionProperty("tagManagementEnabled", "", false, false, true, false, false, false, false, false, nil)
var omittedComputedItemSchema = &SpecSchemaDefinition{Properties: SpecSchemaDefinitionProperties{
	newStringSchemaDefinitionPropertyWithDefaults("name", "", false, false, nil),
	newStringSchemaDefinitionProperty("usage", "", false, false, true, false, false, false, false, false, nil),
}}
var omittedComputedItemsProperty = newListSchemaDefinitionPropertyWithDefaults("nodes", "", false, false, false, nil, TypeObject, omittedComputedItemSchema)
var omittedComputedUnorderedItemsProperty = func() *SpecSchemaDefinitionProperty {
	p := newListSchemaDefinitionPropertyWithDefaults("unordered_nodes", "", false, false, false, nil, TypeObject, omittedComputedItemSchema)
	p.IgnoreItemsOrder = true
	return p
}()

// TestFindOmittedComputedAttributes covers INS-45117 FR-015: an attribute computed by the API that is missing from the
// configuration (and has a known plan value) is reported, so the update can send the API's current value for it.
func TestFindOmittedComputedAttributes(t *testing.T) {
	properties := []*SpecSchemaDefinitionProperty{ignoreStringProperty, omittedTieredStorageProperty, omittedTagManagementProperty, ignoreOptionalComputedProperty,
		ignoreOptionalProperty, ignoreDefaultTierProperty, omittedComputedItemsProperty, omittedComputedUnorderedItemsProperty, ignoreObjectProperty}
	ty := testImpliedType(t, properties...)
	resourceSchema := newTestSchema(properties...).getSchemaDefinition()
	str, yes, no := cty.StringVal, cty.True, cty.False
	nodeType := ty.AttributeType("nodes").ElementType()
	unorderedType := ty.AttributeType("unordered_nodes").ElementType()
	nodes := func(typ cty.Type, usage cty.Value) cty.Value {
		return cty.ListVal([]cty.Value{testObjectValue(typ, map[string]cty.Value{"name": str("n1"), "usage": usage})})
	}
	nullString := cty.NullVal(cty.String)
	settingsType := ty.AttributeType("settings").ElementType()
	settings := func(computed cty.Value) cty.Value {
		return cty.ListVal([]cty.Value{testObjectValue(settingsType, map[string]cty.Value{"field": str("f"), "computed_field": computed})})
	}

	testCases := []struct {
		name     string
		config   map[string]cty.Value
		plan     map[string]cty.Value
		expected []ignoredAttribute
	}{
		{
			name:     "computed bool omitted, the plan holds the prior value: reported (the DoorDash case)",
			config:   map[string]cty.Value{"string_property": str("a")},
			plan:     map[string]cty.Value{"string_property": str("a"), "tiered_storage": yes},
			expected: []ignoredAttribute{{Path: []string{"tiered_storage"}, PlanValue: true}},
		},
		{
			name:   "two computed attributes omitted at once",
			config: map[string]cty.Value{"string_property": str("a")},
			plan:   map[string]cty.Value{"string_property": str("a"), "tiered_storage": yes, "tag_management_enabled": yes},
			expected: []ignoredAttribute{
				{Path: []string{"tiered_storage"}, PlanValue: true},
				{Path: []string{"tag_management_enabled"}, PlanValue: true},
			},
		},
		{
			name:     "computed string omitted",
			config:   map[string]cty.Value{"string_property": str("a")},
			plan:     map[string]cty.Value{"string_property": str("a"), "optional_computed_property": str("computedByAPI")},
			expected: []ignoredAttribute{{Path: []string{"optional_computed_property"}, PlanValue: "computedByAPI"}},
		},
		{
			name:     "computed attribute set in the configuration: nothing to report",
			config:   map[string]cty.Value{"string_property": str("a"), "tiered_storage": no},
			plan:     map[string]cty.Value{"string_property": str("a"), "tiered_storage": no},
			expected: nil,
		},
		{
			name:     "computed attribute with an unknown plan value (resource not created yet): nothing to report",
			config:   map[string]cty.Value{"string_property": str("a")},
			plan:     map[string]cty.Value{"string_property": str("a"), "tiered_storage": cty.UnknownVal(cty.Bool)},
			expected: nil,
		},
		{
			name:     "computed attribute with a null plan value: nothing to report",
			config:   map[string]cty.Value{"string_property": str("a")},
			plan:     map[string]cty.Value{"string_property": str("a")},
			expected: nil,
		},
		{
			name:     "attribute with a default value is not reported (it follows FR-014)",
			config:   map[string]cty.Value{"string_property": str("a")},
			plan:     map[string]cty.Value{"string_property": str("a"), "tier": str("standard")},
			expected: nil,
		},
		{
			name:     "attribute that is not computed is not reported (it follows FR-011)",
			config:   map[string]cty.Value{"string_property": str("a")},
			plan:     map[string]cty.Value{"string_property": str("a"), "optional_property": str("prior")},
			expected: nil,
		},
		{
			name:     "computed attribute inside a nested object: reported with the object index",
			config:   map[string]cty.Value{"string_property": str("a"), "settings": settings(nullString)},
			plan:     map[string]cty.Value{"string_property": str("a"), "settings": settings(str("fromAPI"))},
			expected: []ignoredAttribute{{Path: []string{"settings", "0", "computed_field"}, PlanValue: "fromAPI"}},
		},
		{
			name:     "computed attribute inside the items of a list: not reported, a remote item cannot be paired reliably (commit 7471de73)",
			config:   map[string]cty.Value{"string_property": str("a"), "nodes": nodes(nodeType, nullString)},
			plan:     map[string]cty.Value{"string_property": str("a"), "nodes": nodes(nodeType, str("hot"))},
			expected: nil,
		},
		{
			name:     "list flagged to ignore the items order: its items are not paired by position, nothing is reported",
			config:   map[string]cty.Value{"string_property": str("a"), "unordered_nodes": nodes(unorderedType, nullString)},
			plan:     map[string]cty.Value{"string_property": str("a"), "unordered_nodes": nodes(unorderedType, str("hot"))},
			expected: nil,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.ElementsMatch(t, tc.expected, findOmittedComputedAttributes(testObjectValue(ty, tc.config), testObjectValue(ty, tc.plan), resourceSchema))
		})
	}
}

// TestFindIgnoredAttributePathsRemoteUnset covers INS-45117 FR-016: Terraform keeps the prior (null) value in the plan for an
// ignored attribute that the API does not hold, so a null plan with a configured value, and a plan without the nested object
// while the configuration has one, are ignore_changes.
func TestFindIgnoredAttributePathsRemoteUnset(t *testing.T) {
	properties := []*SpecSchemaDefinitionProperty{ignoreStringProperty, ignoreOptionalProperty, omittedTieredStorageProperty, ignoreObjectProperty, ignoreListOfObjectsProperty, ignoreListOfStringsProperty}
	ty := testImpliedType(t, properties...)
	resourceSchema := newTestSchema(properties...).getSchemaDefinition()
	str := cty.StringVal
	objType := ty.AttributeType("settings").ElementType()
	itemType := ty.AttributeType("items").ElementType()
	settings := cty.ListVal([]cty.Value{testObjectValue(objType, map[string]cty.Value{"field": str("f"), "other": str("o")})})
	noSettings := cty.ListValEmpty(objType)
	items := cty.ListVal([]cty.Value{testObjectValue(itemType, map[string]cty.Value{"field": str("a")})})
	noItems := cty.ListValEmpty(itemType)

	testCases := []struct {
		name     string
		config   map[string]cty.Value
		plan     map[string]cty.Value
		expected []ignoredAttribute
	}{
		{
			name:     "primitive with a configured value and a null plan is ignored, with no plan value",
			config:   map[string]cty.Value{"string_property": str("a"), "optional_property": str("foo")},
			plan:     map[string]cty.Value{"string_property": str("a")},
			expected: []ignoredAttribute{{Path: []string{"optional_property"}, PlanValue: nil}},
		},
		{
			name:     "primitive with a configured value and an unknown plan is not ignored",
			config:   map[string]cty.Value{"string_property": str("a"), "optional_property": str("foo")},
			plan:     map[string]cty.Value{"string_property": str("a"), "optional_property": cty.UnknownVal(cty.String)},
			expected: nil,
		},
		{
			name:     "primitive null in the configuration and null in the plan: nothing to report",
			config:   map[string]cty.Value{"string_property": str("a")},
			plan:     map[string]cty.Value{"string_property": str("a")},
			expected: nil,
		},
		{
			name:     "computed attribute null in the configuration and null in the plan: nothing to report (FR-015 unchanged)",
			config:   map[string]cty.Value{"string_property": str("a")},
			plan:     map[string]cty.Value{"string_property": str("a")},
			expected: nil,
		},
		{
			name:     "nested object in the configuration and no object in the plan: the whole object is ignored",
			config:   map[string]cty.Value{"string_property": str("a"), "settings": settings},
			plan:     map[string]cty.Value{"string_property": str("a"), "settings": noSettings},
			expected: []ignoredAttribute{{Path: []string{"settings"}}},
		},
		{
			name:     "nested object absent from the configuration and from the plan: nothing to report",
			config:   map[string]cty.Value{"string_property": str("a"), "settings": noSettings},
			plan:     map[string]cty.Value{"string_property": str("a"), "settings": noSettings},
			expected: nil,
		},
		{
			name:     "list of objects in the configuration and an empty plan list keeps its result: the whole list is ignored",
			config:   map[string]cty.Value{"string_property": str("a"), "items": items},
			plan:     map[string]cty.Value{"string_property": str("a"), "items": noItems},
			expected: []ignoredAttribute{{Path: []string{"items"}}},
		},
		{
			name:     "list of primitives in the configuration and an empty plan list keeps its result: the whole list is ignored",
			config:   map[string]cty.Value{"string_property": str("a"), "tags": cty.ListVal([]cty.Value{str("x")})},
			plan:     map[string]cty.Value{"string_property": str("a"), "tags": cty.ListValEmpty(cty.String)},
			expected: []ignoredAttribute{{Path: []string{"tags"}, PlanValue: []interface{}{}}},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, findIgnoredAttributePaths(testObjectValue(ty, tc.config), testObjectValue(ty, tc.plan), resourceSchema))
		})
	}
}

// computed lists shaped like the real CMAPI spec (twoFactorDelete, tieredStorage, data_centre with a computed
// tagManagementEnabled) used by the INS-45117 FR-017 tests
func newComputedListProperty(name, preferredName string, schema *SpecSchemaDefinition, maxItems int64) *SpecSchemaDefinitionProperty {
	p := newListSchemaDefinitionProperty(name, preferredName, false, false, false, true, false, false, false, false, nil, TypeObject, schema)
	if maxItems > 0 {
		p.MaxItems = &maxItems
	}
	return p
}

var computedListEmailSchema = &SpecSchemaDefinition{Properties: SpecSchemaDefinitionProperties{
	newStringSchemaDefinitionPropertyWithDefaults("confirmationEmail", "", false, false, nil),
}}
var computedListTwoFactorDeleteProperty = newComputedListProperty("twoFactorDelete", "", computedListEmailSchema, 1)
var computedListTieredStorageProperty = newComputedListProperty("tieredStorage", "", &SpecSchemaDefinition{Properties: SpecSchemaDefinitionProperties{
	newStringSchemaDefinitionPropertyWithDefaults("bucket", "", false, false, nil),
}}, 1)
var computedListDataCentreSchema = &SpecSchemaDefinition{Properties: SpecSchemaDefinitionProperties{
	newStringSchemaDefinitionPropertyWithDefaults("name", "", false, false, nil),
	newBoolSchemaDefinitionProperty("tagManagementEnabled", "", false, false, true, false, false, false, false, false, nil),
	newComputedListProperty("awsSettings", "", &SpecSchemaDefinition{Properties: SpecSchemaDefinitionProperties{
		newStringSchemaDefinitionPropertyWithDefaults("vpcId", "", false, false, nil),
	}}, 1),
}}
var computedListSingleItemDataCentreProperty = func() *SpecSchemaDefinitionProperty {
	p := newListSchemaDefinitionProperty("dataCentres", "data_centre", false, false, false, false, false, false, false, false, nil, TypeObject, computedListDataCentreSchema)
	one := int64(1)
	p.MaxItems = &one
	return p
}()
var computedListSeveralItemsProperty = newListSchemaDefinitionProperty("nodes", "", false, false, false, false, false, false, false, false, nil, TypeObject, computedListDataCentreSchema)
var computedListNotComputedProperty = newListSchemaDefinitionProperty("plainList", "", false, false, false, false, false, false, false, false, nil, TypeObject, computedListEmailSchema)
var computedListUnorderedProperty = func() *SpecSchemaDefinitionProperty {
	p := newComputedListProperty("unorderedList", "", computedListEmailSchema, 1)
	p.IgnoreItemsOrder = true
	return p
}()
var computedListInsideObjectProperty = newObjectSchemaDefinitionPropertyWithDefaults("settings", "", false, false, false, nil, &SpecSchemaDefinition{Properties: SpecSchemaDefinitionProperties{
	newStringSchemaDefinitionPropertyWithDefaults("field", "", false, false, nil),
	newComputedListProperty("extras", "", computedListEmailSchema, 1),
}})

// TestFindOmittedComputedLists covers INS-45117 FR-017 and the single-item rule of FR-015: a list computed by the API that is
// omitted from the configuration is reported as a whole (nil plan value, the plan value of a list is in Terraform names and
// is never sent), and the computed attributes inside the single item of a list with maxItems 1 are reported with the index.
func TestFindOmittedComputedLists(t *testing.T) {
	properties := []*SpecSchemaDefinitionProperty{ignoreStringProperty, computedListTwoFactorDeleteProperty, computedListTieredStorageProperty,
		computedListSingleItemDataCentreProperty, computedListSeveralItemsProperty, computedListNotComputedProperty, computedListUnorderedProperty, computedListInsideObjectProperty}
	ty := testImpliedType(t, properties...)
	resourceSchema := newTestSchema(properties...).getSchemaDefinition()
	str := cty.StringVal
	emailType := ty.AttributeType("two_factor_delete").ElementType()
	email := cty.ListVal([]cty.Value{testObjectValue(emailType, map[string]cty.Value{"confirmation_email": str("a@b.c")})})
	noEmail := cty.ListValEmpty(emailType)
	dcType := ty.AttributeType("data_centre").ElementType()
	awsType := dcType.AttributeType("aws_settings").ElementType()
	aws := cty.ListVal([]cty.Value{testObjectValue(awsType, map[string]cty.Value{"vpc_id": str("vpc-1")})})
	noAws := cty.ListValEmpty(awsType)
	dc := func(tagManagement, awsSettings cty.Value) cty.Value {
		values := map[string]cty.Value{"name": str("dc1"), "aws_settings": awsSettings}
		if tagManagement != cty.NilVal {
			values["tag_management_enabled"] = tagManagement
		}
		return cty.ListVal([]cty.Value{testObjectValue(dcType, values)})
	}
	nodesType := ty.AttributeType("nodes").ElementType()
	nodesAwsType := nodesType.AttributeType("aws_settings").ElementType()
	nodes := func(tagManagement cty.Value) cty.Value {
		return cty.ListVal([]cty.Value{testObjectValue(nodesType, map[string]cty.Value{"name": str("n1"), "tag_management_enabled": tagManagement, "aws_settings": cty.ListValEmpty(nodesAwsType)})})
	}
	nullBool := cty.NullVal(cty.Bool)
	unorderedType := ty.AttributeType("unordered_list").ElementType()
	settingsType := ty.AttributeType("settings").ElementType()
	extrasType := settingsType.AttributeType("extras").ElementType()
	settings := func(extras cty.Value) cty.Value {
		return cty.ListVal([]cty.Value{testObjectValue(settingsType, map[string]cty.Value{"field": str("f"), "extras": extras})})
	}
	// every computed list of the resource is written in the configuration unless a case overrides it, so each case isolates one list
	tieredType := ty.AttributeType("tiered_storage").ElementType()
	tiered := cty.ListVal([]cty.Value{testObjectValue(tieredType, map[string]cty.Value{"bucket": str("b1")})})
	unordered := cty.ListVal([]cty.Value{testObjectValue(unorderedType, map[string]cty.Value{"confirmation_email": str("u@b.c")})})
	base := func(extra map[string]cty.Value) map[string]cty.Value {
		values := map[string]cty.Value{"string_property": str("a"), "two_factor_delete": email, "tiered_storage": tiered, "unordered_list": unordered}
		for k, v := range extra {
			values[k] = v
		}
		return values
	}

	testCases := []struct {
		name     string
		config   map[string]cty.Value
		plan     map[string]cty.Value
		expected []ignoredAttribute
	}{
		{
			name:     "computed list omitted (empty), the plan holds the prior list: reported as a whole, with no plan value",
			config:   base(map[string]cty.Value{"two_factor_delete": noEmail}),
			plan:     base(map[string]cty.Value{"two_factor_delete": email}),
			expected: []ignoredAttribute{{Path: []string{"two_factor_delete"}, PlanValue: nil}},
		},
		{
			name:     "computed list omitted (null in the configuration): reported as a whole",
			config:   base(map[string]cty.Value{"two_factor_delete": cty.NullVal(cty.List(emailType))}),
			plan:     base(map[string]cty.Value{"two_factor_delete": email}),
			expected: []ignoredAttribute{{Path: []string{"two_factor_delete"}, PlanValue: nil}},
		},
		{
			name:     "computed list omitted and empty in the plan too: still reported, the request must not carry []",
			config:   base(map[string]cty.Value{"two_factor_delete": noEmail}),
			plan:     base(map[string]cty.Value{"two_factor_delete": noEmail}),
			expected: []ignoredAttribute{{Path: []string{"two_factor_delete"}, PlanValue: nil}},
		},
		{
			name:     "computed list written in the configuration: nothing to report",
			config:   base(map[string]cty.Value{"two_factor_delete": email}),
			plan:     base(map[string]cty.Value{"two_factor_delete": email}),
			expected: nil,
		},
		{
			name:     "list that is not computed is not reported",
			config:   base(map[string]cty.Value{"plain_list": cty.ListValEmpty(ty.AttributeType("plain_list").ElementType())}),
			plan:     base(map[string]cty.Value{"plain_list": cty.ListValEmpty(ty.AttributeType("plain_list").ElementType())}),
			expected: nil,
		},
		{
			name:   "single item of a list with maxItems 1: the omitted computed attribute and the omitted computed list inside it are reported with the index",
			config: base(map[string]cty.Value{"data_centre": dc(cty.NilVal, noAws)}),
			plan:   base(map[string]cty.Value{"data_centre": dc(cty.True, aws)}),
			expected: []ignoredAttribute{
				{Path: []string{"data_centre", "0", "tag_management_enabled"}, PlanValue: true},
				{Path: []string{"data_centre", "0", "aws_settings"}, PlanValue: nil},
			},
		},
		{
			name:     "single item of a list with maxItems 1: the attribute written in the configuration is not reported",
			config:   base(map[string]cty.Value{"data_centre": dc(cty.False, aws)}),
			plan:     base(map[string]cty.Value{"data_centre": dc(cty.False, aws)}),
			expected: nil,
		},
		{
			name:     "items of a list that can hold several items are not reported (commit 7471de73)",
			config:   base(map[string]cty.Value{"nodes": nodes(nullBool)}),
			plan:     base(map[string]cty.Value{"nodes": nodes(cty.True)}),
			expected: nil,
		},
		{
			name:     "computed list flagged to ignore the items order, omitted: reported as a whole (its items are never paired)",
			config:   base(map[string]cty.Value{"unordered_list": cty.ListValEmpty(unorderedType)}),
			plan:     base(map[string]cty.Value{"unordered_list": cty.ListValEmpty(unorderedType)}),
			expected: []ignoredAttribute{{Path: []string{"unordered_list"}, PlanValue: nil}},
		},
		{
			name:     "computed list inside a nested object: reported as a whole with the object index",
			config:   base(map[string]cty.Value{"settings": settings(cty.ListValEmpty(extrasType))}),
			plan:     base(map[string]cty.Value{"settings": settings(cty.ListVal([]cty.Value{testObjectValue(extrasType, map[string]cty.Value{"confirmation_email": str("a@b.c")})}))}),
			expected: []ignoredAttribute{{Path: []string{"settings", "0", "extras"}, PlanValue: nil}},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.ElementsMatch(t, tc.expected, findOmittedComputedAttributes(testObjectValue(ty, tc.config), testObjectValue(ty, tc.plan), resourceSchema))
		})
	}
}

// TestOverlayOmittedComputedLists covers INS-45117 FR-017 in the overlay: an omitted computed list takes the API's list, or is
// left out when the API holds none; the plan value of a list (Terraform attribute names) is never written to the request.
func TestOverlayOmittedComputedLists(t *testing.T) {
	resourceSchema := newTestSchema(ignoreStringProperty, computedListTwoFactorDeleteProperty, computedListTieredStorageProperty, computedListSingleItemDataCentreProperty).getSchemaDefinition()
	remoteTwoFactor := []interface{}{map[string]interface{}{"confirmationEmail": "a@b.c"}}
	terraformNamedPlan := []interface{}{map[string]interface{}{"confirmation_email": "a@b.c"}}

	t.Run("the remote object holds the list: it replaces the empty list of the payload", func(t *testing.T) {
		payload := map[string]interface{}{"string_property": "b", "twoFactorDelete": []interface{}{}}
		overlayRemoteValuesKeepingPlan(payload, map[string]interface{}{"twoFactorDelete": remoteTwoFactor}, resourceSchema, []ignoredAttribute{{Path: []string{"two_factor_delete"}}})
		assert.Equal(t, remoteTwoFactor, payload["twoFactorDelete"])
		assert.Equal(t, "b", payload["string_property"])
	})
	t.Run("the API holds no list (absent, null or empty): the key is left out, never []", func(t *testing.T) {
		for name, remote := range map[string]map[string]interface{}{
			"absent": {},
			"null":   {"twoFactorDelete": nil},
			"empty":  {"twoFactorDelete": []interface{}{}},
		} {
			payload := map[string]interface{}{"string_property": "b", "twoFactorDelete": []interface{}{}}
			overlayRemoteValuesKeepingPlan(payload, remote, resourceSchema, []ignoredAttribute{{Path: []string{"two_factor_delete"}}})
			assert.NotContains(t, payload, "twoFactorDelete", name)
			assert.Equal(t, "b", payload["string_property"], name)
		}
	})
	t.Run("a plan value in Terraform attribute names is never written to the request", func(t *testing.T) {
		payload := map[string]interface{}{"twoFactorDelete": []interface{}{}}
		overlayRemoteValuesKeepingPlan(payload, map[string]interface{}{}, resourceSchema, []ignoredAttribute{{Path: []string{"two_factor_delete"}, PlanValue: terraformNamedPlan}})
		assert.NotContains(t, payload, "twoFactorDelete")
	})
	t.Run("inside the single item of a list with maxItems 1: the API item gives the value, and the key is left out of the item when the API item holds a list of none", func(t *testing.T) {
		payload := map[string]interface{}{"dataCentres": []interface{}{map[string]interface{}{"name": "dc1", "tagManagementEnabled": false, "awsSettings": []interface{}{}}}}
		remote := map[string]interface{}{"dataCentres": []interface{}{map[string]interface{}{"name": "dc1", "tagManagementEnabled": true}}}
		overlayRemoteValuesKeepingPlan(payload, remote, resourceSchema, []ignoredAttribute{
			{Path: []string{"data_centre", "0", "tag_management_enabled"}, PlanValue: true},
			{Path: []string{"data_centre", "0", "aws_settings"}},
		})
		item := payload["dataCentres"].([]interface{})[0].(map[string]interface{})
		assert.Equal(t, true, item["tagManagementEnabled"])
		assert.NotContains(t, item, "awsSettings")
		assert.Equal(t, "dc1", item["name"])
	})
	t.Run("the other lists of the payload are not touched", func(t *testing.T) {
		tiered := []interface{}{map[string]interface{}{"bucket": "configured"}}
		payload := map[string]interface{}{"twoFactorDelete": []interface{}{}, "tieredStorage": tiered}
		overlayRemoteValuesKeepingPlan(payload, map[string]interface{}{"twoFactorDelete": remoteTwoFactor}, resourceSchema, []ignoredAttribute{{Path: []string{"two_factor_delete"}}})
		assert.Equal(t, tiered, payload["tieredStorage"])
	})
}
