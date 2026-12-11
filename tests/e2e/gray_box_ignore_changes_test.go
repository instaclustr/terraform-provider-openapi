package e2e

import (
	"encoding/json"
	"fmt"
	"io/ioutil"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/dikhan/terraform-provider-openapi/v3/openapi"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/resource"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/terraform"
	"github.com/stretchr/testify/assert"
)

// ignoreChangesAPI is a minimal stub of an API that stores a single cdn and records every request body it receives
type ignoreChangesAPI struct {
	mu     sync.Mutex
	remote map[string]interface{}
	puts   []map[string]interface{}
}

func (a *ignoreChangesAPI) handler(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		a.mu.Lock()
		defer a.mu.Unlock()
		if r.Method == http.MethodDelete {
			a.remote = nil
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.Method == http.MethodPost || r.Method == http.MethodPut {
			body, err := ioutil.ReadAll(r.Body)
			assert.Nil(t, err)
			bodyJSON := map[string]interface{}{}
			assert.Nil(t, json.Unmarshal(body, &bodyJSON))
			if r.Method == http.MethodPut {
				received := map[string]interface{}{}
				for k, v := range bodyJSON {
					received[k] = v
				}
				a.puts = append(a.puts, received)
			}
			bodyJSON["id"] = "someid"
			a.remote = bodyJSON
		}
		if a.remote == nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
		response, err := json.Marshal(a.remote)
		assert.Nil(t, err)
		_, _ = w.Write(response)
	}
}

func (a *ignoreChangesAPI) changeOutsideTerraform(property string, value interface{}) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.remote[property] = value
}

// TestAcc_IgnoreChanges covers INS-45117: attributes listed in lifecycle ignore_changes must keep the value the API
// currently holds when another attribute is updated, instead of the (different) value in the configuration.
func TestAcc_IgnoreChanges(t *testing.T) {
	swagger := getFileContents(t, "data/gray_box_test_data/ignore-changes/openapi.yaml")
	api := &ignoreChangesAPI{}
	apiServer := httptest.NewServer(api.handler(t))
	apiHost := apiServer.URL[7:]
	swaggerServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(fmt.Sprintf(swagger, apiHost)))
	}))

	stage1 := getFileContents(t, "data/gray_box_test_data/ignore-changes/test_stage_1.tf")
	stage2 := getFileContents(t, "data/gray_box_test_data/ignore-changes/test_stage_2.tf")
	stage3 := getFileContents(t, "data/gray_box_test_data/ignore-changes/test_stage_3.tf")

	p := openapi.ProviderOpenAPI{ProviderName: providerName}
	provider, err := p.CreateSchemaProviderFromServiceConfiguration(&openapi.ServiceConfigStub{SwaggerURL: swaggerServer.URL})
	assert.NoError(t, err)

	resource.Test(t, resource.TestCase{
		IsUnitTest:                true,
		ProviderFactories:         testAccProviders(provider),
		PreCheck:                  func() { testAccPreCheck(t, swaggerServer.URL) },
		PreventPostDestroyRefresh: true,
		Steps: []resource.TestStep{
			{
				Config: stage1,
			},
			{
				// label changes, node_size is ignored; HCL says large, the API holds small
				Config: stage2,
				Check: func(s *terraform.State) error {
					assert.Len(t, api.puts, 1)
					assert.Equal(t, map[string]interface{}{"label": "b", "node_size": "small"}, api.puts[0], "the PUT must carry the value the API holds for the ignored attribute")
					return nil
				},
			},
			{
				// someone changes node_size in the console; the change must survive the next update (acceptance scenario 4)
				PreConfig: func() { api.changeOutsideTerraform("node_size", "xlarge") },
				Config:    stage3,
				Check: func(s *terraform.State) error {
					assert.Len(t, api.puts, 2)
					assert.Equal(t, map[string]interface{}{"label": "c", "node_size": "xlarge"}, api.puts[1], "the console value of the ignored attribute must be preserved")
					// state after apply keeps the API value, no 'inconsistent result' error was raised by Terraform
					assert.Equal(t, "xlarge", s.RootModule().Resources[openAPIResourceStateCDN].Primary.Attributes["node_size"])
					return nil
				},
			},
		},
	})
	// Not covered here: apply with -refresh=false. resource.TestStep has no option for it, so FR-010 for stale state is
	// proven by the unit tests of the resource factory's update (TestUpdateIgnoredAttributes).
}

// TestAcc_IgnoreChangesNestedAttribute: an ignored attribute inside a nested object keeps the API value while a
// sibling attribute of the same object and a top level attribute are updated (acceptance scenario 2 of user story 2)
func TestAcc_IgnoreChangesNestedAttribute(t *testing.T) {
	swagger := getFileContents(t, "data/gray_box_test_data/ignore-changes-nested/openapi.yaml")
	api := &ignoreChangesAPI{}
	apiServer := httptest.NewServer(api.handler(t))
	apiHost := apiServer.URL[7:]
	swaggerServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(fmt.Sprintf(swagger, apiHost)))
	}))
	stage1 := getFileContents(t, "data/gray_box_test_data/ignore-changes-nested/test_stage_1.tf")
	stage2 := getFileContents(t, "data/gray_box_test_data/ignore-changes-nested/test_stage_2.tf")

	p := openapi.ProviderOpenAPI{ProviderName: providerName}
	provider, err := p.CreateSchemaProviderFromServiceConfiguration(&openapi.ServiceConfigStub{SwaggerURL: swaggerServer.URL})
	assert.NoError(t, err)

	resource.Test(t, resource.TestCase{
		IsUnitTest:                true,
		ProviderFactories:         testAccProviders(provider),
		PreCheck:                  func() { testAccPreCheck(t, swaggerServer.URL) },
		PreventPostDestroyRefresh: true,
		Steps: []resource.TestStep{
			{Config: stage1},
			{
				Config: stage2,
				Check: func(s *terraform.State) error {
					assert.Len(t, api.puts, 1)
					expected := map[string]interface{}{
						"label":    "b",
						"settings": map[string]interface{}{"size": "small", "region": "eu"},
					}
					assert.Equal(t, expected, api.puts[0], "nested ignored attribute keeps the API value, siblings are updated")
					return nil
				},
			},
		},
	})
}

// TestAcc_IgnoreChangesAll: with ignore_changes = all Terraform plans nothing, so no update request may be sent
func TestAcc_IgnoreChangesAll(t *testing.T) {
	swagger := getFileContents(t, "data/gray_box_test_data/ignore-changes/openapi.yaml")
	api := &ignoreChangesAPI{}
	apiServer := httptest.NewServer(api.handler(t))
	apiHost := apiServer.URL[7:]
	swaggerServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(fmt.Sprintf(swagger, apiHost)))
	}))
	stage1 := getFileContents(t, "data/gray_box_test_data/ignore-changes/test_stage_1.tf")
	stageAll := getFileContents(t, "data/gray_box_test_data/ignore-changes/test_stage_all.tf")

	p := openapi.ProviderOpenAPI{ProviderName: providerName}
	provider, err := p.CreateSchemaProviderFromServiceConfiguration(&openapi.ServiceConfigStub{SwaggerURL: swaggerServer.URL})
	assert.NoError(t, err)

	resource.Test(t, resource.TestCase{
		IsUnitTest:                true,
		ProviderFactories:         testAccProviders(provider),
		PreCheck:                  func() { testAccPreCheck(t, swaggerServer.URL) },
		PreventPostDestroyRefresh: true,
		Steps: []resource.TestStep{
			{Config: stage1},
			{
				Config: stageAll,
				Check: func(s *terraform.State) error {
					assert.Len(t, api.puts, 0, "everything is ignored, so no update request must be sent")
					assert.Equal(t, "a", s.RootModule().Resources[openAPIResourceStateCDN].Primary.Attributes["label"])
					return nil
				},
			},
		},
	})
}

func newIgnoreChangesTestProvider(t *testing.T) (*ignoreChangesAPI, *schema.Provider, string) {
	return newIgnoreChangesTestProviderWithSwagger(t, "data/gray_box_test_data/ignore-changes/openapi.yaml")
}

func newIgnoreChangesTestProviderWithSwagger(t *testing.T, swaggerPath string) (*ignoreChangesAPI, *schema.Provider, string) {
	swagger := getFileContents(t, swaggerPath)
	api := &ignoreChangesAPI{}
	apiServer := httptest.NewServer(api.handler(t))
	apiHost := apiServer.URL[7:]
	swaggerServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(fmt.Sprintf(swagger, apiHost)))
	}))
	p := openapi.ProviderOpenAPI{ProviderName: providerName}
	provider, err := p.CreateSchemaProviderFromServiceConfiguration(&openapi.ServiceConfigStub{SwaggerURL: swaggerServer.URL})
	assert.NoError(t, err)
	return api, provider, swaggerServer.URL
}

// TestAcc_IgnoreChangesRemoved: once the attribute is removed from ignore_changes Terraform manages it again, so the
// next update sends the configured value (FR-008)
func TestAcc_IgnoreChangesRemoved(t *testing.T) {
	api, provider, swaggerURL := newIgnoreChangesTestProvider(t)
	resource.Test(t, resource.TestCase{
		IsUnitTest:                true,
		ProviderFactories:         testAccProviders(provider),
		PreCheck:                  func() { testAccPreCheck(t, swaggerURL) },
		PreventPostDestroyRefresh: true,
		Steps: []resource.TestStep{
			{Config: getFileContents(t, "data/gray_box_test_data/ignore-changes/test_stage_1.tf")},
			{Config: getFileContents(t, "data/gray_box_test_data/ignore-changes/test_stage_2.tf")}, // node_size ignored
			{
				Config: getFileContents(t, "data/gray_box_test_data/ignore-changes/test_stage_removed.tf"),
				Check: func(s *terraform.State) error {
					assert.Len(t, api.puts, 2)
					// the ignored update left node_size at small, the config now manages it again and asks for large
					assert.Equal(t, map[string]interface{}{"label": "b", "node_size": "large"}, api.puts[1])
					return nil
				},
			},
		},
	})
}

// TestAcc_IgnoreChangesOnlyIgnoredAttributeDiffers: when the only difference is an ignored attribute the plan is empty
// and no update request is sent (FR-006)
func TestAcc_IgnoreChangesOnlyIgnoredAttributeDiffers(t *testing.T) {
	api, provider, swaggerURL := newIgnoreChangesTestProvider(t)
	resource.Test(t, resource.TestCase{
		IsUnitTest:                true,
		ProviderFactories:         testAccProviders(provider),
		PreCheck:                  func() { testAccPreCheck(t, swaggerURL) },
		PreventPostDestroyRefresh: true,
		Steps: []resource.TestStep{
			{Config: getFileContents(t, "data/gray_box_test_data/ignore-changes/test_stage_1.tf")},
			{
				Config: getFileContents(t, "data/gray_box_test_data/ignore-changes/test_stage_only_ignored.tf"),
				Check: func(s *terraform.State) error {
					assert.Len(t, api.puts, 0, "only an ignored attribute differs, no update request is expected")
					assert.Equal(t, "small", s.RootModule().Resources[openAPIResourceStateCDN].Primary.Attributes["node_size"])
					return nil
				},
			},
		},
	})
}

// TestAcc_IgnoreChangesOrderInsensitiveLists covers FR-005 for lists flagged x-terraform-ignore-order (the Kafka
// data_centre/tag case). Ignoring data_centre[0].tag[0].value keeps the API's current tag list while the changed sibling
// data_centre[0].node_size is still sent. A reorder alone is covered by the unit tests: Terraform core applies the index of
// ignore_changes to the configured order, so a reordered configuration changes what data_centre[0].tag[0] refers to.
func TestAcc_IgnoreChangesOrderInsensitiveLists(t *testing.T) {
	swagger := getFileContents(t, "data/gray_box_test_data/ignore-changes-ignore-order/openapi.yaml")
	api := &ignoreChangesAPI{}
	apiServer := httptest.NewServer(api.handler(t))
	apiHost := apiServer.URL[7:]
	swaggerServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(fmt.Sprintf(swagger, apiHost)))
	}))
	stage1 := getFileContents(t, "data/gray_box_test_data/ignore-changes-ignore-order/test_stage_1.tf")
	stage2 := getFileContents(t, "data/gray_box_test_data/ignore-changes-ignore-order/test_stage_2.tf")

	p := openapi.ProviderOpenAPI{ProviderName: providerName}
	provider, err := p.CreateSchemaProviderFromServiceConfiguration(&openapi.ServiceConfigStub{SwaggerURL: swaggerServer.URL})
	assert.NoError(t, err)

	resource.Test(t, resource.TestCase{
		IsUnitTest:                true,
		ProviderFactories:         testAccProviders(provider),
		PreCheck:                  func() { testAccPreCheck(t, swaggerServer.URL) },
		PreventPostDestroyRefresh: true,
		Steps: []resource.TestStep{
			{Config: stage1},
			{
				// someone changes the tag in the console, outside Terraform
				PreConfig: func() {
					api.changeOutsideTerraform("data_centre", []interface{}{map[string]interface{}{
						"name": "dc1", "node_size": "small",
						"tag": []interface{}{
							map[string]interface{}{"key": "age", "value": "console"},
							map[string]interface{}{"key": "color", "value": "purpose"},
						},
					}})
				},
				Config: stage2,
				Check: func(s *terraform.State) error {
					assert.Len(t, api.puts, 1)
					expected := map[string]interface{}{
						"label": "b",
						"data_centre": []interface{}{map[string]interface{}{
							"name": "dc1", "node_size": "large",
							"tag": []interface{}{
								map[string]interface{}{"key": "age", "value": "console"},
								map[string]interface{}{"key": "color", "value": "purpose"},
							},
						}},
					}
					assert.Equal(t, expected, api.puts[0], "the ignored tag list keeps the API value, the sibling node_size is updated")
					return nil
				},
			},
		},
	})
}

// TestAcc_IgnoreChangesOrderInsensitiveListsReorder: tags that are only reordered in the configuration are no difference,
// so the update must send the configured tags (not replace them with the API's list) together with the changed node_size,
// while the ignored label keeps the API value.
func TestAcc_IgnoreChangesOrderInsensitiveListsReorder(t *testing.T) {
	swagger := getFileContents(t, "data/gray_box_test_data/ignore-changes-ignore-order/openapi.yaml")
	api := &ignoreChangesAPI{}
	apiServer := httptest.NewServer(api.handler(t))
	apiHost := apiServer.URL[7:]
	swaggerServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(fmt.Sprintf(swagger, apiHost)))
	}))
	stage1 := getFileContents(t, "data/gray_box_test_data/ignore-changes-ignore-order/test_reorder_stage_1.tf")
	stage2 := getFileContents(t, "data/gray_box_test_data/ignore-changes-ignore-order/test_reorder_stage_2.tf")

	p := openapi.ProviderOpenAPI{ProviderName: providerName}
	provider, err := p.CreateSchemaProviderFromServiceConfiguration(&openapi.ServiceConfigStub{SwaggerURL: swaggerServer.URL})
	assert.NoError(t, err)

	resource.Test(t, resource.TestCase{
		IsUnitTest:                true,
		ProviderFactories:         testAccProviders(provider),
		PreCheck:                  func() { testAccPreCheck(t, swaggerServer.URL) },
		PreventPostDestroyRefresh: true,
		Steps: []resource.TestStep{
			{Config: stage1},
			{
				Config: stage2,
				Check: func(s *terraform.State) error {
					if !assert.Len(t, api.puts, 1) {
						return nil
					}
					dataCentre := api.puts[0]["data_centre"].([]interface{})[0].(map[string]interface{})
					assert.Equal(t, "a", api.puts[0]["label"], "the ignored label keeps the API value")
					assert.Equal(t, "large", dataCentre["node_size"], "the changed sibling is sent")
					assert.Equal(t, []interface{}{
						map[string]interface{}{"key": "color", "value": "purpose"},
						map[string]interface{}{"key": "age", "value": "old"},
					}, dataCentre["tag"], "a reorder alone is not a difference: the tags are not replaced by the API list")
					return nil
				},
			},
		},
	})
}

// newOrderInsensitiveListsProvider starts the stub API for one of the ignore-changes-ignore-order* swagger documents
func newOrderInsensitiveListsProvider(t *testing.T, dataDir string) (*ignoreChangesAPI, *schema.Provider, string) {
	swagger := getFileContents(t, "data/gray_box_test_data/"+dataDir+"/openapi.yaml")
	api := &ignoreChangesAPI{}
	apiServer := httptest.NewServer(api.handler(t))
	apiHost := apiServer.URL[7:]
	swaggerServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(fmt.Sprintf(swagger, apiHost)))
	}))
	p := openapi.ProviderOpenAPI{ProviderName: providerName}
	provider, err := p.CreateSchemaProviderFromServiceConfiguration(&openapi.ServiceConfigStub{SwaggerURL: swaggerServer.URL})
	assert.NoError(t, err)
	return api, provider, swaggerServer.URL
}

func tagValues(key, value string) map[string]interface{} {
	return map[string]interface{}{"key": key, "value": value}
}

// TestAcc_IgnoreChangesOrderInsensitiveListsDifferentLengths: ignoring the whole tag list while the configuration holds
// more tags than the API keeps the API's tag list (the lengths differ).
func TestAcc_IgnoreChangesOrderInsensitiveListsDifferentLengths(t *testing.T) {
	dir := "ignore-changes-ignore-order"
	api, provider, swaggerURL := newOrderInsensitiveListsProvider(t, dir)
	resource.Test(t, resource.TestCase{
		IsUnitTest:                true,
		ProviderFactories:         testAccProviders(provider),
		PreCheck:                  func() { testAccPreCheck(t, swaggerURL) },
		PreventPostDestroyRefresh: true,
		Steps: []resource.TestStep{
			{Config: getFileContents(t, "data/gray_box_test_data/"+dir+"/test_stage_1.tf")},
			{
				PreConfig: func() {
					api.changeOutsideTerraform("data_centre", []interface{}{map[string]interface{}{
						"name": "dc1", "node_size": "small",
						"tag": []interface{}{tagValues("age", "console"), tagValues("color", "purpose")},
					}})
				},
				Config: getFileContents(t, "data/gray_box_test_data/"+dir+"/test_length_stage_2.tf"),
				Check: func(s *terraform.State) error {
					if !assert.Len(t, api.puts, 1) {
						return nil
					}
					dataCentre := api.puts[0]["data_centre"].([]interface{})[0].(map[string]interface{})
					assert.Equal(t, "b", api.puts[0]["label"])
					assert.Equal(t, []interface{}{tagValues("age", "console"), tagValues("color", "purpose")}, dataCentre["tag"],
						"the API tag list is kept, the third configured tag is not sent")
					return nil
				},
			},
		},
	})
}

// TestAcc_IgnoreChangesOrderInsensitiveListsLeaf: an order-insensitive list that is not nested in another list. Ignoring
// one attribute of one item keeps the API's current value for that attribute only; the other tag change is sent in the
// same apply and the plan is empty afterwards (spec FR-005).
func TestAcc_IgnoreChangesOrderInsensitiveListsLeaf(t *testing.T) {
	dir := "ignore-changes-ignore-order-leaf"
	api, provider, swaggerURL := newOrderInsensitiveListsProvider(t, dir)
	resource.Test(t, resource.TestCase{
		IsUnitTest:                true,
		ProviderFactories:         testAccProviders(provider),
		PreCheck:                  func() { testAccPreCheck(t, swaggerURL) },
		PreventPostDestroyRefresh: true,
		Steps: []resource.TestStep{
			{Config: getFileContents(t, "data/gray_box_test_data/"+dir+"/test_stage_1.tf")},
			{
				PreConfig: func() {
					api.changeOutsideTerraform("tag", []interface{}{tagValues("age", "console"), tagValues("color", "purpose")})
				},
				Config: getFileContents(t, "data/gray_box_test_data/"+dir+"/test_stage_2.tf"),
				Check: func(s *terraform.State) error {
					if !assert.Len(t, api.puts, 1) {
						return nil
					}
					assert.Equal(t, "b", api.puts[0]["label"], "the non-ignored attribute outside the list is still updated")
					assert.Equal(t, []interface{}{tagValues("color", "changedInHCL"), tagValues("age", "console")}, api.puts[0]["tag"],
						"only the ignored age value keeps the API value, the color change is sent")
					return nil
				},
			},
		},
	})
}

// TestAcc_IgnoreChangesOrderInsensitiveListsOwnAttribute: node_size, an attribute of the data_centre item itself, is
// ignored. The item is paired with the prior one by its name, so only node_size keeps the API value and the tag change
// made in the same apply is sent.
func TestAcc_IgnoreChangesOrderInsensitiveListsOwnAttribute(t *testing.T) {
	dir := "ignore-changes-ignore-order"
	api, provider, swaggerURL := newOrderInsensitiveListsProvider(t, dir)
	resource.Test(t, resource.TestCase{
		IsUnitTest:                true,
		ProviderFactories:         testAccProviders(provider),
		PreCheck:                  func() { testAccPreCheck(t, swaggerURL) },
		PreventPostDestroyRefresh: true,
		Steps: []resource.TestStep{
			{Config: getFileContents(t, "data/gray_box_test_data/"+dir+"/test_stage_1.tf")},
			{
				PreConfig: func() {
					api.changeOutsideTerraform("data_centre", []interface{}{map[string]interface{}{
						"name": "dc1", "node_size": "console-size",
						"tag": []interface{}{tagValues("age", "old"), tagValues("color", "purpose")},
					}})
				},
				Config: getFileContents(t, "data/gray_box_test_data/"+dir+"/test_scalar_stage_2.tf"),
				Check: func(s *terraform.State) error {
					if !assert.Len(t, api.puts, 1) {
						return nil
					}
					dataCentre := api.puts[0]["data_centre"].([]interface{})[0].(map[string]interface{})
					assert.Equal(t, "b", api.puts[0]["label"])
					assert.Equal(t, "console-size", dataCentre["node_size"], "the ignored node_size keeps the API value")
					assert.Equal(t, []interface{}{tagValues("age", "newTag"), tagValues("color", "purpose")}, dataCentre["tag"],
						"the tag change is sent, only node_size is kept")
					return nil
				},
			},
		},
	})
}

// TestAcc_IgnoreChangesOrderInsensitiveListsUnpairableItem: the ignored tag shares no attribute with a prior tag (both its
// key and its value are ignored), so it cannot be paired and the whole list keeps the API value as the fallback.
func TestAcc_IgnoreChangesOrderInsensitiveListsUnpairableItem(t *testing.T) {
	dir := "ignore-changes-ignore-order-leaf"
	api, provider, swaggerURL := newOrderInsensitiveListsProvider(t, dir)
	resource.Test(t, resource.TestCase{
		IsUnitTest:                true,
		ProviderFactories:         testAccProviders(provider),
		PreCheck:                  func() { testAccPreCheck(t, swaggerURL) },
		PreventPostDestroyRefresh: true,
		Steps: []resource.TestStep{
			{Config: getFileContents(t, "data/gray_box_test_data/"+dir+"/test_stage_1.tf")},
			{
				PreConfig: func() {
					api.changeOutsideTerraform("tag", []interface{}{tagValues("age", "console"), tagValues("color", "purpose")})
				},
				Config: getFileContents(t, "data/gray_box_test_data/"+dir+"/test_unpairable_stage_2.tf"),
				Check: func(s *terraform.State) error {
					if !assert.Len(t, api.puts, 1) {
						return nil
					}
					assert.Equal(t, "b", api.puts[0]["label"])
					assert.Equal(t, []interface{}{tagValues("age", "console"), tagValues("color", "purpose")}, api.puts[0]["tag"],
						"the ignored tag cannot be paired, so the whole list keeps the API value")
					return nil
				},
			},
		},
	})
}

// TestAcc_IgnoreChangesOrderInsensitiveListsComputedAttribute (FR-007): a computed attribute the API adds to every item
// (tag_id) is no difference, so the configured list is sent as configured and not replaced by the API's list.
func TestAcc_IgnoreChangesOrderInsensitiveListsComputedAttribute(t *testing.T) {
	dir := "ignore-changes-ignore-order-leaf"
	api, provider, swaggerURL := newOrderInsensitiveListsProvider(t, dir)
	withID := func(key, value, id string) map[string]interface{} {
		return map[string]interface{}{"key": key, "value": value, "tag_id": id}
	}
	resource.Test(t, resource.TestCase{
		IsUnitTest:                true,
		ProviderFactories:         testAccProviders(provider),
		PreCheck:                  func() { testAccPreCheck(t, swaggerURL) },
		PreventPostDestroyRefresh: true,
		Steps: []resource.TestStep{
			{Config: getFileContents(t, "data/gray_box_test_data/"+dir+"/test_stage_1.tf")},
			{
				PreConfig: func() {
					api.changeOutsideTerraform("tag", []interface{}{withID("age", "old", "t1"), withID("color", "purpose", "t2")})
				},
				Config: getFileContents(t, "data/gray_box_test_data/"+dir+"/test_computed_stage_2.tf"),
				Check: func(s *terraform.State) error {
					if !assert.Len(t, api.puts, 1) {
						return nil
					}
					assert.Equal(t, "b", api.puts[0]["label"])
					assert.Equal(t, []interface{}{tagValues("age", "old"), tagValues("color", "purpose")}, api.puts[0]["tag"],
						"the configured tags are sent, without the computed tag_id the API added")
					return nil
				},
			},
		},
	})
}

// TestAcc_IgnoreChangesMultiDataCentre covers INS-45117 FR-012 and FR-013: a resource with two data centres where whole
// items or the same attribute of several items are listed in ignore_changes by their configured index.
func TestAcc_IgnoreChangesMultiDataCentre(t *testing.T) {
	dir := "data/gray_box_test_data/ignore-changes-multi-data-centre/"
	swagger := getFileContents(t, dir+"openapi.yaml")
	api := &ignoreChangesAPI{}
	apiServer := httptest.NewServer(api.handler(t))
	apiHost := apiServer.URL[7:]
	swaggerServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(fmt.Sprintf(swagger, apiHost)))
	}))
	stage1 := getFileContents(t, dir+"test_stage_1.tf")
	stage2 := getFileContents(t, dir+"test_stage_2.tf")
	stage3 := getFileContents(t, dir+"test_stage_3.tf")
	stage4 := getFileContents(t, dir+"test_stage_4.tf")

	p := openapi.ProviderOpenAPI{ProviderName: providerName}
	provider, err := p.CreateSchemaProviderFromServiceConfiguration(&openapi.ServiceConfigStub{SwaggerURL: swaggerServer.URL})
	assert.NoError(t, err)

	tag := func(key, value string) map[string]interface{} {
		return map[string]interface{}{"key": key, "value": value}
	}
	dc := func(name, nodeSize string, tags ...interface{}) map[string]interface{} {
		return map[string]interface{}{"name": name, "node_size": nodeSize, "tag": tags}
	}

	resource.Test(t, resource.TestCase{
		IsUnitTest:                true,
		ProviderFactories:         testAccProviders(provider),
		PreCheck:                  func() { testAccPreCheck(t, swaggerServer.URL) },
		PreventPostDestroyRefresh: true,
		Steps: []resource.TestStep{
			{Config: stage1},
			{
				// someone changes the second data centre in the console, outside Terraform
				PreConfig: func() {
					api.changeOutsideTerraform("data_centre", []interface{}{
						dc("dc1", "small", tag("age", "old")),
						dc("dc2", "console", tag("x", "console")),
					})
				},
				Config: stage2,
				Check: func(s *terraform.State) error {
					assert.Len(t, api.puts, 1)
					expected := map[string]interface{}{
						"label": "b",
						"data_centre": []interface{}{
							dc("dc1", "large", tag("age", "old")),
							dc("dc2", "console", tag("x", "console")),
						},
					}
					assert.Equal(t, expected, api.puts[0], "data_centre[0] gets its change, data_centre[1] keeps the API version")
					return nil
				},
			},
			{
				Config: stage3,
				Check: func(s *terraform.State) error {
					assert.Len(t, api.puts, 1, "every difference is ignored, so no further update is sent")
					return nil
				},
			},
			{
				Config: stage4,
				Check: func(s *terraform.State) error {
					assert.Len(t, api.puts, 2)
					expected := map[string]interface{}{
						"label": "c",
						"data_centre": []interface{}{
							dc("dc1", "large", tag("age", "new")),
							dc("dc2", "console", tag("x", "console")),
						},
					}
					assert.Equal(t, expected, api.puts[1], "each node_size keeps its own API value, the tag change and the label are sent")
					return nil
				},
			},
		},
	})
}

// TestAcc_IgnoreChangesMultiDataCentreUnpairable: an ignored data centre that cannot be paired with exactly one prior
// item (FR-013) makes the whole data_centre list keep the API's version, with a warning, instead of guessing.
func TestAcc_IgnoreChangesMultiDataCentreUnpairable(t *testing.T) {
	dir := "data/gray_box_test_data/ignore-changes-multi-data-centre/"
	swagger := getFileContents(t, dir+"openapi.yaml")
	api := &ignoreChangesAPI{}
	apiServer := httptest.NewServer(api.handler(t))
	apiHost := apiServer.URL[7:]
	swaggerServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(fmt.Sprintf(swagger, apiHost)))
	}))
	stage1 := getFileContents(t, dir+"test_stage_1.tf")
	stage2 := getFileContents(t, dir+"test_unpairable_stage_2.tf")

	p := openapi.ProviderOpenAPI{ProviderName: providerName}
	provider, err := p.CreateSchemaProviderFromServiceConfiguration(&openapi.ServiceConfigStub{SwaggerURL: swaggerServer.URL})
	assert.NoError(t, err)

	tag := func(key, value string) map[string]interface{} {
		return map[string]interface{}{"key": key, "value": value}
	}
	dc := func(name, nodeSize string, tags ...interface{}) map[string]interface{} {
		return map[string]interface{}{"name": name, "node_size": nodeSize, "tag": tags}
	}

	resource.Test(t, resource.TestCase{
		IsUnitTest:                true,
		ProviderFactories:         testAccProviders(provider),
		PreCheck:                  func() { testAccPreCheck(t, swaggerServer.URL) },
		PreventPostDestroyRefresh: true,
		Steps: []resource.TestStep{
			{Config: stage1},
			{
				Config: stage2,
				Check: func(s *terraform.State) error {
					assert.Len(t, api.puts, 1)
					assert.Equal(t, []interface{}{
						dc("dc1", "small", tag("age", "old")),
						dc("dc2", "small", tag("x", "1")),
					}, api.puts[0]["data_centre"], "the API's whole data_centre list is sent")
					return nil
				},
				// the change of the first data centre shown in the plan is not sent: the documented whole-list exception
				ExpectNonEmptyPlan: true,
			},
		},
	})
}

// TestAcc_IgnoreChangesRemovedWithDefault covers INS-45117 FR-014: an attribute that has a default value and is removed
// from the configuration goes back to its default, even though the API holds another value (changed in the console).
func TestAcc_IgnoreChangesRemovedWithDefault(t *testing.T) {
	api, provider, swaggerURL := newIgnoreChangesTestProviderWithSwagger(t, "data/gray_box_test_data/ignore-changes-default/openapi.yaml")
	resource.Test(t, resource.TestCase{
		IsUnitTest:                true,
		ProviderFactories:         testAccProviders(provider),
		PreCheck:                  func() { testAccPreCheck(t, swaggerURL) },
		PreventPostDestroyRefresh: true,
		Steps: []resource.TestStep{
			{Config: getFileContents(t, "data/gray_box_test_data/ignore-changes-default/test_stage_1.tf")},
			{
				// someone changes tier in the console, outside Terraform
				PreConfig: func() { api.changeOutsideTerraform("tier", "gold") },
				Config:    getFileContents(t, "data/gray_box_test_data/ignore-changes-default/test_stage_2.tf"),
				Check: func(s *terraform.State) error {
					assert.Len(t, api.puts, 1)
					assert.Equal(t, map[string]interface{}{"label": "b", "tier": "standard"}, api.puts[0], "the default is sent, not the console value")
					return nil
				},
			},
		},
	})
}

// TestAcc_IgnoreChangesOmittedWithDefault covers INS-45117 FR-014 (T071): an attribute that has a default value is removed from
// the configuration AND listed in ignore_changes. It is not treated as an ignored attribute by the provider; Terraform core keeps
// the refreshed value (the console value) in the plan and the update sends the value the plan shows, so the console value is
// kept and the plan is empty afterwards. With -refresh=false the plan would show the stale state value instead.
func TestAcc_IgnoreChangesOmittedWithDefault(t *testing.T) {
	api, provider, swaggerURL := newIgnoreChangesTestProviderWithSwagger(t, "data/gray_box_test_data/ignore-changes-default/openapi.yaml")
	resource.Test(t, resource.TestCase{
		IsUnitTest:                true,
		ProviderFactories:         testAccProviders(provider),
		PreCheck:                  func() { testAccPreCheck(t, swaggerURL) },
		PreventPostDestroyRefresh: true,
		Steps: []resource.TestStep{
			{Config: getFileContents(t, "data/gray_box_test_data/ignore-changes-default/test_stage_1.tf")},
			{
				// someone changes tier in the console, outside Terraform
				PreConfig: func() { api.changeOutsideTerraform("tier", "gold") },
				Config:    getFileContents(t, "data/gray_box_test_data/ignore-changes-default/test_stage_3.tf"),
				Check: func(s *terraform.State) error {
					assert.Len(t, api.puts, 1)
					assert.Equal(t, map[string]interface{}{"label": "c", "tier": "gold"}, api.puts[0], "the value the plan shows (the refreshed console value) is sent")
					return nil
				},
			},
		},
	})
}

// TestAcc_IgnoreChangesOmittedComputed covers INS-45117 FR-015 (the DoorDash case): attributes computed by the API
// (x-terraform-computed: tieredStorage, tagManagementEnabled) that are missing from the configuration, with or without
// ignore_changes, are sent with the value the API holds and never with false.
func TestAcc_IgnoreChangesOmittedComputed(t *testing.T) {
	api, provider, swaggerURL := newIgnoreChangesTestProviderWithSwagger(t, "data/gray_box_test_data/ignore-changes-computed/openapi.yaml")
	resource.Test(t, resource.TestCase{
		IsUnitTest:                true,
		ProviderFactories:         testAccProviders(provider),
		PreCheck:                  func() { testAccPreCheck(t, swaggerURL) },
		PreventPostDestroyRefresh: true,
		Steps: []resource.TestStep{
			{Config: getFileContents(t, "data/gray_box_test_data/ignore-changes-computed/test_stage_1.tf")},
			{
				// the API (or someone in the console) enables both features, outside Terraform
				PreConfig: func() {
					api.changeOutsideTerraform("tieredStorage", true)
					api.changeOutsideTerraform("tagManagementEnabled", true)
				},
				Config: getFileContents(t, "data/gray_box_test_data/ignore-changes-computed/test_stage_2.tf"),
				Check: func(s *terraform.State) error {
					assert.Len(t, api.puts, 1)
					assert.Equal(t, map[string]interface{}{"label": "b", "tieredStorage": true, "tagManagementEnabled": true}, api.puts[0], "ignore_changes named, attributes omitted")
					return nil
				},
			},
			{
				Config: getFileContents(t, "data/gray_box_test_data/ignore-changes-computed/test_stage_3.tf"),
				Check: func(s *terraform.State) error {
					assert.Len(t, api.puts, 2)
					assert.Equal(t, map[string]interface{}{"label": "c", "tieredStorage": true, "tagManagementEnabled": true}, api.puts[1], "no ignore_changes at all, attributes omitted")
					return nil
				},
			},
		},
	})
}

// TestAcc_IgnoreChangesRemoteUnset covers INS-45117 FR-016: an attribute added to the configuration and listed in ignore_changes
// while the API holds no value for it (Terraform keeps the prior null in the plan) is left out of the update request, the value
// in the configuration is not sent; a value the API does hold, including an empty string, is sent.
func TestAcc_IgnoreChangesRemoteUnset(t *testing.T) {
	dir := "data/gray_box_test_data/ignore-changes-remote-unset/"
	testCases := []struct {
		name     string
		swagger  string
		stage    string
		before   func(api *ignoreChangesAPI)
		expected map[string]interface{}
	}{
		{
			name:     "attribute the API does not hold",
			swagger:  "openapi.yaml",
			stage:    "test_stage_2.tf",
			before:   func(api *ignoreChangesAPI) {},
			expected: map[string]interface{}{"label": "b"},
		},
		{
			name:     "attribute that is an empty string in the API: a value, sent as it is",
			swagger:  "openapi.yaml",
			stage:    "test_stage_2.tf",
			before:   func(api *ignoreChangesAPI) { api.changeOutsideTerraform("description", "") },
			expected: map[string]interface{}{"label": "b", "description": ""},
		},
		{
			name:     "attribute that the API holds with a value: the API value is sent",
			swagger:  "openapi.yaml",
			stage:    "test_stage_2.tf",
			before:   func(api *ignoreChangesAPI) { api.changeOutsideTerraform("description", "console") },
			expected: map[string]interface{}{"label": "b", "description": "console"},
		},
		{
			name:     "nested object the API does not hold",
			swagger:  "openapi-object.yaml",
			stage:    "test_stage_3.tf",
			before:   func(api *ignoreChangesAPI) {},
			expected: map[string]interface{}{"label": "c"},
		},
	}
	for _, tc := range testCases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			api, provider, swaggerURL := newIgnoreChangesTestProviderWithSwagger(t, dir+tc.swagger)
			resource.Test(t, resource.TestCase{
				IsUnitTest:                true,
				ProviderFactories:         testAccProviders(provider),
				PreCheck:                  func() { testAccPreCheck(t, swaggerURL) },
				PreventPostDestroyRefresh: true,
				Steps: []resource.TestStep{
					{Config: getFileContents(t, dir+"test_stage_1.tf")},
					{
						PreConfig: func() { tc.before(api) },
						Config:    getFileContents(t, dir+tc.stage),
						Check: func(s *terraform.State) error {
							assert.Len(t, api.puts, 1)
							assert.Equal(t, tc.expected, api.puts[0])
							return nil
						},
					},
				},
			})
		})
	}
}

// TestAcc_IgnoreChangesOmittedComputedList covers INS-45117 FR-017 and the single-item rule of FR-015 (the DoorDash case with the
// real structure of the Kafka cluster): the computed lists tiered_storage and two_factor_delete and the computed
// data_centre[0].tag_management_enabled are omitted from the configuration, with and without ignore_changes. The update sends
// the API's current values, never [] and never false; when the API holds no list the keys are left out.
func TestAcc_IgnoreChangesOmittedComputedList(t *testing.T) {
	dir := "data/gray_box_test_data/ignore-changes-computed-list/"
	apiLists := func(api *ignoreChangesAPI, holdLists bool) {
		dc := map[string]interface{}{"name": "dc1", "tagManagementEnabled": true}
		if holdLists {
			dc["awsSettings"] = []interface{}{map[string]interface{}{"vpcId": "vpc-1"}}
		}
		api.changeOutsideTerraform("dataCentres", []interface{}{dc})
		if holdLists {
			api.changeOutsideTerraform("tieredStorage", []interface{}{map[string]interface{}{"bucket": "b1"}})
			api.changeOutsideTerraform("twoFactorDelete", []interface{}{map[string]interface{}{"confirmationEmail": "a@b.c", "confirmationPhoneNumber": "123"}})
		} else {
			api.changeOutsideTerraform("tieredStorage", nil)
			api.changeOutsideTerraform("twoFactorDelete", nil)
		}
	}
	dataCentre := []interface{}{map[string]interface{}{"name": "dc1", "tagManagementEnabled": true}}
	dataCentreWithAws := []interface{}{map[string]interface{}{"name": "dc1", "tagManagementEnabled": true, "awsSettings": []interface{}{map[string]interface{}{"vpcId": "vpc-1"}}}}
	testCases := []struct {
		name      string
		holdLists bool
		expected  func(label string) map[string]interface{}
	}{
		{
			name:      "the API holds both lists",
			holdLists: true,
			expected: func(label string) map[string]interface{} {
				return map[string]interface{}{"label": label, "dataCentres": dataCentreWithAws,
					"tieredStorage":   []interface{}{map[string]interface{}{"bucket": "b1"}},
					"twoFactorDelete": []interface{}{map[string]interface{}{"confirmationEmail": "a@b.c", "confirmationPhoneNumber": "123"}}}
			},
		},
		{
			name:      "the API holds no list: the keys are left out",
			holdLists: false,
			expected: func(label string) map[string]interface{} {
				return map[string]interface{}{"label": label, "dataCentres": dataCentre}
			},
		},
	}
	for _, tc := range testCases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			api, provider, swaggerURL := newIgnoreChangesTestProviderWithSwagger(t, dir+"openapi.yaml")
			resource.Test(t, resource.TestCase{
				IsUnitTest:                true,
				ProviderFactories:         testAccProviders(provider),
				PreCheck:                  func() { testAccPreCheck(t, swaggerURL) },
				PreventPostDestroyRefresh: true,
				Steps: []resource.TestStep{
					{Config: getFileContents(t, dir+"test_stage_1.tf")},
					{
						PreConfig: func() { apiLists(api, tc.holdLists) },
						Config:    getFileContents(t, dir+"test_stage_2.tf"),
						Check: func(s *terraform.State) error {
							assert.Len(t, api.puts, 1)
							assert.Equal(t, tc.expected("b"), api.puts[0], "ignore_changes named, attributes omitted")
							return nil
						},
					},
					{
						Config: getFileContents(t, dir+"test_stage_3.tf"),
						Check: func(s *terraform.State) error {
							assert.Len(t, api.puts, 2)
							assert.Equal(t, tc.expected("c"), api.puts[1], "no ignore_changes at all, attributes omitted")
							return nil
						},
					},
				},
			})
		})
	}
}
