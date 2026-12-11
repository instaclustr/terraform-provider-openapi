package openapi

import (
	"context"
	"errors"
	"fmt"
	"github.com/hashicorp/go-cty/cty"
	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"io/ioutil"
	"log"
	"net/http"
	"reflect"
	"strconv"
	"strings"

	"github.com/dikhan/terraform-provider-openapi/v3/openapi/openapierr"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
)

func crudWithContext(crudFunc func(data *schema.ResourceData, i interface{}) error, timeoutFor string, resourceName string) func(context.Context, *schema.ResourceData, interface{}) diag.Diagnostics {
	return func(ctx context.Context, data *schema.ResourceData, i interface{}) diag.Diagnostics {
		errChan := make(chan error, 1)
		go func() { errChan <- crudFunc(data, i) }()
		select {
		case <-ctx.Done():
			return diag.Errorf("%s: '%s' %s timeout is %s", ctx.Err(), resourceName, timeoutFor, data.Timeout(timeoutFor))
		case err := <-errChan:
			if err != nil {
				return diag.FromErr(err)
			}
		}
		return nil
	}
}

func checkHTTPStatusCode(openAPIResource SpecResource, res *http.Response, expectedHTTPStatusCodes []int) error {
	if !responseContainsExpectedStatus(expectedHTTPStatusCodes, res.StatusCode) {
		var resBody string
		if res.Body != nil {
			b, err := ioutil.ReadAll(res.Body)
			if err != nil {
				return fmt.Errorf("[resource='%s'] HTTP Response Status Code %d - Error '%s' occurred while reading the response body", openAPIResource.GetResourceName(), res.StatusCode, err)
			}
			if b != nil && len(b) > 0 {
				resBody = string(b)
			}
		}
		switch res.StatusCode {
		case http.StatusUnauthorized:
			return fmt.Errorf("[resource='%s'] HTTP Response Status Code %d - Unauthorized: API access is denied due to invalid credentials (%s)", openAPIResource.GetResourceName(), res.StatusCode, resBody)
		case http.StatusNotFound:
			return &openapierr.NotFoundError{OriginalError: fmt.Errorf("HTTP Response Status Code %d - Not Found. Could not find resource instance: %s", res.StatusCode, resBody)}
		default:
			return fmt.Errorf("[resource='%s'] HTTP Response Status Code %d not matching expected one %v (%s)", openAPIResource.GetResourceName(), res.StatusCode, expectedHTTPStatusCodes, resBody)
		}
	}
	return nil
}

func responseContainsExpectedStatus(expectedStatusCodes []int, responseStatusCode int) bool {
	for _, expectedStatusCode := range expectedStatusCodes {
		if expectedStatusCode == responseStatusCode {
			return true
		}
	}
	return false
}

func getParentIDsAndResourcePath(openAPIResource SpecResource, data *schema.ResourceData) (parentIDs []string, resourcePath string, err error) {
	parentIDs, err = getParentIDs(openAPIResource, data)
	if err != nil {
		return nil, "", err
	}
	resourcePath, err = openAPIResource.getResourcePath(parentIDs)
	if err != nil {
		return nil, "", err
	}
	return
}

func getParentIDs(openAPIResource SpecResource, data *schema.ResourceData) ([]string, error) {
	if openAPIResource == nil {
		return []string{}, errors.New("can't get parent ids from an empty SpecResource")
	}
	if data == nil {
		return []string{}, errors.New("can't get parent ids from a nil ResourceData")
	}
	parentResourceInfo := openAPIResource.GetParentResourceInfo()
	if parentResourceInfo != nil {
		parentResourceNames := parentResourceInfo.GetParentPropertiesNames()
		parentIDs := []string{}
		for _, parentResourceName := range parentResourceNames {
			parentResourceID := data.Get(parentResourceName)
			if parentResourceID == nil {
				return nil, fmt.Errorf("could not find ID value in the state file for subresource parent property '%s'", parentResourceName)
			}
			parentIDs = append(parentIDs, parentResourceID.(string))
		}
		return parentIDs, nil
	}
	return []string{}, nil
}

// updateStateWithPayloadData is in charge of saving the given payload into the state file keeping for list properties the
// same order as the input (if the list property has the IgnoreItemsOrder set to true). The property names are converted into compliant terraform names if needed.
// The property names are converted into compliant terraform names if needed.
func updateStateWithPayloadData(openAPIResource SpecResource, remoteData map[string]interface{}, resourceLocalData *schema.ResourceData) error {
	return updateStateWithPayloadDataAndOptions(openAPIResource, remoteData, resourceLocalData, true)
}

// dataSourceUpdateStateWithPayloadData is in charge of saving the given payload into the state file keeping for list properties the
// same order received by the API. The property names are converted into compliant terraform names if needed.
func dataSourceUpdateStateWithPayloadData(openAPIResource SpecResource, remoteData map[string]interface{}, resourceLocalData *schema.ResourceData) error {
	return updateStateWithPayloadDataAndOptions(openAPIResource, remoteData, resourceLocalData, false)
}

// updateStateWithPayloadDataAndOptions is in charge of saving the given payload into the state file AND if the ignoreListOrder is enabled
// it will go ahead and compare the items in the list (input vs remote) for properties of type list and the flag 'IgnoreItemsOrder' set to true
// The property names are converted into compliant terraform names if needed.
func updateStateWithPayloadDataAndOptions(openAPIResource SpecResource, remoteData map[string]interface{}, resourceLocalData *schema.ResourceData, ignoreListOrderEnabled bool) error {
	resourceSchema, err := openAPIResource.GetResourceSchema()
	if err != nil {
		return err
	}
	var terraformConfigObject map[string]interface{}
	if resourceLocalData != nil {
		terraformConfigObject = getTerraformConfigObject(resourceLocalData.GetRawConfig()).(map[string]interface{})
	} else {
		return nil
	}
	for propertyName, propertyRemoteValue := range remoteData {
		property, err := resourceSchema.getProperty(propertyName)
		if err != nil {
			log.Printf("[WARN] The API returned a property that is not specified in the resource's schema definition in the OpenAPI document - error = %s", err)
			continue
		}
		if property.isPropertyNamedID() {
			continue
		}

		propValue := propertyRemoteValue
		var propertyLocalStateValue interface{}
		if len(terraformConfigObject) > 0 && !property.isReadOnly() {
			propertyLocalStateValue = terraformConfigObject[property.GetTerraformCompliantPropertyName()]
		} else {
			propertyLocalStateValue = resourceLocalData.Get(property.GetTerraformCompliantPropertyName())
		}

		if ignoreListOrderEnabled && property.shouldIgnoreOrder() {
			propValue = processIgnoreOrderIfEnabled(*property, propertyLocalStateValue, propertyRemoteValue)
		}

		value, err := convertPayloadToLocalStateDataValue(property, propValue, propertyLocalStateValue)
		if err != nil {
			return err
		}
		if value != nil {
			if err := setResourceDataProperty(*property, value, resourceLocalData); err != nil {
				return err
			}
		}
	}
	return nil
}

// processIgnoreOrderIfEnabled checks whether the property has enabled the `IgnoreItemsOrder` field and if so, goes ahead
// and returns a new list trying to match as much as possible the input order from the user (not remotes). The following use
// cases are supported:
// Use case 0: The desired state for an array property (input from user, inputPropertyValue) contains items in certain order AND the remote state (remoteValue) comes back with the same items in the same order.
// Use case 1: The desired state for an array property (input from user, inputPropertyValue) contains items in certain order BUT the remote state (remoteValue) comes back with the same items in different order.
// Use case 2: The desired state for an array property (input from user, inputPropertyValue) contains items in certain order BUT the remote state (remoteValue) comes back with the same items in different order PLUS new ones.
// Use case 3: The desired state for an array property (input from user, inputPropertyValue) contains items in certain order BUT the remote state (remoteValue) comes back with a shorter list where the remaining elems match the inputs.
// Use case 4: The desired state for an array property (input from user, inputPropertyValue) contains items in certain order BUT the remote state (remoteValue) some back with the list with the same size but some elems were updated
func processIgnoreOrderIfEnabled(property SpecSchemaDefinitionProperty, inputPropertyValue, remoteValue interface{}) interface{} {
	if inputPropertyValue == nil || remoteValue == nil { // treat remote as the final state if input value does not exists
		return remoteValue
	}
	if property.shouldIgnoreOrder() {
		newPropertyValue := []interface{}{}
		inputValueArray := inputPropertyValue.([]interface{})
		remoteValueArray := remoteValue.([]interface{})
		for _, inputItemValue := range inputValueArray {
			for _, remoteItemValue := range remoteValueArray {
				if property.equalItems(property.ArrayItemsType, inputItemValue, remoteItemValue) {
					// rearrange elements in remoteValue to follow order in inputValue, which is from the tf config
					// remoteValue is needed as it contains Optional (e.g., ReadOnly) attributes that tf config does not have
					// while retaining the order of elements in tf config to ensure consistency
					var sortedRemoteItemValue = property.syncOrderWhenEqual(property.ArrayItemsType, inputItemValue, remoteItemValue)
					newPropertyValue = append(newPropertyValue, sortedRemoteItemValue)
					break
				}
			}
		}
		modifiedItems := []interface{}{}
		for _, remoteItemValue := range remoteValueArray {
			match := false
			for _, inputItemValue := range inputValueArray {
				if property.equalItems(property.ArrayItemsType, inputItemValue, remoteItemValue) {
					match = true
					break
				}
			}
			if !match {
				modifiedItems = append(modifiedItems, remoteItemValue)
			}
		}
		for _, updatedItem := range modifiedItems {
			newPropertyValue = append(newPropertyValue, updatedItem)
		}
		return newPropertyValue
	}
	return remoteValue
}

func convertPayloadToLocalStateDataValue(property *SpecSchemaDefinitionProperty, propertyValue interface{}, propertyLocalStateValue interface{}) (interface{}, error) {
	if property.WriteOnly {
		return propertyLocalStateValue, nil
	}

	switch property.Type {
	case TypeObject:
		return convertObjectToLocalStateData(property, propertyValue, propertyLocalStateValue)
	case TypeList:
		if isListOfPrimitives, _ := property.isTerraformListOfSimpleValues(); isListOfPrimitives {
			return propertyValue, nil
		}
		if property.isArrayOfObjectsProperty() {
			arrayInput := []interface{}{}

			arrayValue := make([]interface{}, 0)
			if propertyValue != nil {
				arrayValue = propertyValue.([]interface{})
			}

			localStateArrayValue := make([]interface{}, 0)
			if propertyLocalStateValue != nil {
				localStateArrayValue = propertyLocalStateValue.([]interface{})
			}

			for arrayIdx := 0; arrayIdx < len(arrayValue); arrayIdx++ {
				var arrayItem interface{} = nil
				if arrayIdx < len(arrayValue) {
					arrayItem = arrayValue[arrayIdx]
				}
				var localStateArrayItem interface{} = nil
				if arrayIdx < len(localStateArrayValue) {
					localStateArrayItem = localStateArrayValue[arrayIdx]
				}
				objectValue, err := convertObjectToLocalStateData(property, arrayItem, localStateArrayItem)
				if err != nil {
					return err, nil
				}
				if objectValue != nil {
					arrayInput = append(arrayInput, objectValue)
				}
			}
			return arrayInput, nil
		}
		return nil, fmt.Errorf("property '%s' is supposed to be an array objects", property.Name)
	case TypeString:
		if propertyValue == nil {
			return propertyLocalStateValue, nil
		}
		return propertyValue.(string), nil
	case TypeInt:
		if propertyValue == nil {
			return propertyLocalStateValue, nil
		}
		// In golang, a number in JSON message is always parsed into float64, however testing/internal use can define the property value as a proper int.
		if reflect.TypeOf(propertyValue).Kind() == reflect.Int {
			return propertyValue.(int), nil
		}
		return int(propertyValue.(float64)), nil
	case TypeFloat:
		if propertyValue == nil {
			return propertyLocalStateValue, nil
		}
		return propertyValue.(float64), nil
	case TypeBool:
		if propertyValue == nil {
			return propertyLocalStateValue, nil
		}
		return propertyValue.(bool), nil
	default:
		return nil, fmt.Errorf("'%s' type not supported", property.Type)
	}
}

func convertObjectToLocalStateData(property *SpecSchemaDefinitionProperty, propertyValue interface{}, propertyLocalStateValue interface{}) (interface{}, error) {
	objectInput := map[string]interface{}{}

	mapValue := make(map[string]interface{})
	if propertyValue != nil {
		var castOk bool
		mapValue, castOk = propertyValue.(map[string]interface{})
		if !castOk {
			return nil, fmt.Errorf("invalid value '%s' for property '%s' of type '%s'", propertyValue, property.Name, property.Type)
		}
	}

	localStateMapValue := make(map[string]interface{})
	if propertyLocalStateValue != nil {
		if reflect.TypeOf(propertyLocalStateValue).Kind() == reflect.Map {
			localStateMapValue = propertyLocalStateValue.(map[string]interface{})
		} else if reflect.TypeOf(propertyLocalStateValue).Kind() == reflect.Slice && len(propertyLocalStateValue.([]interface{})) == 1 {
			localStateMapValue = propertyLocalStateValue.([]interface{})[0].(map[string]interface{}) // local state can store nested objects as a single item array
		}
	}

	for _, schemaDefinitionProperty := range property.SpecSchemaDefinition.Properties {
		propertyValue := schemaDefinitionProperty.getPropertyValueFromMap(mapValue)

		// Here we are processing the items of the list which are objects. In this case we need to keep the original
		// types as Terraform honors property types for resource schemas attached to TypeList properties
		propValue, err := convertPayloadToLocalStateDataValue(schemaDefinitionProperty, propertyValue, localStateMapValue[schemaDefinitionProperty.GetTerraformCompliantPropertyName()])
		if err != nil {
			return nil, err
		}
		if propValue != nil {
			objectInput[schemaDefinitionProperty.GetTerraformCompliantPropertyName()] = propValue
		}
	}

	// This is the work around put in place to have support for complex objects considering terraform sdk limitation to use
	// blocks only for TypeList and TypeSet . In this case, we need to make sure that the json (which reflects to a map)
	// gets translated to the expected array of one item that terraform expects.
	if property.shouldUseLegacyTerraformSDKBlockApproachForComplexObjects() {
		arrayInput := []interface{}{}
		arrayInput = append(arrayInput, objectInput)
		return arrayInput, nil
	}
	return objectInput, nil
}

// setResourceDataProperty sets the expectedValue for the given schemaDefinitionPropertyName using the terraform compliant property name
func setResourceDataProperty(schemaDefinitionProperty SpecSchemaDefinitionProperty, value interface{}, resourceLocalData *schema.ResourceData) error {
	return resourceLocalData.Set(schemaDefinitionProperty.GetTerraformCompliantPropertyName(), value)
}

// setStateID sets the local resource's data ID with the newly identifier created in the POST API request. Refer to
// r.resourceInfo.getResourceIdentifier() for more info regarding what property is selected as the identifier.
func setStateID(openAPIres SpecResource, resourceLocalData *schema.ResourceData, payload map[string]interface{}) error {
	resourceSchema, err := openAPIres.GetResourceSchema()
	if err != nil {
		return err
	}
	identifierProperty, err := resourceSchema.getResourceIdentifier()
	if err != nil {
		return err
	}
	if payload[identifierProperty] == nil {
		return fmt.Errorf("response object returned from the API is missing mandatory identifier property '%s'", identifierProperty)
	}

	switch payload[identifierProperty].(type) {
	case int:
		resourceLocalData.SetId(strconv.Itoa(payload[identifierProperty].(int)))
	case float64:
		resourceLocalData.SetId(strconv.Itoa(int(payload[identifierProperty].(float64))))
	default:
		resourceLocalData.SetId(payload[identifierProperty].(string))
	}
	return nil
}

// ignoredAttribute describes an attribute that Terraform core is ignoring through lifecycle { ignore_changes = [...] }.
// Core implements ignore_changes by keeping the prior state value in the plan while the raw configuration still holds
// the HCL value, so the provider must not send the configured value for these attributes (INS-45117).
// Path holds Terraform attribute names from the resource root; list indexes are decimal strings (e.g. ["rules", "0", "port"]).
// PlanValue is the planned (prior state) value converted like the rest of the config object; it is only used as a
// fallback when the API does not return a value for the attribute.
type ignoredAttribute struct {
	Path      []string
	PlanValue interface{}
}

// findIgnoredAttributePaths compares the raw configuration with the raw plan and returns the attributes that are being
// ignored. An attribute is ignored when the plan value is known and non-null and differs from the configuration value,
// and either the configuration value is known and non-null, or it is null and the attribute is not computed (a null
// configuration with a non-null plan can only come from ignore_changes for a non-computed attribute). Values are
// compared as cty.Value (IsNull, IsKnown, RawEquals) before any conversion so null and unknown are never confused with
// zero values. Resources that do not use ignore_changes yield an empty result.
//
// Nested values:
//   - objects (terraform lists with one item) and lists of objects with the same length are inspected per item, so an
//     ignored attribute of an item does not hide the changes of its siblings;
//   - a list whose length differs between configuration and plan, or a list of primitives that differs, is ignored as a
//     whole, because lengths can only differ when the plan kept the prior value;
//   - lists flagged to ignore the items order are compared as a multiset when they hold primitives and are not inspected
//     per item when they hold objects (the plan may legitimately reorder them), only a length difference ignores them.
func findIgnoredAttributePaths(config, plan cty.Value, resourceSchema *SpecSchemaDefinition) []ignoredAttribute {
	if resourceSchema == nil || !isKnownObject(config) || !isKnownObject(plan) {
		return nil
	}
	return findIgnoredInObject(nil, config, plan, resourceSchema)
}

func findIgnoredInObject(path []string, config, plan cty.Value, resourceSchema *SpecSchemaDefinition) []ignoredAttribute {
	var ignored []ignoredAttribute
	if resourceSchema == nil {
		return ignored
	}
	for _, property := range resourceSchema.Properties {
		if property.isReadOnly() || property.IsParentProperty {
			continue
		}
		name := property.GetTerraformCompliantPropertyName()
		if !config.Type().HasAttribute(name) || !plan.Type().HasAttribute(name) {
			continue
		}
		ignored = append(ignored, findIgnoredInProperty(appendPath(path, name), property, config.GetAttr(name), plan.GetAttr(name))...)
	}
	return ignored
}

func findIgnoredInProperty(path []string, property *SpecSchemaDefinitionProperty, configValue, planValue cty.Value) []ignoredAttribute {
	if !planValue.IsKnown() || !configValue.IsKnown() {
		return nil
	}
	if planValue.IsNull() {
		// Terraform core keeps the prior state value in the plan for an ignored attribute, and that value is null when the API
		// does not hold the attribute (for instance it was cleared in the console), so a null plan with a value in the
		// configuration is ignore_changes (FR-016). Only primitives and nested objects are looked at: the other kinds keep
		// returning nothing for a null plan.
		if isPrimitivePropertyType(property) {
			if configValue.IsNull() {
				return nil
			}
			return []ignoredAttribute{{Path: path}}
		}
		if !property.shouldUseLegacyTerraformSDKBlockApproachForComplexObjects() {
			return nil
		}
	}
	switch {
	case isPrimitivePropertyType(property):
		if configValue.IsNull() {
			// A null configuration value only comes from ignore_changes for a user-managed attribute without a default
			// (FR-011). With a default value Terraform fills the plan with the default when the attribute is removed
			// from the configuration, which is a revert to the default and not ignore_changes (FR-014).
			if property.isComputed() || property.Default != nil {
				return nil
			}
		} else if configValue.RawEquals(planValue) {
			return nil
		}
		return []ignoredAttribute{{Path: path, PlanValue: getTerraformConfigObject(planValue)}}
	case property.shouldUseLegacyTerraformSDKBlockApproachForComplexObjects():
		return findIgnoredInObjectBlock(path, property, configValue, planValue)
	case property.isArrayProperty():
		return findIgnoredInList(path, property, configValue, planValue)
	}
	return nil
}

// findIgnoredInObjectBlock handles nested objects, which terraform represents as a list with at most one item
func findIgnoredInObjectBlock(path []string, property *SpecSchemaDefinitionProperty, configValue, planValue cty.Value) []ignoredAttribute {
	configItems, planItems := listItems(configValue), listItems(planValue)
	if len(planItems) == 0 {
		if len(configItems) > 0 {
			return []ignoredAttribute{{Path: path}} // the plan kept an object that the API does not hold, the whole object is ignored (FR-016)
		}
		return nil
	}
	if len(configItems) == 0 {
		if property.isComputed() {
			return nil
		}
		return []ignoredAttribute{{Path: path}} // the whole object was left out of the configuration but the plan kept it
	}
	if len(configItems) == 1 && len(planItems) == 1 && isKnownObject(configItems[0]) && isKnownObject(planItems[0]) {
		return findIgnoredInObject(appendPath(path, "0"), configItems[0], planItems[0], property.SpecSchemaDefinition)
	}
	return nil
}

func findIgnoredInList(path []string, property *SpecSchemaDefinitionProperty, configValue, planValue cty.Value) []ignoredAttribute {
	configItems, planItems := listItems(configValue), listItems(planValue)
	if len(configItems) == 0 && len(planItems) > 0 && property.isComputed() {
		return nil
	}
	isListOfPrimitives, _ := property.isTerraformListOfSimpleValues()
	if isListOfPrimitives {
		if configValue.RawEquals(planValue) {
			return nil
		}
		if property.shouldIgnoreOrder() && sameItemsIgnoringOrder(configItems, planItems) {
			return nil
		}
		return []ignoredAttribute{{Path: path, PlanValue: getTerraformConfigObject(planValue)}}
	}
	if len(configItems) != len(planItems) {
		warnWholeListIgnored(path, "the list has a different number of items in the configuration and in the plan")
		return []ignoredAttribute{{Path: path}}
	}
	if property.shouldIgnoreOrder() {
		return findIgnoredInUnorderedObjects(path, property, configItems, planItems)
	}
	var ignored []ignoredAttribute
	for index := range configItems {
		if isKnownObject(configItems[index]) && isKnownObject(planItems[index]) {
			ignored = append(ignored, findIgnoredInObject(appendPath(path, strconv.Itoa(index)), configItems[index], planItems[index], property.SpecSchemaDefinition)...)
		}
	}
	return ignored
}

// findIgnoredInUnorderedObjects handles a list of objects flagged to ignore the items order and having the same length in
// the configuration and in the plan. Items cannot be matched by position, so they are matched by their content:
//   - items that are equal (computed and read-only attributes never count) are matched first, so a reorder is no difference;
//   - each remaining configuration item is paired with the unmatched plan item that shares the most primitive attributes
//     with it (at least one, and no other plan item may tie). The attributes that differ inside a pair are the ignored
//     ones: Terraform core kept the prior value in the plan for them. The pair is inspected recursively, so ignored
//     attributes of nested lists are reported the same way, and the path uses the item index of the configuration (the
//     payload order);
//   - when an item cannot be paired with exactly one prior item, the whole list is ignored as the fallback (FR-005), and a
//     warning naming the list (never its values) is logged.
func findIgnoredInUnorderedObjects(path []string, property *SpecSchemaDefinitionProperty, configItems, planItems []cty.Value) []ignoredAttribute {
	itemSchema := property.SpecSchemaDefinition
	if itemSchema == nil {
		return nil
	}
	for index := range configItems {
		if !isKnownObject(configItems[index]) || !isKnownObject(planItems[index]) {
			return nil
		}
	}
	planMatched := make([]bool, len(planItems))
	pairedWith := make([]int, len(configItems))
	for configIndex, configItem := range configItems {
		pairedWith[configIndex] = -1
		for planIndex, planItem := range planItems {
			if !planMatched[planIndex] && len(findIgnoredInObject(nil, configItem, planItem, itemSchema)) == 0 {
				planMatched[planIndex], pairedWith[configIndex] = true, planIndex
				break
			}
		}
	}
	var ignored []ignoredAttribute
	for configIndex, configItem := range configItems {
		if pairedWith[configIndex] >= 0 {
			continue
		}
		planIndex, ok := findUniquePlanItem(configItem, planItems, planMatched, itemSchema)
		if !ok {
			warnWholeListIgnored(path, "an ignored item cannot be paired with exactly one prior item")
			return []ignoredAttribute{{Path: path}}
		}
		planMatched[planIndex], pairedWith[configIndex] = true, planIndex
		ignored = append(ignored, findIgnoredInObject(appendPath(path, strconv.Itoa(configIndex)), configItem, planItems[planIndex], itemSchema)...)
	}
	return ignored
}

// findUniquePlanItem returns the unmatched plan item that shares the most primitive attributes with the configuration item.
// It is only found when it shares at least one attribute and no other unmatched plan item shares as many.
func findUniquePlanItem(configItem cty.Value, planItems []cty.Value, planMatched []bool, itemSchema *SpecSchemaDefinition) (int, bool) {
	best, bestScore, tied := -1, 0, false
	for planIndex, planItem := range planItems {
		if planMatched[planIndex] {
			continue
		}
		score := sharedPrimitiveAttributes(configItem, planItem, itemSchema)
		switch {
		case score > bestScore:
			best, bestScore, tied = planIndex, score, false
		case score == bestScore && score > 0:
			tied = true
		}
	}
	return best, best >= 0 && !tied
}

// sharedPrimitiveAttributes counts the primitive, non read-only attributes that are set to the same value in both items
func sharedPrimitiveAttributes(configItem, planItem cty.Value, itemSchema *SpecSchemaDefinition) int {
	shared := 0
	for _, property := range itemSchema.Properties {
		if !isPrimitivePropertyType(property) || property.isReadOnly() {
			continue
		}
		name := property.GetTerraformCompliantPropertyName()
		if !configItem.Type().HasAttribute(name) || !planItem.Type().HasAttribute(name) {
			continue
		}
		configValue, planValue := configItem.GetAttr(name), planItem.GetAttr(name)
		if configValue.IsKnown() && planValue.IsKnown() && !configValue.IsNull() && !planValue.IsNull() && configValue.RawEquals(planValue) {
			shared++
		}
	}
	return shared
}

// warnWholeListIgnored logs that a whole list keeps the API's value. Only the Terraform attribute path is logged, never values
func warnWholeListIgnored(path []string, reason string) {
	log.Printf("[WARN] lifecycle ignore_changes: the whole list '%s' keeps the value the API currently holds because %s", strings.Join(path, "."), reason)
}

// findMatchingRemoteItem returns the index of the remote item (API shape) that best matches the payload item, or -1. It is
// used for lists that ignore the items order, where the item at the same index of the remote list is not necessarily the
// same item. The score is the number of primitive attributes that are equal; attributes changed in the same apply (for
// example node_size) therefore do not prevent a match as long as another attribute (for example name) still does. The
// item at the given index wins a tie, and an item sharing no attribute at all is never a match.
func findMatchingRemoteItem(payloadItem map[string]interface{}, index int, remoteItems []interface{}, itemSchema *SpecSchemaDefinition) int {
	best, bestScore := -1, 0
	for remoteIndex, remoteItem := range remoteItems {
		remoteMap, ok := remoteItem.(map[string]interface{})
		if !ok {
			continue
		}
		score := 0
		for _, property := range itemSchema.Properties {
			if !isPrimitivePropertyType(property) || property.isReadOnly() {
				continue
			}
			payloadValue, inPayload := payloadItem[property.Name]
			remoteValue, inRemote := remoteMap[property.Name]
			if inPayload && inRemote && fmt.Sprint(payloadValue) == fmt.Sprint(remoteValue) {
				score++
			}
		}
		if score > bestScore || (score == bestScore && score > 0 && remoteIndex == index) {
			best, bestScore = remoteIndex, score
		}
	}
	return best
}

// listItems returns the items of a known terraform list, or nothing for null values and other types
func listItems(value cty.Value) []cty.Value {
	if !value.IsKnown() || value.IsNull() || !value.Type().IsListType() {
		return nil
	}
	return value.AsValueSlice()
}

// sameItemsIgnoringOrder returns true when both slices hold the same values, whatever their order
func sameItemsIgnoringOrder(a, b []cty.Value) bool {
	if len(a) != len(b) {
		return false
	}
	matched := make([]bool, len(b))
	for _, itemA := range a {
		found := false
		for index, itemB := range b {
			if !matched[index] && itemA.RawEquals(itemB) {
				matched[index] = true
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// appendPath returns a new path, never sharing the backing array of the given one
func appendPath(path []string, segment string) []string {
	return append(append([]string{}, path...), segment)
}

// ignoredAttributeNames returns the Terraform attribute paths (names only, never values) for logging purposes
func ignoredAttributeNames(ignored []ignoredAttribute) []string {
	names := []string{}
	for _, attribute := range ignored {
		names = append(names, strings.Join(attribute.Path, "."))
	}
	return names
}

// isPrimitivePropertyType returns true for string, integer, number and boolean properties
func isPrimitivePropertyType(property *SpecSchemaDefinitionProperty) bool {
	switch property.Type {
	case TypeString, TypeInt, TypeFloat, TypeBool:
		return true
	}
	return false
}

// isKnownObject returns true for a known, non-null cty object (what the raw config and the raw plan are during updates)
func isKnownObject(value cty.Value) bool {
	return value != cty.NilVal && value.IsKnown() && !value.IsNull() && value.Type().IsObjectType()
}

// overlayRemoteValues replaces, in the payload that is about to be sent to the API, the value of every ignored attribute
// with the value the API currently holds (remote, in API property names). The Terraform attribute names in each path are
// translated to API property names through the resource schema. When the remote object has no value for an attribute
// the attribute is left out of the payload (FR-016), except for the properties the API never returns (sensitive or write only),
// which keep the ignoredAttribute.PlanValue, and when the object that should contain the attribute is not in the remote
// object at all (nothing is known about it), where the PlanValue is used when there is one and the payload is left as it is
// otherwise. With no ignored attributes the payload is left untouched.
func overlayRemoteValues(payload map[string]interface{}, remote map[string]interface{}, resourceSchema *SpecSchemaDefinition, ignored []ignoredAttribute) {
	for _, attribute := range ignored {
		overlayRemoteValue(payload, remote, resourceSchema, attribute.Path, attribute.PlanValue, false)
	}
}

// overlayRemoteValuesKeepingPlan is overlayRemoteValues for the attributes computed by the API that are missing from the
// configuration (FR-015): when the API holds no value for them the plan value is sent, never an empty or zero value.
func overlayRemoteValuesKeepingPlan(payload map[string]interface{}, remote map[string]interface{}, resourceSchema *SpecSchemaDefinition, attributes []ignoredAttribute) {
	for _, attribute := range attributes {
		overlayRemoteValue(payload, remote, resourceSchema, attribute.Path, attribute.PlanValue, true)
	}
}

func overlayRemoteValue(payload map[string]interface{}, remote map[string]interface{}, resourceSchema *SpecSchemaDefinition, path []string, planValue interface{}, keepPlanWhenUnset bool) {
	if len(path) == 0 || resourceSchema == nil || payload == nil {
		return
	}
	property, err := resourceSchema.getPropertyBasedOnTerraformName(path[0])
	if err != nil {
		log.Printf("[WARN] ignored attribute '%s' not found in the resource schema, it will not be overlaid: %s", path[0], err)
		return
	}
	rest := path[1:]
	if len(rest) == 0 {
		remoteValue, held := remote[property.Name]
		omittedComputedList := keepPlanWhenUnset && property.Type == TypeList
		switch {
		case held && remoteValue != nil && !(omittedComputedList && isEmptyRemoteList(remoteValue)):
			payload[property.Name] = remoteValue
		case omittedComputedList:
			// a list computed by the API that is omitted from the configuration: the API holds no list, so the key is left out
			// of the request and never sent as an empty list; the plan value of a list is in Terraform attribute names and is
			// never written to the request (FR-017)
			delete(payload, property.Name)
		case planValue != nil && (keepPlanWhenUnset || remote == nil || property.Sensitive || property.WriteOnly):
			// what is known about the attribute is the plan value (the prior state): the API never returns the property, or
			// nothing is known about the object that should contain it, or the plan value must not be replaced by a zero value
			payload[property.Name] = planValue
		case remote != nil:
			// the API does not hold the attribute: leave it out of the request instead of sending the configured value (FR-016)
			delete(payload, property.Name)
		}
		return
	}
	if property.SpecSchemaDefinition == nil {
		return
	}
	if property.shouldUseLegacyTerraformSDKBlockApproachForComplexObjects() {
		// terraform represents a nested object as a list with one item while the payload holds the object itself
		if _, err := strconv.Atoi(rest[0]); err == nil {
			rest = rest[1:]
		}
		nestedPayload, ok := payload[property.Name].(map[string]interface{})
		if !ok {
			return
		}
		nestedRemote, _ := remote[property.Name].(map[string]interface{})
		overlayRemoteValue(nestedPayload, nestedRemote, property.SpecSchemaDefinition, rest, planValue, keepPlanWhenUnset)
		return
	}
	index, err := strconv.Atoi(rest[0])
	if err != nil {
		return
	}
	payloadList, ok := payload[property.Name].([]interface{})
	if !ok || index < 0 || index >= len(payloadList) {
		return
	}
	nestedPayload, ok := payloadList[index].(map[string]interface{})
	if !ok {
		return
	}
	var nestedRemote map[string]interface{}
	if remoteList, ok := remote[property.Name].([]interface{}); ok {
		remoteIndex := index
		if property.shouldIgnoreOrder() {
			remoteIndex = findMatchingRemoteItem(nestedPayload, index, remoteList, property.SpecSchemaDefinition)
		}
		if remoteIndex >= 0 && remoteIndex < len(remoteList) {
			nestedRemote, _ = remoteList[remoteIndex].(map[string]interface{})
		}
	}
	overlayRemoteValue(nestedPayload, nestedRemote, property.SpecSchemaDefinition, rest[1:], planValue, keepPlanWhenUnset)
}

// Gets the HCL code equivalent map object of the resource without caring about the state file.
// Only usable during certain operation lifecycles like updates, since read operations do not appear to
// expose the raw configuration during runtime. Useful to deal with scenarios where the local terraform state
// behaves unexpected, like the problem of computed properties within lists not "moving" as expected
// when the ordering changes
func getTerraformConfigObject(rawConfig cty.Value) interface{} {
	objectType := rawConfig.Type()
	if objectType.IsMapType() || objectType.IsObjectType() {
		output := map[string]interface{}{}
		if rawConfig.IsNull() {
			return output
		}
		mapValue := rawConfig.AsValueMap()
		for key, value := range mapValue {
			output[key] = getTerraformConfigObject(value)
		}
		return output
	}

	if objectType.IsListType() {
		output := []interface{}{}
		if rawConfig.IsNull() {
			return output
		}
		for _, listItemValue := range rawConfig.AsValueSlice() {
			output = append(output, getTerraformConfigObject(listItemValue))
		}
		return output
	}

	if objectType.Equals(cty.String) {
		if rawConfig.IsNull() {
			return ""
		}
		return rawConfig.AsString()
	}

	if objectType.Equals(cty.Number) {
		if rawConfig.IsNull() {
			return 0
		}
		number := rawConfig.AsBigFloat()
		if number.IsInt() {
			intVal, _ := number.Int64()
			return int(intVal)
		}
		floatVal, _ := number.Float64()
		return floatVal
	}

	if objectType.Equals(cty.Bool) {
		if rawConfig.IsNull() {
			return false
		}
		return rawConfig.True()
	}

	return nil // unknown type, default to nil
}

// applyPlanDefaults completes the object built from the raw configuration (see getTerraformConfigObject) for the attributes
// that have a default value and are null in the configuration: Terraform plans the default for them, so that is the value the
// update must send (FR-014), instead of the empty value a null produces in the configuration object. Only primitives with a
// default are touched, at the top level, inside nested objects and inside the items of lists whose items keep their position
// (lists flagged to ignore the items order are left as they are, their items cannot be paired by position). Every other
// attribute, and every case where the plan does not hold a known value, is left exactly as it was.
func applyPlanDefaults(configObject map[string]interface{}, config, plan cty.Value, resourceSchema *SpecSchemaDefinition) {
	if resourceSchema == nil || !isKnownObject(config) || !isKnownObject(plan) {
		return
	}
	for _, property := range resourceSchema.Properties {
		if property.isReadOnly() || property.IsParentProperty {
			continue
		}
		name := property.GetTerraformCompliantPropertyName()
		if !config.Type().HasAttribute(name) || !plan.Type().HasAttribute(name) {
			continue
		}
		configValue, planValue := config.GetAttr(name), plan.GetAttr(name)
		switch {
		case isPrimitivePropertyType(property):
			if property.Default != nil && configValue.IsNull() && planValue.IsKnown() && !planValue.IsNull() {
				configObject[name] = getTerraformConfigObject(planValue)
			}
		case property.SpecSchemaDefinition != nil && (property.shouldUseLegacyTerraformSDKBlockApproachForComplexObjects() || (property.isArrayProperty() && !property.shouldIgnoreOrder())):
			configItems, planItems := listItems(configValue), listItems(planValue)
			payloadItems, ok := configObject[name].([]interface{})
			if !ok || len(configItems) != len(planItems) || len(payloadItems) != len(configItems) {
				continue
			}
			for index := range configItems {
				if itemObject, isObject := payloadItems[index].(map[string]interface{}); isObject {
					applyPlanDefaults(itemObject, configItems[index], planItems[index], property.SpecSchemaDefinition)
				}
			}
		}
	}
}

// findOmittedComputedAttributes reports the attributes computed by the API (optional computed, for instance marked with
// x-terraform-computed, and without a default value) that are missing from the configuration while the plan holds a known,
// non-null value for them (FR-015), and the lists computed by the API that are omitted from the configuration (FR-017).
// Terraform plans the prior value of such an attribute whether or not it is named in ignore_changes, and the payload built
// from the raw configuration would send the zero value of its type for it (false, 0, an empty string or an empty list), which
// CMAPI rejects, so the update sends the value the API currently holds instead (see overlayRemoteValuesKeepingPlan).
// The paths use Terraform attribute names and the index of the single item Terraform uses to represent a nested object or the
// single item of a list that holds at most one item (maxItems 1), like findIgnoredAttributePaths. An omitted list is reported
// as a whole, with no plan value (the plan value of a list is in Terraform attribute names and is never sent). The walk covers
// the top level, nested objects and the single item of lists with maxItems 1. It deliberately does not walk the items of lists
// that can hold several items: those items can be added, removed or moved, so a remote item cannot be paired with a configured
// one reliably, and taking the value of another item is the bug fixed by commit 7471de73 (nested computed properties within
// array objects defaulting to unexpected values on move).
func findOmittedComputedAttributes(config, plan cty.Value, resourceSchema *SpecSchemaDefinition) []ignoredAttribute {
	return findOmittedComputedInObject(nil, config, plan, resourceSchema)
}

// isNullOrEmptyList returns true for a known list value that is null or has no items (what an omitted list is in the configuration)
func isNullOrEmptyList(value cty.Value) bool {
	if !value.IsKnown() {
		return false
	}
	if value.IsNull() {
		return true
	}
	return value.Type().IsListType() && value.LengthInt() == 0
}

func findOmittedComputedInObject(path []string, config, plan cty.Value, resourceSchema *SpecSchemaDefinition) []ignoredAttribute {
	if resourceSchema == nil || !isKnownObject(config) || !isKnownObject(plan) {
		return nil
	}
	var omitted []ignoredAttribute
	for _, property := range resourceSchema.Properties {
		if property.isReadOnly() || property.IsParentProperty {
			continue
		}
		name := property.GetTerraformCompliantPropertyName()
		if !config.Type().HasAttribute(name) || !plan.Type().HasAttribute(name) {
			continue
		}
		configValue, planValue := config.GetAttr(name), plan.GetAttr(name)
		propertyPath := appendPath(path, name)
		switch {
		case isPrimitivePropertyType(property):
			if property.IsOptionalComputed() && configValue.IsNull() && planValue.IsKnown() && !planValue.IsNull() {
				omitted = append(omitted, ignoredAttribute{Path: propertyPath, PlanValue: getTerraformConfigObject(planValue)})
			}
		case property.Type == TypeList && property.IsOptionalComputed() && isNullOrEmptyList(configValue):
			// a list computed by the API that is omitted from the configuration: reported as a whole (FR-017)
			omitted = append(omitted, ignoredAttribute{Path: propertyPath})
		case property.SpecSchemaDefinition != nil && (property.shouldUseLegacyTerraformSDKBlockApproachForComplexObjects() || property.holdsAtMostOneItem()):
			configItems, planItems := listItems(configValue), listItems(planValue)
			if len(configItems) != 1 || len(planItems) != 1 {
				continue
			}
			omitted = append(omitted, findOmittedComputedInObject(appendPath(propertyPath, "0"), configItems[0], planItems[0], property.SpecSchemaDefinition)...)
		}
	}
	return omitted
}

// isEmptyRemoteList returns true for an empty list in the object returned by the API
func isEmptyRemoteList(value interface{}) bool {
	list, ok := value.([]interface{})
	return ok && len(list) == 0
}
