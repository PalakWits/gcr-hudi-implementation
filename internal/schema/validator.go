package schema

import (
	"fmt"
	"reflect"
	"regexp"
	"strings"
)

// Validator handles schema validation for records
type Validator struct {
	schemas map[string]*Schema
}

// NewValidator creates a new schema validator
func NewValidator() *Validator {
	return &Validator{
		schemas: make(map[string]*Schema),
	}
}

// RegisterSchema adds a new schema to the validator
func (v *Validator) RegisterSchema(name string, schema *Schema) error {
	if _, exists := v.schemas[name]; exists {
		return fmt.Errorf("schema with name '%s' already registered", name)
	}
	v.schemas[name] = schema
	return nil
}

// Schema defines the structure and rules for a record type
type Schema struct {
	Name   string
	Fields []Field
}

// Field represents a single field in a schema
type Field struct {
	Name       string
	Type       reflect.Kind
	Required   bool
	Validators []ValidatorFunc
}

// ValidatorFunc is a function that performs validation on a value
type ValidatorFunc func(value interface{}) error

// Validate checks a single record against a registered schema
func (v *Validator) Validate(schemaName string, record interface{}) error {
	schema, ok := v.schemas[schemaName]
	if !ok {
		return fmt.Errorf("schema '%s' not found", schemaName)
	}

	recordValue := reflect.ValueOf(record)
	if recordValue.Kind() == reflect.Ptr {
		recordValue = recordValue.Elem()
	}

	if recordValue.Kind() != reflect.Struct {
		return fmt.Errorf("record must be a struct")
	}

	recordType := recordValue.Type()

	for _, field := range schema.Fields {
		// Find struct field by json tag, fallback to name
		var structField reflect.StructField
		found := false
		for i := 0; i < recordType.NumField(); i++ {
			f := recordType.Field(i)
			jsonTag := strings.Split(f.Tag.Get("json"), ",")[0]
			if jsonTag == field.Name || f.Name == field.Name {
				structField = f
				found = true
				break
			}
		}

		if !found {
			return fmt.Errorf("field '%s' not found in record", field.Name)
		}

		fieldValue := recordValue.FieldByName(structField.Name)

		if !fieldValue.IsValid() || (fieldValue.IsZero() && field.Required) {
			return fmt.Errorf("field '%s' is required", field.Name)
		}

		if fieldValue.Kind() != field.Type {
			return fmt.Errorf("field '%s' has incorrect type: expected %s, got %s", field.Name, field.Type, fieldValue.Kind())
		}

		for _, validator := range field.Validators {
			if err := validator(fieldValue.Interface()); err != nil {
				return fmt.Errorf("validation failed for field '%s': %w", field.Name, err)
			}
		}
	}

	return nil
}

// ValidateBatch checks a slice of records against a schema
func (v *Validator) ValidateBatch(schemaName string, records []interface{}) []error {
	var errors []error
	for _, record := range records {
		if err := v.Validate(schemaName, record); err != nil {
			errors = append(errors, err)
		}
	}
	return errors
}

// --- Built-in Validators ---

// MinLength returns a validator that checks for minimum string length
func MinLength(min int) ValidatorFunc {
	return func(value interface{}) error {
		str, ok := value.(string)
		if !ok {
			return fmt.Errorf("value is not a string")
		}
		if len(str) < min {
			return fmt.Errorf("length must be at least %d", min)
		}
		return nil
	}
}

// MaxLength returns a validator that checks for maximum string length
func MaxLength(max int) ValidatorFunc {
	return func(value interface{}) error {
		str, ok := value.(string)
		if !ok {
			return fmt.Errorf("value is not a string")
		}
		if len(str) > max {
			return fmt.Errorf("length must be at most %d", max)
		}
		return nil
	}
}

// Regex returns a validator that checks a string against a regex pattern
func Regex(pattern string) ValidatorFunc {
	return func(value interface{}) error {
		str, ok := value.(string)
		if !ok {
			return fmt.Errorf("value is not a string")
		}
		matched, err := regexp.MatchString(pattern, str)
		if err != nil {
			return fmt.Errorf("invalid regex pattern: %w", err)
		}
		if !matched {
			return fmt.Errorf("value does not match pattern '%s'", pattern)
		}
		return nil
	}
}
