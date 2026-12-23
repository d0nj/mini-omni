package codec

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	sppb "cloud.google.com/go/spanner/apiv1/spannerpb"
	"google.golang.org/protobuf/types/known/structpb"
)

type ColumnType struct {
	Code        sppb.TypeCode
	ElementCode sppb.TypeCode
}

func ParseSpannerType(raw string) ColumnType {
	t := strings.ToUpper(strings.TrimSpace(raw))
	if strings.HasPrefix(t, "ARRAY<") && strings.HasSuffix(t, ">") {
		inner := ParseSpannerType(t[6 : len(t)-1])
		return ColumnType{Code: sppb.TypeCode_ARRAY, ElementCode: inner.Code}
	}
	switch {
	case t == "INT64":
		return ColumnType{Code: sppb.TypeCode_INT64}
	case t == "FLOAT64":
		return ColumnType{Code: sppb.TypeCode_FLOAT64}
	case t == "BOOL":
		return ColumnType{Code: sppb.TypeCode_BOOL}
	case t == "TIMESTAMP":
		return ColumnType{Code: sppb.TypeCode_TIMESTAMP}
	case t == "DATE":
		return ColumnType{Code: sppb.TypeCode_DATE}
	case t == "JSON":
		return ColumnType{Code: sppb.TypeCode_JSON}
	case strings.HasPrefix(t, "BYTES"):
		return ColumnType{Code: sppb.TypeCode_BYTES}
	case strings.HasPrefix(t, "STRING"):
		return ColumnType{Code: sppb.TypeCode_STRING}
	default:
		return ColumnType{Code: sppb.TypeCode_STRING}
	}
}

func (ct ColumnType) ToProto() *sppb.Type {
	p := &sppb.Type{Code: ct.Code}
	if ct.Code == sppb.TypeCode_ARRAY {
		elem := ct.ElementCode
		if elem == sppb.TypeCode_TYPE_CODE_UNSPECIFIED {
			elem = sppb.TypeCode_STRING
		}
		p.ArrayElementType = &sppb.Type{Code: elem}
	}
	return p
}

func (ct ColumnType) SQLiteType() string {
	switch ct.Code {
	case sppb.TypeCode_INT64, sppb.TypeCode_BOOL:
		return "INTEGER"
	case sppb.TypeCode_FLOAT64:
		return "REAL"
	case sppb.TypeCode_BYTES:
		return "BLOB"
	default:
		return "TEXT"
	}
}

func DecodeProtoValue(v *structpb.Value, typ *sppb.Type) (any, error) {
	if v == nil {
		return nil, nil
	}
	if _, isNull := v.Kind.(*structpb.Value_NullValue); isNull {
		return nil, nil
	}

	var code sppb.TypeCode
	var elemCode sppb.TypeCode
	if typ != nil {
		code = typ.Code
		if typ.ArrayElementType != nil {
			elemCode = typ.ArrayElementType.Code
		}
	}

	if code == sppb.TypeCode_ARRAY {
		lv := v.GetListValue()
		if lv == nil {
			return "[]", nil
		}
		out := make([]any, 0, len(lv.Values))
		elemType := &sppb.Type{Code: elemCode}
		for _, item := range lv.Values {
			dv, err := DecodeProtoValue(item, elemType)
			if err != nil {
				return nil, err
			}
			out = append(out, dv)
		}
		b, err := json.Marshal(out)
		if err != nil {
			return nil, err
		}
		return string(b), nil
	}

	switch code {
	case sppb.TypeCode_INT64:
		switch k := v.Kind.(type) {
		case *structpb.Value_StringValue:
			return strconv.ParseInt(k.StringValue, 10, 64)
		case *structpb.Value_NumberValue:
			return int64(k.NumberValue), nil
		}
	case sppb.TypeCode_FLOAT64:
		switch k := v.Kind.(type) {
		case *structpb.Value_NumberValue:
			return k.NumberValue, nil
		case *structpb.Value_StringValue:
			return strconv.ParseFloat(k.StringValue, 64)
		}
	case sppb.TypeCode_BOOL:
		switch k := v.Kind.(type) {
		case *structpb.Value_BoolValue:
			if k.BoolValue {
				return int64(1), nil
			}
			return int64(0), nil
		case *structpb.Value_NumberValue:
			if k.NumberValue != 0 {
				return int64(1), nil
			}
			return int64(0), nil
		}
	case sppb.TypeCode_BYTES:
		if sv, ok := v.Kind.(*structpb.Value_StringValue); ok {
			b, err := base64.StdEncoding.DecodeString(sv.StringValue)
			if err != nil {
				return []byte(sv.StringValue), nil
			}
			return b, nil
		}
	case sppb.TypeCode_TIMESTAMP:
		if sv, ok := v.Kind.(*structpb.Value_StringValue); ok {
			if sv.StringValue == "spanner.commit_timestamp()" {
				return time.Now().UTC().Format(time.RFC3339Nano), nil
			}
			return sv.StringValue, nil
		}
	}

	switch k := v.Kind.(type) {
	case *structpb.Value_StringValue:
		if k.StringValue == "spanner.commit_timestamp()" {
			return time.Now().UTC().Format(time.RFC3339Nano), nil
		}
		return k.StringValue, nil
	case *structpb.Value_NumberValue:
		if k.NumberValue == float64(int64(k.NumberValue)) {
			return int64(k.NumberValue), nil
		}
		return k.NumberValue, nil
	case *structpb.Value_BoolValue:
		if k.BoolValue {
			return int64(1), nil
		}
		return int64(0), nil
	case *structpb.Value_ListValue:
		out := make([]any, 0, len(k.ListValue.Values))
		for _, item := range k.ListValue.Values {
			dv, err := DecodeProtoValue(item, nil)
			if err != nil {
				return nil, err
			}
			out = append(out, dv)
		}
		b, err := json.Marshal(out)
		if err != nil {
			return nil, err
		}
		return string(b), nil
	case *structpb.Value_StructValue:
		b, err := json.Marshal(k.StructValue.AsMap())
		if err != nil {
			return nil, err
		}
		return string(b), nil
	default:
		return nil, nil
	}
}

func EncodeSQLiteValue(v any, ct ColumnType) *structpb.Value {
	if v == nil {
		return structpb.NewNullValue()
	}

	if ct.Code == sppb.TypeCode_ARRAY {
		var rawStr string
		switch x := v.(type) {
		case string:
			rawStr = x
		case []byte:
			rawStr = string(x)
		default:
			return structpb.NewListValue(&structpb.ListValue{})
		}
		var arr []any
		if err := json.Unmarshal([]byte(rawStr), &arr); err != nil {
			return structpb.NewListValue(&structpb.ListValue{})
		}
		elemType := ColumnType{Code: ct.ElementCode}
		vals := make([]*structpb.Value, 0, len(arr))
		for _, item := range arr {
			vals = append(vals, EncodeSQLiteValue(item, elemType))
		}
		return structpb.NewListValue(&structpb.ListValue{Values: vals})
	}

	switch x := v.(type) {
	case int64:
		if ct.Code == sppb.TypeCode_BOOL {
			return structpb.NewBoolValue(x != 0)
		}
		if ct.Code == sppb.TypeCode_FLOAT64 {
			return structpb.NewNumberValue(float64(x))
		}
		return structpb.NewStringValue(strconv.FormatInt(x, 10))
	case int:
		if ct.Code == sppb.TypeCode_BOOL {
			return structpb.NewBoolValue(x != 0)
		}
		return structpb.NewStringValue(strconv.Itoa(x))
	case float64:
		if ct.Code == sppb.TypeCode_INT64 {
			return structpb.NewStringValue(strconv.FormatInt(int64(x), 10))
		}
		return structpb.NewNumberValue(x)
	case bool:
		return structpb.NewBoolValue(x)
	case []byte:
		if ct.Code == sppb.TypeCode_STRING || ct.Code == sppb.TypeCode_TIMESTAMP || ct.Code == sppb.TypeCode_TYPE_CODE_UNSPECIFIED {
			return structpb.NewStringValue(string(x))
		}
		return structpb.NewStringValue(base64.StdEncoding.EncodeToString(x))
	case string:
		if ct.Code == sppb.TypeCode_BYTES {
			return structpb.NewStringValue(base64.StdEncoding.EncodeToString([]byte(x)))
		}
		if ct.Code == sppb.TypeCode_INT64 {
			if _, err := strconv.ParseInt(x, 10, 64); err == nil {
				return structpb.NewStringValue(x)
			}
		}
		return structpb.NewStringValue(x)
	case time.Time:
		return structpb.NewStringValue(x.UTC().Format(time.RFC3339Nano))
	default:
		return structpb.NewStringValue(fmt.Sprint(x))
	}
}

func InferColumnType(v any) ColumnType {
	switch v.(type) {
	case int64, int:
		return ColumnType{Code: sppb.TypeCode_INT64}
	case float64:
		return ColumnType{Code: sppb.TypeCode_FLOAT64}
	case bool:
		return ColumnType{Code: sppb.TypeCode_BOOL}
	case []byte:
		return ColumnType{Code: sppb.TypeCode_BYTES}
	case time.Time:
		return ColumnType{Code: sppb.TypeCode_TIMESTAMP}
	default:
		return ColumnType{Code: sppb.TypeCode_STRING}
	}
}

func DecodeKeyValues(lv *structpb.ListValue, pkTypes []ColumnType) ([]any, error) {
	if lv == nil {
		return nil, nil
	}
	out := make([]any, 0, len(lv.Values))
	for i, v := range lv.Values {
		var typ *sppb.Type
		if i < len(pkTypes) {
			typ = pkTypes[i].ToProto()
		}
		dv, err := DecodeProtoValue(v, typ)
		if err != nil {
			return nil, err
		}
		out = append(out, dv)
	}
	return out, nil
}
