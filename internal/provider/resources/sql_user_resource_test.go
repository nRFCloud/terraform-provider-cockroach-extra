package resources

import (
	"context"
	"testing"

	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/tfsdk"
	"github.com/hashicorp/terraform-plugin-framework/types"
	"github.com/hashicorp/terraform-plugin-go/tftypes"
)

func TestSqlUserSchema(t *testing.T) {
	ctx := context.Background()
	var resp resource.SchemaResponse
	NewSqlUserResource().Schema(ctx, resource.SchemaRequest{}, &resp)

	if diags := resp.Schema.ValidateImplementation(ctx); diags.HasError() {
		t.Fatalf("invalid schema: %v", diags)
	}
	if !resp.Schema.Attributes["password"].IsSensitive() {
		t.Error("password must be sensitive")
	}
	if wo := resp.Schema.Attributes["password_wo"]; !wo.IsSensitive() || !wo.IsWriteOnly() {
		t.Error("password_wo must be sensitive and write-only")
	}
}

func TestSqlUserConfigValidators(t *testing.T) {
	ctx := context.Background()
	r := &SqlUserResource{}
	var schemaResp resource.SchemaResponse
	r.Schema(ctx, resource.SchemaRequest{}, &schemaResp)

	tests := map[string]struct {
		password, passwordWO, version any
		wantErr                       bool
	}{
		"no password":                  {},
		"password":                     {password: "a"},
		"write-only":                   {passwordWO: "a", version: 1},
		"unknown write-only":           {passwordWO: tftypes.UnknownValue, version: 1},
		"password and write-only":      {password: "a", passwordWO: "b", version: 1, wantErr: true},
		"password and version":         {password: "a", version: 1, wantErr: true},
		"write-only without version":   {passwordWO: "a", wantErr: true},
		"version without a write-only": {version: 1, wantErr: true},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			config := tfsdk.Config{
				Schema: schemaResp.Schema,
				Raw: tftypes.NewValue(schemaResp.Schema.Type().TerraformType(ctx), map[string]tftypes.Value{
					"cluster_id":          tftypes.NewValue(tftypes.String, "cluster"),
					"name":                tftypes.NewValue(tftypes.String, "app"),
					"password":            tftypes.NewValue(tftypes.String, tt.password),
					"password_wo":         tftypes.NewValue(tftypes.String, tt.passwordWO),
					"password_wo_version": tftypes.NewValue(tftypes.Number, tt.version),
					"id":                  tftypes.NewValue(tftypes.String, nil),
				}),
			}

			var diags diag.Diagnostics
			for _, v := range r.ConfigValidators(ctx) {
				// Validators overwrite the response diagnostics, so each one needs its own response.
				var resp resource.ValidateConfigResponse
				v.ValidateResource(ctx, resource.ValidateConfigRequest{Config: config}, &resp)
				diags.Append(resp.Diagnostics...)
			}
			if diags.HasError() != tt.wantErr {
				t.Errorf("wantErr %v, got %v", tt.wantErr, diags)
			}
		})
	}
}

func TestPasswordToSet(t *testing.T) {
	none := SqlUserResourceModel{}
	password := func(p string) SqlUserResourceModel {
		return SqlUserResourceModel{Password: types.StringValue(p)}
	}
	version := func(v int64) SqlUserResourceModel {
		return SqlUserResourceModel{PasswordWOVersion: types.Int64Value(v)}
	}
	null := types.StringNull()
	wo := types.StringValue("wo")

	tests := map[string]struct {
		plan, state SqlUserResourceModel
		passwordWO  types.String
		want        types.String
		wantErr     bool
		wantWarning bool
	}{
		"no password":                      {plan: none, state: none, passwordWO: null, want: null},
		"set password":                     {plan: password("a"), state: none, passwordWO: null, want: types.StringValue("a")},
		"change password":                  {plan: password("b"), state: password("a"), passwordWO: null, want: types.StringValue("b")},
		"unchanged password":               {plan: password("a"), state: password("a"), passwordWO: null, want: null},
		"set write-only":                   {plan: version(1), state: none, passwordWO: wo, want: wo},
		"bump version":                     {plan: version(2), state: version(1), passwordWO: wo, want: wo},
		"unchanged version":                {plan: version(1), state: version(1), passwordWO: wo, want: null},
		"password to write-only":           {plan: version(1), state: password("a"), passwordWO: wo, want: wo},
		"write-only to password":           {plan: password("a"), state: version(1), passwordWO: null, want: types.StringValue("a")},
		"write-only resolved to null":      {plan: version(1), state: none, passwordWO: null, want: null, wantErr: true},
		"remove password":                  {plan: none, state: password("a"), passwordWO: null, want: null, wantWarning: true},
		"remove write-only":                {plan: none, state: version(1), passwordWO: null, want: null, wantWarning: true},
		"imported user without a password": {plan: none, state: password(""), passwordWO: null, want: null},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, diags := passwordToSet(tt.plan, tt.state, tt.passwordWO)
			if !got.Equal(tt.want) {
				t.Errorf("want %v, got %v", tt.want, got)
			}
			if diags.HasError() != tt.wantErr {
				t.Errorf("wantErr %v, got %v", tt.wantErr, diags)
			}
			if (diags.WarningsCount() > 0) != tt.wantWarning {
				t.Errorf("wantWarning %v, got %v", tt.wantWarning, diags)
			}
		})
	}
}
