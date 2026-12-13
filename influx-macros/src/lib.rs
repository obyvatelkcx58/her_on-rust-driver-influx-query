use proc_macro::TokenStream;
use quote::quote;
use syn::{parse_macro_input, Data, DeriveInput, Fields, Meta};

/// Derive macro for InfluxDB measurements
///
/// Generates type-safe query builders with auto-complete for tags and fields.
///
/// # Example
///
/// ```ignore
/// #[derive(InfluxMeasurement)]
/// #[influx(measurement = "cpu")]
/// struct CpuMetrics {
///     #[influx(tag)]
///     host: String,
///
///     #[influx(field)]
///     usage: f64,
///
///     #[influx(timestamp)]
///     time: DateTime<Utc>,
/// }
/// ```
#[proc_macro_derive(InfluxMeasurement, attributes(influx))]
pub fn derive_influx_measurement(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);

    let struct_name = &input.ident;
    let builder_name = syn::Ident::new(&format!("{}QueryBuilder", struct_name), struct_name.span());

    // Extract measurement name from attributes
    let measurement_name = extract_measurement_name(&input.attrs)
        .unwrap_or_else(|| struct_name.to_string().to_lowercase());

    // Parse fields
    let fields = match &input.data {
        Data::Struct(data) => match &data.fields {
            Fields::Named(fields) => &fields.named,
            _ => panic!("InfluxMeasurement only supports structs with named fields"),
        },
        _ => panic!("InfluxMeasurement can only be derived for structs"),
    };

    let mut tag_fields = Vec::new();
    let mut field_fields = Vec::new();
    #[allow(unused_variables)]
    let mut _timestamp_field = None;

    for field in fields {
        let field_name = field.ident.as_ref().unwrap();
        let field_type = &field.ty;

        let field_kind = get_field_kind(&field.attrs);

        match field_kind.as_deref() {
            Some("tag") => tag_fields.push((field_name.clone(), field_type.clone())),
            Some("field") => field_fields.push((field_name.clone(), field_type.clone())),
            Some("timestamp") => _timestamp_field = Some((field_name.clone(), field_type.clone())),
            _ => {}
        }
    }

    // Generate tag filter methods
    let tag_methods: Vec<_> = tag_fields
        .iter()
        .map(|(name, _)| {
            let method_name = syn::Ident::new(&format!("where_{}", name), name.span());
            let field_str = name.to_string();

            quote! {
                pub fn #method_name(mut self, value: impl Into<String>) -> Self {
                    self.filters.push((#field_str.to_string(), value.into()));
                    self
                }
            }
        })
        .collect();

    // Generate field aggregation methods
    let field_agg_methods: Vec<_> = field_fields
        .iter()
        .flat_map(|(name, ty)| {
            let field_str = name.to_string();

            // Check if field is numeric
            let is_numeric = is_numeric_type(ty);

            if is_numeric {
                vec![
                    gen_agg_method(name, &field_str, "sum"),
                    gen_agg_method(name, &field_str, "avg"),
                    gen_agg_method(name, &field_str, "min"),
                    gen_agg_method(name, &field_str, "max"),
                    gen_agg_method(name, &field_str, "count"),
                ]
            } else {
                vec![gen_agg_method(name, &field_str, "count")]
            }
        })
        .collect();

    let tag_names: Vec<String> = tag_fields.iter().map(|(n, _)| n.to_string()).collect();
    let field_names: Vec<String> = field_fields.iter().map(|(n, _)| n.to_string()).collect();

    let expanded = quote! {
        impl #struct_name {
            /// Get the measurement name
            pub fn measurement() -> &'static str {
                #measurement_name
            }

            /// Get all tag names
            pub fn tags() -> Vec<&'static str> {
                vec![#(#tag_names),*]
            }

            /// Get all field names
            pub fn fields() -> Vec<&'static str> {
                vec![#(#field_names),*]
            }

            /// Create a new query builder
            pub fn query() -> #builder_name {
                #builder_name::new()
            }
        }

        /// Auto-generated query builder for type-safe queries
        pub struct #builder_name {
            measurement: String,
            filters: Vec<(String, String)>,
            aggregations: Vec<(String, String)>, // (function, field)
            time_start: Option<String>,
            time_stop: Option<String>,
            group_by: Vec<String>,
            limit: Option<usize>,
        }

        impl #builder_name {
            pub fn new() -> Self {
                Self {
                    measurement: #measurement_name.to_string(),
                    filters: Vec::new(),
                    aggregations: Vec::new(),
                    time_start: None,
                    time_stop: None,
                    group_by: Vec::new(),
                    limit: None,
                }
            }

            pub fn time_start(mut self, start: impl Into<String>) -> Self {
                self.time_start = Some(start.into());
                self
            }

            pub fn time_stop(mut self, stop: impl Into<String>) -> Self {
                self.time_stop = Some(stop.into());
                self
            }

            pub fn last_hour(self) -> Self {
                self.time_start("-1h").time_stop("now()")
            }

            pub fn last_day(self) -> Self {
                self.time_start("-1d").time_stop("now()")
            }

            pub fn group_by(mut self, columns: Vec<String>) -> Self {
                self.group_by = columns;
                self
            }

            pub fn limit(mut self, n: usize) -> Self {
                self.limit = Some(n);
                self
            }

            #(#tag_methods)*

            #(#field_agg_methods)*

            /// A time bound of Flux (`-1h`, `-1h30m`, `now()`, an RFC 3339 time) in SQL
            fn sql_time(bound: &str) -> String {
                let bound = bound.trim();
                let (sign, magnitude) = match bound.strip_prefix('-') {
                    Some(magnitude) => ("-", magnitude),
                    None => ("+", bound.strip_prefix('+').unwrap_or(bound)),
                };

                let mut parts = Vec::new();
                let mut rest = magnitude;
                while !rest.is_empty() {
                    let digits = rest.find(|c: char| !c.is_ascii_digit()).unwrap_or(rest.len());
                    let (amount, tail) = rest.split_at(digits);
                    let unit_len = tail.find(|c: char| c.is_ascii_digit()).unwrap_or(tail.len());
                    let (unit, tail) = tail.split_at(unit_len);
                    let unit = match unit {
                        "ns" => "nanoseconds",
                        "us" | "µs" => "microseconds",
                        "ms" => "milliseconds",
                        "s" => "seconds",
                        "m" => "minutes",
                        "h" => "hours",
                        "d" => "days",
                        "w" => "weeks",
                        "mo" => "months",
                        "y" => "years",
                        _ => "",
                    };
                    if amount.is_empty() || unit.is_empty() {
                        parts.clear();
                        break;
                    }
                    parts.push(format!("{} {}", amount, unit));
                    rest = tail;
                }

                if !parts.is_empty() {
                    format!("now() {} INTERVAL '{}'", sign, parts.join(" "))
                } else if bound.starts_with(|c: char| c.is_ascii_digit()) && bound.contains('T') {
                    format!("'{}'", bound)
                } else {
                    bound.to_string()
                }
            }

            /// `value` as a string literal of Flux
            fn flux_string(value: &str) -> String {
                let escaped = value
                    .replace('\\', "\\\\")
                    .replace('"', "\\\"")
                    .replace("${", "\\${");
                format!("\"{}\"", escaped)
            }

            /// Build a Flux query (for InfluxDB v2)
            pub fn build_flux(self, bucket: &str) -> String {
                let mut query = format!("from(bucket: {})", Self::flux_string(bucket));

                // Time range
                let start = self.time_start.unwrap_or_else(|| "-1h".to_string());
                let stop = self.time_stop.unwrap_or_else(|| "now()".to_string());
                query.push_str(&format!("\n  |> range(start: {}, stop: {})", start, stop));

                // Measurement filter
                query.push_str(&format!(
                    "\n  |> filter(fn: (r) => r._measurement == {})",
                    Self::flux_string(&self.measurement)
                ));

                // Tag filters
                for (tag, value) in &self.filters {
                    query.push_str(&format!(
                        "\n  |> filter(fn: (r) => r.{} == {})",
                        tag,
                        Self::flux_string(value)
                    ));
                }

                let limit = self
                    .limit
                    .map(|n| format!("\n  |> limit(n: {})", n))
                    .unwrap_or_default();

                if self.aggregations.is_empty() {
                    return format!("{}{}", query, limit);
                }

                // Every aggregation is of its own field: a stream each, united when there are several.
                let mut streams: Vec<String> = self
                    .aggregations
                    .iter()
                    .map(|(func, field)| {
                        let func = if func == "avg" { "mean" } else { func.as_str() };
                        format!(
                            "{}\n  |> filter(fn: (r) => r._field == \"{}\")\n  |> {}(){}",
                            query, field, func, limit
                        )
                    })
                    .collect();

                if streams.len() == 1 {
                    streams.remove(0)
                } else {
                    format!("union(tables: [\n{}\n])", streams.join(",\n"))
                }
            }

            /// Build a SQL query (for InfluxDB v3)
            pub fn build_sql(self) -> String {
                let mut query = String::from("SELECT ");

                // Select clause
                if self.aggregations.is_empty() {
                    query.push('*');
                } else {
                    let agg_parts: Vec<String> = self.aggregations.iter()
                        .map(|(func, field)| format!("{}({})", func.to_uppercase(), field))
                        .collect();
                    query.push_str(&agg_parts.join(", "));
                }

                // From clause
                query.push_str(&format!(" FROM \"{}\"", self.measurement.replace('"', "\"\"")));

                // Where clause
                let mut where_parts = Vec::new();

                // Time filters
                if let Some(start) = &self.time_start {
                    where_parts.push(format!("time >= {}", Self::sql_time(start)));
                }
                if let Some(stop) = &self.time_stop {
                    where_parts.push(format!("time <= {}", Self::sql_time(stop)));
                }

                // Tag filters
                for (tag, value) in &self.filters {
                    where_parts.push(format!("{} = '{}'", tag, value.replace('\'', "''")));
                }

                if !where_parts.is_empty() {
                    query.push_str(&format!(" WHERE {}", where_parts.join(" AND ")));
                }

                // Group by
                if !self.group_by.is_empty() {
                    query.push_str(&format!(" GROUP BY {}", self.group_by.join(", ")));
                }

                // Limit
                if let Some(n) = self.limit {
                    query.push_str(&format!(" LIMIT {}", n));
                }

                query
            }
        }

        impl Default for #builder_name {
            fn default() -> Self {
                Self::new()
            }
        }
    };

    TokenStream::from(expanded)
}

fn extract_measurement_name(attrs: &[syn::Attribute]) -> Option<String> {
    for attr in attrs {
        if let Meta::List(meta_list) = &attr.meta {
            if meta_list.path.is_ident("influx") {
                let tokens = &meta_list.tokens;
                let token_str = tokens.to_string();

                // Parse "measurement = "value""
                if token_str.contains("measurement") {
                    if let Some(start) = token_str.find('"') {
                        if let Some(end) = token_str[start + 1..].find('"') {
                            return Some(token_str[start + 1..start + 1 + end].to_string());
                        }
                    }
                }
            }
        }
    }
    None
}

fn get_field_kind(attrs: &[syn::Attribute]) -> Option<String> {
    for attr in attrs {
        if let Meta::Path(path) = &attr.meta {
            if path.is_ident("influx") {
                // This is just #[influx] without arguments
                continue;
            }
        }

        if let Meta::List(meta_list) = &attr.meta {
            if meta_list.path.is_ident("influx") {
                let tokens = meta_list.tokens.to_string();

                if tokens.contains("tag") {
                    return Some("tag".to_string());
                } else if tokens.contains("field") {
                    return Some("field".to_string());
                } else if tokens.contains("timestamp") {
                    return Some("timestamp".to_string());
                }
            }
        }
    }
    None
}

fn is_numeric_type(ty: &syn::Type) -> bool {
    if let syn::Type::Path(type_path) = ty {
        if let Some(segment) = type_path.path.segments.last() {
            let ident = &segment.ident;
            matches!(
                ident.to_string().as_str(),
                "i8" | "i16"
                    | "i32"
                    | "i64"
                    | "i128"
                    | "u8"
                    | "u16"
                    | "u32"
                    | "u64"
                    | "u128"
                    | "f32"
                    | "f64"
                    | "isize"
                    | "usize"
            )
        } else {
            false
        }
    } else {
        false
    }
}

fn gen_agg_method(
    field_name: &syn::Ident,
    field_str: &str,
    agg_func: &str,
) -> proc_macro2::TokenStream {
    let method_name = syn::Ident::new(&format!("{}_{}", agg_func, field_name), field_name.span());

    quote! {
        pub fn #method_name(mut self) -> Self {
            self.aggregations.push((#agg_func.to_string(), #field_str.to_string()));
            self
        }
    }
}
