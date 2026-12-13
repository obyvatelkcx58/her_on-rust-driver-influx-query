use proc_macro::TokenStream;
use proc_macro2::TokenStream as TokenStream2;
use quote::quote;
use syn::{
    ext::IdentExt, parse_macro_input, Attribute, Data, DeriveInput, Fields, Ident, LitStr, Meta,
    Type,
};

/// Derive macro for InfluxDB measurements
///
/// Generates type-safe query builders with auto-complete for tags and fields.
///
/// The column of a tag or a field is the name of its struct field unless `#[influx(name = "...")]`,
/// `#[serde(rename = "...")]` or `#[serde(rename_all = "...")]` of the struct names it otherwise: the struct
/// deserializes from the columns its queries read.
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
///     #[influx(field, name = "usage-system")]
///     system: f64,
///
///     #[influx(timestamp)]
///     time: DateTime<Utc>,
/// }
/// ```
#[proc_macro_derive(InfluxMeasurement, attributes(influx))]
pub fn derive_influx_measurement(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    expand(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// What `#[influx(...)]` makes of a field of the struct
#[derive(Clone, Copy)]
enum Kind {
    Tag,
    Field,
    Timestamp,
}

/// A tag or a field: its methods are named after `ident`, its column is `name`.
struct Column {
    ident: Ident,
    name: String,
    ty: Type,
}

fn expand(input: &DeriveInput) -> syn::Result<TokenStream2> {
    let struct_name = &input.ident;
    let builder_name = Ident::new(&format!("{}QueryBuilder", struct_name), struct_name.span());

    let measurement_name =
        measurement_name(&input.attrs)?.unwrap_or_else(|| struct_name.to_string().to_lowercase());
    let rename_all = serde_name(&input.attrs, "rename_all");

    let fields = match &input.data {
        Data::Struct(data) => match &data.fields {
            Fields::Named(fields) => &fields.named,
            _ => {
                return Err(syn::Error::new_spanned(
                    struct_name,
                    "InfluxMeasurement only supports structs with named fields",
                ))
            }
        },
        _ => {
            return Err(syn::Error::new_spanned(
                struct_name,
                "InfluxMeasurement can only be derived for structs",
            ))
        }
    };

    let mut tag_columns = Vec::new();
    let mut field_columns = Vec::new();
    for field in fields {
        let ident = field.ident.as_ref().expect("a named field").unraw();
        let (kind, name) = influx_field(&field.attrs)?;
        let name = name
            .or_else(|| serde_name(&field.attrs, "rename"))
            .unwrap_or_else(|| rename_field(&ident.to_string(), rename_all.as_deref()));
        let column = Column {
            ident,
            name,
            ty: field.ty.clone(),
        };
        match kind {
            Some(Kind::Tag) => tag_columns.push(column),
            Some(Kind::Field) => field_columns.push(column),
            Some(Kind::Timestamp) | None => {}
        }
    }

    // Generate tag filter methods
    let tag_methods: Vec<_> = tag_columns
        .iter()
        .map(|column| {
            let method_name = Ident::new(&format!("where_{}", column.ident), column.ident.span());
            let name = &column.name;

            quote! {
                pub fn #method_name(mut self, value: impl Into<String>) -> Self {
                    self.filters.push((#name.to_string(), value.into()));
                    self
                }
            }
        })
        .collect();

    // Generate field aggregation methods
    let field_agg_methods: Vec<_> = field_columns
        .iter()
        .flat_map(|column| {
            let functions: &[&str] = if is_numeric_type(&column.ty) {
                &["sum", "avg", "min", "max", "count"]
            } else {
                &["count"]
            };
            functions
                .iter()
                .map(|function| gen_agg_method(&column.ident, &column.name, function))
                .collect::<Vec<_>>()
        })
        .collect();

    let tag_names: Vec<&String> = tag_columns.iter().map(|column| &column.name).collect();
    let field_names: Vec<&String> = field_columns.iter().map(|column| &column.name).collect();

    Ok(quote! {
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
            window: Option<String>,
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
                    window: None,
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

            /// Aggregates per window of time of `every`, a duration of Flux (`5m`, `1h`): `aggregateWindow` in
            /// Flux, `DATE_BIN` in SQL as the column `time` that the rows are grouped and ordered by.
            pub fn window(mut self, every: impl Into<String>) -> Self {
                self.window = Some(every.into());
                self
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

            /// `1h30m` as `1 hours 30 minutes`; `None` for what is not a duration of Flux
            fn sql_interval(duration: &str) -> Option<String> {
                let mut parts = Vec::new();
                let mut rest = duration;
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
                        _ => return None,
                    };
                    if amount.is_empty() {
                        return None;
                    }
                    parts.push(format!("{} {}", amount, unit));
                    rest = tail;
                }
                (!parts.is_empty()).then(|| parts.join(" "))
            }

            /// A time bound of Flux (`-1h`, `-1h30m`, `now()`, an RFC 3339 time) in SQL
            fn sql_time(bound: &str) -> String {
                let bound = bound.trim();
                let (sign, magnitude) = match bound.strip_prefix('-') {
                    Some(magnitude) => ("-", magnitude),
                    None => ("+", bound.strip_prefix('+').unwrap_or(bound)),
                };

                if let Some(interval) = Self::sql_interval(magnitude) {
                    format!("now() {} INTERVAL '{}'", sign, interval)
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

            /// The column `name` of the row `r` in Flux: `r.name`, or `r["name"]` when `name` is not an
            /// identifier of Flux
            fn flux_column(name: &str) -> String {
                const KEYWORDS: [&str; 12] = [
                    "and", "builtin", "else", "exists", "if", "import", "not", "option", "or", "package",
                    "return", "then",
                ];
                let mut chars = name.chars();
                let identifier = chars.next().is_some_and(|c| c == '_' || c.is_ascii_alphabetic())
                    && chars.all(|c| c == '_' || c.is_ascii_alphanumeric())
                    && !KEYWORDS.contains(&name);
                if identifier {
                    format!("r.{}", name)
                } else {
                    format!("r[{}]", Self::flux_string(name))
                }
            }

            /// The column `name` in SQL: as it is in lowercase, quoted otherwise
            fn sql_column(name: &str) -> String {
                let mut chars = name.chars();
                let plain = chars.next().is_some_and(|c| c == '_' || c.is_ascii_lowercase())
                    && chars.all(|c| c == '_' || c.is_ascii_lowercase() || c.is_ascii_digit());
                if plain {
                    name.to_string()
                } else {
                    format!("\"{}\"", name.replace('"', "\"\""))
                }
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
                        "\n  |> filter(fn: (r) => {} == {})",
                        Self::flux_column(tag),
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
                        let aggregate = match &self.window {
                            Some(every) => format!("aggregateWindow(every: {}, fn: {})", every, func),
                            None => format!("{}()", func),
                        };
                        format!(
                            "{}\n  |> filter(fn: (r) => r._field == {})\n  |> {}{}",
                            query,
                            Self::flux_string(field),
                            aggregate,
                            limit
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

                // The window of each row, the first column: the rows are grouped and ordered by it.
                let window = self
                    .window
                    .as_deref()
                    .filter(|_| !self.aggregations.is_empty())
                    .map(|every| {
                        let interval = Self::sql_interval(every).unwrap_or_else(|| every.to_string());
                        format!("DATE_BIN(INTERVAL '{}', time)", interval)
                    });

                // Select clause: the window, the columns of the groups and the aggregations
                if self.aggregations.is_empty() {
                    query.push('*');
                } else {
                    let mut parts: Vec<String> = window
                        .iter()
                        .map(|window| format!("{} AS time", window))
                        .collect();
                    parts.extend(self.group_by.iter().cloned());
                    parts.extend(self.aggregations.iter().map(|(func, field)| {
                        format!("{}({})", func.to_uppercase(), Self::sql_column(field))
                    }));
                    query.push_str(&parts.join(", "));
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
                    where_parts.push(format!(
                        "{} = '{}'",
                        Self::sql_column(tag),
                        value.replace('\'', "''")
                    ));
                }

                if !where_parts.is_empty() {
                    query.push_str(&format!(" WHERE {}", where_parts.join(" AND ")));
                }

                // Group by, the window first
                let mut group_by: Vec<String> = Vec::new();
                if window.is_some() {
                    group_by.push("1".to_string());
                }
                group_by.extend(self.group_by.iter().cloned());
                if !group_by.is_empty() {
                    query.push_str(&format!(" GROUP BY {}", group_by.join(", ")));
                }
                if window.is_some() {
                    query.push_str(&format!(" ORDER BY {}", group_by.join(", ")));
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
    })
}

/// `#[influx(measurement = "...")]` of the struct
fn measurement_name(attrs: &[Attribute]) -> syn::Result<Option<String>> {
    let mut measurement = None;
    for attr in attrs.iter().filter(|attr| attr.path().is_ident("influx")) {
        if matches!(attr.meta, Meta::Path(_)) {
            continue;
        }
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("measurement") {
                measurement = Some(meta.value()?.parse::<LitStr>()?.value());
                Ok(())
            } else {
                Err(meta.error("expected `measurement = \"...\"`"))
            }
        })?;
    }
    Ok(measurement)
}

/// The kind and the column of a field: `#[influx(tag)]`, `#[influx(field)]`, `#[influx(timestamp)]`, with
/// `name = "..."` for a tag or a field whose column is named otherwise
fn influx_field(attrs: &[Attribute]) -> syn::Result<(Option<Kind>, Option<String>)> {
    let (mut kind, mut name) = (None, None);
    for attr in attrs.iter().filter(|attr| attr.path().is_ident("influx")) {
        if matches!(attr.meta, Meta::Path(_)) {
            continue;
        }
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("tag") {
                kind = Some(Kind::Tag);
            } else if meta.path.is_ident("field") {
                kind = Some(Kind::Field);
            } else if meta.path.is_ident("timestamp") {
                kind = Some(Kind::Timestamp);
            } else if meta.path.is_ident("name") {
                name = Some(meta.value()?.parse::<LitStr>()?.value());
            } else {
                return Err(meta.error("expected `tag`, `field`, `timestamp` or `name = \"...\"`"));
            }
            Ok(())
        })?;
        if name.is_some() && !matches!(kind, Some(Kind::Tag | Kind::Field)) {
            return Err(syn::Error::new_spanned(
                attr,
                "`name` is the column of a `tag` or a `field`",
            ));
        }
    }
    Ok((kind, name))
}

/// The name serde reads with `#[serde(<key> = "...")]` or `#[serde(<key>(deserialize = "..."))]`, `rename` of a
/// field or `rename_all` of the struct. Anything else of serde is serde's to check.
fn serde_name(attrs: &[Attribute], key: &str) -> Option<String> {
    let mut name = None;
    for attr in attrs.iter().filter(|attr| attr.path().is_ident("serde")) {
        let _ = attr.parse_nested_meta(|meta| {
            if !meta.path.is_ident(key) {
                return skip_serde_value(&meta);
            }
            if meta.input.peek(syn::Token![=]) {
                name = Some(meta.value()?.parse::<LitStr>()?.value());
                return Ok(());
            }
            meta.parse_nested_meta(|inner| {
                let value = inner.value()?.parse::<LitStr>()?;
                if inner.path.is_ident("deserialize") {
                    name = Some(value.value());
                }
                Ok(())
            })
        });
    }
    name
}

/// Passes over `key`, `key = value` or `key(...)` of a serde attribute
fn skip_serde_value(meta: &syn::meta::ParseNestedMeta) -> syn::Result<()> {
    if meta.input.peek(syn::Token![=]) {
        meta.value()?.parse::<syn::Expr>()?;
    } else if meta.input.peek(syn::token::Paren) {
        let _content;
        syn::parenthesized!(_content in meta.input);
    }
    Ok(())
}

/// `field` renamed by the rule of `#[serde(rename_all = "...")]`, as serde does it
fn rename_field(field: &str, rule: Option<&str>) -> String {
    let pascal = || {
        let mut pascal = String::new();
        let mut capitalize = true;
        for c in field.chars() {
            if c == '_' {
                capitalize = true;
            } else if capitalize {
                pascal.push(c.to_ascii_uppercase());
                capitalize = false;
            } else {
                pascal.push(c);
            }
        }
        pascal
    };

    match rule {
        Some("UPPERCASE" | "SCREAMING_SNAKE_CASE") => field.to_ascii_uppercase(),
        Some("PascalCase") => pascal(),
        Some("camelCase") => {
            let pascal = pascal();
            let mut chars = pascal.chars();
            chars
                .next()
                .map(|first| first.to_ascii_lowercase().to_string() + chars.as_str())
                .unwrap_or_default()
        }
        Some("kebab-case") => field.replace('_', "-"),
        Some("SCREAMING-KEBAB-CASE") => field.to_ascii_uppercase().replace('_', "-"),
        _ => field.to_string(),
    }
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

fn gen_agg_method(field_name: &syn::Ident, column: &str, agg_func: &str) -> TokenStream2 {
    let method_name = syn::Ident::new(&format!("{}_{}", agg_func, field_name), field_name.span());

    quote! {
        pub fn #method_name(mut self) -> Self {
            self.aggregations.push((#agg_func.to_string(), #column.to_string()));
            self
        }
    }
}
