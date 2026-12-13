/// Client configuration
///
/// Made with [`ClientConfig::new`] and its `with_` methods: new settings may come in any release.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ClientConfig {
    pub url: String,
    pub token: Option<String>,
    pub org: Option<String>,
    pub timeout_seconds: Option<u64>,
    /// The HTTP client of the requests, one of the client's own when `None`
    pub http_client: Option<reqwest::Client>,
}

impl ClientConfig {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            token: None,
            org: None,
            timeout_seconds: Some(30),
            http_client: None,
        }
    }

    pub fn with_token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    pub fn with_org(mut self, org: impl Into<String>) -> Self {
        self.org = Some(org.into());
        self
    }

    pub fn with_timeout(mut self, seconds: u64) -> Self {
        self.timeout_seconds = Some(seconds);
        self
    }

    /// Sends the requests with `client`: one of a proxy, of TLS roots of your own, of default headers or shared
    /// with the rest of the application. Its own timeout applies, not `timeout_seconds`.
    pub fn with_http_client(mut self, client: reqwest::Client) -> Self {
        self.http_client = Some(client);
        self
    }

    /// The HTTP client of the requests: `http_client`, or a new one of `timeout_seconds`
    pub(crate) fn build_http_client(&self) -> reqwest::Result<reqwest::Client> {
        match &self.http_client {
            Some(client) => Ok(client.clone()),
            None => reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(
                    self.timeout_seconds.unwrap_or(30),
                ))
                .build(),
        }
    }
}
