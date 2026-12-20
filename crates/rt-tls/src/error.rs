use rt_store::StoreError;

#[derive(Debug, thiserror::Error)]
pub enum TlsError {
    #[error("store: {0}")]
    Store(#[from] StoreError),
    #[error("acme: {0}")]
    Acme(String),
    #[error("certificate: {0}")]
    Cert(String),
    #[error("sealed key: {0}")]
    Seal(String),
    #[error("{0}")]
    Limit(String),
}

impl From<instant_acme::Error> for TlsError {
    fn from(e: instant_acme::Error) -> Self {
        TlsError::Acme(e.to_string())
    }
}
