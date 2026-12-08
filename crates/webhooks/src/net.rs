//! Endpoint URL checks and a resolver that refuses private addresses.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use reqwest::Url;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum UrlError {
    #[error("invalid URL: {0}")]
    Parse(String),
    #[error("URL must use http or https")]
    Scheme,
    #[error("URL must not contain credentials")]
    Credentials,
    #[error("URL has no host")]
    NoHost,
    #[error("URL points to a private or reserved address")]
    Private,
}

/// Checks an endpoint URL. With `block_private`, literal private IPs are refused here;
/// host names are checked again at connect time by [`PublicResolver`].
pub fn validate_url(s: &str, block_private: bool) -> Result<Url, UrlError> {
    let url = Url::parse(s).map_err(|e| UrlError::Parse(e.to_string()))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(UrlError::Scheme);
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(UrlError::Credentials);
    }
    let host = url.host().ok_or(UrlError::NoHost)?;
    if block_private {
        let ip = match host {
            url::Host::Ipv4(ip) => Some(IpAddr::V4(ip)),
            url::Host::Ipv6(ip) => Some(IpAddr::V6(ip)),
            url::Host::Domain(d) if d.eq_ignore_ascii_case("localhost") => {
                return Err(UrlError::Private);
            }
            url::Host::Domain(_) => None,
        };
        if ip.is_some_and(is_forbidden) {
            return Err(UrlError::Private);
        }
    }
    Ok(url)
}

/// True for loopback, private, link-local, CGNAT, multicast, documentation and other
/// non-public addresses, including IPv4 embedded in IPv6.
pub fn is_forbidden(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => forbidden_v4(v4),
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return forbidden_v4(v4);
            }
            forbidden_v6(v6)
        }
    }
}

fn forbidden_v4(ip: Ipv4Addr) -> bool {
    let [a, b, ..] = ip.octets();
    ip.is_unspecified()
        || ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_broadcast()
        || ip.is_documentation()
        || ip.is_multicast()
        || a == 0
        || (a == 100 && (64..128).contains(&b)) // CGNAT 100.64/10
        || (a == 192 && b == 0 && ip.octets()[2] == 0) // 192.0.0/24
        || (a == 198 && (b == 18 || b == 19)) // benchmarking
        || a >= 240
}

fn forbidden_v6(ip: Ipv6Addr) -> bool {
    let s = ip.segments();
    ip.is_unspecified()
        || ip.is_loopback()
        || ip.is_multicast()
        || (s[0] & 0xfe00) == 0xfc00 // unique local
        || (s[0] & 0xffc0) == 0xfe80 // link local
        || (s[0] == 0x2001 && s[1] == 0x0db8) // documentation
        || (s[0] == 0x0064 && s[1] == 0xff9b) // NAT64
        || ip.to_ipv4().is_some_and(forbidden_v4) // IPv4-compatible
}

/// Resolves with the system resolver and drops forbidden addresses, so a public name
/// that resolves to an internal address (or is rebound to one) cannot be reached.
#[derive(Debug, Clone, Copy, Default)]
pub struct PublicResolver;

impl Resolve for PublicResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_owned();
        Box::pin(async move {
            let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), 0))
                .await?
                .filter(|a| !is_forbidden(a.ip()))
                .collect();
            if addrs.is_empty() {
                return Err(
                    format!("{host} resolves only to private or reserved addresses").into(),
                );
            }
            Ok(Box::new(addrs.into_iter()) as Addrs)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls() {
        assert!(validate_url("https://example.com/hook", true).is_ok());
        assert!(validate_url("http://localhost:3000/h", false).is_ok());
        assert_eq!(
            validate_url("ftp://example.com", false).unwrap_err(),
            UrlError::Scheme
        );
        assert_eq!(
            validate_url("https://u:p@example.com", false).unwrap_err(),
            UrlError::Credentials
        );
        for private in [
            "http://localhost/x",
            "http://127.0.0.1/x",
            "http://10.1.2.3/",
            "http://169.254.169.254/latest/meta-data",
            "http://[::1]/",
            "http://[::ffff:10.0.0.1]/",
            "http://[fd00::1]/",
            "http://100.64.0.1/",
            "http://0.0.0.0/",
        ] {
            assert_eq!(
                validate_url(private, true).unwrap_err(),
                UrlError::Private,
                "{private}"
            );
        }
        assert!(!is_forbidden("8.8.8.8".parse().unwrap()));
        assert!(!is_forbidden("2606:4700::1111".parse().unwrap()));
    }
}
