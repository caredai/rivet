use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use anyhow::{Result, bail};
use url::Url;

/// Returns `true` if `ip` is a private, loopback, link-local, cloud-metadata, or
/// otherwise non-public address that tenant isolates must not reach.
pub fn is_blocked_ip(ip: IpAddr) -> bool {
	match ip {
		IpAddr::V4(v4) => is_blocked_ipv4(v4),
		IpAddr::V6(v6) => is_blocked_ipv6(v6),
	}
}

fn is_blocked_ipv4(ip: Ipv4Addr) -> bool {
	let [a, b, _, _] = ip.octets();
	ip.is_private()
		|| ip.is_loopback()
		|| ip.is_link_local() // covers 169.254.169.254 cloud metadata
		|| ip.is_broadcast()
		|| ip.is_documentation()
		|| ip.is_multicast()
		|| ip.is_unspecified()
		|| (a == 100 && (64..=127).contains(&b)) // RFC 6598 CGNAT (100.64.0.0/10)
}

fn is_blocked_ipv6(ip: Ipv6Addr) -> bool {
	if let Some(v4) = ip.to_ipv4_mapped() {
		return is_blocked_ipv4(v4);
	}
	let seg0 = ip.segments()[0];
	ip.is_loopback()
		|| ip.is_unspecified()
		|| ip.is_multicast()
		|| (seg0 & 0xfe00) == 0xfc00 // fc00::/7 Unique Local Address
		|| (seg0 & 0xffc0) == 0xfe80 // fe80::/10 Link-Local
}

/// Validates an outbound URL before proxying a tenant isolate's `fetch()` call.
pub fn validate_outbound_url(raw: &str) -> Result<Url> {
	let url = Url::parse(raw)?;
	match url.scheme() {
		"http" | "https" => {}
		other => bail!("disallowed outbound scheme: {other}"),
	}
	let host = url
		.host_str()
		.ok_or_else(|| anyhow::anyhow!("outbound URL missing host"))?;
	if host.eq_ignore_ascii_case("localhost") || host.ends_with(".local") || host.ends_with(".internal") {
		bail!("disallowed outbound host: {host}");
	}
	if let Ok(ip) = host.trim_matches(|c| c == '[' || c == ']').parse::<IpAddr>() {
		if is_blocked_ip(ip) {
			bail!("disallowed outbound IP: {ip}");
		}
	}
	Ok(url)
}

/// Validates an outbound URL and resolves its DNS to ensure none of the resolved
/// addresses are private, loopback, link-local, or cloud metadata IPs.
pub async fn validate_and_resolve_outbound_url(raw: &str) -> Result<Url> {
	let url = validate_outbound_url(raw)?;
	let host = url
		.host_str()
		.ok_or_else(|| anyhow::anyhow!("outbound URL missing host"))?;
	let port = url.port_or_known_default().unwrap_or(80);

	if host.trim_matches(|c| c == '[' || c == ']').parse::<IpAddr>().is_err() {
		let addrs = tokio::net::lookup_host((host, port)).await?;
		let mut saw_any = false;
		for addr in addrs {
			saw_any = true;
			if is_blocked_ip(addr.ip()) {
				bail!("outbound host `{host}` resolved to disallowed IP {}", addr.ip());
			}
		}
		if !saw_any {
			bail!("outbound host `{host}` resolved to no addresses");
		}
	}
	Ok(url)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn blocks_private_loopback_and_metadata_ips() {
		for addr in [
			"127.0.0.1",
			"10.0.0.1",
			"172.16.0.1",
			"192.168.1.10",
			"169.254.169.254",
			"100.64.0.1",
			"::1",
			"fc00::1",
			"fe80::1",
			"::ffff:169.254.169.254",
		] {
			let ip: IpAddr = addr.parse().unwrap();
			assert!(is_blocked_ip(ip), "expected {addr} to be blocked");
		}
	}

	#[test]
	fn allows_public_ips_and_https_urls() {
		let ip: IpAddr = "1.1.1.1".parse().unwrap();
		assert!(!is_blocked_ip(ip));
		assert!(validate_outbound_url("https://api.example.com/v1").is_ok());
		assert!(validate_outbound_url("http://169.254.169.254/latest/meta-data").is_err());
		assert!(validate_outbound_url("http://localhost:6421/internal").is_err());
		assert!(validate_outbound_url("file:///etc/passwd").is_err());
	}
}
