use std::net::{IpAddr, Ipv6Addr};

/// Unconditionally blocks cloud metadata, link-local, unspecified, multicast, and broadcast IPs
/// even when private network destinations are allowed.
pub fn is_metadata_ip(ip: IpAddr) -> bool {
    match ip.to_canonical() {
        IpAddr::V4(v4) => {
            let [a, b, c, d] = v4.octets();
            v4.is_link_local()
                || v4.is_unspecified()
                || a == 0
                || v4.is_multicast()
                || v4.is_broadcast()
                || (a == 100 && b == 100 && c == 100 && d == 200)
        }
        IpAddr::V6(v6) => {
            let segs = v6.segments();
            v6.is_unspecified()
                || v6.is_multicast()
                || (segs[0] & 0xffc0) == 0xfe80
                || v6 == Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254)
        }
    }
}

/// Returns `true` only for globally routable unicast public IP addresses.
pub fn public_ip(ip: IpAddr) -> bool {
    if is_metadata_ip(ip) {
        return false;
    }
    match ip {
        IpAddr::V4(ip) => {
            let [a, b, c, _] = ip.octets();
            !(ip.is_loopback()
                || ip.is_private()
                || ip.is_link_local()
                || ip.is_documentation()
                || a == 0
                || a >= 224
                || (a == 100 && (64..=127).contains(&b))
                || (a == 192 && b == 0 && c == 0)
                || (a == 192 && b == 88 && c == 99)
                || (a == 198 && (b == 18 || b == 19)))
        }
        IpAddr::V6(ip) => {
            let parts = ip.segments();
            // Accept global unicast only. Exclude special assignments, tunnels and documentation.
            parts[0] & 0xe000 == 0x2000
                && !(parts[0] == 0x2001 && (parts[1] < 0x0200 || parts[1] == 0x0db8))
                && parts[0] != 0x2002
                && parts[0] != 0x3fff
        }
    }
}

/// Returns `true` for loopback, RFC1918, CGNAT, and IPv6 ULA addresses, excluding all
/// unconditionally blocked metadata/link-local/unspecified/multicast/broadcast addresses.
pub fn is_private_ip(ip: IpAddr) -> bool {
    if is_metadata_ip(ip) {
        return false;
    }
    match ip.to_canonical() {
        IpAddr::V4(v4) => {
            let [a, b, _, _] = v4.octets();
            v4.is_loopback() || v4.is_private() || (a == 100 && (64..=127).contains(&b))
        }
        IpAddr::V6(v6) => v6.is_loopback() || (v6.segments()[0] & 0xfe00) == 0xfc00,
    }
}

/// Evaluates whether a resolved destination IP is permitted under SSRF policy.
pub fn ip_allowed(ip: IpAddr, allow_private: bool, require_private: bool) -> bool {
    if is_metadata_ip(ip) {
        return false;
    }
    if require_private {
        allow_private && is_private_ip(ip)
    } else if allow_private {
        public_ip(ip) || is_private_ip(ip)
    } else {
        public_ip(ip)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

    #[test]
    fn metadata_and_link_local_ips_are_unconditionally_blocked_even_in_private_mode() -> TestResult
    {
        for blocked in [
            "100.100.100.200",
            "::ffff:100.100.100.200",
            "169.254.169.254",
            "::ffff:169.254.169.254",
            "169.254.1.1",
            "fd00:ec2::254",
            "fe80::1",
            "0.0.0.0",
            "0.1.2.3",
            "::",
            "224.0.0.1",
            "ff02::1",
            "255.255.255.255",
        ] {
            let ip: IpAddr = blocked.parse()?;
            assert!(
                is_metadata_ip(ip),
                "expected metadata/blocked IP: {blocked}"
            );
            assert!(!is_private_ip(ip), "must not treat {blocked} as private");
            assert!(!public_ip(ip), "must not treat {blocked} as public");
            assert!(
                !ip_allowed(ip, true, false),
                "allow_private=true must still block {blocked}"
            );
            assert!(
                !ip_allowed(ip, true, true),
                "require_private=true must still block {blocked}"
            );
            assert!(
                !ip_allowed(ip, false, false),
                "strict mode must block {blocked}"
            );
        }

        for private in [
            "127.0.0.1",
            "::1",
            "10.0.0.5",
            "172.18.0.5",
            "::ffff:172.18.0.5",
            "192.168.1.10",
            "100.64.0.5",
            "fd12:3456:789a::1",
        ] {
            let ip: IpAddr = private.parse()?;
            assert!(
                !is_metadata_ip(ip),
                "unexpected metadata flag for {private}"
            );
            assert!(is_private_ip(ip), "expected private IP: {private}");
            assert!(ip_allowed(ip, true, false));
            assert!(ip_allowed(ip, true, true));
            assert!(!ip_allowed(ip, false, false));
        }

        let public: IpAddr = "93.184.216.34".parse()?;
        assert!(!is_metadata_ip(public));
        assert!(!is_private_ip(public));
        assert!(public_ip(public));
        assert!(ip_allowed(public, false, false));
        assert!(ip_allowed(public, true, false));
        assert!(!ip_allowed(public, true, true));
        Ok(())
    }
}
